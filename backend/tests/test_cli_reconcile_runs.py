"""CLI unit tests for ``app.cli.reconcile_runs``.

Database bindings and the reconciliation service are replaced with in-process
fakes. These tests never open a database connection or invoke live services.
"""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import io
from types import SimpleNamespace
from typing import Any, Optional
import uuid

import pytest

from app.cli import reconcile_runs
from app.services.discovery_run_reconciliation_service import (
    DiscoveryRunReconciliationCursor,
    DiscoveryRunReconciliationItem,
    DiscoveryRunReconciliationSummary,
)


SOURCE_ID = uuid.UUID("11111111-2222-3333-4444-555555555555")
OTHER_SOURCE_ID = uuid.UUID("66666666-7777-8888-9999-aaaaaaaaaaaa")
RUN_ID = uuid.UUID("12345678-1234-5678-1234-567812345678")
CURSOR_RUN_ID = uuid.UUID("87654321-4321-8765-4321-876543218765")
CUTOFF_UTC = datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc)
CURSOR_TS_UTC = datetime(2026, 12, 20, 8, 30, tzinfo=timezone.utc)


class _FakeEngine:
    def __init__(self, dispose_error: Optional[BaseException] = None) -> None:
        self.dispose_calls = 0
        self._dispose_error = dispose_error

    def dispose(self) -> None:
        self.dispose_calls += 1
        if self._dispose_error is not None:
            raise self._dispose_error


class _ForbiddenSessionFactory:
    def __init__(self) -> None:
        self.calls = 0

    def __call__(self) -> Any:
        self.calls += 1
        raise AssertionError("CLI must not open database sessions directly")


def _make_summary(
    *items: DiscoveryRunReconciliationItem,
    stale_before: datetime = CUTOFF_UTC,
    next_cursor: Optional[DiscoveryRunReconciliationCursor] = None,
) -> DiscoveryRunReconciliationSummary:
    return DiscoveryRunReconciliationSummary(
        stale_before=stale_before,
        candidate_count=len(items),
        reconciled_count=sum(item.disposition == "reconciled" for item in items),
        deferred_count=sum(item.disposition == "deferred" for item in items),
        skipped_count=sum(item.disposition == "skipped" for item in items),
        failed_count=sum(item.disposition == "failed" for item in items),
        items=tuple(items),
        next_cursor=next_cursor,
    )


def _install_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    *,
    summary: Optional[DiscoveryRunReconciliationSummary] = None,
    service_error: Optional[BaseException] = None,
    dispose_error: Optional[BaseException] = None,
) -> SimpleNamespace:
    engine = _FakeEngine(dispose_error=dispose_error)
    session_factory = _ForbiddenSessionFactory()
    loader_calls: list[bool] = []
    factory_args: list[Any] = []
    service_calls: list[dict[str, Any]] = []

    class _FakeService:
        def __init__(self, *, session_factory: Any) -> None:
            factory_args.append(session_factory)

        def reconcile_stale_runs(self, **kwargs: Any) -> DiscoveryRunReconciliationSummary:
            service_calls.append(kwargs)
            if service_error is not None:
                raise service_error
            assert summary is not None
            return summary

    deps = reconcile_runs._RuntimeDependencies(
        session_factory=session_factory,
        engine=engine,
        service_cls=_FakeService,
        cursor_cls=DiscoveryRunReconciliationCursor,
    )

    def load_deps() -> reconcile_runs._RuntimeDependencies:
        loader_calls.append(True)
        return deps

    monkeypatch.setattr(reconcile_runs, "_load_runtime_dependencies", load_deps)
    return SimpleNamespace(
        engine=engine,
        session_factory=session_factory,
        loader_calls=loader_calls,
        factory_args=factory_args,
        service_calls=service_calls,
    )


def _forbid_dependency_loading(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    calls: list[bool] = []

    def fail_if_loaded() -> reconcile_runs._RuntimeDependencies:
        calls.append(True)
        raise AssertionError("runtime dependencies must not be loaded")

    monkeypatch.setattr(reconcile_runs, "_load_runtime_dependencies", fail_if_loaded)
    return calls


def _run_main(argv: list[str]) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = reconcile_runs.main(argv)
    return code, stdout.getvalue(), stderr.getvalue()


def _run_main_exit(argv: list[str]) -> tuple[Any, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        with pytest.raises(SystemExit) as exc_info:
            reconcile_runs.main(argv)
    return exc_info.value.code, stdout.getvalue(), stderr.getvalue()


# ---------------------------------------------------------------------------
# Lazy imports and argument validation
# ---------------------------------------------------------------------------


def test_cli_module_has_no_eager_database_or_service_bindings() -> None:
    assert not hasattr(reconcile_runs, "SessionLocal")
    assert not hasattr(reconcile_runs, "engine")
    assert not hasattr(reconcile_runs, "DiscoveryRunReconciliationService")


def test_help_exits_0_without_loading_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loader_calls = _forbid_dependency_loading(monkeypatch)

    code, stdout, stderr = _run_main_exit(["--help"])

    assert code == 0
    assert loader_calls == []
    assert stderr == ""
    for token in ("SOURCE_UUID", "--all", "--stale-before", "--limit", "130"):
        assert token in stdout


@pytest.mark.parametrize(
    "argv",
    [
        ["--stale-before", "2026-12-21T10:00:00Z"],
        [str(SOURCE_ID), "--all", "--stale-before", "2026-12-21T10:00:00Z"],
        ["not-a-uuid", "--stale-before", "2026-12-21T10:00:00Z"],
        ["--all"],
        ["--all", "--stale-before", "not-a-timestamp"],
        ["--all", "--stale-before", "2026-12-21T10:00:00"],
        ["--all", "--stale-before", "2026-12-21T10:00:00Z", "--limit", "0"],
        ["--all", "--stale-before", "2026-12-21T10:00:00Z", "--limit", "501"],
        ["--all", "--stale-before", "2026-12-21T10:00:00Z", "--limit", "abc"],
        [
            "--all",
            "--stale-before",
            "2026-12-21T10:00:00Z",
            "--cursor-started-at",
            "2026-12-20T08:30:00Z",
        ],
        [
            "--all",
            "--stale-before",
            "2026-12-21T10:00:00Z",
            "--cursor-run-id",
            str(CURSOR_RUN_ID),
        ],
        [
            "--all",
            "--stale-before",
            "2026-12-21T10:00:00Z",
            "--cursor-started-at",
            "2026-12-20T08:30:00",
            "--cursor-run-id",
            str(CURSOR_RUN_ID),
        ],
        [
            "--all",
            "--stale-before",
            "2026-12-21T10:00:00Z",
            "--cursor-started-at",
            "2026-12-20T08:30:00Z",
            "--cursor-run-id",
            "bad-uuid",
        ],
        ["--all", "--stale-before", "2026-12-21T10:00:00Z", "--unknown"],
    ],
)
def test_invalid_arguments_exit_2_without_loading_runtime(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
) -> None:
    loader_calls = _forbid_dependency_loading(monkeypatch)

    code, stdout, stderr = _run_main_exit(argv)

    assert code == 2
    assert loader_calls == []
    assert stdout == ""
    assert "usage:" in stderr.lower()


# ---------------------------------------------------------------------------
# Execution, formatting, and pagination
# ---------------------------------------------------------------------------


def test_single_source_passes_exact_uuid_normalizes_cutoff_and_disposes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    item = DiscoveryRunReconciliationItem(
        run_id=RUN_ID,
        source_id=SOURCE_ID,
        disposition="reconciled",
        reason="matching_lease_released",
    )
    cursor = DiscoveryRunReconciliationCursor(started_at=CURSOR_TS_UTC, run_id=RUN_ID)
    env = _install_dependencies(
        monkeypatch,
        summary=_make_summary(item, next_cursor=cursor),
    )

    code, stdout, stderr = _run_main(
        [str(SOURCE_ID), "--stale-before", "2026-12-21T15:30:00+05:30"]
    )

    assert code == 0
    assert stderr == ""
    assert env.loader_calls == [True]
    assert env.factory_args == [env.session_factory]
    assert env.session_factory.calls == 0
    assert env.engine.dispose_calls == 1
    assert env.service_calls == [
        {
            "stale_before": CUTOFF_UTC,
            "limit": 100,
            "cursor": None,
            "source_id": SOURCE_ID,
        }
    ]
    assert f"scope={SOURCE_ID}" in stdout
    assert f"stale_before={CUTOFF_UTC.isoformat()}" in stdout
    assert f"run {RUN_ID} source={SOURCE_ID} disposition=reconciled reason=matching_lease_released" in stdout
    assert "candidates=1 reconciled=1 deferred=0 skipped=0 failed=0" in stdout
    assert f"next_cursor started_at={CURSOR_TS_UTC.isoformat()} run_id={RUN_ID}" in stdout


def test_all_scope_forwards_limit_and_normalized_cursor_in_single_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    item = DiscoveryRunReconciliationItem(
        run_id=RUN_ID,
        source_id=OTHER_SOURCE_ID,
        disposition="reconciled",
        reason="matching_lease_expired",
    )
    next_cursor = DiscoveryRunReconciliationCursor(started_at=CURSOR_TS_UTC, run_id=RUN_ID)
    env = _install_dependencies(
        monkeypatch,
        summary=_make_summary(item, next_cursor=next_cursor),
    )

    code, stdout, stderr = _run_main(
        [
            "--all",
            "--stale-before",
            "2026-12-21T10:00:00Z",
            "--limit",
            "25",
            "--cursor-started-at",
            "2026-12-20T14:00:00+05:30",
            "--cursor-run-id",
            str(CURSOR_RUN_ID),
        ]
    )

    assert code == 0
    assert stderr == ""
    assert env.engine.dispose_calls == 1
    assert len(env.service_calls) == 1
    assert env.service_calls[0] == {
        "stale_before": CUTOFF_UTC,
        "limit": 25,
        "cursor": DiscoveryRunReconciliationCursor(
            started_at=CURSOR_TS_UTC,
            run_id=CURSOR_RUN_ID,
        ),
        "source_id": None,
    }
    assert "scope=all" in stdout
    assert f"next_cursor started_at={CURSOR_TS_UTC.isoformat()} run_id={RUN_ID}" in stdout


def test_empty_result_returns_0_and_reports_no_matching_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = _install_dependencies(monkeypatch, summary=_make_summary())

    code, stdout, stderr = _run_main(
        [str(SOURCE_ID), "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 0
    assert stderr == ""
    assert env.engine.dispose_calls == 1
    assert "candidates=0 reconciled=0 deferred=0 skipped=0 failed=0" in stdout
    assert "No matching stale running runs were found." in stdout
    assert "next_cursor" not in stdout


def test_skipped_only_result_returns_0(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    item = DiscoveryRunReconciliationItem(
        run_id=RUN_ID,
        source_id=SOURCE_ID,
        disposition="skipped",
        reason="run_not_running",
    )
    env = _install_dependencies(monkeypatch, summary=_make_summary(item))

    code, stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 0
    assert stderr == ""
    assert env.engine.dispose_calls == 1
    assert "disposition=skipped reason=run_not_running" in stdout


def test_deferred_without_failed_returns_3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    item = DiscoveryRunReconciliationItem(
        run_id=RUN_ID,
        source_id=SOURCE_ID,
        disposition="deferred",
        reason="active_matching_lease",
    )
    env = _install_dependencies(monkeypatch, summary=_make_summary(item))

    code, stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 3
    assert env.engine.dispose_calls == 1
    assert "deferred=1" in stdout
    assert "WARNING" in stderr


def test_failed_takes_precedence_over_deferred_and_returns_1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deferred = DiscoveryRunReconciliationItem(
        run_id=RUN_ID,
        source_id=SOURCE_ID,
        disposition="deferred",
        reason="database_timeout",
    )
    failed = DiscoveryRunReconciliationItem(
        run_id=CURSOR_RUN_ID,
        source_id=OTHER_SOURCE_ID,
        disposition="failed",
        reason="database_error",
    )
    env = _install_dependencies(monkeypatch, summary=_make_summary(deferred, failed))

    code, stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert "deferred=1" in stdout
    assert "failed=1" in stdout
    assert "WARNING" in stderr


# ---------------------------------------------------------------------------
# Error handling and engine disposal
# ---------------------------------------------------------------------------


def test_unexpected_exception_returns_1_sanitized_and_disposes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = _install_dependencies(
        monkeypatch,
        service_error=RuntimeError("postgresql://user:secret@db/jobsprint"),
    )

    code, stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "RuntimeError" in stderr
    assert "postgresql://" not in stderr
    assert "secret" not in stderr


def test_keyboard_interrupt_returns_130_and_disposes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = _install_dependencies(
        monkeypatch,
        service_error=KeyboardInterrupt("secret-interrupt-detail"),
    )

    code, stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 130
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "Interrupted" in stderr
    assert "secret-interrupt-detail" not in stderr


def test_engine_disposal_failure_turns_success_into_1_sanitized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = _install_dependencies(
        monkeypatch,
        summary=_make_summary(),
        dispose_error=RuntimeError("secret-dispose-detail"),
    )

    code, stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert "WARNING" in stderr
    assert "dispose" in stderr
    assert "secret-dispose-detail" not in stderr


@pytest.mark.parametrize(
    ("summary", "expected_code"),
    [
        (
            _make_summary(
                DiscoveryRunReconciliationItem(
                    run_id=RUN_ID,
                    source_id=SOURCE_ID,
                    disposition="deferred",
                    reason="active_matching_lease",
                )
            ),
            3,
        ),
        (
            _make_summary(
                DiscoveryRunReconciliationItem(
                    run_id=RUN_ID,
                    source_id=SOURCE_ID,
                    disposition="failed",
                    reason="database_error",
                )
            ),
            1,
        ),
    ],
)
def test_engine_disposal_failure_preserves_nonzero_exit_code(
    monkeypatch: pytest.MonkeyPatch,
    summary: DiscoveryRunReconciliationSummary,
    expected_code: int,
) -> None:
    env = _install_dependencies(
        monkeypatch,
        summary=summary,
        dispose_error=RuntimeError("secret-dispose-detail"),
    )

    code, _stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == expected_code
    assert env.engine.dispose_calls == 1
    assert "dispose" in stderr
    assert "secret-dispose-detail" not in stderr


def test_non_exception_base_exception_propagates_and_disposes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = SystemExit(7)
    env = _install_dependencies(
        monkeypatch,
        service_error=original,
        dispose_error=RuntimeError("secret-dispose-detail"),
    )

    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        with pytest.raises(SystemExit) as exc_info:
            reconcile_runs.main(
                ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
            )

    assert exc_info.value is original
    assert env.engine.dispose_calls == 1
    assert stdout.getvalue() == ""
    assert "secret-dispose-detail" not in stderr.getvalue()


class _CustomDisposalBaseException(BaseException):
    pass


def test_disposal_system_exit_preserves_deferred_exit_code_3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    summary = _make_summary(
        DiscoveryRunReconciliationItem(
            run_id=RUN_ID,
            source_id=SOURCE_ID,
            disposition="deferred",
            reason="active_matching_lease",
        )
    )
    env = _install_dependencies(
        monkeypatch,
        summary=summary,
        dispose_error=SystemExit("secret-dispose-system-exit"),
    )

    code, stdout, stderr = _run_main(
        ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
    )

    assert code == 3
    assert env.engine.dispose_calls == 1
    assert "deferred=1" in stdout
    assert "failed to dispose the database engine" in stderr
    assert "secret-dispose-system-exit" not in stderr


def test_disposal_unexpected_base_exception_without_primary_outcome_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = _CustomDisposalBaseException("secret-dispose-base-error")
    env = _install_dependencies(
        monkeypatch,
        summary=_make_summary(),
        dispose_error=original,
    )

    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        with pytest.raises(_CustomDisposalBaseException) as exc_info:
            reconcile_runs.main(
                ["--all", "--stale-before", "2026-12-21T10:00:00Z"]
            )

    assert exc_info.value is original
    assert env.engine.dispose_calls == 1
    assert "failed to dispose the database engine" in stderr.getvalue()
    assert "secret-dispose-base-error" not in stderr.getvalue()
