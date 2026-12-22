"""CLI tests for ``app.cli.discover``.

Runtime composition, database engine, and discovery services are replaced with
in-process fakes.  These tests never connect to a database or ATS and assert
that argument/help paths do not load dependencies, that previews never call
discovery methods or touch lease/ingestion runtime components, and that the
engine is disposed exactly once on every executed path.
"""

from __future__ import annotations

import importlib
import io
import signal
import sys
import threading
import uuid
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from app.cli import discover
from app.services import board_discovery_service
from app.services.board_discovery_service import (
    BoardDiscoverySummary,
    CLEANUP_ISSUE_ACQUISITION_OUTCOME_UNKNOWN,
    CLEANUP_ISSUE_RUN_CREATION_OUTCOME_UNKNOWN,
    DiscoveryCleanupDisposition,
    DiscoveryPreviewSummary,
    DiscoverySourceNotFoundError,
    DiscoverySourceResult,
    SourceDiscoveryPreview,
    SourceNotDiscoverableError,
)


SOURCE_ID = uuid.UUID("11111111-2222-3333-4444-555555555555")
OTHER_SOURCE_ID = uuid.UUID("66666666-7777-8888-9999-aaaaaaaaaaaa")
THIRD_SOURCE_ID = uuid.UUID("bbbbbbbb-cccc-dddd-eeee-ffffffffffff")
RUN_ID = uuid.UUID("12345678-1234-5678-1234-567812345678")
BATCH_ID = uuid.UUID("87654321-4321-8765-4321-876543218765")
FIXED_TIME = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Fakes and helpers
# ---------------------------------------------------------------------------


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
        raise AssertionError("CLI must not open database sessions itself")


class _GuardedRuntime:
    """Runtime stub that fails if CLI touches anything but discovery_service."""

    def __init__(self, discovery_service: Any) -> None:
        self.__dict__["_discovery_service"] = discovery_service

    @property
    def discovery_service(self) -> Any:
        return self.__dict__["_discovery_service"]

    @property
    def lease_service(self) -> Any:
        raise AssertionError("CLI must not access runtime.lease_service")

    @property
    def ingestion_service(self) -> Any:
        raise AssertionError("CLI must not access runtime.ingestion_service")


class _FakeDiscoveryService:
    def __init__(
        self,
        *,
        source_result: Optional[DiscoverySourceResult] = None,
        source_error: Optional[BaseException] = None,
        batch_summary: Optional[BoardDiscoverySummary] = None,
        batch_error: Optional[BaseException] = None,
        preview_summary: Optional[DiscoveryPreviewSummary] = None,
        preview_error: Optional[BaseException] = None,
        live_heartbeats: bool = False,
        liveness_error: Optional[BaseException] = None,
    ) -> None:
        self._source_result = source_result
        self._source_error = source_error
        self._batch_summary = batch_summary
        self._batch_error = batch_error
        self._preview_summary = preview_summary
        self._preview_error = preview_error
        self._live_heartbeats = live_heartbeats
        self._liveness_error = liveness_error
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.liveness_calls = 0

    def has_live_heartbeats(self) -> bool:
        self.liveness_calls += 1
        if self._liveness_error is not None:
            raise self._liveness_error
        return self._live_heartbeats

    def discover_source(self, source_id: uuid.UUID) -> DiscoverySourceResult:
        self.calls.append(("discover_source", (source_id,), {}))
        if self._source_error is not None:
            raise self._source_error
        assert self._source_result is not None
        return self._source_result

    def discover_active_sources(self) -> BoardDiscoverySummary:
        self.calls.append(("discover_active_sources", (), {}))
        if self._batch_error is not None:
            raise self._batch_error
        assert self._batch_summary is not None
        return self._batch_summary

    def preview_discovery(self, *args: Any, **kwargs: Any) -> DiscoveryPreviewSummary:
        if kwargs:
            raise AssertionError("preview_discovery must be called positionally")
        if len(args) > 1:
            raise AssertionError("preview_discovery accepts at most one argument")
        self.calls.append(("preview_discovery", args, {}))
        if self._preview_error is not None:
            raise self._preview_error
        assert self._preview_summary is not None
        return self._preview_summary


def _make_result(
    *,
    source_id: uuid.UUID = SOURCE_ID,
    status: str = "completed",
    run_id: Optional[uuid.UUID] = RUN_ID,
    fetched: int = 8,
    inserted: int = 3,
    updated: int = 1,
    skipped: int = 4,
    failed: int = 0,
    error: Optional[str] = None,
    cleanup_error: Optional[str] = None,
) -> DiscoverySourceResult:
    return DiscoverySourceResult(
        source_id=source_id,
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        run_id=run_id,
        status=status,
        fetched=fetched,
        inserted=inserted,
        updated=updated,
        skipped=skipped,
        failed=failed,
        error=error,
        cleanup_error=cleanup_error,
    )


def _skipped_result(
    error: str, *, source_id: uuid.UUID = SOURCE_ID
) -> DiscoverySourceResult:
    return _make_result(
        source_id=source_id,
        status="skipped",
        run_id=None,
        fetched=0,
        inserted=0,
        updated=0,
        skipped=0,
        failed=0,
        error=error,
    )


def _make_batch_summary(*results: DiscoverySourceResult) -> BoardDiscoverySummary:
    return BoardDiscoverySummary(
        batch_id=BATCH_ID,
        started_at=FIXED_TIME,
        finished_at=FIXED_TIME,
        sources_processed=len(results),
        sources_succeeded=sum(
            1 for result in results if result.status in ("completed", "partial")
        ),
        sources_failed=sum(1 for result in results if result.status == "failed"),
        results=tuple(results),
        sources_skipped=sum(1 for result in results if result.status == "skipped"),
    )


def _make_preview(
    *,
    source_id: uuid.UUID = SOURCE_ID,
    ats_provider: Optional[str] = "greenhouse",
    api_region: Optional[str] = "global",
    board_identifier: Optional[str] = "acme",
    company_name: Optional[str] = "Acme",
    is_active: bool = True,
    eligible: bool = True,
    reason: Optional[str] = None,
) -> SourceDiscoveryPreview:
    return SourceDiscoveryPreview(
        source_id=source_id,
        ats_provider=ats_provider,
        api_region=api_region,
        board_identifier=board_identifier,
        company_name=company_name,
        is_active=is_active,
        eligible=eligible,
        reason=reason,
    )


def _make_preview_summary(
    *previews: SourceDiscoveryPreview,
) -> DiscoveryPreviewSummary:
    eligible = sum(1 for preview in previews if preview.eligible)
    return DiscoveryPreviewSummary(
        sources_considered=len(previews),
        sources_eligible=eligible,
        sources_ineligible=len(previews) - eligible,
        results=tuple(previews),
    )


def _install_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    service: _FakeDiscoveryService,
    *,
    dispose_error: Optional[BaseException] = None,
    build_error: Optional[BaseException] = None,
) -> SimpleNamespace:
    engine = _FakeEngine(dispose_error=dispose_error)
    session_factory = _ForbiddenSessionFactory()
    loader_calls: list[bool] = []
    factory_calls: list[Any] = []

    def build_runtime(*, session_factory: Any) -> _GuardedRuntime:
        factory_calls.append(session_factory)
        if build_error is not None:
            raise build_error
        return _GuardedRuntime(service)

    dependencies = discover._RuntimeDependencies(
        session_factory=session_factory,
        engine=engine,
        build_discovery_runtime=build_runtime,
        discovery_source_not_found_error=DiscoverySourceNotFoundError,
        source_not_discoverable_error=SourceNotDiscoverableError,
    )

    def load_dependencies() -> discover._RuntimeDependencies:
        loader_calls.append(True)
        return dependencies

    monkeypatch.setattr(
        discover, "_load_runtime_dependencies", load_dependencies
    )
    return SimpleNamespace(
        engine=engine,
        session_factory=session_factory,
        loader_calls=loader_calls,
        factory_calls=factory_calls,
        dependencies=dependencies,
    )


def _forbid_dependency_loading(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    calls: list[bool] = []

    def fail_if_loaded() -> discover._RuntimeDependencies:
        calls.append(True)
        raise AssertionError("runtime dependencies must not be loaded")

    monkeypatch.setattr(
        discover, "_load_runtime_dependencies", fail_if_loaded
    )
    return calls


def _run_main(argv: list[str]) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = discover.main(argv)
    return code, stdout.getvalue(), stderr.getvalue()


def _run_main_exit(argv: list[str]) -> tuple[Any, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        with pytest.raises(SystemExit) as exc_info:
            discover.main(argv)
    return exc_info.value.code, stdout.getvalue(), stderr.getvalue()


# ---------------------------------------------------------------------------
# Argument validation and lazy imports
# ---------------------------------------------------------------------------


def test_cli_module_has_no_eager_database_or_runtime_bindings() -> None:
    assert not hasattr(discover, "SessionLocal")
    assert not hasattr(discover, "engine")
    assert not hasattr(discover, "build_discovery_runtime")


@pytest.mark.parametrize(
    ("argv", "message_fragment"),
    [
        ([], "exactly one scope"),
        (["--dry-run"], "exactly one scope"),
        ([str(SOURCE_ID), "--all"], "cannot be combined"),
        ([str(SOURCE_ID), "--all", "--dry-run"], "cannot be combined"),
        (["not-a-uuid"], "invalid source UUID"),
        (["--unknown-option"], "unrecognized arguments"),
    ],
)
def test_invalid_arguments_exit_2_before_loading_runtime(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    message_fragment: str,
) -> None:
    loader_calls = _forbid_dependency_loading(monkeypatch)

    code, stdout, stderr = _run_main_exit(argv)

    assert code == 2
    assert loader_calls == []
    assert stdout == ""
    assert "usage:" in stderr.lower()
    assert message_fragment in stderr


def test_help_exits_0_without_loading_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loader_calls = _forbid_dependency_loading(monkeypatch)

    code, stdout, stderr = _run_main_exit(["--help"])

    assert code == 0
    assert loader_calls == []
    assert stderr == ""
    for token in ("SOURCE_UUID", "--all", "--dry-run", "Exit codes", "130"):
        assert token in stdout


# ---------------------------------------------------------------------------
# Single-source execution
# ---------------------------------------------------------------------------


def test_single_completed_reports_result_builds_runtime_once_and_disposes_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed")
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 0
    assert service.calls == [("discover_source", (SOURCE_ID,), {})]
    assert env.loader_calls == [True]
    assert env.factory_calls == [env.session_factory]
    assert env.session_factory.calls == 0
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    assert f"source {SOURCE_ID}" in stdout
    assert "status=completed" in stdout
    assert f"run={RUN_ID}" in stdout
    for token in (
        "fetched=8",
        "inserted=3",
        "updated=1",
        "skipped=4",
        "failed=0",
    ):
        assert token in stdout


@pytest.mark.parametrize(
    ("skip_error", "expected_code"),
    [
        ("AlreadyLeased", 4),
        ("SourceInactive", 5),
        ("SourceNotFound", 5),
    ],
)
def test_single_skipped_results_map_to_contract_exit_codes(
    monkeypatch: pytest.MonkeyPatch,
    skip_error: str,
    expected_code: int,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_skipped_result(skip_error)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == expected_code
    assert service.calls == [("discover_source", (SOURCE_ID,), {})]
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    assert "status=skipped" in stdout
    assert "run=-" in stdout
    assert f"error={skip_error}" in stdout


@pytest.mark.parametrize(
    ("service_error", "message_fragment"),
    [
        (
            DiscoverySourceNotFoundError("secret-domain-message"),
            "was not found",
        ),
        (
            SourceNotDiscoverableError("secret-domain-message"),
            "not discoverable",
        ),
    ],
)
def test_single_domain_source_errors_return_5_without_leaking_message(
    monkeypatch: pytest.MonkeyPatch,
    service_error: Exception,
    message_fragment: str,
) -> None:
    service = _FakeDiscoveryService(source_error=service_error)
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 5
    assert service.calls == [("discover_source", (SOURCE_ID,), {})]
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert str(SOURCE_ID) in stderr
    assert message_fragment in stderr
    assert "secret-domain-message" not in stderr


def test_single_failed_result_returns_1_and_reports_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _make_result(
        status="failed",
        fetched=0,
        inserted=0,
        updated=0,
        skipped=0,
        failed=1,
        error="ConnectorError",
    )
    service = _FakeDiscoveryService(source_result=result)
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert "status=failed" in stdout
    assert "error=ConnectorError" in stdout
    assert f"run={RUN_ID}" in stdout
    assert "WARNING" in stderr
    assert "failed result" in stderr


def test_single_partial_result_returns_3_without_failure_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _make_result(
        status="partial",
        fetched=5,
        inserted=2,
        updated=0,
        skipped=2,
        failed=1,
    )
    service = _FakeDiscoveryService(source_result=result)
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 3
    assert env.engine.dispose_calls == 1
    assert "status=partial" in stdout
    assert "failed=1" in stdout
    assert stderr == ""


def test_single_acquisition_timeout_returns_1_not_contention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _make_result(
        status="failed",
        run_id=None,
        fetched=0,
        inserted=0,
        updated=0,
        skipped=0,
        failed=0,
        error="AcquisitionTimeout",
    )
    service = _FakeDiscoveryService(source_result=result)
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert "status=failed" in stdout
    assert "run=-" in stdout
    assert "error=AcquisitionTimeout" in stdout
    assert "WARNING" in stderr


def test_single_unexpected_exception_returns_1_with_sanitized_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class SensitiveDiscoveryError(Exception):
        pass

    service = _FakeDiscoveryService(
        source_error=SensitiveDiscoveryError(
            "postgresql://jobsprint:secret@database/jobsprint"
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert service.calls == [("discover_source", (SOURCE_ID,), {})]
    assert stdout == ""
    assert "SensitiveDiscoveryError" in stderr
    assert "secret" not in stderr
    assert "postgresql://" not in stderr


def test_single_cleanup_error_returns_1_and_is_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _make_result(
        status="completed", cleanup_error="LeaseReleaseFailed"
    )
    service = _FakeDiscoveryService(source_result=result)
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert "status=completed" in stdout
    assert "cleanup_error=LeaseReleaseFailed" in stdout
    assert "WARNING" in stderr
    assert "cleanup/finalization" in stderr


# ---------------------------------------------------------------------------
# Batch execution
# ---------------------------------------------------------------------------


def test_batch_empty_selection_returns_0_and_dispatches_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        batch_summary=_make_batch_summary()
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all"])

    assert code == 0
    assert service.calls == [("discover_active_sources", (), {})]
    assert env.loader_calls == [True]
    assert env.factory_calls == [env.session_factory]
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    assert f"batch={BATCH_ID}" in stdout
    for token in (
        "processed=0",
        "completed=0",
        "partial=0",
        "skipped=0",
        "failed=0",
    ):
        assert token in stdout
    assert "No eligible active sources were selected." in stdout


def test_batch_all_skipped_returns_4_even_with_mixed_skip_causes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    results = (
        _skipped_result("AlreadyLeased", source_id=SOURCE_ID),
        _skipped_result("SourceInactive", source_id=OTHER_SOURCE_ID),
        _skipped_result("SourceNotFound", source_id=THIRD_SOURCE_ID),
    )
    service = _FakeDiscoveryService(
        batch_summary=_make_batch_summary(*results)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all"])

    assert code == 4
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    for token in (
        "processed=3",
        "completed=0",
        "partial=0",
        "skipped=3",
        "failed=0",
    ):
        assert token in stdout
    for result in results:
        assert f"source {result.source_id}" in stdout
        assert f"error={result.error}" in stdout


def test_batch_completed_plus_skipped_returns_0(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    results = (
        _make_result(source_id=SOURCE_ID, status="completed"),
        _skipped_result("AlreadyLeased", source_id=OTHER_SOURCE_ID),
    )
    service = _FakeDiscoveryService(
        batch_summary=_make_batch_summary(*results)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all"])

    assert code == 0
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    for token in (
        "processed=2",
        "completed=1",
        "partial=0",
        "skipped=1",
        "failed=0",
    ):
        assert token in stdout
    assert f"run={RUN_ID}" in stdout
    assert "error=AlreadyLeased" in stdout


def test_batch_partial_returns_3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    results = (
        _make_result(
            source_id=SOURCE_ID,
            status="partial",
            fetched=3,
            inserted=1,
            updated=1,
            skipped=0,
            failed=1,
        ),
        _skipped_result("SourceInactive", source_id=OTHER_SOURCE_ID),
    )
    service = _FakeDiscoveryService(
        batch_summary=_make_batch_summary(*results)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all"])

    assert code == 3
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    for token in (
        "processed=2",
        "completed=0",
        "partial=1",
        "skipped=1",
        "failed=0",
    ):
        assert token in stdout


def test_batch_failed_result_takes_precedence_over_partial_and_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    results = (
        _make_result(source_id=SOURCE_ID, status="completed"),
        _make_result(
            source_id=OTHER_SOURCE_ID,
            status="partial",
            fetched=2,
            inserted=1,
            updated=0,
            skipped=0,
            failed=1,
        ),
        _make_result(
            source_id=THIRD_SOURCE_ID,
            status="failed",
            run_id=None,
            fetched=0,
            inserted=0,
            updated=0,
            skipped=0,
            failed=0,
            error="AcquisitionTimeout",
        ),
    )
    service = _FakeDiscoveryService(
        batch_summary=_make_batch_summary(*results)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all"])

    assert code == 1
    assert env.engine.dispose_calls == 1
    for token in (
        "processed=3",
        "completed=1",
        "partial=1",
        "skipped=0",
        "failed=1",
    ):
        assert token in stdout
    assert "error=AcquisitionTimeout" in stdout
    assert "WARNING" in stderr
    assert "cleanup/finalization" in stderr


def test_batch_cleanup_error_returns_1_even_when_otherwise_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    results = (
        _make_result(
            source_id=SOURCE_ID,
            status="completed",
            cleanup_error="LeaseReleaseFailed",
        ),
        _make_result(source_id=OTHER_SOURCE_ID, status="completed"),
    )
    service = _FakeDiscoveryService(
        batch_summary=_make_batch_summary(*results)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all"])

    assert code == 1
    assert env.engine.dispose_calls == 1
    for token in (
        "processed=2",
        "completed=2",
        "partial=0",
        "skipped=0",
        "failed=0",
    ):
        assert token in stdout
    assert "cleanup_error=LeaseReleaseFailed" in stdout
    assert "WARNING" in stderr
    assert "cleanup/finalization" in stderr


# ---------------------------------------------------------------------------
# Dry-run previews
# ---------------------------------------------------------------------------


def test_dry_run_single_eligible_calls_only_preview_and_prints_honest_notice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    preview = _make_preview(
        source_id=SOURCE_ID,
        is_active=True,
        eligible=True,
        reason=None,
    )
    service = _FakeDiscoveryService(
        preview_summary=_make_preview_summary(preview)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID), "--dry-run"])

    assert code == 0
    assert service.calls == [("preview_discovery", (SOURCE_ID,), {})]
    assert env.session_factory.calls == 0
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    assert (
        f"source {SOURCE_ID} provider=greenhouse region=global board=acme "
        "company=Acme active=true eligible=true reason=-"
    ) in stdout
    assert "preview considered=1 eligible=1 ineligible=0" in stdout
    assert "Read-only eligibility preview" in stdout
    assert "lease availability and discovery success are not guaranteed" in stdout


def test_dry_run_all_reports_ineligible_sources_in_order_without_discovery_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    previews = (
        _make_preview(
            source_id=SOURCE_ID,
            ats_provider="greenhouse",
            api_region="global",
            board_identifier="acme",
            company_name="Acme",
            is_active=True,
            eligible=True,
            reason=None,
        ),
        _make_preview(
            source_id=OTHER_SOURCE_ID,
            ats_provider="lever",
            api_region="global",
            board_identifier="beta",
            company_name="Beta",
            is_active=False,
            eligible=False,
            reason="SourceInactive",
        ),
        _make_preview(
            source_id=THIRD_SOURCE_ID,
            ats_provider="ashby",
            api_region="global",
            board_identifier=None,
            company_name="Gamma",
            is_active=True,
            eligible=False,
            reason="SourceNotDiscoverable",
        ),
    )
    service = _FakeDiscoveryService(
        preview_summary=_make_preview_summary(*previews)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all", "--dry-run"])

    assert code == 0
    assert service.calls == [("preview_discovery", (), {})]
    assert env.session_factory.calls == 0
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    assert "preview considered=3 eligible=1 ineligible=2" in stdout
    assert "active=false eligible=false reason=SourceInactive" in stdout
    assert (
        "active=true eligible=false reason=SourceNotDiscoverable" in stdout
    )
    assert (
        stdout.index(str(SOURCE_ID))
        < stdout.index(str(OTHER_SOURCE_ID))
        < stdout.index(str(THIRD_SOURCE_ID))
    )
    assert "Read-only eligibility preview" in stdout


@pytest.mark.parametrize(
    ("is_active", "reason"),
    [
        (False, "SourceInactive"),
        (True, "SourceNotDiscoverable"),
    ],
)
def test_dry_run_single_ineligible_source_still_returns_0(
    monkeypatch: pytest.MonkeyPatch,
    is_active: bool,
    reason: str,
) -> None:
    preview = _make_preview(
        source_id=SOURCE_ID,
        is_active=is_active,
        eligible=False,
        reason=reason,
    )
    service = _FakeDiscoveryService(
        preview_summary=_make_preview_summary(preview)
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID), "--dry-run"])

    assert code == 0
    assert service.calls == [("preview_discovery", (SOURCE_ID,), {})]
    assert env.engine.dispose_calls == 1
    assert stderr == ""
    assert f"reason={reason}" in stdout
    assert "preview considered=1 eligible=0 ineligible=1" in stdout


def test_dry_run_missing_source_returns_5_without_leaking_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        preview_error=DiscoverySourceNotFoundError(
            "secret-dry-run-domain-message"
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID), "--dry-run"])

    assert code == 5
    assert service.calls == [("preview_discovery", (SOURCE_ID,), {})]
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert str(SOURCE_ID) in stderr
    assert "was not found" in stderr
    assert "secret-dry-run-domain-message" not in stderr


def test_dry_run_unexpected_error_returns_1_sanitized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        preview_error=RuntimeError(
            "postgresql://jobsprint:secret@database/jobsprint"
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all", "--dry-run"])

    assert code == 1
    assert service.calls == [("preview_discovery", (), {})]
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "RuntimeError" in stderr
    assert "secret" not in stderr
    assert "postgresql://" not in stderr


# ---------------------------------------------------------------------------
# Runtime and engine lifecycle
# ---------------------------------------------------------------------------


def test_runtime_factory_failure_returns_1_sanitized_and_disposes_engine_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService()
    env = _install_dependencies(
        monkeypatch,
        service,
        build_error=RuntimeError(
            "postgresql://jobsprint:secret@database/jobsprint"
        ),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.loader_calls == [True]
    assert env.factory_calls == [env.session_factory]
    assert env.session_factory.calls == 0
    assert env.engine.dispose_calls == 1
    assert service.calls == []
    assert stdout == ""
    assert "RuntimeError" in stderr
    assert "secret" not in stderr
    assert "postgresql://" not in stderr


def test_engine_disposal_failure_on_success_is_reported_and_returns_1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed")
    )
    env = _install_dependencies(
        monkeypatch,
        service,
        dispose_error=RuntimeError("secret-dispose-detail"),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert "status=completed" in stdout
    assert "WARNING" in stderr
    assert "dispose" in stderr
    assert "secret-dispose-detail" not in stderr


def test_engine_disposal_failure_preserves_primary_source_error_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=DiscoverySourceNotFoundError("missing-secret")
    )
    env = _install_dependencies(
        monkeypatch,
        service,
        dispose_error=RuntimeError("secret-dispose-detail"),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 5
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "was not found" in stderr
    assert "dispose" in stderr
    assert "missing-secret" not in stderr
    assert "secret-dispose-detail" not in stderr


def test_engine_disposal_failure_does_not_mask_primary_unexpected_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class PrimaryDiscoveryError(Exception):
        pass

    service = _FakeDiscoveryService(
        source_error=PrimaryDiscoveryError("secret-primary-detail")
    )
    env = _install_dependencies(
        monkeypatch,
        service,
        dispose_error=RuntimeError("secret-dispose-detail"),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "PrimaryDiscoveryError" in stderr
    assert "dispose" in stderr
    assert "secret-primary-detail" not in stderr
    assert "secret-dispose-detail" not in stderr


def test_keyboard_interrupt_without_disposition_returns_130_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=KeyboardInterrupt("secret-interrupt-detail")
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert env.engine.dispose_calls == 0
    assert service.calls == [("discover_source", (SOURCE_ID,), {})]
    assert stdout == ""
    assert "could not be confirmed" in stderr
    assert "not disposed" in stderr
    assert "secret-interrupt-detail" not in stderr


# ---------------------------------------------------------------------------
# Graceful SIGINT/SIGTERM shutdown
# ---------------------------------------------------------------------------


class _SignalCallRecorder:
    """Records the real ``signal.signal`` calls the CLI makes."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[tuple[int, Any]] = []
        real_signal = signal.signal

        def recording_signal(signum: int, handler: Any) -> Any:
            self.calls.append((signum, handler))
            return real_signal(signum, handler)

        monkeypatch.setattr(discover.signal, "signal", recording_signal)

    def handlers_for(self, signum: int) -> list[Any]:
        return [handler for called, handler in self.calls if called == signum]


def _clean_disposition(**overrides: Any) -> DiscoveryCleanupDisposition:
    values: dict[str, Any] = {
        "state": board_discovery_service.CLEANUP_STATE_SAFE_TO_DISPOSE,
        "heartbeat_started": True,
        "heartbeat_alive": False,
        "service_heartbeats_alive": False,
        "release_attempted": True,
        "release_completed": True,
        "issues": (),
        "source_id": SOURCE_ID,
        "run_id": RUN_ID,
    }
    values.update(overrides)
    return DiscoveryCleanupDisposition(**values)


def _blocked_disposition() -> DiscoveryCleanupDisposition:
    return _clean_disposition(
        state=board_discovery_service.CLEANUP_STATE_DISPOSAL_BLOCKED,
        heartbeat_alive=True,
        service_heartbeats_alive=True,
        release_attempted=False,
        release_completed=False,
        issues=("HeartbeatThreadAlive",),
    )


def _interrupt(
    exc: BaseException,
    disposition: Optional[DiscoveryCleanupDisposition] = None,
) -> BaseException:
    if disposition is not None:
        setattr(exc, discover._CLEANUP_DISPOSITION_ATTRIBUTE, disposition)
    return exc


def test_graceful_shutdown_is_a_base_exception_carrying_only_the_signal() -> None:
    assert issubclass(discover.GracefulShutdown, BaseException)
    assert not issubclass(discover.GracefulShutdown, Exception)

    shutdown = discover.GracefulShutdown(signal.SIGINT)

    assert shutdown.signum == signal.SIGINT
    assert shutdown.signame == "SIGINT"
    assert shutdown.exit_code == 130
    assert str(shutdown) == f"shutdown signal {int(signal.SIGINT)}"


def test_signal_exit_code_contract() -> None:
    assert discover.GracefulShutdown(signal.SIGTERM).exit_code == 143
    assert discover.GracefulShutdown(signal.SIGINT).exit_code == 130
    assert discover.EXIT_SIGTERM == 143
    assert discover.EXIT_INTERRUPTED == 130


def test_cli_reads_the_service_documented_disposition_attribute() -> None:
    assert (
        discover._CLEANUP_DISPOSITION_ATTRIBUTE
        == board_discovery_service.CLEANUP_DISPOSITION_ATTRIBUTE
        == "discovery_cleanup_disposition"
    )


def test_signal_handler_raises_once_and_ignores_repeated_signals() -> None:
    controller = discover._ShutdownSignalController()

    with pytest.raises(discover.GracefulShutdown) as exc_info:
        controller._handle(signal.SIGINT, None)

    assert exc_info.value.signum == signal.SIGINT
    assert controller.received is exc_info.value
    assert controller._handle(signal.SIGTERM, None) is None
    assert controller.received is exc_info.value


def test_signal_handlers_are_not_installed_from_a_non_main_thread() -> None:
    controller = discover._ShutdownSignalController()
    installed: list[tuple[int, ...]] = []

    def install_off_main_thread() -> None:
        controller.install()
        installed.append(controller.installed_signals)

    worker = threading.Thread(target=install_off_main_thread)
    worker.start()
    worker.join(timeout=5.0)

    assert not worker.is_alive()
    assert installed == [()]
    assert controller.install_error == "not-main-thread"


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--dry-run"],
        [str(SOURCE_ID), "--all"],
        [str(SOURCE_ID), "--all", "--dry-run"],
        ["not-a-uuid"],
        ["--unknown-option"],
    ],
)
def test_usage_errors_exit_2_without_installing_signal_handlers(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    _forbid_dependency_loading(monkeypatch)
    recorder = _SignalCallRecorder(monkeypatch)

    code, stdout, stderr = _run_main_exit(argv)

    assert code == 2
    assert recorder.calls == []


def test_help_exits_0_without_installing_signal_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _forbid_dependency_loading(monkeypatch)
    recorder = _SignalCallRecorder(monkeypatch)

    code, stdout, stderr = _run_main_exit(["--help"])

    assert code == 0
    assert recorder.calls == []
    assert "143" in stdout


def test_signal_handlers_are_installed_after_validation_and_restored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGINT),
            _clean_disposition(),
        )
    )
    env = _install_dependencies(monkeypatch, service)
    previous_int = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)
    recorder = _SignalCallRecorder(monkeypatch)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert env.engine.dispose_calls == 1
    assert recorder.handlers_for(signal.SIGINT)[0] is not previous_int
    assert recorder.handlers_for(signal.SIGTERM)[0] is not previous_term
    assert recorder.handlers_for(signal.SIGINT)[-1] is previous_int
    assert recorder.handlers_for(signal.SIGTERM)[-1] is previous_term
    assert signal.getsignal(signal.SIGINT) is previous_int
    assert signal.getsignal(signal.SIGTERM) is previous_term


def test_sigint_with_clean_disposition_disposes_engine_once_and_returns_130(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGINT),
            _clean_disposition(),
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert env.engine.dispose_calls == 1
    assert service.calls == [("discover_source", (SOURCE_ID,), {})]
    assert stdout == ""
    assert "lease cleanup completed" in stderr
    assert "no lease heartbeat is running" in stderr
    assert "not clean" not in stderr


def test_sigterm_with_clean_disposition_disposes_engine_once_and_returns_143(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        batch_error=_interrupt(
            discover.GracefulShutdown(signal.SIGTERM),
            _clean_disposition(),
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main(["--all"])

    assert code == 143
    assert env.engine.dispose_calls == 1
    assert service.calls == [("discover_active_sources", (), {})]
    assert stdout == ""
    assert "lease cleanup completed" in stderr


def test_sigterm_with_blocked_disposition_skips_disposal_and_reports_unclean(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGTERM),
            _blocked_disposition(),
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 143
    assert env.engine.dispose_calls == 0
    assert stdout == ""
    assert "heartbeat may still be running" in stderr
    assert "not clean" in stderr
    assert "was not disposed" in stderr
    assert "HeartbeatThreadAlive" not in stderr


def test_unknown_disposition_state_skips_disposal_and_reports_unconfirmed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGINT),
            _clean_disposition(
                state=board_discovery_service.CLEANUP_STATE_UNKNOWN,
                heartbeat_alive=None,
                service_heartbeats_alive=None,
                release_attempted=False,
                release_completed=False,
                issues=(),
            ),
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert env.engine.dispose_calls == 0
    assert stdout == ""
    assert "could not be confirmed" in stderr
    assert "not clean" in stderr
    assert "was not disposed" in stderr


def test_cleanup_incomplete_disposition_disposes_and_does_not_claim_clean_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGINT),
            _clean_disposition(
                release_completed=False,
                issues=("LeaseReleaseFailed",),
            ),
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "shutdown is not clean" in stderr
    assert "LeaseReleaseFailed" not in stderr


def test_disposal_failure_during_shutdown_preserves_signal_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGTERM),
            _clean_disposition(),
        )
    )
    env = _install_dependencies(
        monkeypatch,
        service,
        dispose_error=RuntimeError("secret-dispose-detail"),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 143
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "dispose" in stderr
    assert "secret-dispose-detail" not in stderr


def test_dry_run_interrupt_disposes_engine_because_no_lease_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(preview_error=KeyboardInterrupt())
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID), "--dry-run"])

    assert code == 130
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "no lease" in stderr


def test_interrupt_during_dependency_loading_returns_130_without_disposal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def interrupt_loading() -> discover._RuntimeDependencies:
        raise discover.GracefulShutdown(signal.SIGINT)

    monkeypatch.setattr(
        discover, "_load_runtime_dependencies", interrupt_loading
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert stdout == ""
    assert "no lease" in stderr


def test_interrupt_during_runtime_build_disposes_engine_once_and_returns_143(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService()
    env = _install_dependencies(
        monkeypatch,
        service,
        build_error=discover.GracefulShutdown(signal.SIGTERM),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 143
    assert env.engine.dispose_calls == 1
    assert service.calls == []
    assert "no lease" in stderr


def test_signal_during_engine_disposal_returns_signal_code_and_disposes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed")
    )
    env = _install_dependencies(
        monkeypatch,
        service,
        dispose_error=discover.GracefulShutdown(signal.SIGTERM),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 143
    assert env.engine.dispose_calls == 1
    assert "status=completed" in stdout
    assert "disposal was interrupted" in stderr


def test_signal_during_disposal_preserves_nonzero_primary_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="partial")
    )
    env = _install_dependencies(
        monkeypatch,
        service,
        dispose_error=KeyboardInterrupt(),
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 3
    assert env.engine.dispose_calls == 1
    assert "disposal was interrupted" in stderr


# ---------------------------------------------------------------------------
# REV2: universal heartbeat-safe disposal and propagating BaseExceptions
# ---------------------------------------------------------------------------


def test_normal_execution_skips_disposal_when_heartbeat_may_be_alive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed"),
        live_heartbeats=True,
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert "status=completed" in stdout
    assert "heartbeat may still be running" in stderr
    assert "was not disposed" in stderr
    assert "not clean" in stderr


def test_normal_execution_live_heartbeat_preserves_nonzero_primary_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_skipped_result("AlreadyLeased"),
        live_heartbeats=True,
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 4
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert "status=skipped" in stdout
    assert "heartbeat may still be running" in stderr
    assert "was not disposed" in stderr


def test_normal_execution_skips_disposal_when_liveness_check_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed"),
        liveness_error=RuntimeError("secret-liveness-detail"),
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert "status=completed" in stdout
    assert "could not be confirmed" in stderr
    assert "was not disposed" in stderr
    assert "secret-liveness-detail" not in stderr


def test_sigint_with_clean_disposition_and_live_heartbeat_skips_disposal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGINT),
            _clean_disposition(),
        ),
        live_heartbeats=True,
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert stdout == ""
    assert "heartbeat may still be running" in stderr
    assert "was not disposed" in stderr
    assert "not clean" in stderr
    assert "lease cleanup completed" not in stderr


def test_sigint_with_clean_disposition_and_failed_liveness_check_skips_disposal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGINT),
            _clean_disposition(),
        ),
        liveness_error=RuntimeError("secret-liveness-detail"),
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert "could not be confirmed" in stderr
    assert "was not disposed" in stderr
    assert "secret-liveness-detail" not in stderr


@pytest.mark.parametrize(
    "liveness_error, expected_code",
    [
        (discover.GracefulShutdown(signal.SIGTERM), 143),
        (discover.GracefulShutdown(signal.SIGINT), 130),
        (KeyboardInterrupt("secret-liveness-interrupt"), 130),
    ],
)
def test_signal_during_final_liveness_check_is_interrupted_and_skips_disposal(
    monkeypatch: pytest.MonkeyPatch,
    liveness_error: BaseException,
    expected_code: int,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed"),
        liveness_error=liveness_error,
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == expected_code
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert "status=completed" in stdout
    assert "could not be confirmed" in stderr
    assert "was not disposed" in stderr
    assert "secret-liveness-interrupt" not in stderr


def test_heartbeat_safety_propagates_shutdown_signals_unchanged() -> None:
    original = discover.GracefulShutdown(signal.SIGTERM)

    class _SignallingService:
        def has_live_heartbeats(self) -> bool:
            raise original

    with pytest.raises(discover.GracefulShutdown) as exc_info:
        discover._heartbeat_safety(_SignallingService())

    assert exc_info.value is original


@pytest.mark.parametrize(
    "issue",
    [
        CLEANUP_ISSUE_ACQUISITION_OUTCOME_UNKNOWN,
        CLEANUP_ISSUE_RUN_CREATION_OUTCOME_UNKNOWN,
    ],
)
def test_unknown_acquisition_or_run_creation_issue_is_cleanup_incomplete_and_disposes_if_safe(
    monkeypatch: pytest.MonkeyPatch,
    issue: str,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGINT),
            _clean_disposition(issues=(issue,)),
        )
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "shutdown is not clean" in stderr
    assert issue not in stderr


def _run_main_expect_base_exception(
    argv: list[str],
) -> tuple[BaseException, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        try:
            discover.main(argv)
        except BaseException as exc:  # noqa: BLE001 - test harness
            return exc, stdout.getvalue(), stderr.getvalue()
    raise AssertionError("expected a propagating BaseException")


def test_system_exit_propagates_unchanged_after_liveness_confirmed_safe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = SystemExit(7)
    service = _FakeDiscoveryService(source_error=original)
    env = _install_dependencies(monkeypatch, service)

    exc, stdout, stderr = _run_main_expect_base_exception([str(SOURCE_ID)])

    assert exc is original
    assert exc.code == 7
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert stderr == ""


def test_system_exit_with_live_heartbeat_propagates_unchanged_and_skips_disposal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = SystemExit("secret-exit-detail")
    service = _FakeDiscoveryService(
        source_error=original,
        live_heartbeats=True,
    )
    env = _install_dependencies(monkeypatch, service)

    exc, stdout, stderr = _run_main_expect_base_exception([str(SOURCE_ID)])

    assert exc is original
    assert exc.code == "secret-exit-detail"
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert stdout == ""
    assert "heartbeat may still be running" in stderr
    assert "was not disposed" in stderr
    assert "secret-exit-detail" not in stderr


class _CustomBaseException(BaseException):
    pass


def test_unexpected_base_exception_with_clean_disposition_propagates_and_disposes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = _interrupt(
        _CustomBaseException("secret-custom-detail"),
        _clean_disposition(),
    )
    service = _FakeDiscoveryService(source_error=original)
    env = _install_dependencies(monkeypatch, service)

    exc, stdout, stderr = _run_main_expect_base_exception([str(SOURCE_ID)])

    assert exc is original
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 1
    assert stdout == ""
    assert "secret-custom-detail" not in stderr


def test_unexpected_base_exception_with_blocked_disposition_propagates_and_skips_disposal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = _interrupt(
        _CustomBaseException("secret-custom-detail"),
        _blocked_disposition(),
    )
    service = _FakeDiscoveryService(source_error=original)
    env = _install_dependencies(monkeypatch, service)

    exc, stdout, stderr = _run_main_expect_base_exception([str(SOURCE_ID)])

    assert exc is original
    assert env.engine.dispose_calls == 0
    assert stdout == ""
    assert stderr == ""


# ---------------------------------------------------------------------------
# REV4: non-Exception BaseException propagation from liveness checks
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "liveness_error",
    [
        SystemExit(9),
        _CustomBaseException("secret-liveness-base-exception"),
    ],
)
def test_heartbeat_safety_propagates_non_exception_base_exceptions_unchanged(
    liveness_error: BaseException,
) -> None:
    class _RaisingService:
        def has_live_heartbeats(self) -> bool:
            raise liveness_error

    with pytest.raises(BaseException) as exc_info:
        discover._heartbeat_safety(_RaisingService())

    assert exc_info.value is liveness_error


@pytest.mark.parametrize(
    "liveness_error",
    [
        SystemExit(9),
        _CustomBaseException("secret-liveness-base-exception"),
    ],
)
def test_non_exception_base_exception_during_final_liveness_check_propagates_without_disposal(
    monkeypatch: pytest.MonkeyPatch,
    liveness_error: BaseException,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed"),
        liveness_error=liveness_error,
    )
    env = _install_dependencies(monkeypatch, service)

    exc, stdout, stderr = _run_main_expect_base_exception([str(SOURCE_ID)])

    assert exc is liveness_error
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert "status=completed" in stdout
    assert "could not be confirmed" in stderr
    assert "was not disposed" in stderr
    assert "secret-liveness-base-exception" not in stderr


@pytest.mark.parametrize(
    ("primary_error", "liveness_error"),
    [
        (SystemExit(7), SystemExit(99)),
        (
            _CustomBaseException("primary-base-error"),
            _CustomBaseException("secondary-liveness-base-error"),
        ),
        (SystemExit(7), _CustomBaseException("secondary-liveness-base-error")),
    ],
)
def test_liveness_base_exception_does_not_replace_primary_base_exception(
    monkeypatch: pytest.MonkeyPatch,
    primary_error: BaseException,
    liveness_error: BaseException,
) -> None:
    service = _FakeDiscoveryService(
        source_error=primary_error,
        liveness_error=liveness_error,
    )
    env = _install_dependencies(monkeypatch, service)

    exc, stdout, stderr = _run_main_expect_base_exception([str(SOURCE_ID)])

    assert exc is primary_error
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert stdout == ""
    assert "could not be confirmed" in stderr
    assert "was not disposed" in stderr
    assert "secondary-liveness-base-error" not in stderr


def test_liveness_base_exception_does_not_replace_primary_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_error=_interrupt(
            discover.GracefulShutdown(signal.SIGTERM),
            _clean_disposition(),
        ),
        liveness_error=_CustomBaseException("secondary-liveness-base-error"),
    )
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 143
    assert service.liveness_calls >= 1
    assert env.engine.dispose_calls == 0
    assert stdout == ""
    assert "could not be confirmed" in stderr
    assert "was not disposed" in stderr
    assert "secondary-liveness-base-error" not in stderr


# ---------------------------------------------------------------------------
# REV2: all-or-nothing signal installation
# ---------------------------------------------------------------------------


def test_signal_install_failure_rolls_back_exact_previous_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller = discover._ShutdownSignalController()
    previous_int = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)
    real_signal = signal.signal
    calls: list[tuple[int, Any]] = []
    failed = {"value": False}

    def failing_signal(signum: int, handler: Any) -> Any:
        calls.append((signum, handler))
        if (
            signum == signal.SIGTERM
            and handler == controller._handle
            and not failed["value"]
        ):
            failed["value"] = True
            raise OSError("cannot install SIGTERM handler")
        return real_signal(signum, handler)

    monkeypatch.setattr(discover.signal, "signal", failing_signal)
    try:
        assert controller.install() is False
        assert controller.install_error == "OSError"
        assert controller.installed_signals == ()
        assert signal.getsignal(signal.SIGINT) is previous_int
        assert signal.getsignal(signal.SIGTERM) is previous_term
        assert (signal.SIGINT, previous_int) in calls
    finally:
        real_signal(signal.SIGINT, previous_int)
        real_signal(signal.SIGTERM, previous_term)


def test_signal_during_install_restores_handlers_and_propagates_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller = discover._ShutdownSignalController()
    previous_int = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)
    real_signal = signal.signal
    original = discover.GracefulShutdown(signal.SIGTERM)
    calls: list[tuple[int, Any]] = []

    def signal_after_install(signum: int, handler: Any) -> Any:
        calls.append((signum, handler))
        if signum == signal.SIGINT and handler == controller._handle:
            real_signal(signum, handler)
            raise original
        return real_signal(signum, handler)

    monkeypatch.setattr(discover.signal, "signal", signal_after_install)
    try:
        with pytest.raises(discover.GracefulShutdown) as exc_info:
            controller.install()
        assert exc_info.value is original
        assert controller.installed_signals == ()
        assert signal.getsignal(signal.SIGINT) is previous_int
        assert signal.getsignal(signal.SIGTERM) is previous_term
        assert (signal.SIGINT, previous_int) in calls
    finally:
        real_signal(signal.SIGINT, previous_int)
        real_signal(signal.SIGTERM, previous_term)


def test_non_main_thread_install_never_calls_signal_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = _SignalCallRecorder(monkeypatch)
    controller = discover._ShutdownSignalController()
    results: list[bool] = []

    def worker_main() -> None:
        results.append(controller.install())

    worker = threading.Thread(target=worker_main)
    worker.start()
    worker.join(timeout=5.0)

    assert not worker.is_alive()
    assert results == [False]
    assert recorder.calls == []
    assert controller.installed_signals == ()
    assert controller.install_error == "not-main-thread"


def test_main_does_not_load_runtime_when_signal_install_incomplete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(
        source_result=_make_result(status="completed")
    )
    env = _install_dependencies(monkeypatch, service)
    monkeypatch.setattr(
        discover._ShutdownSignalController,
        "install",
        lambda self: False,
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 1
    assert env.loader_calls == []
    assert env.factory_calls == []
    assert env.engine.dispose_calls == 0
    assert service.calls == []
    assert stdout == ""
    assert "could not install required signal handlers" in stderr


# ---------------------------------------------------------------------------
# REV3: signal-handler restoration race
# ---------------------------------------------------------------------------


class _SignalDuringDetachController(discover._ShutdownSignalController):
    """Inject a signal exactly when saved handlers are detached."""

    def __init__(self, injected_signum: int) -> None:
        super().__init__()
        object.__setattr__(self, "_injected_signum", injected_signum)
        object.__setattr__(self, "injected", False)

    def __setattr__(self, name: str, value: Any) -> None:
        if (
            name == "_previous"
            and value == []
            and getattr(self, "_injected_signum", None) is not None
            and not getattr(self, "injected", False)
        ):
            object.__setattr__(self, name, value)
            object.__setattr__(self, "injected", True)
            self._handle(self._injected_signum, None)
            return
        object.__setattr__(self, name, value)


def test_signal_during_handler_restoration_restores_both_and_preserves_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller = _SignalDuringDetachController(signal.SIGINT)
    previous_int = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)
    real_signal = signal.signal

    try:
        assert controller.install() is True
        original = discover.GracefulShutdown(signal.SIGTERM)
        with pytest.raises(discover.GracefulShutdown) as exc_info:
            try:
                raise original
            finally:
                controller.restore()

        assert exc_info.value is original
        assert controller.injected is True
        assert controller.installed_signals == ()
        assert signal.getsignal(signal.SIGINT) is previous_int
        assert signal.getsignal(signal.SIGTERM) is previous_term
    finally:
        real_signal(signal.SIGINT, previous_int)
        real_signal(signal.SIGTERM, previous_term)


# ---------------------------------------------------------------------------
# REV3: deferred shutdown during dependency import and engine handoff
# ---------------------------------------------------------------------------


def test_signal_between_handler_restorations_restores_both_and_preserves_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller = discover._ShutdownSignalController()
    previous_int = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)
    real_signal = signal.signal
    injected: list[bool] = []
    original = discover.GracefulShutdown(signal.SIGTERM)

    def signal_between_restorations(signum: int, handler: Any) -> Any:
        result = real_signal(signum, handler)
        if handler is previous_int and not injected:
            injected.append(True)
            # SIGINT is restored, SIGTERM still points at the CLI handler.
            # Deliver a signal through the controller while restoration of
            # the remaining handler is still pending.
            assert controller._handle(signal.SIGINT, None) is None
        return result

    monkeypatch.setattr(discover.signal, "signal", signal_between_restorations)
    try:
        assert controller.install() is True
        with pytest.raises(discover.GracefulShutdown) as exc_info:
            try:
                raise original
            finally:
                controller.restore()

        assert exc_info.value is original
        assert injected == [True]
        assert controller.installed_signals == ()
        assert signal.getsignal(signal.SIGINT) is previous_int
        assert signal.getsignal(signal.SIGTERM) is previous_term
    finally:
        real_signal(signal.SIGINT, previous_int)
        real_signal(signal.SIGTERM, previous_term)


def test_deferred_first_shutdown_is_raised_after_deferral_and_repeats_ignored() -> None:
    controller = discover._ShutdownSignalController()

    with controller.defer_first_shutdown():
        assert controller._handle(signal.SIGTERM, None) is None
        pending = controller.received
        assert isinstance(pending, discover.GracefulShutdown)
        assert pending.signum == signal.SIGTERM
        # Later signals while deferred are ignored too.
        assert controller._handle(signal.SIGINT, None) is None
        assert controller.received is pending

    with pytest.raises(discover.GracefulShutdown) as exc_info:
        controller.raise_pending_shutdown()

    assert exc_info.value is pending
    assert controller._handle(signal.SIGINT, None) is None
    assert controller._handle(signal.SIGTERM, None) is None


def _write_probe_database_module(
    tmp_path: Any, module_name: str, probe_name: str
) -> None:
    source = (
        "import sys\n"
        f"probe = sys.modules[{probe_name!r}]\n"
        "engine = probe.make_engine()\n"
        "probe.after_engine(engine)\n"
    )
    (tmp_path / f"{module_name}.py").write_text(source, encoding="utf-8")


def test_real_failed_partial_module_import_is_removed_from_sys_modules(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    module_name = f"_jobsprint_partial_probe_{uuid.uuid4().hex}"
    probe_name = f"_jobsprint_probe_{uuid.uuid4().hex}"
    _write_probe_database_module(tmp_path, module_name, probe_name)
    monkeypatch.syspath_prepend(str(tmp_path))
    created: list[_FakeEngine] = []
    original = discover.GracefulShutdown(signal.SIGINT)

    def make_engine() -> _FakeEngine:
        engine = _FakeEngine()
        created.append(engine)
        return engine

    def after_engine(_engine: Any) -> None:
        raise original

    sys.modules[probe_name] = SimpleNamespace(
        make_engine=make_engine, after_engine=after_engine
    )
    try:
        with pytest.raises(discover.GracefulShutdown) as exc_info:
            importlib.import_module(module_name)

        assert exc_info.value is original
        assert module_name not in sys.modules
        assert len(created) == 1
        assert created[0].dispose_calls == 0
    finally:
        sys.modules.pop(probe_name, None)
        sys.modules.pop(module_name, None)


def test_deferred_signal_during_real_module_import_hands_off_and_disposes_once(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    module_name = f"_jobsprint_deferred_probe_{uuid.uuid4().hex}"
    probe_name = f"_jobsprint_probe_{uuid.uuid4().hex}"
    _write_probe_database_module(tmp_path, module_name, probe_name)
    monkeypatch.syspath_prepend(str(tmp_path))
    created: list[_FakeEngine] = []
    import_calls: list[str] = []
    module_loaded_after_import: list[bool] = []
    module_loaded_during_dispose: list[bool] = []
    dispose_handler_results: list[Any] = []
    previous_int = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)

    def make_engine() -> _FakeEngine:
        engine = _FakeEngine()
        real_dispose = engine.dispose

        def probing_dispose() -> None:
            module_loaded_during_dispose.append(
                module_name in sys.modules
            )
            handler = signal.getsignal(signal.SIGTERM)
            assert callable(handler)
            dispose_handler_results.append(
                handler(signal.SIGINT, None)
            )
            real_dispose()

        engine.dispose = probing_dispose  # type: ignore[method-assign]
        created.append(engine)
        return engine

    def after_engine(_engine: Any) -> None:
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        # Simulates the first signal arriving inside the database module
        # after engine creation but before the import completes.
        handler(signal.SIGTERM, None)

    def import_database_bindings() -> tuple[Any, Any]:
        import_calls.append(module_name)
        module = importlib.import_module(module_name)
        module_loaded_after_import.append(module_name in sys.modules)
        return object(), module.engine

    sys.modules[probe_name] = SimpleNamespace(
        make_engine=make_engine, after_engine=after_engine
    )
    monkeypatch.setattr(
        discover, "_import_database_bindings", import_database_bindings
    )
    try:
        code, stdout, stderr = _run_main([str(SOURCE_ID)])
    finally:
        sys.modules.pop(probe_name, None)
        sys.modules.pop(module_name, None)

    assert code == 143
    assert import_calls == [module_name]
    assert module_loaded_after_import == [True]
    assert module_loaded_during_dispose == [True]
    assert len(created) == 1
    assert created[0].dispose_calls == 1
    assert dispose_handler_results == [None]
    assert stdout == ""
    assert "no lease" in stderr
    assert signal.getsignal(signal.SIGINT) is previous_int
    assert signal.getsignal(signal.SIGTERM) is previous_term


def test_post_import_engine_handoff_boundary_defers_signal_until_owned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService()
    env = _install_dependencies(monkeypatch, service)
    signal_fired: list[bool] = []

    class _HandoffDependencies:
        @property
        def engine(self) -> _FakeEngine:
            if not signal_fired:
                signal_fired.append(True)
                handler = signal.getsignal(signal.SIGTERM)
                assert callable(handler)
                handler(signal.SIGTERM, None)
            return env.engine

    def load_dependencies() -> _HandoffDependencies:
        env.loader_calls.append(True)
        return _HandoffDependencies()

    monkeypatch.setattr(
        discover, "_load_runtime_dependencies", load_dependencies
    )

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 143
    assert signal_fired == [True]
    assert env.loader_calls == [True]
    assert env.factory_calls == []
    assert env.engine.dispose_calls == 1
    assert service.calls == []
    assert stdout == ""
    assert "no lease" in stderr
