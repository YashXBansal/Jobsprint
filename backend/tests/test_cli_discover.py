"""CLI tests for ``app.cli.discover``.

Runtime composition, database engine, and discovery services are replaced with
in-process fakes.  These tests never connect to a database or ATS and assert
that argument/help paths do not load dependencies, that previews never call
discovery methods or touch lease/ingestion runtime components, and that the
engine is disposed exactly once on every executed path.
"""

from __future__ import annotations

import io
import uuid
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from app.cli import discover
from app.services.board_discovery_service import (
    BoardDiscoverySummary,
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
    ) -> None:
        self._source_result = source_result
        self._source_error = source_error
        self._batch_summary = batch_summary
        self._batch_error = batch_error
        self._preview_summary = preview_summary
        self._preview_error = preview_error
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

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


def test_keyboard_interrupt_returns_130_and_disposes_engine_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _FakeDiscoveryService(source_error=KeyboardInterrupt())
    env = _install_dependencies(monkeypatch, service)

    code, stdout, stderr = _run_main([str(SOURCE_ID)])

    assert code == 130
    assert env.engine.dispose_calls == 1
    assert service.calls == [("discover_source", (SOURCE_ID,), {})]
    assert stdout == ""
    assert "Interrupted" in stderr
    assert "TTL" in stderr
