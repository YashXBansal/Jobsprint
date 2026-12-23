"""Focused tests for the Phase 2.5.7.1 discovery worker boundary.

All tests use fakes or the existing runtime builder with a dummy session
factory.  No test contacts an ATS provider, uses Redis, or calls a discovery
service against a real database.
"""

from __future__ import annotations

import builtins
import subprocess
import sys
import threading
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services import discovery_runtime as runtime_module
from app.services.board_discovery_service import (
    CLEANUP_STATE_DISPOSAL_BLOCKED,
    CLEANUP_STATE_SAFE_TO_DISPOSE,
    CLEANUP_STATE_UNKNOWN,
    BoardDiscoveryService,
    DiscoveryCleanupDisposition,
    DiscoverySourceResult,
)
from app.services.discovery_worker_boundary import (
    CLEANUP_DISPOSITION_ATTRIBUTE,
    DiscoveryExecutionSummary,
    DiscoveryWorkerBoundary,
    DiscoveryWorkerBusyError,
    DiscoveryWorkerUnavailableError,
    InvalidDiscoverySourceIdError,
    normalize_source_id,
)


class _ShutdownSignal(BaseException):
    pass


class _ArmedInterruptLock:
    """Lock proxy that raises once when armed, at the next lock entry."""

    def __init__(self):
        self._lock = threading.Lock()
        self._armed_error = None
        self.interruptions = 0

    def arm(self, error):
        self._armed_error = error

    def __enter__(self):
        error = self._armed_error
        if error is not None:
            self._armed_error = None
            self.interruptions += 1
            raise error
        return self._lock.__enter__()

    def __exit__(self, exc_type, exc, tb):
        return self._lock.__exit__(exc_type, exc, tb)

    def locked(self):
        return self._lock.locked()


class _FakeDiscoveryService:
    def __init__(
        self,
        outcomes=(),
        *,
        live_heartbeats=False,
        last_disposition=None,
        blocking_event=None,
        release_event=None,
    ):
        self._outcomes = list(outcomes)
        self.calls = []
        self._live_heartbeats = live_heartbeats
        self._last_disposition = last_disposition
        self._blocking_event = blocking_event
        self._release_event = release_event

    @property
    def last_cleanup_disposition(self):
        return self._last_disposition

    def has_live_heartbeats(self):
        value = self._live_heartbeats
        if isinstance(value, BaseException):
            raise value
        if callable(value):
            return value()
        return value

    def discover_source(self, source_id):
        self.calls.append(source_id)
        if self._blocking_event is not None and self._release_event is not None:
            self._blocking_event.set()
            if not self._release_event.wait(timeout=5):
                raise AssertionError("test release event was not set")
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class _FakeRuntime:
    def __init__(self, discovery_service):
        self.discovery_service = discovery_service


def _install_builder(monkeypatch, runtime):
    calls = []

    def builder():
        calls.append(True)
        return runtime

    monkeypatch.setattr(runtime_module, "build_discovery_runtime", builder)
    return calls


def _result(
    source_id,
    *,
    status="completed",
    run_id=None,
    fetched=0,
    inserted=0,
    updated=0,
    skipped=0,
    failed=0,
    error=None,
    cleanup_error=None,
):
    return DiscoverySourceResult(
        source_id=source_id,
        ats_provider="provider-secret",
        api_region="region-secret",
        board_identifier="board-secret",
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


def _disposition(state, source_id):
    return DiscoveryCleanupDisposition(
        state=state,
        heartbeat_started=True,
        heartbeat_alive=(state != CLEANUP_STATE_SAFE_TO_DISPOSE),
        service_heartbeats_alive=(state == CLEANUP_STATE_DISPOSAL_BLOCKED),
        release_attempted=True,
        release_completed=(state == CLEANUP_STATE_SAFE_TO_DISPOSE),
        issues=(),
        source_id=source_id,
    )


def _attach_disposition(exc, disposition):
    setattr(exc, CLEANUP_DISPOSITION_ATTRIBUTE, disposition)
    return exc


# ---------------------------------------------------------------------------
# Validation and lazy ownership
# ---------------------------------------------------------------------------


def test_malformed_source_id_rejected_before_app_imports(monkeypatch):
    boundary = DiscoveryWorkerBoundary()
    real_import = builtins.__import__
    attempted = []

    def guarded_import(name, *args, **kwargs):
        if name == "app" or name.startswith("app."):
            attempted.append(name)
            raise AssertionError(f"unexpected app import: {name}")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guarded_import)

    for bad_value in (
        None,
        123,
        [],
        "",
        "   ",
        "not-a-uuid",
        "00000000-0000-0000-0000-00000000000",
    ):
        with pytest.raises(InvalidDiscoverySourceIdError):
            boundary.execute_source(bad_value)

    assert attempted == []
    assert boundary.has_runtime is False
    assert boundary.fail_closed is False


def test_importing_boundary_module_is_lazy_on_database_and_runtime():
    backend_dir = Path(__file__).resolve().parents[1]
    script = (
        "import sys\n"
        "import app.services.discovery_worker_boundary as boundary\n"
        "assert 'app.core.database' not in sys.modules\n"
        "assert 'app.services.discovery_runtime' not in sys.modules\n"
        "assert boundary._DEFAULT_BOUNDARY.has_runtime is False\n"
        "print('ok')\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=backend_dir,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "ok"


def test_runtime_construction_is_lazy(monkeypatch):
    source_id = uuid.uuid4()
    service = _FakeDiscoveryService([_result(source_id), _result(source_id)])
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    assert boundary.has_runtime is False
    assert builder_calls == []

    with pytest.raises(InvalidDiscoverySourceIdError):
        boundary.execute_source("invalid")

    assert builder_calls == []
    assert boundary.has_runtime is False

    summary = boundary.execute_source(source_id)
    assert builder_calls == [True]
    assert boundary.has_runtime is True
    assert summary.source_id == source_id
    assert service.calls == [source_id]

    boundary.execute_source(source_id)
    assert builder_calls == [True]
    assert len(service.calls) == 2


def test_existing_builder_is_used_with_shared_lease_service_identity(monkeypatch):
    source_id = uuid.uuid4()
    result = _result(source_id)
    invoked = []

    def _unused_session_factory():
        raise AssertionError("no session should be opened in this test")

    real_builder = runtime_module.build_discovery_runtime
    built_runtimes = []
    builder_calls = []

    def builder_spy():
        builder_calls.append(True)
        runtime = real_builder(session_factory=_unused_session_factory)
        built_runtimes.append(runtime)
        return runtime

    def fake_discover(service_self, requested_source_id):
        invoked.append(requested_source_id)
        return result

    monkeypatch.setattr(runtime_module, "build_discovery_runtime", builder_spy)
    monkeypatch.setattr(BoardDiscoveryService, "discover_source", fake_discover)

    boundary = DiscoveryWorkerBoundary()
    normalized = uuid.UUID(str(source_id).upper())
    summary = boundary.execute_source(f"  {str(source_id).upper()}  ")

    assert builder_calls == [True]
    assert len(built_runtimes) == 1
    runtime = built_runtimes[0]
    assert runtime.ingestion_service.lease_service is runtime.lease_service
    assert runtime.discovery_service._lease_service is runtime.lease_service
    assert invoked == [normalized]
    assert summary.source_id == normalized
    assert normalize_source_id(str(source_id)) == source_id


# ---------------------------------------------------------------------------
# Result summaries and outcomes
# ---------------------------------------------------------------------------


def test_summary_is_sanitized_and_deterministic(monkeypatch):
    source_id = uuid.uuid4()
    run_id = uuid.uuid4()
    result = _result(
        source_id,
        status="partial",
        run_id=run_id,
        fetched=4,
        inserted=2,
        updated=1,
        skipped=1,
        failed=1,
        error="ValueError: password hunter2; token=secret-token",
        cleanup_error="AlreadyLeased; lease_token=raw-lease-secret",
    )
    service = _FakeDiscoveryService([result, result])
    _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    first = boundary.execute_source(source_id)
    second = boundary.execute_source(source_id)

    assert isinstance(first, DiscoveryExecutionSummary)
    assert first == second
    assert first.source_id == source_id
    assert first.run_id == run_id
    assert first.status == "partial"
    assert (
        first.fetched,
        first.inserted,
        first.updated,
        first.skipped,
        first.failed,
    ) == (4, 2, 1, 1, 1)
    assert first.error == "DiscoveryError"
    assert first.cleanup_error == "AlreadyLeased; DiscoveryError"
    rendered = repr(first).lower()
    for sensitive in (
        "hunter2",
        "secret-token",
        "raw-lease-secret",
        "provider-secret",
        "region-secret",
        "board-secret",
    ):
        assert sensitive not in rendered
    assert not hasattr(first, "ats_provider")
    assert not hasattr(first, "board_identifier")


def test_skipped_and_failed_outcomes_use_actual_result_types(monkeypatch):
    source_id = uuid.uuid4()
    skipped = _result(
        source_id,
        status="skipped",
        error="AlreadyLeased",
    )
    failed = _result(
        source_id,
        status="failed",
        run_id=uuid.uuid4(),
        failed=2,
        error="AcquisitionTimeout",
    )
    service = _FakeDiscoveryService([skipped, failed])
    _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    skipped_summary = boundary.execute_source(source_id)
    failed_summary = boundary.execute_source(source_id)

    assert skipped_summary.status == "skipped"
    assert skipped_summary.run_id is None
    assert skipped_summary.error == "AlreadyLeased"
    assert skipped_summary.failed == 0
    assert failed_summary.status == "failed"
    assert failed_summary.run_id == failed.run_id
    assert failed_summary.error == "AcquisitionTimeout"
    assert failed_summary.failed == 2


def test_normal_return_with_live_heartbeat_returns_summary_and_fails_closed(
    monkeypatch,
):
    source_id = uuid.uuid4()
    run_id = uuid.uuid4()
    result = _result(
        source_id,
        status="failed",
        run_id=run_id,
        failed=1,
        error="LeaseLost",
        cleanup_error="HeartbeatThreadAlive",
    )
    service = _FakeDiscoveryService([result, _result(source_id)], live_heartbeats=True)
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    summary = boundary.execute_source(source_id)

    assert summary.source_id == source_id
    assert summary.run_id == run_id
    assert summary.status == "failed"
    assert summary.error == "LeaseLost"
    assert summary.cleanup_error == "HeartbeatThreadAlive"
    assert summary.failed == 1
    assert boundary.fail_closed is True
    assert boundary.fail_closed_reason == "heartbeat_live"
    assert boundary.may_dispose_engine() is False
    with pytest.raises(DiscoveryWorkerUnavailableError):
        boundary.execute_source(source_id)
    assert len(service.calls) == 1
    assert builder_calls == [True]


@pytest.mark.parametrize("liveness", ["none", "wrong_type", "operational_error"])
def test_normal_return_with_unknown_liveness_returns_summary_and_fails_closed(
    monkeypatch,
    liveness,
):
    source_id = uuid.uuid4()
    result = _result(source_id, status="completed", fetched=1)
    if liveness == "none":
        live = None
    elif liveness == "wrong_type":
        live = "unknown"
    else:
        live = lambda: (_ for _ in ()).throw(RuntimeError("probe failed"))
    service = _FakeDiscoveryService([result, _result(source_id)], live_heartbeats=live)
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    summary = boundary.execute_source(source_id)

    assert summary.source_id == source_id
    assert summary.status == "completed"
    assert summary.fetched == 1
    assert boundary.fail_closed is True
    assert boundary.fail_closed_reason == "heartbeat_liveness_unknown"
    assert boundary.may_dispose_engine() is False
    with pytest.raises(DiscoveryWorkerUnavailableError):
        boundary.execute_source(source_id)
    assert len(service.calls) == 1
    assert builder_calls == [True]


def test_release_failure_with_confirmed_clear_liveness_allows_reuse(monkeypatch):
    source_id = uuid.uuid4()
    failed_result = _result(
        source_id,
        status="failed",
        failed=1,
        error="LeaseLost",
        cleanup_error="LeaseReleaseFailed",
    )
    next_result = _result(source_id, status="completed", fetched=1)
    service = _FakeDiscoveryService(
        [failed_result, next_result],
        live_heartbeats=False,
    )
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    first = boundary.execute_source(source_id)
    assert first.status == "failed"
    assert first.error == "LeaseLost"
    assert first.cleanup_error == "LeaseReleaseFailed"
    assert boundary.fail_closed is False
    assert boundary.may_dispose_engine() is True

    second = boundary.execute_source(source_id)
    assert second.status == "completed"
    assert second.fetched == 1
    assert boundary.fail_closed is False
    assert len(service.calls) == 2
    assert builder_calls == [True]


def test_base_exception_during_normal_return_liveness_check_propagates_and_poisons(
    monkeypatch,
):
    source_id = uuid.uuid4()
    liveness_signal = _ShutdownSignal("liveness probe interrupted")
    service = _FakeDiscoveryService(
        [_result(source_id)],
        live_heartbeats=liveness_signal,
    )
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    with pytest.raises(_ShutdownSignal) as exc_info:
        boundary.execute_source(source_id)

    assert exc_info.value is liveness_signal
    assert boundary.fail_closed is True
    assert boundary.fail_closed_reason == "heartbeat_liveness_unknown"
    assert boundary.may_dispose_engine() is False
    with pytest.raises(DiscoveryWorkerUnavailableError):
        boundary.execute_source(source_id)
    assert len(service.calls) == 1
    assert builder_calls == [True]


@pytest.mark.parametrize("source", ["discovery", "liveness"])
def test_state_lock_interruption_during_fail_closed_still_poisons_boundary(
    monkeypatch, source
):
    source_id = uuid.uuid4()
    interruption = _ShutdownSignal("state lock interrupted")
    if source == "discovery":
        original = _ShutdownSignal("discovery interrupted")
        disposition = _disposition(CLEANUP_STATE_DISPOSAL_BLOCKED, source_id)
        _attach_disposition(original, disposition)
        service = _FakeDiscoveryService(
            [original, _result(source_id)],
            live_heartbeats=False,
            last_disposition=disposition,
        )
        expected_reason = "cleanup_disposition_blocked"
    else:
        original = _ShutdownSignal("liveness interrupted")
        service = _FakeDiscoveryService(
            [_result(source_id), _result(source_id)],
            live_heartbeats=original,
        )
        expected_reason = "heartbeat_liveness_unknown"
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()
    lock = _ArmedInterruptLock()
    boundary._state_lock = lock
    original_mark_failed_closed = boundary._mark_failed_closed
    mark_calls = []

    def mark_after_arming_lock(reason):
        mark_calls.append(reason)
        lock.arm(interruption)
        return original_mark_failed_closed(reason)

    monkeypatch.setattr(boundary, "_mark_failed_closed", mark_after_arming_lock)

    with pytest.raises(_ShutdownSignal) as exc_info:
        boundary.execute_source(source_id)

    assert exc_info.value is original
    assert mark_calls == [expected_reason]
    assert lock.interruptions == 1
    assert boundary.fail_closed is True
    assert boundary.fail_closed_reason == expected_reason
    with pytest.raises(DiscoveryWorkerUnavailableError):
        boundary.execute_source(source_id)
    assert boundary.may_dispose_engine() is False
    assert len(service.calls) == 1
    assert builder_calls == [True]


# ---------------------------------------------------------------------------
# Exception and cleanup fail-closed behavior
# ---------------------------------------------------------------------------


def test_base_exception_propagates_unchanged_and_safe_disposition_allows_reuse(
    monkeypatch,
):
    source_id = uuid.uuid4()
    disposition = _disposition(CLEANUP_STATE_SAFE_TO_DISPOSE, source_id)
    shutdown = _attach_disposition(_ShutdownSignal("signal"), disposition)
    service = _FakeDiscoveryService(
        [shutdown, _result(source_id)],
        last_disposition=disposition,
    )
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    with pytest.raises(_ShutdownSignal) as exc_info:
        boundary.execute_source(source_id)

    assert exc_info.value is shutdown
    assert boundary.fail_closed is False
    assert builder_calls == [True]

    summary = boundary.execute_source(source_id)
    assert summary.source_id == source_id
    assert summary.status == "completed"
    assert builder_calls == [True]
    assert len(service.calls) == 2


@pytest.mark.parametrize(
    "case",
    ["missing", "blocked", "unknown", "unsafe_state", "live_heartbeat", "liveness_unknown", "liveness_error"],
)
def test_unsafe_or_unknown_cleanup_prevents_reuse(monkeypatch, case):
    source_id = uuid.uuid4()
    original = _ShutdownSignal("signal")
    disposition = None
    live = False

    if case == "blocked":
        disposition = _disposition(CLEANUP_STATE_DISPOSAL_BLOCKED, source_id)
    elif case == "unknown":
        disposition = _disposition(CLEANUP_STATE_UNKNOWN, source_id)
    elif case == "unsafe_state":
        disposition = DiscoveryCleanupDisposition(
            state="unexpected",
            heartbeat_started=False,
            heartbeat_alive=False,
            service_heartbeats_alive=False,
            release_attempted=False,
            release_completed=False,
            source_id=source_id,
        )
    elif case == "live_heartbeat":
        disposition = _disposition(CLEANUP_STATE_SAFE_TO_DISPOSE, source_id)
        live = True
    elif case == "liveness_unknown":
        disposition = _disposition(CLEANUP_STATE_SAFE_TO_DISPOSE, source_id)
        live = None
    elif case == "liveness_error":
        disposition = _disposition(CLEANUP_STATE_SAFE_TO_DISPOSE, source_id)
        live = lambda: (_ for _ in ()).throw(RuntimeError("liveness failed"))
    if disposition is not None:
        _attach_disposition(original, disposition)

    service = _FakeDiscoveryService(
        [original, _result(source_id)],
        live_heartbeats=live,
        last_disposition=disposition,
    )
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    with pytest.raises(_ShutdownSignal) as exc_info:
        boundary.execute_source(source_id)
    assert exc_info.value is original

    assert boundary.fail_closed is True
    assert boundary.fail_closed_reason is not None
    with pytest.raises(DiscoveryWorkerUnavailableError):
        boundary.execute_source(source_id)

    assert len(service.calls) == 1
    assert builder_calls == [True]
    assert boundary.may_dispose_engine() is False


@pytest.mark.parametrize(
    "case",
    [
        "truthy_flag",
        "both_flags",
        "state_mismatch",
        "safe_with_live_heartbeat_flag",
        "blocked_flag_mismatch",
    ],
)
def test_malformed_or_inconsistent_disposition_fails_closed(monkeypatch, case):
    source_id = uuid.uuid4()
    original = _ShutdownSignal("signal")
    if case == "truthy_flag":
        bad = SimpleNamespace(
            state="safe_to_dispose",
            safe_to_dispose=1,
            disposal_blocked=False,
            heartbeat_started=True,
            heartbeat_alive=False,
            service_heartbeats_alive=False,
        )
    elif case == "both_flags":
        bad = SimpleNamespace(
            state="safe_to_dispose",
            safe_to_dispose=True,
            disposal_blocked=True,
            heartbeat_started=True,
            heartbeat_alive=False,
            service_heartbeats_alive=False,
        )
    elif case == "state_mismatch":
        bad = SimpleNamespace(
            state="unknown",
            safe_to_dispose=True,
            disposal_blocked=False,
            heartbeat_started=True,
            heartbeat_alive=False,
            service_heartbeats_alive=False,
        )
    elif case == "safe_with_live_heartbeat_flag":
        bad = SimpleNamespace(
            state="safe_to_dispose",
            safe_to_dispose=True,
            disposal_blocked=False,
            heartbeat_started=True,
            heartbeat_alive=True,
            service_heartbeats_alive=False,
        )
    else:
        bad = SimpleNamespace(
            state="disposal_blocked",
            safe_to_dispose=False,
            disposal_blocked=False,
            heartbeat_started=True,
            heartbeat_alive=True,
            service_heartbeats_alive=False,
        )
    _attach_disposition(original, bad)
    service = _FakeDiscoveryService(
        [original, _result(source_id)],
        live_heartbeats=False,
        last_disposition=bad,
    )
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    with pytest.raises(_ShutdownSignal) as exc_info:
        boundary.execute_source(source_id)
    assert exc_info.value is original
    assert boundary.fail_closed is True
    assert boundary.fail_closed_reason is not None
    assert boundary.may_dispose_engine() is False
    with pytest.raises(DiscoveryWorkerUnavailableError):
        boundary.execute_source(source_id)
    assert len(service.calls) == 1
    assert builder_calls == [True]


@pytest.mark.parametrize(
    ("stored_case", "expected_reason"),
    [
        ("missing", "cleanup_disposition_stored_missing"),
        ("inconsistent", "cleanup_disposition_inconsistent"),
        ("malformed", "cleanup_disposition_stored_malformed"),
    ],
)
def test_stored_last_disposition_must_be_present_and_consistent(
    monkeypatch, stored_case, expected_reason
):
    source_id = uuid.uuid4()
    disposition = _disposition(CLEANUP_STATE_SAFE_TO_DISPOSE, source_id)
    original = _attach_disposition(_ShutdownSignal("signal"), disposition)
    if stored_case == "missing":
        stored = None
    elif stored_case == "inconsistent":
        stored = _disposition(
            CLEANUP_STATE_SAFE_TO_DISPOSE, uuid.uuid4()
        )
    else:
        stored = SimpleNamespace(
            state="safe_to_dispose",
            safe_to_dispose=1,
            disposal_blocked=False,
            heartbeat_started=True,
            heartbeat_alive=False,
            service_heartbeats_alive=False,
        )
    service = _FakeDiscoveryService(
        [original, _result(source_id)],
        live_heartbeats=False,
        last_disposition=stored,
    )
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()

    with pytest.raises(_ShutdownSignal) as exc_info:
        boundary.execute_source(source_id)
    assert exc_info.value is original
    assert boundary.fail_closed is True
    assert boundary.fail_closed_reason == expected_reason
    with pytest.raises(DiscoveryWorkerUnavailableError):
        boundary.execute_source(source_id)
    assert len(service.calls) == 1
    assert builder_calls == [True]


# ---------------------------------------------------------------------------
# Concurrency and engine-disposal gate
# ---------------------------------------------------------------------------


def test_concurrent_calls_cannot_share_the_process_runtime(monkeypatch):
    source_id = uuid.uuid4()
    other_source_id = uuid.uuid4()
    entered = threading.Event()
    release = threading.Event()
    service = _FakeDiscoveryService(
        [_result(source_id), _result(other_source_id)],
        blocking_event=entered,
        release_event=release,
    )
    builder_calls = _install_builder(monkeypatch, _FakeRuntime(service))
    boundary = DiscoveryWorkerBoundary()
    thread_result = []
    thread_error = []

    def run_first():
        try:
            thread_result.append(boundary.execute_source(source_id))
        except BaseException as exc:  # pragma: no cover - asserted below
            thread_error.append(exc)

    worker = threading.Thread(target=run_first)
    worker.start()
    try:
        assert entered.wait(timeout=5)
        with pytest.raises(DiscoveryWorkerBusyError):
            boundary.execute_source(other_source_id)
        assert service.calls == [source_id]
        assert builder_calls == [True]
    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert thread_error == []
    assert len(thread_result) == 1
    assert thread_result[0].source_id == source_id


def test_may_dispose_engine_is_false_without_runtime_and_requires_clear_liveness(
    monkeypatch,
):
    source_id = uuid.uuid4()
    boundary = DiscoveryWorkerBoundary()
    assert boundary.may_dispose_engine() is False

    safe_service = _FakeDiscoveryService(
        [_result(source_id)],
        live_heartbeats=False,
    )
    _install_builder(monkeypatch, _FakeRuntime(safe_service))
    boundary.execute_source(source_id)
    assert boundary.may_dispose_engine() is True

    live_service = _FakeDiscoveryService(
        [_result(source_id)],
        live_heartbeats=True,
    )
    live_boundary = DiscoveryWorkerBoundary()
    live_boundary._runtime = _FakeRuntime(live_service)
    assert live_boundary.may_dispose_engine() is False
    assert live_boundary.fail_closed is True
    assert live_boundary.fail_closed_reason == "heartbeat_live"

    unknown_service = _FakeDiscoveryService(
        [_result(source_id)],
        live_heartbeats=None,
    )
    unknown_boundary = DiscoveryWorkerBoundary()
    unknown_boundary._runtime = _FakeRuntime(unknown_service)
    assert unknown_boundary.may_dispose_engine() is False
    assert unknown_boundary.fail_closed is True
    assert unknown_boundary.fail_closed_reason == "heartbeat_liveness_unknown"
