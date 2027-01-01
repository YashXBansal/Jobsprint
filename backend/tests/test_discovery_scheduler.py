"""Unit and SQLite-functional tests for the WP3 discovery scheduler runtime."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
import threading
import time
from types import SimpleNamespace
import uuid

import pytest
from sqlalchemy.orm import sessionmaker

from app.cli import run_scheduler
from app.core.config import settings
from app.models.job import JobSource
from app.services.discovery_scheduler import (
    DEVELOPMENT_DEFAULT_PROVIDER_ADMISSION_INTERVALS,
    DiscoverySchedulerRuntime,
    ProviderAdmissionController,
    ProviderOutstandingWork,
    SchedulerConfig,
    SchedulerRunResult,
    SchedulerStartupError,
    SchedulerStopReason,
    SUPPORTED_PROVIDERS,
)
from app.services import scheduler_lock as scheduler_lock_module
from app.services.discovery_run_reconciliation_service import (
    DiscoveryRunReconciliationCursor,
    DiscoveryRunReconciliationItem,
    DiscoveryRunReconciliationSummary,
)
from app.services.scheduler_lock import (
    SCHEDULER_ADVISORY_LOCK_KEY,
    SCHEDULER_ADVISORY_LOCK_NAME,
    SchedulerAdvisoryLock,
    SchedulerLockState,
)
from app.services.source_dispatch_service import (
    PublishOutcome,
    SourceDispatchService,
)


class _Clock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, delta: float) -> None:
        self.now += delta


def _config(**overrides) -> SchedulerConfig:
    params = dict(
        tick_interval_seconds=1.0,
        reconciliation_interval_seconds=60.0,
        reconciliation_batch_limit=100,
        reconciliation_stale_seconds=300.0,
        lock_health_check_interval_seconds=1.0,
        shutdown_timeout_seconds=1.0,
        provider_admission_intervals={
            "greenhouse": 10.0,
            "lever": 20.0,
            "ashby": 30.0,
        },
    )
    params.update(overrides)
    return SchedulerConfig(**params)


class _Outstanding:
    def __init__(self, work=None) -> None:
        self.work = work or ProviderOutstandingWork()
        self.calls: list[str] = []

    def check(self, provider: str):
        self.calls.append(provider)
        value = self.work
        if callable(value):
            value = value(provider)
        return value


class _FakeDispatch:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.calls: list[tuple[int, object, str]] = []
        self.error = error
        self.started = threading.Event()
        self.release = threading.Event()
        self.release.set()
        self.active = 0
        self.max_active = 0
        self._guard = threading.Lock()

    def dispatch_batch(self, limit, publisher, *, provider=None):
        with self._guard:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        self.calls.append((limit, publisher, provider))
        self.started.set()
        try:
            if not self.release.wait(timeout=10.0):
                raise TimeoutError()
            if self.error is not None:
                raise self.error
            return SimpleNamespace(claimed_count=1, stopped_reason=None)
        finally:
            with self._guard:
                self.active -= 1


class _FakeReconciliation:
    def __init__(self) -> None:
        self.calls = 0
        self.started = threading.Event()
        self.release = threading.Event()
        self.release.set()
        self.active = 0
        self.max_active = 0
        self._guard = threading.Lock()

    def reconcile_stale_runs(self, *, stale_before, limit):
        with self._guard:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        self.calls += 1
        self.started.set()
        try:
            if not self.release.wait(timeout=10.0):
                raise TimeoutError()
            return SimpleNamespace(
                candidate_count=0,
                reconciled_count=0,
                deferred_count=0,
                skipped_count=0,
                failed_count=0,
            )
        finally:
            with self._guard:
                self.active -= 1


class _PaginatedReconciliation:
    """Realistic keyset-paginating reconciliation service double."""

    def __init__(self, candidates, *, error_on_calls=()):
        # candidates: (started_at, run_id, disposition)
        self._candidates = sorted(candidates, key=lambda item: (item[0], item[1]))
        self._error_on_calls = set(error_on_calls)
        self.calls = []
        self.processed = []

    def reconcile_stale_runs(self, *, stale_before, limit, cursor=None):
        self.calls.append(
            SimpleNamespace(
                stale_before=stale_before, limit=limit, cursor=cursor
            )
        )
        if len(self.calls) in self._error_on_calls:
            raise RuntimeError("page-level reconciliation failure")
        remaining = self._candidates
        if cursor is not None:
            remaining = [
                item
                for item in remaining
                if (item[0], item[1])
                > (cursor.started_at, cursor.run_id)
            ]
        page = remaining[:limit]
        source_id = uuid.UUID("11111111-1111-1111-1111-111111111111")
        items = tuple(
            DiscoveryRunReconciliationItem(
                run_id=run_id,
                source_id=source_id,
                disposition=disposition,
                reason="test",
            )
            for _started_at, run_id, disposition in page
        )
        self.processed.extend(item.run_id for item in items)
        next_cursor = None
        if page:
            last_started_at, last_run_id, _ = page[-1]
            next_cursor = DiscoveryRunReconciliationCursor(
                started_at=last_started_at, run_id=last_run_id
            )
        return DiscoveryRunReconciliationSummary(
            stale_before=stale_before,
            candidate_count=len(page),
            reconciled_count=sum(item.disposition == "reconciled" for item in items),
            deferred_count=sum(item.disposition == "deferred" for item in items),
            skipped_count=sum(item.disposition == "skipped" for item in items),
            failed_count=sum(item.disposition == "failed" for item in items),
            items=items,
            next_cursor=next_cursor,
        )


def _candidates(count, *, disposition="deferred", start_index=0):
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [
        (
            base + timedelta(seconds=index),
            uuid.UUID(int=index + 1),
            disposition,
        )
        for index in range(start_index, start_index + count)
    ]


class _FakeLock:
    def __init__(
        self,
        *,
        acquire_result: bool = True,
        verify_sequence=None,
        release_result: bool = True,
    ) -> None:
        self.key = SCHEDULER_ADVISORY_LOCK_KEY
        self.acquire_result = acquire_result
        self.verify_sequence = list(verify_sequence or [True])
        self.release_result = release_result
        self.acquire_calls = 0
        self.verify_calls = 0
        self.release_calls = 0
        self.mark_lost_calls = 0
        self.abandon_calls = 0
        self._lock = threading.Lock()

    def acquire(self):
        with self._lock:
            self.acquire_calls += 1
            return self.acquire_result

    def verify_alive(self):
        with self._lock:
            self.verify_calls += 1
            index = min(self.verify_calls - 1, len(self.verify_sequence) - 1)
            return self.verify_sequence[index]

    def release(self):
        with self._lock:
            self.release_calls += 1
            return self.release_result

    def mark_lost(self):
        with self._lock:
            self.mark_lost_calls += 1

    def abandon(self):
        with self._lock:
            self.abandon_calls += 1


class _Startup:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.calls = 0

    def verify(self):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return "0009"


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "field,value",
    [
        ("tick_interval_seconds", 0),
        ("tick_interval_seconds", -1),
        ("tick_interval_seconds", float("inf")),
        ("tick_interval_seconds", float("nan")),
        ("tick_interval_seconds", True),
        ("reconciliation_interval_seconds", 0),
        ("reconciliation_batch_limit", 0),
        ("reconciliation_batch_limit", 501),
        ("reconciliation_batch_limit", True),
        ("reconciliation_batch_limit", 1.5),
        ("reconciliation_stale_seconds", -5),
        ("lock_health_check_interval_seconds", 0),
        ("shutdown_timeout_seconds", 0),
    ],
)
def test_scheduler_config_rejects_invalid_values(field, value):
    with pytest.raises(ValueError):
        _config(**{field: value})


def test_scheduler_config_requires_all_supported_provider_intervals():
    with pytest.raises(ValueError):
        _config(provider_admission_intervals={"greenhouse": 10.0})
    with pytest.raises(ValueError):
        _config(
            provider_admission_intervals={
                "greenhouse": 10.0,
                "lever": 10.0,
                "ashby": 10.0,
                "workday": 10.0,
            }
        )
    with pytest.raises(ValueError):
        _config(
            provider_admission_intervals={
                "greenhouse": 10.0,
                "lever": 0.0,
                "ashby": 10.0,
            }
        )


def test_scheduler_config_from_settings_dev_defaults_and_production_requires_explicit(
    monkeypatch,
):
    monkeypatch.setattr(settings, "APP_ENV", "test")
    for provider in SUPPORTED_PROVIDERS:
        monkeypatch.setattr(
            settings,
            f"DISCOVERY_SCHEDULER_{provider.upper()}_ADMISSION_INTERVAL_SECONDS",
            None,
        )
    monkeypatch.setattr(settings, "DISCOVERY_SCHEDULER_TICK_INTERVAL_SECONDS", 2.5)
    monkeypatch.setattr(
        settings, "DISCOVERY_SCHEDULER_RECONCILIATION_INTERVAL_SECONDS", 30.0
    )
    monkeypatch.setattr(settings, "DISCOVERY_SCHEDULER_RECONCILIATION_BATCH_LIMIT", 50)
    monkeypatch.setattr(
        settings, "DISCOVERY_SCHEDULER_LOCK_HEALTH_CHECK_INTERVAL_SECONDS", 4.0
    )
    monkeypatch.setattr(settings, "DISCOVERY_SCHEDULER_SHUTDOWN_TIMEOUT_SECONDS", 9.0)
    config = SchedulerConfig.from_settings()
    assert config.tick_interval_seconds == 2.5
    assert config.reconciliation_batch_limit == 50
    assert dict(config.provider_admission_intervals) == dict(
        DEVELOPMENT_DEFAULT_PROVIDER_ADMISSION_INTERVALS
    )

    monkeypatch.setattr(settings, "APP_ENV", "production")
    with pytest.raises(ValueError):
        SchedulerConfig.from_settings()

    monkeypatch.setattr(
        settings, "DISCOVERY_SCHEDULER_GREENHOUSE_ADMISSION_INTERVAL_SECONDS", 40.0
    )
    monkeypatch.setattr(
        settings, "DISCOVERY_SCHEDULER_LEVER_ADMISSION_INTERVAL_SECONDS", 50.0
    )
    monkeypatch.setattr(
        settings, "DISCOVERY_SCHEDULER_ASHBY_ADMISSION_INTERVAL_SECONDS", 60.0
    )
    production = SchedulerConfig.from_settings()
    assert dict(production.provider_admission_intervals) == {
        "greenhouse": 40.0,
        "lever": 50.0,
        "ashby": 60.0,
    }


# ---------------------------------------------------------------------------
# Provider admission
# ---------------------------------------------------------------------------


def test_provider_admission_cold_start_waits_full_interval_and_spaces_per_provider():
    clock = _Clock()
    checker = _Outstanding()
    dispatch = _FakeDispatch()
    controller = ProviderAdmissionController(
        config=_config(),
        outstanding_checker=checker,
        dispatch_service=dispatch,
        publisher=object(),
        monotonic=clock,
    )
    assert controller.next_admission_at("greenhouse") is None
    assert controller.admit("greenhouse").skip_reason == "pacing_not_initialized"

    controller.cold_start(clock())
    assert controller.next_admission_at("greenhouse") == 110.0
    assert controller.next_admission_at("lever") == 120.0
    assert controller.next_admission_at("ashby") == 130.0

    clock.advance(9.5)
    assert controller.admit("greenhouse").skip_reason == "pacing"
    assert dispatch.calls == []

    clock.advance(0.5)
    outcome = controller.admit("greenhouse")
    assert outcome.admitted is True
    assert dispatch.calls == [(1, controller._publisher, "greenhouse")]
    assert controller.next_admission_at("greenhouse") == 120.0
    # Independent provider deadlines are untouched.
    assert controller.next_admission_at("lever") == 120.0
    assert controller.next_admission_at("ashby") == 130.0


def test_provider_admission_has_no_missed_tick_catch_up():
    clock = _Clock()
    dispatch = _FakeDispatch()
    controller = ProviderAdmissionController(
        config=_config(),
        outstanding_checker=_Outstanding(),
        dispatch_service=dispatch,
        publisher=object(),
        monotonic=clock,
    )
    controller.cold_start(0.0)  # greenhouse due at 10
    clock.now = 10.0
    assert controller.admit("greenhouse").admitted is True
    assert controller.next_admission_at("greenhouse") == 20.0

    # Jump far past several hypothetical missed ticks.
    clock.now = 1000.0
    assert controller.admit("greenhouse").admitted is True
    assert controller.next_admission_at("greenhouse") == 1010.0
    clock.now = 1009.9
    assert controller.admit("greenhouse").skip_reason == "pacing"
    clock.now = 1010.0
    assert controller.admit("greenhouse").admitted is True
    assert len(dispatch.calls) == 3


def test_provider_admission_skips_busy_provider_without_blocking_others():
    clock = _Clock()
    dispatch = _FakeDispatch()

    def work(provider: str):
        if provider == "greenhouse":
            return ProviderOutstandingWork(has_active_claim=True)
        return ProviderOutstandingWork()

    controller = ProviderAdmissionController(
        config=_config(),
        outstanding_checker=_Outstanding(work),
        dispatch_service=dispatch,
        publisher=object(),
        monotonic=clock,
    )
    controller.cold_start(0.0)
    clock.now = 100.0
    assert controller.admit("greenhouse").skip_reason == "outstanding_active_claim"
    assert controller.admit("lever").admitted is True
    assert controller.admit("ashby").admitted is True
    assert [call[2] for call in dispatch.calls] == ["lever", "ashby"]
    # Busy provider deadline remains due so it can run once outstanding clears.
    assert controller.next_admission_at("greenhouse") == 10.0


@pytest.mark.parametrize(
    "work,reason",
    [
        (ProviderOutstandingWork(has_active_claim=True), "outstanding_active_claim"),
        (ProviderOutstandingWork(has_running_run=True), "outstanding_running_run"),
        (ProviderOutstandingWork(has_live_lease=True), "outstanding_live_lease"),
    ],
)
def test_provider_admission_checks_all_outstanding_states(work, reason):
    clock = _Clock()
    dispatch = _FakeDispatch()
    controller = ProviderAdmissionController(
        config=_config(),
        outstanding_checker=_Outstanding(work),
        dispatch_service=dispatch,
        publisher=object(),
        monotonic=clock,
    )
    controller.cold_start(0.0)
    clock.now = 50.0
    outcome = controller.admit("ashby")
    assert outcome.admitted is False
    assert outcome.skip_reason == reason
    assert dispatch.calls == []


def test_provider_admission_database_failure_skips_sanitized_and_paces_next_attempt():
    clock = _Clock()
    dispatch = _FakeDispatch(error=RuntimeError("secret-claim-token-xyz"))

    class BrokenChecker:
        def check(self, provider):
            raise RuntimeError("raw db exception with secret-token")

    controller = ProviderAdmissionController(
        config=_config(),
        outstanding_checker=BrokenChecker(),
        dispatch_service=dispatch,
        publisher=object(),
        monotonic=clock,
    )
    controller.cold_start(0.0)
    clock.now = 50.0
    outcome = controller.admit("greenhouse")
    assert outcome.admitted is False
    assert outcome.skip_reason == "outstanding_check_failed"
    assert dispatch.calls == []

    controller._outstanding_checker = _Outstanding()
    clock.now = 50.0
    outcome = controller.admit("greenhouse")
    assert outcome.admitted is True
    assert outcome.error == "DispatchCycleFailed"
    assert controller.next_admission_at("greenhouse") == 60.0


def test_provider_admission_logs_are_sanitized(caplog):
    clock = _Clock()
    secret = "claim-token-super-secret-value"
    dispatch = _FakeDispatch(error=RuntimeError(f"failed with {secret}"))
    controller = ProviderAdmissionController(
        config=_config(),
        outstanding_checker=_Outstanding(),
        dispatch_service=dispatch,
        publisher=object(),
        monotonic=clock,
    )
    controller.cold_start(0.0)
    clock.now = 50.0
    with caplog.at_level(logging.INFO, logger="app.services.discovery_scheduler"):
        controller.admit("greenhouse")
    text = "\n".join(record.getMessage() for record in caplog.records)
    assert secret not in text
    assert "provider=greenhouse" in text
    assert "error=RuntimeError" in text


# ---------------------------------------------------------------------------
# Runtime lifecycle
# ---------------------------------------------------------------------------


def _runtime(
    *,
    config=None,
    dispatch=None,
    reconciliation=None,
    lock=None,
    startup=None,
    publisher=None,
    monotonic=time.monotonic,
):
    config = config or _config()
    dispatch = dispatch or _FakeDispatch()
    reconciliation = reconciliation or _FakeReconciliation()
    lock = lock or _FakeLock()
    startup = startup or _Startup()
    publisher = publisher or object()
    runtime = DiscoverySchedulerRuntime(
        config=config,
        session_factory=lambda: None,
        dispatch_service=dispatch,
        publisher=publisher,
        reconciliation_service=reconciliation,
        lock=lock,
        admission_controller=ProviderAdmissionController(
            config=config,
            outstanding_checker=_Outstanding(),
            dispatch_service=dispatch,
            publisher=publisher,
            monotonic=monotonic,
        ),
        startup_checker=startup,
        monotonic=monotonic,
    )
    runtime._database_now = lambda: datetime(2026, 12, 31, tzinfo=timezone.utc)
    return runtime, dispatch, reconciliation, lock, startup


def test_runtime_cleans_shutdown_releases_lock_and_is_interruptible():
    config = _config(
        tick_interval_seconds=0.02,
        reconciliation_interval_seconds=0.02,
        lock_health_check_interval_seconds=0.05,
        shutdown_timeout_seconds=1.0,
        provider_admission_intervals={
            "greenhouse": 0.01,
            "lever": 0.01,
            "ashby": 0.01,
        },
    )
    runtime, dispatch, reconciliation, lock, startup = _runtime(config=config)
    result = {}

    def run():
        result["value"] = runtime.run()

    thread = threading.Thread(target=run)
    thread.start()
    assert dispatch.started.wait(timeout=3.0)
    assert reconciliation.started.wait(timeout=3.0)
    started = time.monotonic()
    runtime.request_shutdown()
    thread.join(timeout=3.0)
    assert not thread.is_alive()
    assert time.monotonic() - started < 1.0
    value = result["value"]
    assert value.reason is SchedulerStopReason.SHUTDOWN
    assert value.exit_code == 0
    assert lock.acquire_calls == 1
    assert lock.release_calls == 1
    assert lock.abandon_calls == 0
    assert startup.calls == 1


def test_runtime_startup_failure_never_acquires_lock_or_dispatches():
    runtime, dispatch, reconciliation, lock, _ = _runtime(
        startup=_Startup(error=SchedulerStartupError("broker_unavailable"))
    )
    result = runtime.run()
    assert result.reason is SchedulerStopReason.STARTUP_FAILED
    assert result.exit_code == 1
    assert result.detail == "broker_unavailable"
    assert lock.acquire_calls == 0
    assert dispatch.calls == []
    assert reconciliation.calls == 0


def test_runtime_lock_denied_fails_closed_without_scheduling():
    runtime, dispatch, reconciliation, lock, _ = _runtime(
        lock=_FakeLock(acquire_result=False)
    )
    result = runtime.run()
    assert result.reason is SchedulerStopReason.LOCK_UNAVAILABLE
    assert result.exit_code == 1
    assert dispatch.calls == []
    assert reconciliation.calls == 0
    assert lock.release_calls == 0


def test_runtime_lock_loss_stops_scheduling_and_never_releases():
    config = _config(
        tick_interval_seconds=0.02,
        reconciliation_interval_seconds=100.0,
        lock_health_check_interval_seconds=0.03,
        provider_admission_intervals={
            "greenhouse": 0.01,
            "lever": 0.01,
            "ashby": 0.01,
        },
    )
    lock = _FakeLock(verify_sequence=[True, True, False])
    runtime, dispatch, _, lock, _ = _runtime(config=config, lock=lock)
    result = runtime.run()
    assert result.reason is SchedulerStopReason.LOCK_LOST
    assert result.exit_code == 1
    assert lock.mark_lost_calls == 1
    assert lock.release_calls == 0
    assert lock.abandon_calls == 0
    assert len(dispatch.calls) <= 1


def test_runtime_prevents_overlapping_dispatch_and_reconciliation_cycles():
    config = _config(
        tick_interval_seconds=0.01,
        reconciliation_interval_seconds=0.01,
        lock_health_check_interval_seconds=0.05,
        shutdown_timeout_seconds=1.0,
        provider_admission_intervals={
            "greenhouse": 0.01,
            "lever": 0.01,
            "ashby": 0.01,
        },
    )
    dispatch = _FakeDispatch()
    dispatch.release.clear()
    reconciliation = _FakeReconciliation()
    reconciliation.release.clear()
    runtime, _, _, lock, _ = _runtime(
        config=config, dispatch=dispatch, reconciliation=reconciliation
    )
    result = {}
    thread = threading.Thread(target=lambda: result.setdefault("value", runtime.run()))
    thread.start()
    try:
        assert reconciliation.started.wait(timeout=3.0)
        time.sleep(0.15)
        assert reconciliation.max_active == 1
        assert reconciliation.active == 1
        assert reconciliation.calls == 1
        assert dispatch.calls == []
        reconciliation.release.set()
        assert dispatch.started.wait(timeout=3.0)
        time.sleep(0.15)
        assert dispatch.max_active == 1
        assert dispatch.active == 1
        assert len(dispatch.calls) == 1
        dispatch.release.set()
        runtime.request_shutdown()
        thread.join(timeout=3.0)
        assert not thread.is_alive()
        assert result["value"].exit_code == 0
        assert lock.release_calls == 1
    finally:
        dispatch.release.set()
        reconciliation.release.set()
        runtime.request_shutdown()
        thread.join(timeout=3.0)


def test_runtime_shutdown_timeout_abandons_lock_and_fails_closed():
    config = _config(
        tick_interval_seconds=0.01,
        reconciliation_interval_seconds=100.0,
        lock_health_check_interval_seconds=0.05,
        shutdown_timeout_seconds=0.05,
        provider_admission_intervals={
            "greenhouse": 0.005,
            "lever": 0.005,
            "ashby": 0.005,
        },
    )
    dispatch = _FakeDispatch()
    dispatch.release.clear()
    runtime, _, _, lock, _ = _runtime(config=config, dispatch=dispatch)
    result = {}
    thread = threading.Thread(target=lambda: result.setdefault("value", runtime.run()))
    thread.start()
    assert dispatch.started.wait(timeout=3.0)
    runtime.request_shutdown()
    thread.join(timeout=3.0)
    assert not thread.is_alive()
    value = result["value"]
    assert value.reason is SchedulerStopReason.SHUTDOWN_TIMEOUT
    assert value.exit_code == 1
    assert value.safe_to_dispose is False
    assert lock.abandon_calls == 1
    assert lock.release_calls == 0
    dispatch.release.set()


# ---------------------------------------------------------------------------
# Reconciliation pagination and cooperation
# ---------------------------------------------------------------------------


def _pagination_runtime(service, *, batch_limit=100, database_now=None):
    config = _config(reconciliation_batch_limit=batch_limit)
    runtime, _, _, _, _ = _runtime(
        config=config, reconciliation=service
    )
    clock = [database_now or datetime(2026, 12, 31, tzinfo=timezone.utc)]
    runtime._database_now = lambda: clock[0]
    return runtime, clock


def test_reconciliation_deferred_pages_do_not_starve_later_expired_runs():
    candidates = (
        _candidates(100, disposition="deferred", start_index=0)
        + _candidates(100, disposition="deferred", start_index=100)
        + _candidates(5, disposition="reconciled", start_index=200)
    )
    service = _PaginatedReconciliation(candidates)
    runtime, _ = _pagination_runtime(service, batch_limit=100)

    for _ in range(2):
        runtime._reconciliation_cycle()
        assert runtime._reconcile_cursor is not None
    assert len(service.processed) == 200

    runtime._reconciliation_cycle()
    assert len(service.processed) == 205
    # The later reconciled runs were reached and the sweep reset.
    assert service.processed[-5:] == [uuid.UUID(int=i + 1) for i in range(200, 205)]
    assert runtime._reconcile_cursor is None
    assert runtime._reconcile_cutoff is None


def test_reconciliation_cursor_state_advances_across_scheduler_ticks():
    candidates = _candidates(250, disposition="deferred")
    service = _PaginatedReconciliation(candidates)
    runtime, _ = _pagination_runtime(service, batch_limit=100)

    runtime._reconciliation_cycle()
    first_cursor = runtime._reconcile_cursor
    first_cutoff = runtime._reconcile_cutoff
    assert first_cursor == DiscoveryRunReconciliationCursor(
        started_at=candidates[99][0], run_id=candidates[99][1]
    )
    assert first_cutoff is not None

    runtime._reconciliation_cycle()
    second_cursor = runtime._reconcile_cursor
    assert second_cursor == DiscoveryRunReconciliationCursor(
        started_at=candidates[199][0], run_id=candidates[199][1]
    )
    assert second_cursor != first_cursor
    # Second page used the first page's cursor and the identical cutoff.
    assert service.calls[1].cursor == first_cursor
    assert service.calls[1].stale_before == first_cutoff
    assert service.calls[0].stale_before == first_cutoff


def test_reconciliation_full_final_page_requires_one_final_empty_page():
    candidates = _candidates(200, disposition="deferred")
    service = _PaginatedReconciliation(candidates)
    runtime, _ = _pagination_runtime(service, batch_limit=100)

    runtime._reconciliation_cycle()
    assert runtime._reconcile_cursor == DiscoveryRunReconciliationCursor(
        started_at=candidates[99][0], run_id=candidates[99][1]
    )
    runtime._reconciliation_cycle()
    # Exact multiple: the second full page still preserves its cursor.
    assert runtime._reconcile_cursor == DiscoveryRunReconciliationCursor(
        started_at=candidates[199][0], run_id=candidates[199][1]
    )

    runtime._reconciliation_cycle()  # final empty page
    assert service.calls[-1].cursor == DiscoveryRunReconciliationCursor(
        started_at=candidates[199][0], run_id=candidates[199][1]
    )
    assert runtime._reconcile_cursor is None
    assert runtime._reconcile_cutoff is None
    assert len(service.calls) == 3


def test_reconciliation_empty_page_resets_state_and_uses_fresh_cutoff():
    service = _PaginatedReconciliation([])
    runtime, clock = _pagination_runtime(service, batch_limit=10)
    runtime._reconcile_cursor = DiscoveryRunReconciliationCursor(
        started_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        run_id=uuid.uuid4(),
    )
    runtime._reconcile_cutoff = datetime(
        2026, 12, 31, 23, 0, tzinfo=timezone.utc
    )

    runtime._reconciliation_cycle()
    assert runtime._reconcile_cursor is None
    assert runtime._reconcile_cutoff is None
    assert service.calls[-1].cursor is not None

    clock[0] = clock[0] + timedelta(hours=1)
    runtime._reconciliation_cycle()
    assert service.calls[-1].cursor is None
    assert service.calls[-1].stale_before == clock[0] - timedelta(seconds=300)


def test_reconciliation_deferred_candidates_advance_cursor():
    candidates = _candidates(100, disposition="deferred")
    service = _PaginatedReconciliation(candidates)
    runtime, _ = _pagination_runtime(service, batch_limit=100)

    runtime._reconciliation_cycle()
    assert runtime._reconcile_cursor is not None
    assert runtime._reconcile_cursor.run_id == candidates[-1][1]
    assert runtime._reconcile_cutoff is not None


def test_reconciliation_failed_page_does_not_advance_or_reset_cursor():
    candidates = _candidates(250, disposition="deferred")
    service = _PaginatedReconciliation(candidates, error_on_calls={2})
    runtime, _ = _pagination_runtime(service, batch_limit=100)

    runtime._reconciliation_cycle()
    saved_cursor = runtime._reconcile_cursor
    saved_cutoff = runtime._reconcile_cutoff
    assert saved_cursor is not None and saved_cutoff is not None

    with pytest.raises(RuntimeError):
        runtime._reconciliation_cycle()
    assert runtime._reconcile_cursor == saved_cursor
    assert runtime._reconcile_cutoff == saved_cutoff

    # Retrying the same tick/page advances only after a usable summary.
    runtime._reconciliation_cycle()
    assert service.calls[-1].cursor == saved_cursor
    assert service.calls[-1].stale_before == saved_cutoff
    assert runtime._reconcile_cursor != saved_cursor


def test_reconciliation_first_page_failure_does_not_establish_state():
    candidates = _candidates(100, disposition="deferred")
    service = _PaginatedReconciliation(candidates, error_on_calls={1})
    runtime, _ = _pagination_runtime(service, batch_limit=100)

    with pytest.raises(RuntimeError):
        runtime._reconciliation_cycle()
    assert runtime._reconcile_cursor is None
    assert runtime._reconcile_cutoff is None


def test_reconciliation_single_tick_never_exceeds_batch_limit_or_loops():
    candidates = _candidates(250, disposition="deferred")
    service = _PaginatedReconciliation(candidates)
    runtime, _ = _pagination_runtime(service, batch_limit=50)

    for tick in range(1, 4):
        before = len(service.calls)
        runtime._reconciliation_cycle()
        assert len(service.calls) - before == 1
        assert service.calls[-1].limit == 50
    assert all(call.limit == 50 for call in service.calls)
    assert len(service.processed) == 150


def test_provider_admission_guard_blocks_dispatch_after_ownership_loss():
    clock = _Clock()
    dispatch = _FakeDispatch()
    allowed = [True]

    controller = ProviderAdmissionController(
        config=_config(),
        outstanding_checker=_Outstanding(),
        dispatch_service=dispatch,
        publisher=object(),
        monotonic=clock,
        dispatch_guard=lambda: allowed[0],
    )
    controller.cold_start(0.0)
    clock.now = 100.0
    allowed[0] = False
    outcome = controller.admit("greenhouse")
    assert outcome.admitted is False
    assert outcome.skip_reason == "ownership_lost"
    assert dispatch.calls == []


def test_shutdown_requested_during_outstanding_check_rejects_admission_without_dispatch():
    outstanding_started = threading.Event()
    release_outstanding = threading.Event()

    class BlockingOutstanding:
        def check(self, provider):
            outstanding_started.set()
            assert release_outstanding.wait(timeout=5.0)
            return ProviderOutstandingWork()

    config = _config(
        tick_interval_seconds=0.02,
        reconciliation_interval_seconds=100.0,
        lock_health_check_interval_seconds=0.05,
        shutdown_timeout_seconds=1.0,
        provider_admission_intervals={
            "greenhouse": 0.01,
            "lever": 0.01,
            "ashby": 0.01,
        },
    )
    dispatch = _FakeDispatch()
    outcomes = []

    class RecordingAdmissionController(ProviderAdmissionController):
        def admit(self, provider):
            outcome = super().admit(provider)
            outcomes.append(outcome)
            return outcome

    controller = RecordingAdmissionController(
        config=config,
        outstanding_checker=BlockingOutstanding(),
        dispatch_service=dispatch,
        publisher=object(),
    )
    lock = _FakeLock()
    runtime = DiscoverySchedulerRuntime(
        config=config,
        session_factory=lambda: None,
        dispatch_service=dispatch,
        publisher=object(),
        reconciliation_service=_FakeReconciliation(),
        lock=lock,
        admission_controller=controller,
        startup_checker=_Startup(),
    )
    runtime._database_now = lambda: datetime(2026, 12, 31, tzinfo=timezone.utc)
    result = {}
    thread = threading.Thread(target=lambda: result.setdefault("value", runtime.run()))
    thread.start()
    try:
        assert outstanding_started.wait(timeout=3.0)
        runtime.request_shutdown()
        release_outstanding.set()
        thread.join(timeout=3.0)
        assert not thread.is_alive()
    finally:
        release_outstanding.set()
        runtime.request_shutdown()
        thread.join(timeout=3.0)

    assert dispatch.calls == []
    assert all(outcome.admitted is False for outcome in outcomes)
    shutdown_outcomes = [
        outcome
        for outcome in outcomes
        if outcome.skip_reason == "shutdown_requested"
    ]
    assert len(shutdown_outcomes) == 1
    assert shutdown_outcomes[0].admitted is False
    value = result["value"]
    assert value.reason is SchedulerStopReason.SHUTDOWN
    assert value.safe_to_dispose is True
    assert lock.mark_lost_calls == 0


# ---------------------------------------------------------------------------
# Advisory-lock driver parameters and fail-closed behavior
# ---------------------------------------------------------------------------


def test_scheduler_lock_connect_args_are_driver_specific_and_bounded():
    args = scheduler_lock_module._pg_connect_args("postgresql+psycopg2", 7)
    assert args["connect_timeout"] == 7
    assert args["keepalives"] == 1
    assert args["keepalives_idle"] == (
        scheduler_lock_module.SCHEDULER_LOCK_KEEPALIVES_IDLE_SECONDS
    )
    assert args["keepalives_interval"] == (
        scheduler_lock_module.SCHEDULER_LOCK_KEEPALIVES_INTERVAL_SECONDS
    )
    assert args["keepalives_count"] == (
        scheduler_lock_module.SCHEDULER_LOCK_KEEPALIVES_COUNT
    )
    assert args["tcp_user_timeout"] == (
        scheduler_lock_module.SCHEDULER_LOCK_TCP_USER_TIMEOUT_MS
    )
    assert "statement_timeout=5000" in args["options"]
    assert "lock_timeout=2000" in args["options"]
    assert scheduler_lock_module._pg_connect_args("postgresql", 7) == args
    assert scheduler_lock_module._pg_connect_args("postgresql+psycopg", 7) == args
    assert scheduler_lock_module._pg_connect_args("postgresql+pg8000", 7) == {
        "timeout": 7
    }


def test_scheduler_lock_engine_uses_only_dedicated_connection_bounds(monkeypatch):
    captured = {}

    def fake_create_engine(url, **kwargs):
        captured["url"] = url
        captured.update(kwargs)
        return SimpleNamespace(dispose=lambda: None)

    monkeypatch.setattr(scheduler_lock_module, "create_engine", fake_create_engine)
    lock = SchedulerAdvisoryLock(
        "postgresql+psycopg2://user:pass@localhost/db",
        connect_timeout_seconds=9,
    )
    lock._create_engine()
    assert captured["poolclass"].__name__ == "NullPool"
    assert captured["isolation_level"] == "AUTOCOMMIT"
    assert captured["connect_args"]["connect_timeout"] == 9
    assert captured["connect_args"]["keepalives"] == 1
    assert captured["connect_args"]["tcp_user_timeout"] == (
        scheduler_lock_module.SCHEDULER_LOCK_TCP_USER_TIMEOUT_MS
    )


def test_scheduler_lock_verify_alive_fails_closed_without_reconnect(monkeypatch):
    lock = SchedulerAdvisoryLock(
        "postgresql+psycopg2://user:pass@localhost/db"
    )
    calls = []

    class BrokenConnection:
        def execute(self, statement):
            calls.append(str(statement))
            raise RuntimeError("connection lost")

    lock.state = SchedulerLockState.HELD
    lock._connection = BrokenConnection()
    lock._backend_pid = 123
    create_calls = []
    monkeypatch.setattr(
        lock, "_create_engine", lambda: create_calls.append(1)
    )

    assert lock.verify_alive() is False
    assert lock.state is SchedulerLockState.LOST
    assert lock._connection is None
    assert lock.verify_alive() is False
    assert lock.release() is False
    assert create_calls == []
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# Provider-scoped dispatch selection (SQLite functional)
# ---------------------------------------------------------------------------


@pytest.fixture
def session_factory(db_session):
    return sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


def _dispatch_service(session_factory) -> SourceDispatchService:
    return SourceDispatchService(
        session_factory,
        reservation_ttl_seconds=300,
        delivery_ttl_seconds=600,
        publish_attempt_budget_seconds=30,
        max_dispatch_limit=10,
        statement_timeout_ms=5000,
        lock_timeout_ms=5000,
        dispatcher_id="scheduler-test-dispatcher",
    )


def _seed_source(db_session, *, provider: str, board: str) -> JobSource:
    source = JobSource(
        ats_provider=provider,
        api_region="global",
        board_identifier=board,
        company_name=f"{board} Corp",
        is_active=True,
        failure_count=0,
        dispatch_eligible_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    db_session.add(source)
    db_session.commit()
    return source


class _Publisher:
    def __init__(self) -> None:
        self.claims = []

    def publish(self, claim):
        self.claims.append(claim)
        return PublishOutcome.accepted()


def test_provider_scoped_claim_next_selects_only_requested_provider(
    db_session, session_factory
):
    greenhouse = _seed_source(db_session, provider="greenhouse", board="gh-board")
    lever = _seed_source(db_session, provider="lever", board="lever-board")
    service = _dispatch_service(session_factory)

    outcome = service.claim_next(provider=" lever ")
    assert outcome.status == "claimed"
    assert outcome.claim is not None
    assert outcome.claim.source_id == lever.id
    assert outcome.claim.ats_provider == "lever"
    assert outcome.claim.source_id != greenhouse.id


def test_provider_scoped_claim_next_does_not_fall_back_to_other_providers(
    db_session, session_factory
):
    _seed_source(db_session, provider="greenhouse", board="gh-board")
    service = _dispatch_service(session_factory)
    outcome = service.claim_next(provider="ashby")
    assert outcome.status == "none"
    assert outcome.claim is None


def test_provider_scoped_dispatch_batch_and_invalid_provider(
    db_session, session_factory
):
    _seed_source(db_session, provider="greenhouse", board="gh-board")
    ashby = _seed_source(db_session, provider="ashby", board="ashby-board")
    service = _dispatch_service(session_factory)
    publisher = _Publisher()

    summary = service.dispatch_batch(1, publisher, provider="ASHBY")
    assert summary.claimed_count == 1
    assert summary.stopped_reason is None
    assert [claim.source_id for claim in publisher.claims] == [ashby.id]
    assert publisher.claims[0].ats_provider == "ashby"

    with pytest.raises(ValueError):
        service.claim_next(provider="  ")
    with pytest.raises(ValueError):
        service.dispatch_batch(1, publisher, provider="")
    with pytest.raises(ValueError):
        service.claim_next(provider=123)


# ---------------------------------------------------------------------------
# CLI lifecycle and sanitization
# ---------------------------------------------------------------------------


def test_scheduler_cli_rejects_unexpected_arguments(capsys):
    assert run_scheduler.main(["unexpected"]) == run_scheduler.EXIT_ARGUMENT_ERROR
    captured = capsys.readouterr()
    assert "unexpected scheduler arguments" in captured.err


def _fake_cli_deps(
    *, config_cls=None, runtime_cls=None, engine=None, dispose_error=None
):
    engine = engine or SimpleNamespace(disposed=0)

    def dispose():
        engine.disposed += 1
        if dispose_error is not None:
            raise dispose_error

    engine.dispose = dispose
    return SimpleNamespace(
        settings=SimpleNamespace(DATABASE_URL="postgresql+psycopg2://x/y"),
        engine=engine,
        session_factory=lambda: None,
        service_factory=lambda session_factory: object(),
        publisher_cls=lambda celery_app: object(),
        celery_app=object(),
        reconciliation_service_cls=lambda *, session_factory: object(),
        lock_cls=lambda url: object(),
        config_cls=config_cls or SimpleNamespace(from_settings=lambda: _config()),
        runtime_cls=runtime_cls or _CleanRuntime,
    )


class _CleanRuntime:
    def __init__(self, **kwargs):
        self.kwargs = kwargs

    def run(self):
        return SchedulerRunResult(
            reason=SchedulerStopReason.SHUTDOWN, exit_code=0
        )


def test_scheduler_cli_invalid_config_exits_2_and_disposes_engine(capsys):
    class InvalidConfig:
        @staticmethod
        def from_settings():
            raise ValueError("bad config with secret")

    deps = _fake_cli_deps(config_cls=InvalidConfig)
    code = run_scheduler.main([], dependencies_loader=lambda: deps)
    assert code == run_scheduler.EXIT_ARGUMENT_ERROR
    assert deps.engine.disposed == 1
    captured = capsys.readouterr()
    assert "invalid discovery scheduler configuration" in captured.err
    assert "secret" not in captured.err


def test_scheduler_cli_clean_shutdown_returns_runtime_exit_code_and_disposes():
    observed = {}

    class CleanRuntime:
        def __init__(self, **kwargs):
            pass

        def run(self):
            result = SchedulerRunResult(
                reason=SchedulerStopReason.SHUTDOWN,
                exit_code=0,
                safe_to_dispose=True,
            )
            observed["safe_to_dispose"] = result.safe_to_dispose
            return result

    deps = _fake_cli_deps(runtime_cls=CleanRuntime)
    code = run_scheduler.main([], dependencies_loader=lambda: deps)
    assert code == 0
    assert observed["safe_to_dispose"] is True
    assert deps.engine.disposed == 1


@pytest.mark.parametrize(
    "reason",
    [SchedulerStopReason.LOCK_LOST, SchedulerStopReason.SHUTDOWN_TIMEOUT],
)
def test_scheduler_cli_skips_disposal_when_runtime_result_unsafe(reason):
    class UnsafeRuntime:
        def __init__(self, **kwargs):
            pass

        def run(self):
            return SchedulerRunResult(
                reason=reason,
                exit_code=1,
                safe_to_dispose=False,
            )

    deps = _fake_cli_deps(runtime_cls=UnsafeRuntime)
    code = run_scheduler.main([], dependencies_loader=lambda: deps)
    assert code == 1
    assert deps.engine.disposed == 0


def test_scheduler_cli_cleanup_failure_does_not_replace_original_failure(capsys):
    class FailingRuntime:
        def __init__(self, **kwargs):
            pass

        def run(self):
            raise RuntimeError("original failure reason")

    deps = _fake_cli_deps(
        runtime_cls=FailingRuntime,
        dispose_error=RuntimeError("cleanup failure"),
    )
    code = run_scheduler.main([], dependencies_loader=lambda: deps)
    assert code == run_scheduler.EXIT_FAILURE
    assert deps.engine.disposed == 1
    captured = capsys.readouterr()
    assert "discovery scheduler failed unexpectedly" in captured.err
    assert "primary outcome was preserved" in captured.err
    assert "original failure reason" not in captured.err


def test_scheduler_cli_lock_failure_exit_is_propagated_and_sanitized(capsys):
    class FailingRuntime:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def run(self):
            raise RuntimeError("raw-secret-token")

    deps = _fake_cli_deps(runtime_cls=FailingRuntime)
    code = run_scheduler.main([], dependencies_loader=lambda: deps)
    assert code == run_scheduler.EXIT_FAILURE
    assert deps.engine.disposed == 1
    captured = capsys.readouterr()
    assert "raw-secret-token" not in captured.err + captured.out


def test_advisory_lock_stable_key_is_constant_not_python_hash():
    assert SCHEDULER_ADVISORY_LOCK_NAME == (
        "jobsprint:discovery-scheduler:advisory-lock:v1"
    )
    assert SCHEDULER_ADVISORY_LOCK_KEY == -4453376908966434983
    assert SCHEDULER_ADVISORY_LOCK_KEY != hash(SCHEDULER_ADVISORY_LOCK_NAME)
