"""Real PostgreSQL tests for the WP3 scheduler singleton and admission rules."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import threading
import time
import uuid

import pytest
from sqlalchemy import create_engine, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceDispatchClaim,
    SourceExecutionLease,
)
from app.services.discovery_scheduler import (
    DiscoverySchedulerRuntime,
    ProviderAdmissionController,
    ProviderOutstandingWorkChecker,
    SchedulerConfig,
    SchedulerStopReason,
)
from app.services.scheduler_lock import (
    SCHEDULER_ADVISORY_LOCK_KEY,
    SchedulerAdvisoryLock,
    SchedulerLockError,
    SchedulerLockState,
)
from app.services.source_dispatch_service import (
    PublishOutcome,
    SourceDispatchService,
)

pytestmark = pytest.mark.pg


def _test_database_url(pg_test_session_factory) -> str:
    raw = os.getenv("JOBSPRINT_TEST_DATABASE_URL", "").strip()
    if raw:
        return raw
    bind = pg_test_session_factory.kw["bind"]
    return bind.url.render_as_string(hide_password=False)


def _terminate_backend(url: str, pid: int) -> None:
    engine = create_engine(
        make_url(url),
        poolclass=NullPool,
        isolation_level="AUTOCOMMIT",
    )
    try:
        with engine.connect() as connection:
            connection.execute(
                text("SELECT pg_terminate_backend(:pid)"), {"pid": pid}
            )
    finally:
        engine.dispose()


def _lock_exists(url: str, key: int) -> bool:
    engine = create_engine(
        make_url(url),
        poolclass=NullPool,
        isolation_level="AUTOCOMMIT",
    )
    try:
        with engine.connect() as connection:
            row = connection.execute(
                text(
                    "SELECT 1 FROM pg_locks "
                    "WHERE locktype = 'advisory' AND granted "
                    "AND objid = :objid"
                ),
                {"objid": key & 0xFFFFFFFF},
            ).first()
            return row is not None
    finally:
        engine.dispose()


def _wait_for(predicate, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not reached before timeout")


def test_advisory_lock_identity_denial_and_release(pg_test_session_factory):
    url = _test_database_url(pg_test_session_factory)
    first = SchedulerAdvisoryLock(url)
    second = SchedulerAdvisoryLock(url)
    try:
        assert first.acquire() is True
        assert first.state is SchedulerLockState.HELD
        assert first.backend_pid is not None
        assert first.key == SCHEDULER_ADVISORY_LOCK_KEY
        assert second.acquire() is False
        assert second.state is SchedulerLockState.NOT_HELD
        assert first.verify_alive() is True

        # Normal application-style pool works independently.
        session = pg_test_session_factory()
        try:
            with session.begin():
                assert session.execute(text("SELECT 1")).scalar_one() == 1
        finally:
            session.close()

        assert first.release() is True
        assert first.state is SchedulerLockState.RELEASED
        assert second.acquire() is True
        assert second.release() is True
    finally:
        first.force_close()
        second.force_close()


def test_scheduler_lock_dedicated_connection_applies_server_side_timeouts(
    pg_test_session_factory,
):
    url = _test_database_url(pg_test_session_factory)
    lock = SchedulerAdvisoryLock(url)
    try:
        assert lock.acquire() is True
        statement_timeout = lock._connection.execute(
            text("SHOW statement_timeout")
        ).scalar_one()
        lock_timeout = lock._connection.execute(
            text("SHOW lock_timeout")
        ).scalar_one()
        assert statement_timeout == "5s"
        assert lock_timeout == "2s"

        # The normal application pool is configured independently.
        session = pg_test_session_factory()
        try:
            with session.begin():
                assert (
                    session.execute(text("SHOW statement_timeout")).scalar_one()
                    == "0"
                )
                assert session.execute(text("SELECT 1")).scalar_one() == 1
        finally:
            session.close()
    finally:
        lock.force_close()


def test_mandatory_lock_connection_termination_detected_without_reconnect(
    pg_test_session_factory,
):
    url = _test_database_url(pg_test_session_factory)
    lock = SchedulerAdvisoryLock(url)
    assert lock.acquire() is True
    pid = lock.backend_pid
    assert pid is not None
    second = SchedulerAdvisoryLock(url)
    assert second.acquire() is False

    # Normal pool connection remains operational before and after termination.
    session = pg_test_session_factory()
    try:
        with session.begin():
            assert session.execute(text("SELECT 1")).scalar_one() == 1
    finally:
        session.close()

    _terminate_backend(url, pid)
    detection_started = time.monotonic()
    _wait_for(lambda: lock.verify_alive() is False, timeout=5.0)
    detection_elapsed = time.monotonic() - detection_started
    # This condition is a terminated backend (immediate socket close), not a
    # blackholed network path; detection still stays within the bounded
    # health-query window.
    assert detection_elapsed < 5.0
    assert lock.state is SchedulerLockState.LOST
    # Verification never reconnects or re-acquires after loss.
    assert lock.verify_alive() is False
    assert lock.backend_pid is None
    assert lock.release() is False
    with pytest.raises(SchedulerLockError):
        lock.acquire()

    # The dead backend no longer holds the lock, so a new process can own it.
    replacement = SchedulerAdvisoryLock(url)
    try:
        assert replacement.acquire() is True
        assert replacement.backend_pid != pid
        assert lock.state is SchedulerLockState.LOST
        assert lock._connection is None
    finally:
        replacement.force_close()

    # Normal pool stays operational after lock-connection termination.
    session = pg_test_session_factory()
    try:
        with session.begin():
            assert session.execute(text("SELECT 1")).scalar_one() == 1
    finally:
        session.close()
    lock.force_close()


def test_scheduler_runtime_detects_lock_loss_exits_and_stops_dispatch(
    pg_test_session_factory,
):
    url = _test_database_url(pg_test_session_factory)
    lock = SchedulerAdvisoryLock(url)

    dispatched = []

    class Dispatch:
        def dispatch_batch(self, limit, publisher, *, provider=None):
            dispatched.append(provider)
            return type(
                "Summary", (), {"claimed_count": 0, "stopped_reason": None}
            )()

    class Reconciliation:
        def reconcile_stale_runs(self, *, stale_before, limit):
            return type(
                "Summary",
                (),
                {
                    "candidate_count": 0,
                    "reconciled_count": 0,
                    "deferred_count": 0,
                    "skipped_count": 0,
                    "failed_count": 0,
                },
            )()

    class Startup:
        def verify(self):
            return "0009"

    config = SchedulerConfig(
        tick_interval_seconds=0.05,
        reconciliation_interval_seconds=100.0,
        reconciliation_batch_limit=10,
        reconciliation_stale_seconds=300.0,
        lock_health_check_interval_seconds=0.03,
        shutdown_timeout_seconds=1.0,
        provider_admission_intervals={
            "greenhouse": 5.0,
            "lever": 5.0,
            "ashby": 5.0,
        },
    )
    runtime = DiscoverySchedulerRuntime(
        config=config,
        session_factory=pg_test_session_factory,
        dispatch_service=Dispatch(),
        publisher=object(),
        reconciliation_service=Reconciliation(),
        lock=lock,
        startup_checker=Startup(),
    )
    result = {}

    def run():
        result["value"] = runtime.run()

    thread = threading.Thread(target=run)
    thread.start()
    _wait_for(lambda: lock.state is SchedulerLockState.HELD)
    pid = lock.backend_pid
    assert pid is not None
    assert lock.verify_alive() is True

    _terminate_backend(url, pid)
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    value = result["value"]
    assert value.reason is SchedulerStopReason.LOCK_LOST
    assert value.exit_code == 1
    assert value.safe_to_dispose is False
    assert lock.state is SchedulerLockState.LOST
    assert dispatched == []

    # Runtime must never reconnect and continue scheduling under a new lock.
    assert lock.verify_alive() is False
    assert lock._connection is None
    replacement = SchedulerAdvisoryLock(url)
    try:
        assert replacement.acquire() is True
    finally:
        replacement.force_close()
    lock.force_close()


def _pg_seed_source(pg_test_session_factory, *, provider: str, board: str) -> uuid.UUID:
    session = pg_test_session_factory()
    try:
        with session.begin():
            source = JobSource(
                ats_provider=provider,
                api_region="global",
                board_identifier=board,
                company_name=f"{board} Corp",
                is_active=True,
                failure_count=0,
                dispatch_eligible_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            session.add(source)
            session.flush()
            return source.id
    finally:
        session.close()


def _pg_insert_claim(
    pg_test_session_factory,
    source_id: uuid.UUID,
    *,
    state: str = "active",
    expires_delta: timedelta = timedelta(minutes=5),
) -> None:
    now = datetime.now(timezone.utc)
    session = pg_test_session_factory()
    try:
        with session.begin():
            claim = SourceDispatchClaim(
                source_id=source_id,
                state=state,
                dispatcher_id="pg-test",
                claim_token="pg-test-secret-token",
                batch_id=uuid.uuid4(),
                dispatch_version=1,
                claimed_at=now - timedelta(seconds=1),
                reservation_expires_at=now + timedelta(minutes=1),
                authorization_expires_at=now + expires_delta,
                consumed_at=now if state == "consumed" else None,
                released_at=now if state == "released" else None,
            )
            session.add(claim)
    finally:
        session.close()


def _pg_insert_run(
    pg_test_session_factory, source_id: uuid.UUID, *, status: str = "running"
) -> None:
    session = pg_test_session_factory()
    try:
        with session.begin():
            session.add(
                DiscoveryRun(
                    batch_id=uuid.uuid4(),
                    source_id=source_id,
                    status=status,
                    started_at=datetime.now(timezone.utc),
                )
            )
    finally:
        session.close()


def _pg_set_lease(
    pg_test_session_factory,
    source_id: uuid.UUID,
    *,
    expires_delta: timedelta | None,
) -> None:
    now = datetime.now(timezone.utc)
    session = pg_test_session_factory()
    try:
        with session.begin():
            lease = session.execute(
                select(SourceExecutionLease).where(
                    SourceExecutionLease.source_id == source_id
                )
            ).scalar_one_or_none()
            if lease is None:
                lease = SourceExecutionLease(source_id=source_id)
                session.add(lease)
            if expires_delta is None:
                lease.worker_id = None
                lease.lease_token = None
                lease.lease_expires_at = None
                lease.heartbeat_at = None
            else:
                lease.worker_id = "pg-test-worker"
                lease.lease_token = "pg-test-secret-lease-token"
                lease.lease_expires_at = now + expires_delta
                lease.heartbeat_at = now
    finally:
        session.close()


def test_provider_outstanding_checker_claims_runs_and_leases(pg_test_session_factory):
    gh = _pg_seed_source(pg_test_session_factory, provider="greenhouse", board="gh")
    lv = _pg_seed_source(pg_test_session_factory, provider="lever", board="lv")
    ab = _pg_seed_source(pg_test_session_factory, provider="ashby", board="ab")
    checker = ProviderOutstandingWorkChecker(pg_test_session_factory)

    assert checker.check("greenhouse").has_outstanding is False

    _pg_insert_claim(pg_test_session_factory, gh, expires_delta=timedelta(minutes=5))
    _pg_insert_run(pg_test_session_factory, lv, status="running")
    _pg_set_lease(pg_test_session_factory, ab, expires_delta=timedelta(minutes=5))

    gh_result = checker.check("GREENHOUSE")
    assert gh_result.has_active_claim is True
    assert gh_result.has_running_run is False
    assert gh_result.has_live_lease is False
    assert gh_result.reason_code == "outstanding_active_claim"

    lv_result = checker.check("lever")
    assert lv_result.has_running_run is True
    assert lv_result.reason_code == "outstanding_running_run"

    ab_result = checker.check("ashby")
    assert ab_result.has_live_lease is True
    assert ab_result.reason_code == "outstanding_live_lease"

    # Expired claims/leases and non-running runs are not outstanding.
    session = pg_test_session_factory()
    try:
        with session.begin():
            session.execute(
                update(SourceDispatchClaim)
                .where(SourceDispatchClaim.source_id == gh)
                .values(
                    state="released",
                    released_at=datetime.now(timezone.utc),
                )
            )
            session.execute(
                update(DiscoveryRun)
                .where(DiscoveryRun.source_id == lv)
                .values(status="completed")
            )
    finally:
        session.close()
    _pg_set_lease(pg_test_session_factory, ab, expires_delta=timedelta(minutes=-5))

    assert checker.check("greenhouse").has_outstanding is False
    assert checker.check("lever").has_outstanding is False
    assert checker.check("ashby").has_outstanding is False


def _pg_dispatch_service(pg_test_session_factory, dispatcher_id: str):
    return SourceDispatchService(
        pg_test_session_factory,
        reservation_ttl_seconds=300,
        delivery_ttl_seconds=600,
        publish_attempt_budget_seconds=30,
        max_dispatch_limit=10,
        statement_timeout_ms=5000,
        lock_timeout_ms=5000,
        dispatcher_id=dispatcher_id,
    )


class _FakePublisher:
    def __init__(self) -> None:
        self.claims = []

    def publish(self, claim):
        self.claims.append(claim)
        return PublishOutcome.accepted()


def test_concurrent_provider_scoped_claims_and_admission_under_pg(pg_test_session_factory):
    gh_ids = {
        _pg_seed_source(pg_test_session_factory, provider="greenhouse", board="gh-a"),
        _pg_seed_source(pg_test_session_factory, provider="greenhouse", board="gh-b"),
    }
    lv_id = _pg_seed_source(pg_test_session_factory, provider="lever", board="lv-a")

    barrier = threading.Barrier(2)
    results = [None, None]
    errors = [None, None]

    def worker(index):
        service = _pg_dispatch_service(
            pg_test_session_factory, dispatcher_id=f"pg-dispatcher-{index}"
        )
        try:
            barrier.wait(timeout=5)
            results[index] = service.claim_next(provider="greenhouse")
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors[index] = exc

    threads = [
        threading.Thread(target=worker, args=(index,)) for index in range(2)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    assert all(not thread.is_alive() for thread in threads)
    assert errors == [None, None]
    assert all(outcome.status == "claimed" for outcome in results)
    claimed_ids = {outcome.claim.source_id for outcome in results}
    assert claimed_ids == gh_ids
    assert lv_id not in claimed_ids
    assert all(outcome.claim.ats_provider == "greenhouse" for outcome in results)

    # Two greenhouse claims now exist; lever remains free. Provider admission
    # must skip greenhouse based on persistent DB state and admit lever.
    clock = [1000.0]
    dispatch = _pg_dispatch_service(
        pg_test_session_factory, dispatcher_id="pg-scheduler-dispatcher"
    )
    publisher = _FakePublisher()
    controller = ProviderAdmissionController(
        config=SchedulerConfig(
            tick_interval_seconds=1.0,
            reconciliation_interval_seconds=60.0,
            reconciliation_batch_limit=10,
            reconciliation_stale_seconds=300.0,
            lock_health_check_interval_seconds=1.0,
            shutdown_timeout_seconds=1.0,
            provider_admission_intervals={
                "greenhouse": 10.0,
                "lever": 10.0,
                "ashby": 10.0,
            },
        ),
        outstanding_checker=ProviderOutstandingWorkChecker(pg_test_session_factory),
        dispatch_service=dispatch,
        publisher=publisher,
        monotonic=lambda: clock[0],
    )
    controller.cold_start(0.0)
    clock[0] = 100.0
    gh_outcome = controller.admit("greenhouse")
    assert gh_outcome.admitted is False
    assert "outstanding_active_claim" in (gh_outcome.skip_reason or "")
    lv_outcome = controller.admit("lever")
    assert lv_outcome.admitted is True
    assert lv_outcome.summary is not None
    assert lv_outcome.summary.claimed_count == 1
    assert [claim.source_id for claim in publisher.claims] == [lv_id]
    assert publisher.claims[0].ats_provider == "lever"
