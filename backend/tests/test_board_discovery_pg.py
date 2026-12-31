"""Phase 2.5.4 - PostgreSQL-gated board discovery fencing tests."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import threading
import time
import uuid

import pytest
from sqlalchemy import select, text, update

from app.models.job import DiscoveryRun, JobSource, SourceExecutionLease
from app.services.board_discovery_service import BoardDiscoveryService
from app.services.connectors.base import BaseConnector
from app.services.entry_level_classifier import EntryLevelClassifier
from app.services.job_ingestion_service import JobIngestionService
from app.services.job_normalizer import JobNormalizer
from app.services.source_execution_lease_service import (
    AcquireLeaseOutcome,
    SourceExecutionLeaseService,
    SourceLeaseLostError,
    SourceLeaseValidationError,
)


class _EmptyConnector(BaseConnector):
    def __init__(self):
        super().__init__(sleep_func=lambda _s: None)

    def fetch_postings(self, config):
        return []


class _BlockingConnector(BaseConnector):
    def __init__(self, fetch_started, release_fetch):
        super().__init__(sleep_func=lambda _s: None)
        self._fetch_started = fetch_started
        self._release_fetch = release_fetch
        self.fetch_count = 0

    def fetch_postings(self, config):
        self.fetch_count += 1
        self._fetch_started.set()
        if not self._release_fetch.wait(timeout=10.0):
            raise TimeoutError("Timed out waiting for concurrent discovery release.")
        return []


def _seed_source(factory, *, board="acme") -> JobSource:
    session = factory()
    try:
        with session.begin():
            source = JobSource(
                ats_provider="greenhouse",
                api_region="global",
                board_identifier=board,
                company_name="Acme Corp",
                is_active=True,
                failure_count=0,
            )
            session.add(source)
            session.flush()
            return source
    finally:
        session.close()


def _pg_service(factory, worker_id="pg-worker-1", lock_timeout_ms=2000):
    return SourceExecutionLeaseService(
        factory,
        worker_id=worker_id,
        lease_ttl_seconds=300,
        renewal_statement_timeout_ms=5000,
        renewal_lock_timeout_ms=lock_timeout_ms,
    )


def _pg_board_service(factory, *, worker_id, connector):
    lease_service = _pg_service(factory, worker_id=worker_id)
    ingestion = JobIngestionService(
        session_factory=factory,
        connector_factory=lambda _provider, _region: connector,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )
    board = BoardDiscoveryService(
        session_factory=factory,
        ingestion_service=ingestion,
        lease_service=lease_service,
        clock=lambda: datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
    )
    return board


def _expire_lease(factory, source_id):
    session = factory()
    try:
        with session.begin():
            session.execute(
                update(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .values(lease_expires_at=text("clock_timestamp() - interval '1 hour'"))
            )
    finally:
        session.close()


@pytest.mark.pg
def test_pg_renewal_extends_expiry_and_release_retains_fencing(
    pg_test_session_factory
):
    source = _seed_source(pg_test_session_factory)
    svc = _pg_service(pg_test_session_factory)
    acquired = svc.acquire(source.id)
    assert acquired.status == "acquired"
    grant = acquired.grant
    assert grant is not None

    time.sleep(0.01)
    renewed = svc.renew(grant)
    assert renewed.status == "renewed"
    assert renewed.grant is not None
    assert renewed.grant.lease_expires_at > grant.lease_expires_at

    released = svc.release(grant)
    assert released.status == "released"
    session = pg_test_session_factory()
    try:
        lease = session.get(SourceExecutionLease, source.id)
        assert lease.worker_id is None
        assert lease.lease_token is None
        assert lease.lease_expires_at is None
        assert lease.heartbeat_at is None
        assert lease.fencing_version >= 1
    finally:
        session.close()


@pytest.mark.pg
def test_pg_expired_lease_takeover_fences_previous_owner(pg_test_session_factory):
    source = _seed_source(pg_test_session_factory)
    owner_a = _pg_service(pg_test_session_factory, worker_id="pg-owner-a")
    owner_b = _pg_service(pg_test_session_factory, worker_id="pg-owner-b")

    acquired_a = owner_a.acquire(source.id)
    assert acquired_a.status == "acquired"
    grant_a = acquired_a.grant
    assert grant_a is not None
    _expire_lease(pg_test_session_factory, source.id)

    acquired_b = owner_b.acquire(source.id)
    assert acquired_b.status == "acquired"
    grant_b = acquired_b.grant
    assert grant_b is not None
    assert grant_b.fencing_version > grant_a.fencing_version

    session = pg_test_session_factory()
    try:
        with session.begin():
            with pytest.raises(SourceLeaseLostError):
                owner_a.validate_grant(session, grant_a)
    finally:
        session.close()

    assert owner_a.release(grant_a).status == "lease_lost"
    session = pg_test_session_factory()
    try:
        lease = session.get(SourceExecutionLease, source.id)
        assert lease.worker_id == "pg-owner-b"
        assert lease.fencing_version == grant_b.fencing_version
        session.rollback()
        with session.begin():
            locked = owner_b.validate_grant(session, grant_b)
            assert locked.id == source.id
    finally:
        session.close()
    assert owner_b.release(grant_b).status == "released"


@pytest.mark.pg
def test_pg_stale_finalization_cannot_update_source_health(
    pg_test_session_factory,
):
    source = _seed_source(pg_test_session_factory)
    scheduled_deadline = datetime.now(timezone.utc) + timedelta(days=7)
    session = pg_test_session_factory()
    try:
        with session.begin():
            row = session.get(JobSource, source.id)
            row.next_discovery_at = scheduled_deadline
            row.schedule_failure_count = 3
    finally:
        session.close()
    owner_a = _pg_service(pg_test_session_factory, worker_id="pg-owner-a")
    owner_b = _pg_service(pg_test_session_factory, worker_id="pg-owner-b")

    stale = owner_a.acquire(source.id)
    assert stale.status == "acquired"
    stale_grant = stale.grant
    assert stale_grant is not None
    _expire_lease(pg_test_session_factory, source.id)
    active = owner_b.acquire(source.id)
    assert active.status == "acquired"
    active_grant = active.grant
    assert active_grant is not None

    # Feed the stale grant through BoardDiscoveryService's finalization path.
    owner_b.acquire = lambda _source_id: AcquireLeaseOutcome(
        status="acquired", grant=stale_grant
    )
    owner_b.acquire_manual = owner_b.acquire
    ingestion = JobIngestionService(
        session_factory=pg_test_session_factory,
        connector_factory=lambda p, r: _EmptyConnector(),
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=owner_b,
    )
    board = BoardDiscoveryService(
        session_factory=pg_test_session_factory,
        ingestion_service=ingestion,
        lease_service=owner_b,
        clock=lambda: datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
    )
    try:
        summary = board.discover_active_sources()

        result = summary.results[0]
        assert result.status == "failed"
        assert result.error == "LeaseLost"
        assert result.cleanup_error == "RunOnlyFallbackSkipped; LeaseReleaseLost"

        session = pg_test_session_factory()
        try:
            run = session.execute(select(DiscoveryRun)).scalar_one()
            assert run.status == "running"
            assert run.finished_at is None
            assert run.error_message is None
            assert run.execution_metadata["fencing_version"] == stale_grant.fencing_version
            refreshed = session.get(JobSource, source.id)
            assert refreshed.last_checked_at is None
            assert refreshed.last_success_at is None
            assert refreshed.failure_count == 0
            assert refreshed.next_discovery_at == scheduled_deadline
            assert refreshed.schedule_failure_count == 3
            lease = session.get(SourceExecutionLease, source.id)
            assert lease.worker_id == "pg-owner-b"
            assert lease.fencing_version == active_grant.fencing_version
        finally:
            session.close()
    finally:
        owner_b.release(active_grant)

    session = pg_test_session_factory()
    try:
        lease = session.get(SourceExecutionLease, source.id)
        assert lease.worker_id is None  # owner_b released only its own grant
    finally:
        session.close()


@pytest.mark.pg
@pytest.mark.parametrize("lease_state", ["active", "expired", "released"])
def test_pg_reconciliation_defers_run_missing_fencing_metadata(
    pg_test_session_factory,
    lease_state,
):
    source = _seed_source(pg_test_session_factory, board=f"legacy-{lease_state}")
    lease_service = _pg_service(
        pg_test_session_factory,
        worker_id=f"legacy-{lease_state}-worker",
    )
    acquired = lease_service.acquire(source.id)
    assert acquired.status == "acquired"
    grant = acquired.grant
    assert grant is not None
    if lease_state == "expired":
        _expire_lease(pg_test_session_factory, source.id)
    elif lease_state == "released":
        assert lease_service.release(grant).status == "released"

    deadline = datetime.now(timezone.utc) + timedelta(days=10)
    session = pg_test_session_factory()
    try:
        with session.begin():
            row = session.get(JobSource, source.id)
            assert row is not None
            row.next_discovery_at = deadline
            row.schedule_failure_count = 5
            run = DiscoveryRun(
                batch_id=uuid.uuid4(),
                source_id=source.id,
                status="running",
                started_at=datetime.now(timezone.utc) - timedelta(days=2),
                execution_metadata={"legacy": True},
            )
            session.add(run)
            session.flush()
            run_id = run.id
    finally:
        session.close()

    from app.services.discovery_run_reconciliation_service import (
        DiscoveryRunReconciliationService,
    )

    summary = DiscoveryRunReconciliationService(
        pg_test_session_factory
    ).reconcile_stale_runs(
        stale_before=datetime.now(timezone.utc) - timedelta(hours=1),
        source_id=source.id,
    )

    assert summary.reconciled_count == 0
    assert summary.deferred_count == 1
    assert summary.items[0].reason == "run_fencing_version_missing"
    session = pg_test_session_factory()
    try:
        run = session.get(DiscoveryRun, run_id)
        row = session.get(JobSource, source.id)
        assert run.status == "running"
        assert row.next_discovery_at == deadline
        assert row.schedule_failure_count == 5
        lease = session.get(SourceExecutionLease, source.id)
        assert lease is not None
        if lease_state == "active":
            assert lease.worker_id == grant.worker_id
            assert lease.fencing_version == grant.fencing_version
        elif lease_state == "expired":
            assert lease.worker_id == grant.worker_id
            assert lease.fencing_version == grant.fencing_version
        else:
            assert lease.worker_id is None
            assert lease.fencing_version == grant.fencing_version
    finally:
        session.close()
    if lease_state != "released":
        lease_service.release(grant)


@pytest.mark.pg
def test_pg_validation_lock_timeout_raises_validation_error(
    pg_test_session_factory,
):
    source = _seed_source(pg_test_session_factory)
    svc = _pg_service(
        pg_test_session_factory,
        worker_id="pg-lock-timeout",
        lock_timeout_ms=100,
    )
    acquired = svc.acquire(source.id)
    assert acquired.status == "acquired"
    grant = acquired.grant
    assert grant is not None

    blocker = pg_test_session_factory()
    validator = pg_test_session_factory()
    try:
        with blocker.begin():
            blocker.execute(
                select(JobSource)
                .where(JobSource.id == source.id)
                .with_for_update()
            )
            with validator.begin():
                started = time.monotonic()
                with pytest.raises(SourceLeaseValidationError):
                    svc.validate_grant(validator, grant)
                assert time.monotonic() - started < 3.0
    finally:
        try:
            blocker.close()
        finally:
            validator.close()
    assert svc.release(grant).status == "released"


@pytest.mark.pg
def test_pg_concurrent_acquire_only_one_owner(pg_test_session_factory):
    source = _seed_source(pg_test_session_factory, board="concurrent")
    svc_a = _pg_service(pg_test_session_factory, worker_id="pg-concurrent-a")
    svc_b = _pg_service(pg_test_session_factory, worker_id="pg-concurrent-b")
    barrier = threading.Barrier(2)
    outcomes = {}

    def acquire(name, svc):
        barrier.wait(timeout=5.0)
        outcomes[name] = svc.acquire(source.id)

    threads = [
        threading.Thread(target=acquire, args=("a", svc_a)),
        threading.Thread(target=acquire, args=("b", svc_b)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15.0)
        assert not thread.is_alive()

    statuses = sorted(o.status for o in outcomes.values())
    assert statuses == ["acquired", "already_leased"]
    winner = outcomes["a"] if outcomes["a"].status == "acquired" else outcomes["b"]
    assert winner.grant is not None
    owning_svc = svc_a if winner is outcomes["a"] else svc_b
    assert owning_svc.release(winner.grant).status == "released"


@pytest.mark.pg
def test_pg_finalization_source_lock_blocks_acquire_until_commit(
    pg_test_session_factory,
):
    source = _seed_source(pg_test_session_factory)
    owner = _pg_service(pg_test_session_factory, worker_id="pg-lock-owner")
    # A short lock timeout makes the wait observable as acquisition_timeout.
    other = _pg_service(
        pg_test_session_factory,
        worker_id="pg-lock-other",
        lock_timeout_ms=150,
    )
    acquired = owner.acquire(source.id)
    assert acquired.status == "acquired"
    grant = acquired.grant
    assert grant is not None

    poster = pg_test_session_factory()
    outcome_box = {}
    acquire_attempt_started = threading.Event()

    def try_acquire():
        acquire_attempt_started.set()
        outcome_box["outcome"] = other.acquire(source.id)

    thread = threading.Thread(target=try_acquire, name="pg-acquire-lock-contender")
    try:
        with poster.begin():
            locked = owner.validate_grant(poster, grant)
            assert locked.id == source.id
            thread.start()
            assert acquire_attempt_started.wait(timeout=2.0)
            thread.join(timeout=5.0)
            assert not thread.is_alive()
            assert outcome_box["outcome"].status == "acquisition_timeout"

        # Once the source lock is released, acquisition proceeds to the lease
        # row and correctly reports that the original owner still holds it.
        after_commit = other.acquire(source.id)
        assert after_commit.status == "already_leased"
    finally:
        if thread.is_alive():
            thread.join(timeout=5.0)
        poster.close()
    assert owner.release(grant).status == "released"


@pytest.mark.pg
def test_pg_concurrent_discover_source_same_source_yields_one_active_owner(
    pg_test_session_factory,
):
    source = _seed_source(pg_test_session_factory, board="single-concurrent")
    fetch_started = threading.Event()
    release_fetch = threading.Event()
    connector = _BlockingConnector(fetch_started, release_fetch)
    boards = {
        "a": _pg_board_service(
            pg_test_session_factory,
            worker_id="pg-single-a",
            connector=connector,
        ),
        "b": _pg_board_service(
            pg_test_session_factory,
            worker_id="pg-single-b",
            connector=connector,
        ),
    }
    barrier = threading.Barrier(2)
    results = {}
    errors = []
    result_lock = threading.Lock()
    first_finished = threading.Event()

    def run(name, board):
        try:
            barrier.wait(timeout=5.0)
            result = board.discover_source(source.id)
            with result_lock:
                results[name] = result
        except BaseException as exc:
            with result_lock:
                errors.append(exc)
        finally:
            first_finished.set()

    threads = [
        threading.Thread(target=run, args=(name, boards[name]))
        for name in ("a", "b")
    ]
    try:
        for thread in threads:
            thread.start()
        assert fetch_started.wait(timeout=10.0)
        # The lease owner is held inside fetch_postings. The competing caller
        # must complete with AlreadyLeased before the owner is released.
        assert first_finished.wait(timeout=10.0)
        session = pg_test_session_factory()
        try:
            active_lease = session.get(SourceExecutionLease, source.id)
            assert active_lease.worker_id in {"pg-single-a", "pg-single-b"}
            assert active_lease.lease_token is not None
        finally:
            session.close()
    finally:
        release_fetch.set()
        for thread in threads:
            thread.join(timeout=20.0)

    assert all(not thread.is_alive() for thread in threads)
    assert errors == []
    assert set(results) == {"a", "b"}
    statuses = sorted(result.status for result in results.values())
    assert statuses == ["completed", "skipped"]
    completed = next(
        result for result in results.values() if result.status == "completed"
    )
    skipped = next(
        result for result in results.values() if result.status == "skipped"
    )
    assert completed.error is None
    assert completed.cleanup_error is None
    assert completed.run_id is not None
    assert skipped.error == "AlreadyLeased"
    assert skipped.run_id is None
    assert skipped.cleanup_error is None
    assert connector.fetch_count == 1

    session = pg_test_session_factory()
    try:
        runs = session.execute(select(DiscoveryRun)).scalars().all()
        assert len(runs) == 1
        run = runs[0]
        assert run.id == completed.run_id
        assert run.source_id == source.id
        assert run.status == "completed"
        assert run.error_message is None
        refreshed = session.get(JobSource, source.id)
        assert refreshed.last_checked_at is not None
        assert refreshed.last_success_at is not None
        assert refreshed.failure_count == 0
        lease = session.get(SourceExecutionLease, source.id)
        assert lease.worker_id is None
        assert lease.lease_token is None
        assert lease.lease_expires_at is None
    finally:
        session.close()
