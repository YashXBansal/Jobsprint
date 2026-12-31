from __future__ import annotations

from datetime import datetime, timedelta, timezone
import threading
import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app.models.job import DiscoveryRun, JobSource, SourceExecutionLease
from app.services.discovery_run_reconciliation_service import (
    DiscoveryRunReconciliationCursor,
    DiscoveryRunReconciliationService,
)
from app.services.discovery_schedule_policy import DiscoverySchedulePolicy


@pytest.fixture
def session_factory(db_session):
    return sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


def _seed_source(db_session, *, board: str = "reconcile") -> JobSource:
    source = JobSource(
        company_name="Reconcile Corp",
        ats_provider="greenhouse",
        api_region="global",
        board_identifier=board,
        is_active=True,
        failure_count=7,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _seed_lease(
    db_session,
    source_id: uuid.UUID,
    *,
    fencing_version: int = 1,
    state: str = "released",
    expires_at: datetime | None = None,
    token: str = "test-lease-token-never-persisted-to-run",
) -> SourceExecutionLease:
    now = datetime.now(timezone.utc)
    if state == "released":
        values = {
            "worker_id": None,
            "lease_token": None,
            "lease_expires_at": None,
            "heartbeat_at": None,
        }
    elif state in {"active", "expired"}:
        values = {
            "worker_id": "test-worker",
            "lease_token": token,
            "lease_expires_at": expires_at
            or (now + timedelta(hours=1) if state == "active" else now - timedelta(hours=1)),
            "heartbeat_at": now - timedelta(minutes=1),
        }
    else:
        raise ValueError(state)
    lease = SourceExecutionLease(
        source_id=source_id,
        fencing_version=fencing_version,
        **values,
    )
    db_session.add(lease)
    db_session.flush()
    return lease


_UNSET = object()


def _seed_run(
    db_session,
    source_id: uuid.UUID,
    *,
    started_at: datetime | None = None,
    metadata: object = _UNSET,
    status: str = "running",
    fetched: int = 11,
    inserted: int = 3,
    updated: int = 2,
    skipped: int = 4,
    failed: int = 2,
) -> DiscoveryRun:
    run = DiscoveryRun(
        batch_id=uuid.uuid4(),
        source_id=source_id,
        status=status,
        started_at=started_at or (datetime.now(timezone.utc) - timedelta(days=2)),
        fetched_count=fetched,
        inserted_count=inserted,
        updated_count=updated,
        skipped_count=skipped,
        failed_count=failed,
        execution_metadata=(
            {"fencing_version": 1, "keep": "original"}
            if metadata is _UNSET
            else metadata
        ),
    )
    db_session.add(run)
    db_session.flush()
    return run


def _run_service(session_factory) -> DiscoveryRunReconciliationService:
    return DiscoveryRunReconciliationService(session_factory)


def _cutoff() -> datetime:
    return datetime.now(timezone.utc) - timedelta(hours=1)


def _refresh(db_session, run_id: uuid.UUID) -> DiscoveryRun:
    db_session.expire_all()
    run = db_session.get(DiscoveryRun, run_id)
    assert run is not None
    return run


def test_reconciles_old_run_when_matching_lease_was_released(db_session, session_factory):
    source = _seed_source(db_session)
    lease = _seed_lease(db_session, source.id, fencing_version=4, state="released")
    run = _seed_run(db_session, source.id, metadata={"fencing_version": 4, "keep": "yes"})
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.candidate_count == 1
    assert summary.reconciled_count == 1
    assert summary.deferred_count == 0
    assert summary.failed_count == 0
    assert summary.items[0].disposition == "reconciled"
    assert summary.items[0].reason == "matching_lease_released"

    run = _refresh(db_session, run_id)
    assert run.status == "failed"
    assert run.error_message == "ReconciledStaleRun"
    assert run.finished_at is not None
    assert run.fetched_count == 11
    assert run.inserted_count == 3
    assert run.updated_count == 2
    assert run.skipped_count == 4
    assert run.failed_count == 2
    assert run.execution_metadata["fencing_version"] == 4
    assert run.execution_metadata["keep"] == "yes"
    assert run.execution_metadata["interrupted"] is True
    assert run.execution_metadata["reconciled"] is True
    assert run.execution_metadata["reconciliation_reason"] == "matching_lease_released"
    assert lease.lease_token is None
    assert "test-lease-token-never-persisted-to-run" not in repr(run.execution_metadata)
    assert "test-lease-token-never-persisted-to-run" not in repr(summary)

    refreshed_source = db_session.get(JobSource, source.id)
    assert refreshed_source is not None
    assert refreshed_source.failure_count == 7
    assert refreshed_source.last_checked_at is None
    assert refreshed_source.last_success_at is None


def test_reconciles_old_run_when_matching_lease_expired(db_session, session_factory):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=2, state="expired")
    run = _seed_run(db_session, source.id, metadata={"fencing_version": 2})
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.reconciled_count == 1
    assert summary.items[0].reason == "matching_lease_expired"
    assert _refresh(db_session, run_id).status == "failed"


def test_reconciliation_caps_extreme_retry_delay_at_max_utc_datetime(
    db_session, session_factory
):
    max_delay = 253_402_300_799
    service = DiscoveryRunReconciliationService(
        session_factory,
        schedule_policy=DiscoverySchedulePolicy(
            success_interval_seconds=60,
            provider_success_intervals={},
            minimum_interval_seconds=60,
            maximum_interval_seconds=60,
            retry_base_seconds=max_delay,
            retry_max_seconds=max_delay,
        ),
    )
    source = _seed_source(db_session)
    source.schedule_failure_count = 2
    _seed_lease(db_session, source.id, fencing_version=3, state="expired")
    run = _seed_run(db_session, source.id, metadata={"fencing_version": 3})
    run_id = run.id
    source_id = source.id
    db_session.commit()

    summary = service.reconcile_stale_runs(stale_before=_cutoff())

    assert summary.reconciled_count == 1
    assert summary.items[0].disposition == "reconciled"
    assert summary.items[0].reason == "matching_lease_expired"
    assert _refresh(db_session, run_id).status == "failed"
    db_session.expire_all()
    refreshed_source = db_session.get(JobSource, source_id)
    assert refreshed_source is not None
    assert refreshed_source.schedule_failure_count == 3
    next_discovery_at = refreshed_source.next_discovery_at
    if next_discovery_at.tzinfo is None:
        next_discovery_at = next_discovery_at.replace(tzinfo=timezone.utc)
    assert next_discovery_at == datetime.max.replace(tzinfo=timezone.utc)


def test_defers_run_while_matching_lease_is_active(db_session, session_factory):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=3, state="active")
    run = _seed_run(db_session, source.id, metadata={"fencing_version": 3})
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.reconciled_count == 0
    assert summary.deferred_count == 1
    assert summary.items[0].reason == "active_matching_lease"
    assert _refresh(db_session, run_id).status == "running"


def test_reconciles_old_generation_but_defers_active_successor(
    db_session, session_factory
):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=8, state="active")
    now = datetime.now(timezone.utc)
    old_run = _seed_run(
        db_session,
        source.id,
        started_at=now - timedelta(days=3),
        metadata={"fencing_version": 7},
    )
    successor_run = _seed_run(
        db_session,
        source.id,
        started_at=now - timedelta(days=2),
        metadata={"fencing_version": 8},
    )
    old_run_id = old_run.id
    successor_run_id = successor_run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.candidate_count == 2
    assert summary.reconciled_count == 1
    assert summary.deferred_count == 1
    outcomes = {item.run_id: (item.disposition, item.reason) for item in summary.items}
    assert outcomes[old_run_id] == ("reconciled", "superseded_fencing_version")
    assert outcomes[successor_run_id] == ("deferred", "active_matching_lease")
    assert _refresh(db_session, old_run_id).status == "failed"
    assert _refresh(db_session, successor_run_id).status == "running"


def test_legacy_run_without_fencing_version_is_deferred_if_lease_active(
    db_session, session_factory
):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=6, state="active")
    run = _seed_run(db_session, source.id, metadata={"legacy": True})
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.deferred_count == 1
    assert summary.items[0].reason == "run_fencing_version_missing"
    assert _refresh(db_session, run_id).status == "running"


@pytest.mark.parametrize("lease_state", ["active", "expired", "released"])
def test_legacy_run_without_fencing_version_is_deferred_for_any_lease_state(
    db_session, session_factory, lease_state
):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=6, state=lease_state)
    run = _seed_run(db_session, source.id, metadata={"legacy": True})
    run_id = run.id
    deadline = datetime(2030, 1, 1, tzinfo=timezone.utc)
    source.next_discovery_at = deadline
    source.schedule_failure_count = 4
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.reconciled_count == 0
    assert summary.deferred_count == 1
    assert summary.items[0].reason == "run_fencing_version_missing"
    deferred = _refresh(db_session, run_id)
    assert deferred.status == "running"
    refreshed_source = db_session.get(JobSource, source.id)
    assert refreshed_source.next_discovery_at.replace(tzinfo=timezone.utc) == deadline
    assert refreshed_source.schedule_failure_count == 4


def test_missing_lease_row_fails_closed(db_session, session_factory):
    source = _seed_source(db_session)
    run = _seed_run(db_session, source.id, metadata={"fencing_version": 1})
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.deferred_count == 1
    assert summary.items[0].reason == "lease_row_missing"
    assert _refresh(db_session, run_id).status == "running"


def test_run_fencing_generation_ahead_of_lease_fails_closed(db_session, session_factory):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=3, state="released")
    run = _seed_run(db_session, source.id, metadata={"fencing_version": 4})
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.deferred_count == 1
    assert summary.items[0].reason == "run_fencing_version_ahead_of_lease"
    assert _refresh(db_session, run_id).status == "running"


@pytest.mark.parametrize("metadata", [None, [], "not-an-object", {"fencing_version": "2"}, {"fencing_version": True}])
def test_invalid_run_metadata_fails_closed(db_session, session_factory, metadata):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=2, state="released")
    run = _seed_run(db_session, source.id, metadata=metadata)
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.deferred_count == 1
    assert summary.items[0].reason == "run_metadata_unknown"
    assert _refresh(db_session, run_id).status == "running"


def test_recent_and_already_terminal_runs_are_not_candidates(db_session, session_factory):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=1, state="released")
    recent = _seed_run(
        db_session,
        source.id,
        started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
        metadata={"fencing_version": 1},
    )
    completed = _seed_run(
        db_session,
        source.id,
        status="completed",
        metadata={"fencing_version": 1},
    )
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.candidate_count == 0
    assert summary.reconciled_count == 0
    assert _refresh(db_session, recent.id).status == "running"
    assert _refresh(db_session, completed.id).status == "completed"



def test_cursor_pages_past_deferred_candidates_without_starvation(
    db_session, session_factory
):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=1, state="active")
    runs = [
        _seed_run(
            db_session,
            source.id,
            started_at=datetime.now(timezone.utc) - timedelta(days=3, minutes=index),
            metadata={"fencing_version": 1},
        )
        for index in range(3)
    ]
    db_session.commit()
    service = _run_service(session_factory)
    cutoff = _cutoff()

    first = service.reconcile_stale_runs(stale_before=cutoff, limit=2)
    second = service.reconcile_stale_runs(
        stale_before=cutoff,
        limit=2,
        cursor=first.next_cursor,
    )

    assert first.candidate_count == 2
    assert first.deferred_count == 2
    assert first.next_cursor is not None
    assert second.candidate_count == 1
    assert second.deferred_count == 1
    assert second.items[0].run_id not in {item.run_id for item in first.items}
    assert second.next_cursor is not None
    assert all(_refresh(db_session, run.id).status == "running" for run in runs)


def test_running_row_with_finished_timestamp_is_deferred(db_session, session_factory):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=1, state="released")
    run = _seed_run(
        db_session,
        source.id,
        metadata={"fencing_version": 1},
    )
    run.finished_at = datetime.now(timezone.utc)
    run_id = run.id
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(stale_before=_cutoff())

    assert summary.deferred_count == 1
    assert summary.items[0].reason == "running_run_has_finished_at"
    refreshed = _refresh(db_session, run_id)
    assert refreshed.status == "running"


def test_reconciliation_is_idempotent(db_session, session_factory):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=1, state="released")
    run = _seed_run(db_session, source.id, metadata={"fencing_version": 1})
    run_id = run.id
    db_session.commit()
    service = _run_service(session_factory)

    first = service.reconcile_stale_runs(stale_before=_cutoff())
    second = service.reconcile_stale_runs(stale_before=_cutoff())

    assert first.reconciled_count == 1
    assert second.candidate_count == 0
    assert second.reconciled_count == 0
    assert _refresh(db_session, run_id).status == "failed"


def test_limit_bounds_candidate_batch(db_session, session_factory):
    source = _seed_source(db_session)
    _seed_lease(db_session, source.id, fencing_version=1, state="released")
    runs = [_seed_run(db_session, source.id, metadata={"fencing_version": 1}) for _ in range(3)]
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(
        stale_before=_cutoff(), limit=2
    )

    assert summary.candidate_count == 2
    assert summary.reconciled_count == 2
    db_session.expire_all()
    states = {run.id: run.status for run in db_session.execute(select(DiscoveryRun)).scalars()}
    assert sum(status == "failed" for status in states.values()) == 2
    assert sum(status == "running" for status in states.values()) == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"stale_before": datetime(2026, 1, 1)},
        {"stale_before": "2026-01-01T00:00:00Z"},
        {"stale_before": datetime.now(timezone.utc), "limit": 0},
        {"stale_before": datetime.now(timezone.utc), "limit": 501},
        {"stale_before": datetime.now(timezone.utc), "limit": True},
    ],
)
def test_reconciliation_rejects_invalid_arguments(session_factory, kwargs):
    with pytest.raises(ValueError):
        _run_service(session_factory).reconcile_stale_runs(**kwargs)


@pytest.mark.pg
def test_pg_reconciler_serializes_with_successor_acquisition(pg_test_session_factory):
    from app.services.source_execution_lease_service import SourceExecutionLeaseService

    source_id = uuid.uuid4()
    batch_id = uuid.uuid4()
    now = datetime.now(timezone.utc)
    session = pg_test_session_factory()
    try:
        with session.begin():
            source = JobSource(
                id=source_id,
                company_name="Concurrent Reconcile Corp",
                ats_provider="greenhouse",
                api_region="global",
                board_identifier=f"reconcile-{uuid.uuid4().hex[:8]}",
                is_active=True,
                failure_count=0,
            )
            session.add(source)
            session.flush()
            session.add(
                SourceExecutionLease(
                    source_id=source_id,
                    worker_id="expired-worker",
                    lease_token="expired-token",
                    lease_expires_at=now - timedelta(minutes=5),
                    heartbeat_at=now - timedelta(minutes=6),
                    fencing_version=1,
                )
            )
            session.add(
                DiscoveryRun(
                    batch_id=batch_id,
                    source_id=source_id,
                    status="running",
                    started_at=now - timedelta(days=2),
                    execution_metadata={"fencing_version": 1},
                )
            )
    finally:
        session.close()

    lease_service = SourceExecutionLeaseService(
        pg_test_session_factory,
        worker_id="successor-worker",
        lease_ttl_seconds=300,
    )
    reconciliation_service = DiscoveryRunReconciliationService(
        pg_test_session_factory,
        lock_timeout_ms=5_000,
    )
    barrier = threading.Barrier(3)
    acquired = []
    reconciled = []
    errors = []

    def _acquire():
        try:
            barrier.wait(timeout=10)
            acquired.append(lease_service.acquire(source_id))
        except BaseException as exc:  # test thread handoff must report every failure
            errors.append(exc)

    def _reconcile():
        try:
            barrier.wait(timeout=10)
            reconciled.append(
                reconciliation_service.reconcile_stale_runs(
                    stale_before=now - timedelta(hours=1)
                )
            )
        except BaseException as exc:  # test thread handoff must report every failure
            errors.append(exc)

    threads = [
        threading.Thread(target=_acquire, name="pg-successor-acquire"),
        threading.Thread(target=_reconcile, name="pg-run-reconcile"),
    ]
    for thread in threads:
        thread.start()
    try:
        barrier.wait(timeout=10)
        for thread in threads:
            thread.join(timeout=15)
        assert not any(thread.is_alive() for thread in threads), "concurrent operations deadlocked"
    finally:
        barrier.abort()
        for thread in threads:
            if thread.is_alive():
                thread.join(timeout=5)

    assert not errors, [type(exc).__name__ for exc in errors]
    assert len(acquired) == 1 and acquired[0].status == "acquired"
    assert acquired[0].grant is not None
    assert acquired[0].grant.fencing_version == 2
    assert len(reconciled) == 1
    assert reconciled[0].reconciled_count == 1

    successor_run_id = uuid.uuid4()
    successor_session = pg_test_session_factory()
    try:
        with successor_session.begin():
            successor_session.add(
                DiscoveryRun(
                    id=successor_run_id,
                    batch_id=uuid.uuid4(),
                    source_id=source_id,
                    status="running",
                    started_at=datetime.now(timezone.utc),
                    execution_metadata={"fencing_version": 2},
                )
            )
    finally:
        successor_session.close()

    final_summary = reconciliation_service.reconcile_stale_runs(
        stale_before=datetime.now(timezone.utc) + timedelta(minutes=1)
    )
    assert final_summary.deferred_count == 1
    assert final_summary.items[0].run_id == successor_run_id
    assert final_summary.items[0].reason == "active_matching_lease"


def test_reconciliation_rejects_naive_cursor(session_factory):
    cursor = DiscoveryRunReconciliationCursor(
        started_at=datetime(2026, 1, 1),
        run_id=uuid.uuid4(),
    )
    with pytest.raises(ValueError):
        _run_service(session_factory).reconcile_stale_runs(
            stale_before=datetime.now(timezone.utc),
            cursor=cursor,
        )


def test_reconciliation_source_id_filters_matching_runs_and_preserves_other_sources(
    db_session, session_factory
):
    source_a = _seed_source(db_session, board="filter-a")
    source_b = _seed_source(db_session, board="filter-b")
    _seed_lease(db_session, source_a.id, fencing_version=1, state="released")
    _seed_lease(db_session, source_b.id, fencing_version=1, state="released")
    run_a = _seed_run(db_session, source_a.id)
    run_b = _seed_run(db_session, source_b.id)
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(
        stale_before=datetime.now(timezone.utc),
        source_id=source_a.id,
    )

    assert summary.candidate_count == 1
    assert summary.reconciled_count == 1
    assert summary.items[0].run_id == run_a.id
    assert summary.items[0].source_id == source_a.id
    assert summary.items[0].disposition == "reconciled"
    db_session.expire_all()
    assert db_session.get(DiscoveryRun, run_a.id).status == "failed"
    assert db_session.get(DiscoveryRun, run_b.id).status == "running"


def test_reconciliation_source_id_works_with_cursor_pagination(
    db_session, session_factory
):
    base = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
    source_a = _seed_source(db_session, board="page-a")
    source_b = _seed_source(db_session, board="page-b")
    _seed_lease(db_session, source_a.id, fencing_version=1, state="released")
    _seed_lease(db_session, source_b.id, fencing_version=1, state="released")
    run_a1 = _seed_run(db_session, source_a.id, started_at=base)
    _seed_run(db_session, source_b.id, started_at=base + timedelta(minutes=1))
    run_a2 = _seed_run(db_session, source_a.id, started_at=base + timedelta(minutes=2))
    db_session.commit()

    service = _run_service(session_factory)
    cutoff = base + timedelta(hours=1)
    first = service.reconcile_stale_runs(
        stale_before=cutoff,
        limit=1,
        source_id=source_a.id,
    )
    assert first.candidate_count == 1
    assert first.items[0].run_id == run_a1.id
    assert first.next_cursor is not None

    second = service.reconcile_stale_runs(
        stale_before=cutoff,
        limit=1,
        cursor=first.next_cursor,
        source_id=source_a.id,
    )
    assert second.candidate_count == 1
    assert second.items[0].run_id == run_a2.id
    assert second.next_cursor is not None

    third = service.reconcile_stale_runs(
        stale_before=cutoff,
        limit=1,
        cursor=second.next_cursor,
        source_id=source_a.id,
    )
    assert third.candidate_count == 0
    assert third.next_cursor is None


def test_reconciliation_source_id_with_no_matching_runs_returns_empty_summary(
    session_factory,
):
    summary = _run_service(session_factory).reconcile_stale_runs(
        stale_before=datetime.now(timezone.utc),
        source_id=uuid.uuid4(),
    )

    assert summary.candidate_count == 0
    assert summary.reconciled_count == 0
    assert summary.deferred_count == 0
    assert summary.skipped_count == 0
    assert summary.failed_count == 0
    assert summary.items == ()
    assert summary.next_cursor is None


def test_reconciliation_rejects_invalid_source_id(session_factory):
    with pytest.raises(ValueError):
        _run_service(session_factory).reconcile_stale_runs(
            stale_before=datetime.now(timezone.utc),
            source_id="not-a-uuid",  # type: ignore[arg-type]
        )


def test_reconciliation_without_source_id_processes_all_sources(
    db_session, session_factory
):
    source_a = _seed_source(db_session, board="all-a")
    source_b = _seed_source(db_session, board="all-b")
    _seed_lease(db_session, source_a.id, fencing_version=1, state="released")
    _seed_lease(db_session, source_b.id, fencing_version=1, state="released")
    run_a = _seed_run(db_session, source_a.id)
    run_b = _seed_run(db_session, source_b.id)
    db_session.commit()

    summary = _run_service(session_factory).reconcile_stale_runs(
        stale_before=datetime.now(timezone.utc),
    )

    assert summary.candidate_count == 2
    assert summary.reconciled_count == 2
    assert {item.run_id for item in summary.items} == {run_a.id, run_b.id}
