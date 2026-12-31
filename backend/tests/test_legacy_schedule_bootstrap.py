from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import threading
import uuid

import pytest
from sqlalchemy import select, update
from sqlalchemy.orm import sessionmaker

from app.models.job import JobSource
from app.services.legacy_schedule_bootstrap import (
    _rollout_offset,
    bootstrap_legacy_schedules,
)


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _legacy_source(db_session, *, provider, board, active=True, source_id=None):
    source = JobSource(
        ats_provider=provider,
        api_region="global",
        board_identifier=board,
        company_name=board,
        is_active=active,
    )
    if source_id is not None:
        source.id = source_id
    db_session.add(source)
    db_session.flush()
    db_session.execute(
        update(JobSource)
        .where(JobSource.id == source.id)
        .values(next_discovery_at=None)
    )
    db_session.refresh(source)
    return source


def test_legacy_bootstrap_is_dry_run_by_default_and_idempotent(db_session):
    active_one = _legacy_source(
        db_session, provider="greenhouse", board="legacy-one"
    )
    active_two = _legacy_source(
        db_session, provider="lever", board="legacy-two"
    )
    inactive = _legacy_source(
        db_session, provider="greenhouse", board="inactive", active=False
    )
    scheduled = JobSource(
        ats_provider="ashby",
        api_region="global",
        board_identifier="already-scheduled",
        company_name="Already Scheduled",
        is_active=True,
        next_discovery_at=datetime(2030, 1, 1, tzinfo=timezone.utc),
    )
    db_session.add(scheduled)
    db_session.commit()

    factory = sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
    )
    start = datetime(2027, 1, 1, tzinfo=timezone.utc)
    dry_run = bootstrap_legacy_schedules(
        factory,
        rollout_start_at=start,
        spread_window_seconds=86_400,
    )

    assert dry_run.dry_run is True
    assert dry_run.processed == 2
    assert dry_run.initialized == 2
    assert dry_run.skipped_inactive == 1
    assert dry_run.remaining_active == 2
    assert dry_run.provider_counts["greenhouse"]["skipped_inactive"] == 1
    db_session.expire_all()
    assert db_session.get(JobSource, active_one.id).next_discovery_at is None
    assert db_session.get(JobSource, active_two.id).next_discovery_at is None
    assert db_session.get(JobSource, inactive.id).next_discovery_at is None

    applied = bootstrap_legacy_schedules(
        factory,
        rollout_start_at=start,
        spread_window_seconds=86_400,
        apply=True,
    )
    assert applied.dry_run is False
    assert applied.processed == 2
    assert applied.initialized == 2
    assert applied.remaining_active == 0
    db_session.expire_all()
    first_deadline = _as_utc(
        db_session.get(JobSource, active_one.id).next_discovery_at
    )
    second_deadline = _as_utc(
        db_session.get(JobSource, active_two.id).next_discovery_at
    )
    assert start <= first_deadline < start + timedelta(days=1)
    assert start <= second_deadline < start + timedelta(days=1)
    assert db_session.get(JobSource, inactive.id).next_discovery_at is None
    assert _as_utc(
        db_session.get(JobSource, scheduled.id).next_discovery_at
    ) == datetime(2030, 1, 1, tzinfo=timezone.utc)

    rerun = bootstrap_legacy_schedules(
        factory,
        rollout_start_at=start,
        spread_window_seconds=86_400,
        apply=True,
    )
    assert rerun.initialized == 0
    db_session.expire_all()
    assert _as_utc(
        db_session.get(JobSource, active_one.id).next_discovery_at
    ) == first_deadline
    assert _as_utc(
        db_session.get(JobSource, active_two.id).next_discovery_at
    ) == second_deadline


def test_legacy_bootstrap_validates_operator_window_and_page_limit(db_session):
    factory = sessionmaker(bind=db_session.get_bind())
    with pytest.raises(ValueError):
        bootstrap_legacy_schedules(
            factory,
            rollout_start_at=datetime(2027, 1, 1),
            spread_window_seconds=60,
        )
    with pytest.raises(ValueError):
        bootstrap_legacy_schedules(
            factory,
            rollout_start_at=datetime(2027, 1, 1, tzinfo=timezone.utc),
            spread_window_seconds=0,
        )
    with pytest.raises(ValueError):
        bootstrap_legacy_schedules(
            factory,
            rollout_start_at=datetime(2027, 1, 1, tzinfo=timezone.utc),
            spread_window_seconds=60,
            limit=501,
        )


def test_rollout_offset_uses_proportional_first_64_bits_of_sha256():
    provider = "greenhouse"
    source_id = "source-id"
    window = 86_400
    digest = hashlib.sha256(f"{provider}:{source_id}".encode("utf-8")).digest()
    expected = int.from_bytes(digest[:8], "big") * window // (1 << 64)
    assert _rollout_offset(provider, source_id, window) == expected


def test_legacy_bootstrap_active_pages_are_not_starved_by_inactive_prefix(db_session):
    # Deterministic UUID ordering guarantees the inactive prefix would have
    # occupied every bounded page before the active rows in the old query.
    inactive_sources = [
        _legacy_source(
            db_session,
            provider="greenhouse",
            board=f"a-inactive-{index}",
            active=False,
            source_id=uuid.UUID(hex=f"a{index:031x}"),
        )
        for index in range(5)
    ]
    active_sources = [
        _legacy_source(
            db_session,
            provider="greenhouse",
            board=f"z-active-{index}",
            source_id=uuid.UUID(hex=f"b{100 + index:031x}"),
        )
        for index in range(5)
    ]
    db_session.commit()
    factory = sessionmaker(bind=db_session.get_bind(), expire_on_commit=False)
    start = datetime(2027, 1, 1, tzinfo=timezone.utc)

    summaries = []
    while True:
        summary = bootstrap_legacy_schedules(
            factory,
            rollout_start_at=start,
            spread_window_seconds=86_400,
            limit=2,
            apply=True,
        )
        summaries.append(summary)
        if summary.remaining_active == 0:
            break
        assert len(summaries) < 5

    assert [summary.initialized for summary in summaries] == [2, 2, 1]
    assert all(summary.processed <= 2 for summary in summaries)
    assert all(summary.skipped_inactive == 5 for summary in summaries)
    assert all(
        summary.provider_counts["greenhouse"]["skipped_inactive"] == 5
        for summary in summaries
    )
    db_session.expire_all()
    assert all(
        db_session.get(JobSource, source.id).next_discovery_at is None
        for source in inactive_sources
    )
    assert all(
        db_session.get(JobSource, source.id).next_discovery_at is not None
        for source in active_sources
    )


@pytest.mark.pg
def test_pg_bootstrap_concurrent_invocations_initialize_each_active_source_once(
    pg_test_session_factory,
):
    session = pg_test_session_factory()
    source_ids = []
    try:
        with session.begin():
            for index in range(8):
                source = JobSource(
                    ats_provider="greenhouse",
                    api_region="global",
                    board_identifier=f"parallel-bootstrap-{index}",
                    company_name=f"Parallel {index}",
                    is_active=True,
                )
                session.add(source)
                session.flush()
                session.execute(
                    update(JobSource)
                    .where(JobSource.id == source.id)
                    .values(next_discovery_at=None)
                )
                source_ids.append(source.id)
    finally:
        session.close()

    barrier = threading.Barrier(2)
    results = [None, None]
    errors = [None, None]
    rollout_start = datetime.now(timezone.utc)

    def apply_page(index):
        try:
            barrier.wait(timeout=10)
            results[index] = bootstrap_legacy_schedules(
                pg_test_session_factory,
                rollout_start_at=rollout_start,
                spread_window_seconds=86_400,
                limit=4,
                apply=True,
            )
        except BaseException as exc:
            errors[index] = exc

    threads = [
        threading.Thread(target=apply_page, args=(index,))
        for index in range(2)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)

    assert all(not thread.is_alive() for thread in threads)
    assert errors == [None, None]
    assert all(result is not None for result in results)
    assert sum(result.initialized for result in results) == len(source_ids)
    assert all(result.processed <= 4 for result in results)

    session = pg_test_session_factory()
    try:
        rows = session.execute(
            select(JobSource).where(JobSource.id.in_(source_ids))
        ).scalars().all()
        assert len(rows) == len(source_ids)
        assert all(row.next_discovery_at is not None for row in rows)
    finally:
        session.close()
