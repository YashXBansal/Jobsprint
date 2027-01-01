"""Phase 2.5.7.2 — source dispatch claim service tests.

SQLite tests exercise the functional fallback (ordering, SQL eligibility
filtering, state machine, rolling publication, no transaction during publish)
and do NOT claim multi-writer SKIP LOCKED or starvation guarantees. PostgreSQL
concurrency tests are marked ``@pytest.mark.pg`` and use the existing
``pg_test_session_factory`` fixture.
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
import importlib.util
import pathlib
import sqlite3
import threading
import uuid

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, delete, event, func, select, text, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import sessionmaker

from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceDispatchClaim,
    SourceExecutionLease,
)
from app.services import source_dispatch_service as dispatch_module
from app.services.source_dispatch_service import (
    MAX_STALE_SNAPSHOT_RETRIES,
    ConsumeClaimOutcome,
    PublishAmbiguousError,
    PublishOutcome,
    PublishRejectedError,
    SourceDispatchService,
    _StaleCandidate,
)
from app.services.source_eligibility import (
    dispatch_eligibility_reason,
    snapshot_from_source_row,
    sql_dispatch_eligible_predicate,
    sql_provider_predicate,
    sql_source_discoverable_predicate,
)
from app.services.source_execution_lease_service import SourceExecutionLeaseService
from app.services.source_registry import SourceRegistryService


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _test_uuid(number: int) -> uuid.UUID:
    """Deterministic UUID that stays TEXT under SQLite NUMERIC affinity."""
    return uuid.UUID(f"a0000000-0000-4000-8000-{number:012x}")


@pytest.fixture
def session_factory(db_session):
    return sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


def _service(session_factory, **overrides) -> SourceDispatchService:
    params = dict(
        reservation_ttl_seconds=300,
        delivery_ttl_seconds=600,
        publish_attempt_budget_seconds=30,
        max_dispatch_limit=10,
        statement_timeout_ms=5000,
        lock_timeout_ms=5000,
        dispatcher_id="test-dispatcher",
    )
    params.update(overrides)
    return SourceDispatchService(session_factory, **params)


def _seed_source(
    db_session,
    *,
    source_id=None,
    provider="greenhouse",
    api_region="global",
    board="acme",
    company="Acme Corp",
    is_active=True,
    eligible_at=None,
    next_discovery_at=None,
    careers_url=None,
) -> JobSource:
    source = JobSource(
        ats_provider=provider,
        api_region=api_region,
        board_identifier=board,
        company_name=company,
        is_active=is_active,
        careers_url=careers_url,
        failure_count=0,
        dispatch_eligible_at=eligible_at
        or datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),

    )
    if next_discovery_at is not None:
        source.next_discovery_at = next_discovery_at
    if source_id is not None:
        source.id = source_id
    db_session.add(source)
    db_session.commit()
    return source


def _set_claim_window(
    db_session,
    source_id,
    *,
    claimed_at,
    reservation_expires_at,
    authorization_expires_at,
    state=None,
    published_at=None,
    consumed_at=None,
    released_at=None,
):
    db_session.expire_all()
    claim = db_session.get(SourceDispatchClaim, source_id)
    assert claim is not None
    claim.claimed_at = claimed_at
    claim.reservation_expires_at = reservation_expires_at
    claim.authorization_expires_at = authorization_expires_at
    if state is not None:
        claim.state = state
    if published_at is not None:
        claim.published_at = published_at
    if consumed_at is not None:
        claim.consumed_at = consumed_at
    if released_at is not None:
        claim.released_at = released_at
    db_session.commit()
    return claim


_BASE_CLAIM_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _claim_kwargs(source_id, **overrides):
    values = dict(
        source_id=source_id,
        state="active",
        dispatcher_id="test-dispatcher",
        claim_token="claim-token",
        batch_id=uuid.uuid4(),
        dispatch_version=1,
        claimed_at=_BASE_CLAIM_TIME,
        reservation_expires_at=_BASE_CLAIM_TIME + timedelta(seconds=60),
        authorization_expires_at=_BASE_CLAIM_TIME + timedelta(seconds=60),
        published_at=None,
        consumed_at=None,
        released_at=None,
    )
    values.update(overrides)
    return values


# ---------------------------------------------------------------------------
# Eligibility parity and ordering
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fields",
    [
        (" \tGreenhouse\n", " \r\nacme\t", "\u00a0Acme Corp "),
        ("greenhouse", "acme", "Acme Corp"),
    ],
)
def test_sql_eligibility_predicate_matches_python_snapshot(
    db_session, session_factory, fields
):
    provider, board, company = fields
    source = _seed_source(
        db_session,
        provider=provider,
        board=board,
        company=company,
        api_region=" ",
    )
    _seed_source(
        db_session,
        board="ws-provider",
        provider=" \t\n\r\u00a0",
        company="Co",
        eligible_at=source.dispatch_eligible_at - timedelta(seconds=1),
    )
    _seed_source(
        db_session,
        board="\r\n\t ",
        company="Co",
        eligible_at=source.dispatch_eligible_at - timedelta(seconds=1),
    )
    _seed_source(
        db_session,
        board="ws-company",
        company=" \n\t ",
        eligible_at=source.dispatch_eligible_at - timedelta(seconds=1),
    )
    _seed_source(
        db_session,
        board=None,
        company="Careers Only",
        careers_url="https://example.com/careers",
        eligible_at=source.dispatch_eligible_at - timedelta(seconds=1),
    )
    inactive = _seed_source(
        db_session,
        board="inactive",
        is_active=False,
        eligible_at=source.dispatch_eligible_at - timedelta(seconds=1),
    )

    dialect = db_session.get_bind().dialect.name
    sql_ids = set(
        db_session.execute(
            select(JobSource.id).where(
                sql_source_discoverable_predicate(dialect=dialect)
            )
        )
        .scalars()
        .all()
    )
    all_rows = db_session.execute(select(JobSource)).scalars().all()
    python_ids = {
        row.id for row in all_rows if snapshot_from_source_row(row) is not None
    }
    assert sql_ids == python_ids == {source.id, inactive.id}

    outcome = _service(session_factory).claim_next()
    assert outcome.status == "claimed"
    assert outcome.claim is not None
    assert outcome.claim.source_id == source.id
    assert outcome.claim.api_region == "global"
    assert outcome.claim.ats_provider == "greenhouse"
    assert outcome.claim.board_identifier == "acme"
    assert outcome.claim.company_name == "Acme Corp"


def test_sqlite_provider_filter_trims_only_edge_whitespace(
    db_session, session_factory
):
    edge = _seed_source(
        db_session,
        provider=" \t\nGreenhouse\r\u00a0 ",
        board="edge-whitespace",
    )
    internal_space = _seed_source(
        db_session,
        provider="green house",
        board="internal-space",
    )
    internal_tab = _seed_source(
        db_session,
        provider="green\thouse",
        board="internal-tab",
    )
    whitespace_only = _seed_source(
        db_session,
        provider=" \t\n\r\u00a0",
        board="whitespace-only",
    )
    dialect = db_session.get_bind().dialect.name
    assert dialect == "sqlite"

    matched = set(
        db_session.execute(
            select(JobSource.id).where(
                sql_provider_predicate(dialect=dialect, provider="greenhouse")
            )
        )
        .scalars()
        .all()
    )
    assert matched == {edge.id}
    assert snapshot_from_source_row(edge).ats_provider == "greenhouse"
    assert snapshot_from_source_row(internal_space).ats_provider == "green house"
    assert snapshot_from_source_row(internal_tab).ats_provider == "green\thouse"
    assert snapshot_from_source_row(whitespace_only) is None

    outcome = _service(session_factory).claim_next(provider=" \tGREENHOUSE\n")
    assert outcome.status == "claimed"
    assert outcome.claim is not None
    assert outcome.claim.source_id == edge.id
    assert outcome.claim.source_id not in {
        internal_space.id,
        internal_tab.id,
        whitespace_only.id,
    }


def test_claim_order_uses_eligibility_then_uuid_tiebreak(db_session, session_factory):
    low = _test_uuid(1)
    high = _test_uuid(2)
    later = _test_uuid(0)
    same = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    _seed_source(db_session, source_id=high, board="high", eligible_at=same)
    _seed_source(db_session, source_id=low, board="low", eligible_at=same)
    _seed_source(
        db_session,
        source_id=later,
        board="later",
        eligible_at=same + timedelta(seconds=1),
    )
    svc = _service(session_factory)
    first = svc.claim_next().claim
    second = svc.claim_next().claim
    third = svc.claim_next().claim
    assert first is not None and first.source_id == low
    assert second is not None and second.source_id == high
    assert third is not None and third.source_id == later
    assert svc.claim_next().status == "none"


def test_due_aware_dispatch_leaves_future_sources_unclaimed(db_session, session_factory):
    source = _seed_source(
        db_session,
        board="not-yet-due",
        next_discovery_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    outcome = _service(session_factory).claim_next()

    assert outcome.status == "none"
    assert db_session.get(SourceDispatchClaim, source.id) is None


@pytest.mark.parametrize("blocker", ["live_lease", "running_run"])
def test_due_aware_dispatch_excludes_active_execution_state(
    db_session, session_factory, blocker
):
    source = _seed_source(db_session, board=f"blocked-{blocker}")
    now = datetime.now(timezone.utc)
    if blocker == "live_lease":
        db_session.add(
            SourceExecutionLease(
                source_id=source.id,
                worker_id="active-worker",
                lease_token="active-lease-token",
                lease_expires_at=now + timedelta(minutes=5),
                heartbeat_at=now,
                fencing_version=1,
            )
        )
    else:
        db_session.add(
            DiscoveryRun(
                batch_id=uuid.uuid4(),
                source_id=source.id,
                status="running",
                started_at=now,
                execution_metadata={"fencing_version": 1},
            )
        )
    db_session.commit()

    outcome = _service(session_factory).claim_next()

    assert outcome.status == "none"
    assert db_session.get(SourceDispatchClaim, source.id) is None


# ---------------------------------------------------------------------------
# Claim lifecycle, state, publication and release
# ---------------------------------------------------------------------------


def test_claim_creates_active_version_one_with_hidden_token(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    outcome = svc.claim_next()
    assert outcome.status == "claimed" and outcome.claim is not None
    claim = outcome.claim
    assert claim.state == "active"
    assert claim.dispatch_version == 1
    assert claim.claim_token and len(claim.claim_token) >= 32
    assert claim.claim_token not in repr(claim)
    assert claim.claim_token not in str(claim)
    assert claim.dispatcher_id == "test-dispatcher"
    assert claim.claimed_at < claim.reservation_expires_at
    assert claim.authorization_expires_at == claim.reservation_expires_at
    assert claim.published_at is None
    assert claim.consumed_at is None
    assert claim.released_at is None
    with pytest.raises(FrozenInstanceError):
        claim.state = "released"  # type: ignore[misc]
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "active"
    assert row.claim_token == claim.claim_token
    assert row.batch_id == claim.batch_id


def test_mark_published_extends_once_and_repeated_mark_is_noop(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    claim = svc.claim_next().claim
    assert claim is not None
    first = svc.mark_published(source.id, claim.claim_token, 1)
    assert first.status == "published"
    assert first.published_at is not None
    assert first.authorization_expires_at is not None
    assert first.authorization_expires_at > claim.authorization_expires_at
    original_auth = first.authorization_expires_at
    original_published = first.published_at
    repeated = svc.mark_published(source.id, claim.claim_token, 1)
    assert repeated.status == "already_published"
    assert repeated.authorization_expires_at == original_auth
    assert repeated.published_at == original_published
    assert svc.mark_published(source.id, "wrong-token", 1).status == "superseded"
    assert svc.mark_published(source.id, claim.claim_token, 2).status == "superseded"
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.published_at is not None
    assert _as_utc(row.authorization_expires_at) == _as_utc(original_auth)


def test_worker_may_consume_before_mark_and_run_is_fencing_only(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    claim = svc.claim_next().claim
    assert claim is not None
    started = datetime(2026, 2, 2, 12, 0, tzinfo=timezone.utc)
    consumed = svc.consume_claim_for_run(
        source.id,
        claim.claim_token,
        1,
        fencing_version=7,
        started_at=started,
    )
    assert consumed.status == "consumed"
    assert consumed.run_id is not None
    assert consumed.batch_id == claim.batch_id
    db_session.expire_all()
    claim_row = db_session.get(SourceDispatchClaim, source.id)
    assert claim_row is not None
    assert claim_row.state == "consumed"
    assert claim_row.consumed_at is not None
    assert claim_row.published_at is None
    run = db_session.get(DiscoveryRun, consumed.run_id)
    assert run is not None
    assert run.source_id == source.id
    assert run.batch_id == claim.batch_id
    assert run.status == "running"
    assert run.execution_metadata == {"fencing_version": 7}
    assert claim.claim_token not in repr(run.execution_metadata)
    assert claim.claim_token not in str(run.execution_metadata)
    later_mark = svc.mark_published(source.id, claim.claim_token, 1)
    assert later_mark.status == "already_consumed"
    assert svc.release_claim(source.id, claim.claim_token, 1).status == "already_consumed"
    duplicate = svc.consume_claim_for_run(
        source.id, claim.claim_token, 1, fencing_version=8
    )
    assert duplicate.status == "already_consumed"
    runs = db_session.execute(select(DiscoveryRun)).scalars().all()
    assert len(runs) == 1


def test_consume_rejections_create_no_run_and_leave_claim_unchanged(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    claim = svc.claim_next().claim
    assert claim is not None
    assert (
        svc.consume_claim_for_run(source.id, "bad", 1, fencing_version=1).status
        == "superseded"
    )
    assert (
        svc.consume_claim_for_run(
            source.id, claim.claim_token, 99, fencing_version=1
        ).status
        == "superseded"
    )
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    _set_claim_window(
        db_session,
        source.id,
        claimed_at=past,
        reservation_expires_at=past + timedelta(seconds=60),
        authorization_expires_at=past + timedelta(seconds=60),
    )
    assert (
        svc.consume_claim_for_run(
            source.id, claim.claim_token, 1, fencing_version=1
        ).status
        == "expired"
    )
    assert svc.mark_published(source.id, claim.claim_token, 1).status == "expired"
    assert svc.release_claim(source.id, claim.claim_token, 1).status == "expired"
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "active"
    assert row.published_at is None and row.consumed_at is None
    assert row.released_at is None
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []


def test_release_active_then_idempotent_terminal_outcomes(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    claim = svc.claim_next().claim
    assert claim is not None
    assert svc.release_claim(source.id, "bad", 1).status == "superseded"
    released = svc.release_claim(source.id, claim.claim_token, 1)
    assert released.status == "released"
    assert released.released_at is not None
    assert svc.release_claim(source.id, claim.claim_token, 1).status == "already_released"
    assert svc.mark_published(source.id, claim.claim_token, 1).status == "already_released"
    assert (
        svc.consume_claim_for_run(
            source.id, claim.claim_token, 1, fencing_version=1
        ).status
        == "released"
    )
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "released"
    assert row.released_at is not None
    assert row.consumed_at is None


def test_release_rotates_source_behind_older_unclaimed_source_and_version_increments(
    db_session, session_factory
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    a = _seed_source(db_session, source_id=_test_uuid(1), board="a", eligible_at=old)
    b = _seed_source(
        db_session,
        source_id=_test_uuid(2),
        board="b",
        eligible_at=old + timedelta(seconds=1),
    )
    svc = _service(session_factory)
    first = svc.claim_next().claim
    assert first is not None and first.source_id == a.id
    assert svc.release_claim(a.id, first.claim_token, 1).status == "released"
    second = svc.claim_next().claim
    assert second is not None and second.source_id == b.id
    assert svc.release_claim(b.id, second.claim_token, 1).status == "released"
    third = svc.claim_next().claim
    assert third is not None and third.source_id == a.id
    assert third.dispatch_version == 2
    assert third.claim_token != first.claim_token
    assert svc.mark_published(a.id, first.claim_token, 1).status == "superseded"
    assert (
        svc.consume_claim_for_run(
            a.id, first.claim_token, 1, fencing_version=1
        ).status
        == "superseded"
    )


def test_expired_active_claim_is_reclaimed_with_new_version_and_old_token_rejected(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    old_claim = svc.claim_next().claim
    assert old_claim is not None
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    _set_claim_window(
        db_session,
        source.id,
        claimed_at=past,
        reservation_expires_at=past + timedelta(seconds=60),
        authorization_expires_at=past + timedelta(seconds=60),
    )
    reclaimed = svc.claim_next()
    assert reclaimed.status == "claimed" and reclaimed.claim is not None
    new_claim = reclaimed.claim
    assert new_claim.source_id == source.id
    assert new_claim.dispatch_version == 2
    assert new_claim.claim_token != old_claim.claim_token
    assert new_claim.batch_id != old_claim.batch_id
    assert svc.mark_published(source.id, old_claim.claim_token, 1).status == "superseded"
    assert (
        svc.consume_claim_for_run(
            source.id, old_claim.claim_token, 1, fencing_version=1
        ).status
        == "superseded"
    )
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "active"
    assert row.dispatch_version == 2
    assert row.claim_token == new_claim.claim_token
    assert row.published_at is None and row.consumed_at is None and row.released_at is None


def test_preview_dispatch_reason_codes_and_read_only(db_session, session_factory):
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    inactive = _seed_source(
        db_session,
        source_id=_test_uuid(1),
        board="inactive",
        is_active=False,
        eligible_at=base,
    )
    not_discoverable = _seed_source(
        db_session,
        source_id=_test_uuid(2),
        board=" \t ",
        eligible_at=base + timedelta(seconds=1),
    )
    claimed_source = _seed_source(
        db_session,
        source_id=_test_uuid(3),
        board="claimed",
        eligible_at=base + timedelta(seconds=2),
    )
    valid = _seed_source(
        db_session,
        source_id=_test_uuid(4),
        board="valid",
        eligible_at=base + timedelta(seconds=3),
    )
    svc = _service(session_factory)
    # SQL excludes inactive and non-discoverable rows, so the oldest remaining
    # eligible row is the one that will be actively claimed.
    claim = svc.claim_next().claim
    assert claim is not None and claim.source_id == claimed_source.id

    preview = svc.preview_dispatch(limit=10, include_ineligible=True)
    assert preview.limit == 10
    assert len(preview.results) == 4
    by_id = {item.source_id: item for item in preview.results}
    assert by_id[inactive.id].eligible is False
    assert by_id[inactive.id].reason == "SourceInactive"
    assert by_id[not_discoverable.id].eligible is False
    assert by_id[not_discoverable.id].reason == "SourceNotDiscoverable"
    assert by_id[claimed_source.id].eligible is False
    assert by_id[claimed_source.id].reason == "DispatchClaimed"
    assert by_id[valid.id].eligible is True
    assert by_id[valid.id].reason is None
    # include_ineligible still bounds the number of returned rows.
    limited = svc.preview_dispatch(limit=2, include_ineligible=True)
    assert len(limited.results) == 2
    assert [item.source_id for item in limited.results] == [
        inactive.id,
        not_discoverable.id,
    ]

    eligible_preview = svc.preview_dispatch(limit=10)
    assert [item.source_id for item in eligible_preview.results] == [valid.id]
    assert eligible_preview.results[0].eligible is True
    assert eligible_preview.results[0].reason is None
    assert eligible_preview.results[0].rotation_key is not None

    # Read-only: one claim exists, no runs or other writes were created.
    claims = db_session.execute(select(SourceDispatchClaim)).scalars().all()
    assert len(claims) == 1
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []


def test_due_sources_are_ordered_before_rotation_in_preview_and_claim(
    db_session, session_factory
):
    oldest_due = datetime(2026, 12, 1, tzinfo=timezone.utc)
    later_due = oldest_due + timedelta(hours=1)
    oldest_rotation = datetime(2025, 1, 1, tzinfo=timezone.utc)
    newer_rotation = datetime(2026, 1, 1, tzinfo=timezone.utc)

    due_late_rotation = _seed_source(
        db_session,
        board="due-late-rotation",
        eligible_at=newer_rotation,
        next_discovery_at=oldest_due,
    )
    due_early_rotation = _seed_source(
        db_session,
        board="due-early-rotation",
        eligible_at=oldest_rotation,
        next_discovery_at=oldest_due,
    )
    later_due_early_rotation = _seed_source(
        db_session,
        board="later-due-early-rotation",
        eligible_at=oldest_rotation - timedelta(days=1),
        next_discovery_at=later_due,
    )
    service = _service(session_factory)

    preview = service.preview_dispatch(limit=3)
    assert [item.source_id for item in preview.results] == [
        due_early_rotation.id,
        due_late_rotation.id,
        later_due_early_rotation.id,
    ]

    claimed = service.claim_next()
    assert claimed.status == "claimed"
    assert claimed.claim is not None
    assert claimed.claim.source_id == due_early_rotation.id


@pytest.mark.parametrize(
    "overrides",
    [
        {"state": "bogus"},
        {"state": "consumed", "consumed_at": None},
        {"state": "released", "released_at": None},
        {
            "state": "consumed",
            "consumed_at": _BASE_CLAIM_TIME + timedelta(seconds=1),
            "released_at": _BASE_CLAIM_TIME + timedelta(seconds=1),
        },
        {"state": "active", "consumed_at": _BASE_CLAIM_TIME + timedelta(seconds=1)},
        {"state": "active", "released_at": _BASE_CLAIM_TIME + timedelta(seconds=1)},
        {"dispatch_version": 0},
        {"reservation_expires_at": _BASE_CLAIM_TIME},
        {
            "authorization_expires_at": _BASE_CLAIM_TIME - timedelta(seconds=1),
        },
        {"published_at": _BASE_CLAIM_TIME - timedelta(seconds=1)},
        {
            "state": "consumed",
            "consumed_at": _BASE_CLAIM_TIME - timedelta(seconds=1),
        },
        {
            "state": "released",
            "released_at": _BASE_CLAIM_TIME - timedelta(seconds=1),
        },
        {"dispatcher_id": ""},
        {"claim_token": ""},
    ],
)
def test_check_constraints_reject_inconsistent_claim_rows(db_session, overrides):
    source = _seed_source(db_session)
    bad = SourceDispatchClaim(**_claim_kwargs(source.id, **overrides))
    db_session.add(bad)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_check_constraints_accept_valid_active_consumed_and_released_rows(
    db_session,
):
    active_source = _seed_source(
        db_session, source_id=_test_uuid(1), board="active-valid"
    )
    consumed_source = _seed_source(
        db_session, source_id=_test_uuid(2), board="consumed-valid"
    )
    released_source = _seed_source(
        db_session, source_id=_test_uuid(3), board="released-valid"
    )
    db_session.add_all(
        [
            SourceDispatchClaim(**_claim_kwargs(active_source.id)),
            SourceDispatchClaim(
                **_claim_kwargs(
                    consumed_source.id,
                    state="consumed",
                    consumed_at=_BASE_CLAIM_TIME + timedelta(seconds=1),
                )
            ),
            SourceDispatchClaim(
                **_claim_kwargs(
                    released_source.id,
                    state="released",
                    released_at=_BASE_CLAIM_TIME + timedelta(seconds=1),
                )
            ),
        ]
    )
    db_session.flush()
    db_session.commit()


def test_configuration_and_limit_validation(session_factory):
    with pytest.raises(ValueError):
        _service(session_factory, reservation_ttl_seconds=0)
    with pytest.raises(ValueError):
        _service(session_factory, delivery_ttl_seconds=-1)
    with pytest.raises(ValueError):
        _service(session_factory, publish_attempt_budget_seconds=float("nan"))
    with pytest.raises(ValueError):
        _service(session_factory, max_dispatch_limit=0)
    with pytest.raises(ValueError):
        _service(session_factory, statement_timeout_ms=True)
    with pytest.raises(ValueError):
        _service(session_factory, lock_timeout_ms=-5)
    with pytest.raises(ValueError):
        _service(session_factory, dispatcher_id="   ")
    with pytest.raises(ValueError):
        _service(session_factory, dispatcher_id="x" * 129)
    with pytest.raises(ValueError):
        _service(session_factory, dispatcher_id=123)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        SourceDispatchService(session_factory)  # type: ignore[call-arg]
    svc = _service(session_factory, max_dispatch_limit=2)
    with pytest.raises(ValueError):
        svc.preview_dispatch(3)
    with pytest.raises(ValueError):
        svc.dispatch_batch(3, publisher=object())  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Rolling publication, guard and publisher classification
# ---------------------------------------------------------------------------


class _InspectingPublisher:
    def __init__(self, session_factory, outcomes=None):
        self._session_factory = session_factory
        self._outcomes = list(outcomes or [])
        self.calls = []
        self.commit_checks = []

    def publish(self, claim):
        self.calls.append(claim)
        session = self._session_factory()
        try:
            row = session.get(SourceDispatchClaim, claim.source_id)
            self.commit_checks.append(
                None if row is None else (row.state, row.published_at)
            )
        finally:
            session.close()
        outcome = self._outcomes.pop(0) if self._outcomes else PublishOutcome.accepted()
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


def test_dispatch_batch_rolls_one_claim_publish_mark_at_a_time(
    db_session, session_factory
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    _seed_source(db_session, source_id=_test_uuid(1), board="a", eligible_at=old)
    _seed_source(
        db_session,
        source_id=_test_uuid(2),
        board="b",
        eligible_at=old + timedelta(seconds=1),
    )
    svc = _service(session_factory)
    publisher = _InspectingPublisher(session_factory)
    summary = svc.dispatch_batch(2, publisher)
    assert [item.status for item in summary.items] == ["published", "published"]
    assert [item.mark_status for item in summary.items] == ["published", "published"]
    assert len(publisher.calls) == 2
    # Each claim was committed before publish and not yet marked published.
    assert publisher.commit_checks == [("active", None), ("active", None)]
    assert {c.batch_id for c in publisher.calls} == {summary.batch_id}
    assert [c.dispatch_version for c in publisher.calls] == [1, 1]
    assert len({c.source_id for c in publisher.calls}) == 2
    token = publisher.calls[0].claim_token
    assert token not in repr(summary)
    db_session.expire_all()
    rows = db_session.execute(select(SourceDispatchClaim)).scalars().all()
    assert len(rows) == 2
    assert all(r.state == "active" and r.published_at is not None for r in rows)


def test_dispatch_batch_publisher_rejection_and_ambiguity(
    db_session, session_factory
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for index in range(1, 4):
        _seed_source(
            db_session,
            source_id=_test_uuid(index),
            board=f"b{index}",
            eligible_at=old + timedelta(seconds=index),
        )
    svc = _service(session_factory)
    publisher = _InspectingPublisher(
        session_factory,
        outcomes=[
            PublishOutcome.accepted(),
            PublishRejectedError("definite"),
            RuntimeError("unclassified"),
        ],
    )
    summary = svc.dispatch_batch(3, publisher)
    assert [item.status for item in summary.items] == [
        "published",
        "rejected",
        "ambiguous",
    ]
    by_source = {item.source_id: item for item in summary.items}
    rejected_id = _test_uuid(2)
    ambiguous_id = _test_uuid(3)
    assert by_source[rejected_id].release_status == "released"
    assert by_source[ambiguous_id].error == "PublisherAmbiguous"
    db_session.expire_all()
    rejected = db_session.get(SourceDispatchClaim, rejected_id)
    ambiguous = db_session.get(SourceDispatchClaim, ambiguous_id)
    accepted = db_session.get(SourceDispatchClaim, _test_uuid(1))
    assert accepted is not None and accepted.state == "active"
    assert accepted.published_at is not None
    assert rejected is not None and rejected.state == "released"
    assert rejected.released_at is not None and rejected.published_at is None
    assert ambiguous is not None and ambiguous.state == "active"
    assert ambiguous.published_at is None and ambiguous.released_at is None


def test_ambiguous_typed_error_leaves_active_and_can_still_be_consumed(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    publisher = _InspectingPublisher(
        session_factory, outcomes=[PublishAmbiguousError("timeout")]
    )
    summary = svc.dispatch_batch(1, publisher)
    assert summary.items[0].status == "ambiguous"
    claim = publisher.calls[0]
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "active"
    assert row.published_at is None and row.released_at is None
    consumed = svc.consume_claim_for_run(
        source.id, claim.claim_token, claim.dispatch_version, fencing_version=1
    )
    assert consumed.status == "consumed"


def test_pre_publish_guard_releases_late_claim_without_calling_publisher(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(
        session_factory,
        reservation_ttl_seconds=300,
        delivery_ttl_seconds=600,
        publish_attempt_budget_seconds=30,
    )
    claim = svc.claim_next().claim
    assert claim is not None
    now = datetime.now(timezone.utc)
    _set_claim_window(
        db_session,
        source.id,
        claimed_at=now - timedelta(seconds=50),
        reservation_expires_at=now + timedelta(seconds=5),
        authorization_expires_at=now + timedelta(seconds=60),
    )
    publisher = _InspectingPublisher(session_factory)
    item = svc._publish_one(claim, publisher)
    assert publisher.calls == []
    assert item.status == "not_published"
    assert item.release_status == "released"
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "released"
    assert row.released_at is not None


def test_sqlite_functional_fallback_does_not_claim_skip_locked():
    """SQLite has no FOR UPDATE/SKIP LOCKED; documentation is explicit."""
    module = __import__(
        "app.services.source_dispatch_service", fromlist=["__doc__"]
    )
    doc = module.__doc__ or ""
    assert "SQLite" in doc
    assert "functional" in doc.lower()
    assert "SKIP LOCKED" in doc
    assert sqlite3.sqlite_version


# ---------------------------------------------------------------------------
# PostgreSQL concurrency tests (@pytest.mark.pg; skipped without PG fixture)
# ---------------------------------------------------------------------------


def _pg_service(pg_session_factory, **overrides):
    params = dict(
        reservation_ttl_seconds=300,
        delivery_ttl_seconds=600,
        publish_attempt_budget_seconds=30,
        max_dispatch_limit=10,
        statement_timeout_ms=5000,
        lock_timeout_ms=5000,
        dispatcher_id="pg-dispatcher",
    )
    params.update(overrides)
    return SourceDispatchService(pg_session_factory, **params)


def _pg_seed(pg_session_factory, *, board, eligible_at=None, source_id=None):
    session = pg_session_factory()
    try:
        with session.begin():
            source = JobSource(
                ats_provider="greenhouse",
                api_region="global",
                board_identifier=board,
                company_name=f"{board} Corp",
                is_active=True,
                failure_count=0,
                dispatch_eligible_at=eligible_at
                or datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            if source_id is not None:
                source.id = source_id
            session.add(source)
            session.flush()
            return source.id
    finally:
        session.close()


def _run_concurrent(*callables):
    barrier = threading.Barrier(len(callables))
    results = [None] * len(callables)
    errors = [None] * len(callables)

    def runner(index, fn):
        try:
            barrier.wait(timeout=10)
            results[index] = fn()
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors[index] = exc

    threads = [
        threading.Thread(target=runner, args=(i, fn)) for i, fn in enumerate(callables)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)
    assert all(not thread.is_alive() for thread in threads)
    assert errors == [None] * len(callables), errors
    return results


@pytest.mark.pg
def test_pg_head_lock_contention_skips_locked_oldest_rows(
    pg_test_session_factory,
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    ids = [
        _pg_seed(
            pg_test_session_factory,
            board=f"contended-{i}",
            eligible_at=old + timedelta(seconds=i),
        )
        for i in range(5)
    ]
    holder = pg_test_session_factory()
    try:
        with holder.begin():
            holder.execute(
                select(JobSource.id)
                .where(JobSource.id.in_(ids[:3]))
                .with_for_update()
            ).all()
            svc = _pg_service(pg_test_session_factory)
            outcome = svc.claim_next()
            assert outcome.status == "claimed"
            assert outcome.claim is not None
            assert outcome.claim.source_id == ids[3]
    finally:
        holder.close()
    svc = _pg_service(pg_test_session_factory)
    later = svc.claim_next()
    assert later.status == "claimed"
    assert later.claim is not None
    assert later.claim.source_id == ids[0]


@pytest.mark.pg
def test_pg_concurrent_dispatchers_claim_distinct_sources(
    pg_test_session_factory,
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    source_ids = {
        _pg_seed(
            pg_test_session_factory,
            board=f"race-{i}",
            eligible_at=old + timedelta(seconds=i),
        )
        for i in range(2)
    }

    def claim(dispatcher):
        return _pg_service(
            pg_test_session_factory, dispatcher_id=dispatcher
        ).claim_next()

    outcomes = _run_concurrent(
        lambda: claim("dispatcher-a"), lambda: claim("dispatcher-b")
    )
    claimed_ids = {
        o.claim.source_id for o in outcomes if o.status == "claimed" and o.claim
    }
    statuses = sorted(o.status for o in outcomes)
    assert len(claimed_ids) == len(
        [o for o in outcomes if o.status == "claimed"]
    )
    assert statuses.count("claimed") >= 1
    if statuses.count("claimed") == 1:
        # Race on the single oldest source: loser may see no remaining source
        # only if it ran before the other committed; retry finds the next.
        retry = _pg_service(pg_test_session_factory).claim_next()
        assert retry.status == "claimed" and retry.claim is not None
        claimed_ids.add(retry.claim.source_id)
    assert claimed_ids <= source_ids
    assert len(claimed_ids) == 2


@pytest.mark.pg
def test_pg_manual_admission_races_due_aware_dispatch(pg_test_session_factory):
    source_id = _pg_seed(pg_test_session_factory, board="manual-dispatch-race")
    manual_service = SourceExecutionLeaseService(
        pg_test_session_factory,
        worker_id="manual-race-worker",
        lease_ttl_seconds=300,
    )
    manual_outcome, dispatch_outcome = _run_concurrent(
        lambda: manual_service.acquire_manual(source_id),
        lambda: _pg_service(pg_test_session_factory).claim_next(),
    )

    if manual_outcome.status == "acquired":
        assert manual_outcome.grant is not None
        assert dispatch_outcome.status == "none"
        manual_service.release(manual_outcome.grant)
    else:
        assert manual_outcome.status == "already_leased"
        assert dispatch_outcome.status == "claimed"
        assert dispatch_outcome.claim is not None
        assert dispatch_outcome.claim.source_id == source_id


@pytest.mark.pg
@pytest.mark.parametrize(
    ("initially_active", "reactivate", "expect_claim_after_commit"),
    [(True, False, False), (False, True, True)],
)
def test_pg_source_activation_races_due_selection(
    pg_test_session_factory,
    initially_active,
    reactivate,
    expect_claim_after_commit,
):
    source_id = _pg_seed(pg_test_session_factory, board=f"activation-race-{initially_active}")
    session = pg_test_session_factory()
    try:
        with session.begin():
            source = session.get(JobSource, source_id)
            source.is_active = initially_active
            if not initially_active:
                source.next_discovery_at = None
    finally:
        session.close()

    holder = pg_test_session_factory()
    selection_barrier = threading.Barrier(2)
    selection_outcome = {}

    def select_due_source():
        selection_barrier.wait(timeout=10)
        selection_outcome["outcome"] = _pg_service(
            pg_test_session_factory
        ).claim_next()

    try:
        holder.begin()
        locked_source = holder.execute(
            select(JobSource).where(JobSource.id == source_id).with_for_update()
        ).scalar_one()
        SourceRegistryService(holder).set_active(
            "greenhouse",
            "global",
            locked_source.board_identifier,
            not initially_active,
        )
        thread = threading.Thread(target=select_due_source)
        thread.start()
        selection_barrier.wait(timeout=10)
        thread.join(timeout=10)
        assert not thread.is_alive()
        assert selection_outcome["outcome"].status == "none"
        holder.commit()
    finally:
        if holder.in_transaction():
            holder.rollback()
        holder.close()

    after_commit = _pg_service(pg_test_session_factory).claim_next()
    if expect_claim_after_commit:
        assert reactivate is True
        assert after_commit.status == "claimed"
        assert after_commit.claim is not None
        assert after_commit.claim.source_id == source_id
    else:
        assert reactivate is False
        assert after_commit.status == "none"


@pytest.mark.pg
def test_pg_active_lease_excludes_due_dispatch(pg_test_session_factory):
    source_id = _pg_seed(pg_test_session_factory, board="active-lease-excludes")
    lease_service = SourceExecutionLeaseService(
        pg_test_session_factory,
        worker_id="active-lease-exclusion-worker",
        lease_ttl_seconds=300,
    )
    acquired = lease_service.acquire(source_id)
    assert acquired.status == "acquired"
    assert acquired.grant is not None
    outcome = _pg_service(pg_test_session_factory).claim_next()
    assert outcome.status == "none"
    assert lease_service.release(acquired.grant).status == "released"


@pytest.mark.pg
def test_pg_running_run_excludes_due_dispatch(pg_test_session_factory):
    source_id = _pg_seed(pg_test_session_factory, board="running-run-excludes")
    session = pg_test_session_factory()
    try:
        with session.begin():
            session.add(
                DiscoveryRun(
                    batch_id=uuid.uuid4(),
                    source_id=source_id,
                    status="running",
                    started_at=datetime.now(timezone.utc),
                    execution_metadata={"fencing_version": 1},
                )
            )
    finally:
        session.close()

    outcome = _pg_service(pg_test_session_factory).claim_next()
    assert outcome.status == "none"


@pytest.mark.pg
def test_pg_worker_consume_mark_and_release_races_single_run(
    pg_test_session_factory,
):
    # Make source-selection order deterministic. _pg_seed defaults both rows
    # to the same eligibility timestamp, in which case the UUID tie-breaker
    # can select either row first; insertion order is not a selection contract.
    first_eligible_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    first_id = _pg_seed(
        pg_test_session_factory,
        board="mark-race",
        eligible_at=first_eligible_at,
    )
    second_id = _pg_seed(
        pg_test_session_factory,
        board="release-race",
        eligible_at=first_eligible_at + timedelta(seconds=1),
    )
    svc = _pg_service(pg_test_session_factory)
    claim_mark = svc.claim_next().claim
    assert claim_mark is not None
    assert claim_mark.source_id == first_id
    consume_mark, mark_result = _run_concurrent(
        lambda: svc.consume_claim_for_run(
            claim_mark.source_id,
            claim_mark.claim_token,
            claim_mark.dispatch_version,
            fencing_version=1,
        ),
        lambda: svc.mark_published(
            claim_mark.source_id,
            claim_mark.claim_token,
            claim_mark.dispatch_version,
        ),
    )
    assert consume_mark.status == "consumed"
    assert consume_mark.run_id is not None
    assert mark_result.status in ("published", "already_consumed")

    claim_release = svc.claim_next().claim
    assert claim_release is not None
    assert claim_release.source_id == second_id
    consume_release, release_result = _run_concurrent(
        lambda: svc.consume_claim_for_run(
            claim_release.source_id,
            claim_release.claim_token,
            claim_release.dispatch_version,
            fencing_version=1,
        ),
        lambda: svc.release_claim(
            claim_release.source_id,
            claim_release.claim_token,
            claim_release.dispatch_version,
        ),
    )
    assert release_result.status in ("released", "already_consumed")
    if release_result.status == "released":
        assert consume_release.status == "released"
        assert consume_release.run_id is None
    else:
        assert consume_release.status == "consumed"
        assert consume_release.run_id is not None
    session = pg_test_session_factory()
    try:
        with session.begin():
            runs = session.execute(select(DiscoveryRun)).scalars().all()
            # One run for the consume/mark winner; release winner may have zero.
            assert len(runs) in (1, 2)
            assert all(r.source_id in (first_id, second_id) for r in runs)
            first_claim = session.get(SourceDispatchClaim, first_id)
            second_claim = session.get(SourceDispatchClaim, second_id)
            assert first_claim is not None and first_claim.state == "consumed"
            assert second_claim is not None
    finally:
        session.close()


@pytest.mark.pg
def test_pg_mark_timeout_is_typed_when_source_row_locked(
    pg_test_session_factory,
):
    source_id = _pg_seed(pg_test_session_factory, board="timeout")
    svc = _pg_service(pg_test_session_factory, lock_timeout_ms=100)
    claim = svc.claim_next().claim
    assert claim is not None
    holder = pg_test_session_factory()
    try:
        txn = holder.begin()
        try:
            holder.execute(
                select(JobSource).where(JobSource.id == source_id).with_for_update()
            ).scalar_one()
            outcome = svc.mark_published(
                source_id, claim.claim_token, claim.dispatch_version
            )
            assert outcome.status == "timeout"
            assert outcome.error == "MarkPublishedTimeout"
        finally:
            txn.rollback()
    finally:
        holder.close()


@pytest.mark.pg
def test_pg_fields_use_clock_timestamp_and_reclaim_expired(
    pg_test_session_factory,
):
    source_id = _pg_seed(pg_test_session_factory, board="clock")
    svc = _pg_service(pg_test_session_factory)
    claim = svc.claim_next().claim
    assert claim is not None
    session = pg_test_session_factory()
    try:
        with session.begin():
            session.execute(
                update(SourceDispatchClaim)
                .where(SourceDispatchClaim.source_id == source_id)
                .values(
                    claimed_at=text("clock_timestamp() - interval '2 hours'"),
                    reservation_expires_at=text(
                        "clock_timestamp() - interval '1 hour'"
                    ),
                    authorization_expires_at=text(
                        "clock_timestamp() - interval '1 hour'"
                    ),
                )
            )
    finally:
        session.close()
    reclaimed = svc.claim_next().claim
    assert reclaimed is not None
    assert reclaimed.source_id == source_id
    assert reclaimed.dispatch_version == 2
    result = svc.mark_published(source_id, claim.claim_token, 1)
    assert result.status == "superseded"


# ---------------------------------------------------------------------------
# Migration 0008 verification
# ---------------------------------------------------------------------------


_MIGRATION_0008_PATH = (
    pathlib.Path(__file__).resolve().parents[1]
    / "alembic"
    / "versions"
    / "0008_add_source_dispatch_claims_and_eligibility.py"
)


def _load_migration_0008():
    spec = importlib.util.spec_from_file_location(
        "migration_0008_source_dispatch", _MIGRATION_0008_PATH
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _run_migration_0008(engine, direction: str) -> None:
    migration = _load_migration_0008()
    with engine.begin() as conn:
        context = MigrationContext.configure(conn)
        with Operations.context(context):
            if direction == "upgrade":
                migration.upgrade()
            else:
                migration.downgrade()


def _legacy_0007_sqlite_engine():
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE job_sources (
                    id CHAR(32) NOT NULL PRIMARY KEY,
                    company_name VARCHAR(255) NOT NULL,
                    ats_provider VARCHAR(50) NOT NULL,
                    board_identifier VARCHAR(120),
                    careers_url VARCHAR(512),
                    api_region VARCHAR(20) NOT NULL DEFAULT 'global',
                    is_active BOOLEAN NOT NULL DEFAULT 1,
                    last_checked_at DATETIME,
                    last_success_at DATETIME,
                    failure_count INTEGER NOT NULL DEFAULT 0,
                    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
        )
        conn.execute(
            text(
                "INSERT INTO job_sources "
                "(id, company_name, ats_provider, board_identifier, is_active) "
                "VALUES ('s1', 'Acme', 'greenhouse', 'acme', 1), "
                "       ('s2', 'Inactive', 'greenhouse', 'inactive', 0)"
            )
        )
    return engine


def _sqlite_columns(conn, table: str) -> dict[str, tuple]:
    rows = conn.execute(text(f"PRAGMA table_info({table})")).all()
    return {row[1]: tuple(row) for row in rows}


def _sqlite_tables(conn) -> set[str]:
    rows = conn.execute(
        text("SELECT name FROM sqlite_master WHERE type = 'table'")
    ).all()
    return {row[0] for row in rows}


def test_migration_0008_upgrade_backfill_and_downgrade_sqlite():
    engine = _legacy_0007_sqlite_engine()
    with engine.connect() as conn:
        assert "dispatch_eligible_at" not in _sqlite_columns(conn, "job_sources")
        assert "source_dispatch_claims" not in _sqlite_tables(conn)

    _run_migration_0008(engine, "upgrade")

    with engine.begin() as conn:
        columns = _sqlite_columns(conn, "job_sources")
        assert "dispatch_eligible_at" in columns
        column_row = columns["dispatch_eligible_at"]
        assert column_row[3] == 1  # PRAGMA table_info notnull
        assert column_row[4] is not None  # server default preserved
        rows = conn.execute(
            text("SELECT id, dispatch_eligible_at FROM job_sources ORDER BY id")
        ).all()
        assert [row[0] for row in rows] == ["s1", "s2"]
        assert all(row[1] is not None for row in rows)
        conn.execute(
            text(
                "INSERT INTO job_sources "
                "(id, company_name, ats_provider, board_identifier, is_active) "
                "VALUES ('s3', 'New', 'lever', 'new', 1)"
            )
        )
        defaulted = conn.execute(
            text("SELECT dispatch_eligible_at FROM job_sources WHERE id = 's3'")
        ).scalar_one()
        assert defaulted is not None
        assert "source_dispatch_claims" in _sqlite_tables(conn)
        indexes = {
            row[0]
            for row in conn.execute(
                text(
                    "SELECT name FROM sqlite_master "
                    "WHERE type = 'index' AND tbl_name IN "
                    "('job_sources', 'source_dispatch_claims')"
                )
            ).all()
        }
        assert "ix_job_sources_active_dispatch_eligible" in indexes
        assert "ix_source_dispatch_claims_rotation" in indexes

    with pytest.raises(IntegrityError):
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO job_sources "
                    "(id, company_name, ats_provider, board_identifier, "
                    "is_active, dispatch_eligible_at) "
                    "VALUES ('bad', 'Bad', 'lever', 'bad', 1, NULL)"
                )
            )

    _run_migration_0008(engine, "downgrade")

    with engine.connect() as conn:
        assert "dispatch_eligible_at" not in _sqlite_columns(conn, "job_sources")
        assert "source_dispatch_claims" not in _sqlite_tables(conn)
        remaining = conn.execute(
            text("SELECT id FROM job_sources ORDER BY id")
        ).all()
        assert [row[0] for row in remaining] == ["s1", "s2", "s3"]


def test_migration_0008_downgrade_guard_blocks_active_claim():
    engine = _legacy_0007_sqlite_engine()
    _run_migration_0008(engine, "upgrade")
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO source_dispatch_claims "
                "(source_id, state, dispatcher_id, claim_token, batch_id, "
                "dispatch_version, claimed_at, reservation_expires_at, "
                "authorization_expires_at, created_at, updated_at) "
                "VALUES ('s1', 'active', 'dispatcher-1', 'token-1', 'batch-1', 1, "
                "'2026-01-01 00:00:00', '2026-01-01 00:01:00', "
                "'2026-01-01 00:01:00', '2026-01-01 00:00:00', "
                "'2026-01-01 00:00:00')"
            )
        )

    with pytest.raises(RuntimeError, match="Downgrade preflight failed"):
        _run_migration_0008(engine, "downgrade")

    with engine.connect() as conn:
        assert "dispatch_eligible_at" in _sqlite_columns(conn, "job_sources")
        assert "source_dispatch_claims" in _sqlite_tables(conn)

    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE source_dispatch_claims "
                "SET state = 'released', released_at = '2026-01-01 00:02:00' "
                "WHERE source_id = 's1'"
            )
        )
    _run_migration_0008(engine, "downgrade")
    with engine.connect() as conn:
        assert "dispatch_eligible_at" not in _sqlite_columns(conn, "job_sources")
        assert "source_dispatch_claims" not in _sqlite_tables(conn)


# ---------------------------------------------------------------------------
# Required dispatch_version contract and SQL claim exclusion
# ---------------------------------------------------------------------------


def test_claim_mutations_require_explicit_dispatch_version(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    claim = svc.claim_next().claim
    assert claim is not None

    with pytest.raises(TypeError):
        svc.mark_published(source.id, claim.claim_token)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        svc.release_claim(source.id, claim.claim_token)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        svc.consume_claim_for_run(  # type: ignore[call-arg]
            source.id, claim.claim_token, fencing_version=1
        )

    for bad_version in (None, True, 0, -1, "1"):
        with pytest.raises(ValueError):
            svc.mark_published(
                source.id, claim.claim_token, bad_version  # type: ignore[arg-type]
            )
        with pytest.raises(ValueError):
            svc.release_claim(
                source.id, claim.claim_token, bad_version  # type: ignore[arg-type]
            )
        with pytest.raises(ValueError):
            svc.consume_claim_for_run(
                source.id,
                claim.claim_token,
                bad_version,  # type: ignore[arg-type]
                fencing_version=1,
            )

    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None
    assert row.state == "active"
    assert row.dispatch_version == 1
    assert row.claim_token == claim.claim_token
    assert row.published_at is None and row.consumed_at is None
    assert row.released_at is None
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []


def test_stale_token_and_version_cannot_mutate_successor_claim(
    db_session, session_factory
):
    source = _seed_source(db_session)
    svc = _service(session_factory)
    old_claim = svc.claim_next().claim
    assert old_claim is not None
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    _set_claim_window(
        db_session,
        source.id,
        claimed_at=past,
        reservation_expires_at=past + timedelta(seconds=60),
        authorization_expires_at=past + timedelta(seconds=60),
    )
    successor = svc.claim_next().claim
    assert successor is not None
    assert successor.source_id == source.id
    assert successor.dispatch_version == 2
    assert successor.claim_token != old_claim.claim_token

    db_session.expire_all()
    before = db_session.get(SourceDispatchClaim, source.id)
    assert before is not None
    snapshot = (
        before.state,
        before.dispatch_version,
        before.claim_token,
        before.batch_id,
        before.claimed_at,
        before.reservation_expires_at,
        before.authorization_expires_at,
        before.published_at,
        before.consumed_at,
        before.released_at,
    )

    attempts = (
        (old_claim.claim_token, 1),
        (old_claim.claim_token, successor.dispatch_version),
        (successor.claim_token, 1),
        ("wrong-token", successor.dispatch_version),
    )
    for token, version in attempts:
        assert svc.mark_published(source.id, token, version).status == "superseded"
        assert svc.release_claim(source.id, token, version).status == "superseded"
        assert (
            svc.consume_claim_for_run(
                source.id, token, version, fencing_version=1
            ).status
            == "superseded"
        )

    db_session.expire_all()
    after = db_session.get(SourceDispatchClaim, source.id)
    assert after is not None
    assert (
        after.state,
        after.dispatch_version,
        after.claim_token,
        after.batch_id,
        after.claimed_at,
        after.reservation_expires_at,
        after.authorization_expires_at,
        after.published_at,
        after.consumed_at,
        after.released_at,
    ) == snapshot
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []


def test_sql_dispatch_eligible_predicate_excludes_only_active_unexpired_claims(
    db_session,
):
    now = datetime.now(timezone.utc)
    active_source = _seed_source(
        db_session, source_id=_test_uuid(11), board="sql-active"
    )
    expired_source = _seed_source(
        db_session, source_id=_test_uuid(12), board="sql-expired"
    )
    consumed_source = _seed_source(
        db_session, source_id=_test_uuid(13), board="sql-consumed"
    )
    released_source = _seed_source(
        db_session, source_id=_test_uuid(14), board="sql-released"
    )
    unclaimed_source = _seed_source(
        db_session, source_id=_test_uuid(15), board="sql-unclaimed"
    )

    def claim_for(source_id, **overrides):
        values = _claim_kwargs(
            source_id,
            claimed_at=now - timedelta(minutes=5),
            reservation_expires_at=now - timedelta(minutes=4),
            authorization_expires_at=now - timedelta(minutes=4),
        )
        values.update(overrides)
        return SourceDispatchClaim(**values)

    db_session.add_all(
        [
            claim_for(
                active_source.id,
                reservation_expires_at=now + timedelta(minutes=5),
                authorization_expires_at=now + timedelta(minutes=5),
            ),
            claim_for(expired_source.id),
            claim_for(
                consumed_source.id,
                state="consumed",
                consumed_at=now - timedelta(minutes=3),
            ),
            claim_for(
                released_source.id,
                state="released",
                released_at=now - timedelta(minutes=3),
            ),
        ]
    )
    db_session.commit()

    dialect = db_session.get_bind().dialect.name
    stmt = (
        select(JobSource.id)
        .outerjoin(
            SourceDispatchClaim,
            SourceDispatchClaim.source_id == JobSource.id,
        )
        .where(
            sql_dispatch_eligible_predicate(
                dialect=dialect,
                now_expr=func.current_timestamp(),
            )
        )
    )
    eligible_ids = set(db_session.execute(stmt).scalars().all())
    assert active_source.id not in eligible_ids
    assert expired_source.id in eligible_ids
    assert consumed_source.id in eligible_ids
    assert released_source.id in eligible_ids
    assert unclaimed_source.id in eligible_ids


# ---------------------------------------------------------------------------
# Stale snapshot retry and fairness rotation
# ---------------------------------------------------------------------------


def test_claim_next_retries_stale_candidate_without_overwriting_successor(
    db_session, session_factory, monkeypatch
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    first = _seed_source(
        db_session, source_id=_test_uuid(21), board="stale-first", eligible_at=old
    )
    second = _seed_source(
        db_session,
        source_id=_test_uuid(22),
        board="stale-second",
        eligible_at=old + timedelta(seconds=1),
    )
    real_tx = SourceDispatchService._claim_next_tx
    attempts = []

    def wrapped(self, batch_id, *, excluded, after_due, after_key, after_id):
        attempts.append(True)
        if len(attempts) == 1:
            other = _service(session_factory, dispatcher_id="other-dispatcher")
            winner = real_tx(
                other,
                batch_id,
                excluded=excluded,
                after_due=after_due,
                after_key=after_key,
                after_id=after_id,
            )
            assert winner.status == "claimed"
            assert winner.claim is not None
            assert winner.claim.source_id == first.id
            raise _StaleCandidate()
        return real_tx(
            self,
            batch_id,
            excluded=excluded,
            after_due=after_due,
            after_key=after_key,
            after_id=after_id,
        )

    monkeypatch.setattr(SourceDispatchService, "_claim_next_tx", wrapped)
    svc = _service(session_factory)
    outcome = svc.claim_next()

    assert len(attempts) == 2
    assert outcome.status == "claimed"
    assert outcome.claim is not None
    assert outcome.claim.source_id == second.id
    assert outcome.claim.dispatch_version == 1

    db_session.expire_all()
    first_row = db_session.get(SourceDispatchClaim, first.id)
    second_row = db_session.get(SourceDispatchClaim, second.id)
    assert first_row is not None and first_row.state == "active"
    assert first_row.dispatch_version == 1
    assert first_row.dispatcher_id == "other-dispatcher"
    assert second_row is not None and second_row.state == "active"
    assert second_row.dispatch_version == 1


def test_claim_next_stale_retry_is_bounded(db_session, session_factory, monkeypatch):
    _seed_source(db_session)
    calls = []

    def always_stale(self, batch_id, *, excluded, after_due, after_key, after_id):
        calls.append(True)
        raise _StaleCandidate()

    monkeypatch.setattr(SourceDispatchService, "_claim_next_tx", always_stale)
    outcome = _service(session_factory).claim_next()
    assert outcome.status == "failed"
    assert outcome.error == "StaleSnapshotRetryExhausted"
    assert len(calls) == MAX_STALE_SNAPSHOT_RETRIES + 1


def test_older_source_rotates_ahead_of_newly_registered_source(
    db_session, session_factory
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    older = _seed_source(
        db_session, source_id=_test_uuid(31), board="older", eligible_at=old
    )
    newer = _seed_source(
        db_session,
        source_id=_test_uuid(32),
        board="newer",
        eligible_at=old + timedelta(days=1),
    )
    svc = _service(session_factory)

    first = svc.claim_next().claim
    assert first is not None and first.source_id == older.id
    assert svc.release_claim(older.id, first.claim_token, first.dispatch_version).status == "released"

    second = svc.claim_next().claim
    assert second is not None and second.source_id == newer.id
    assert second.dispatch_version == 1


def test_continuous_ingestion_does_not_starve_unserviced_sources(
    db_session, session_factory
):
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    existing = _seed_source(
        db_session,
        source_id=_test_uuid(41),
        board="existing",
        eligible_at=base,
        next_discovery_at=base,
    )
    arrivals = [
        _seed_source(
            db_session,
            source_id=_test_uuid(42 + index),
            board=f"arrival-{index}",
            eligible_at=base + timedelta(days=index + 1),
            next_discovery_at=base,
        )
        for index in range(3)
    ]
    svc = _service(session_factory)
    claimed_order = []

    for turn in range(4):
        if turn > 0:
            _seed_source(
                db_session,
                source_id=_test_uuid(50 + turn),
                board=f"late-arrival-{turn}",
                eligible_at=base + timedelta(days=10 + turn),
                next_discovery_at=base,
            )
        outcome = svc.claim_next()
        assert outcome.status == "claimed" and outcome.claim is not None
        claim = outcome.claim
        claimed_order.append(claim.source_id)
        assert (
            svc.release_claim(
                claim.source_id, claim.claim_token, claim.dispatch_version
            ).status
            == "released"
        )

    assert claimed_order == [existing.id] + [source.id for source in arrivals]
    assert len(set(claimed_order)) == 4


def test_consume_claim_for_run_confirmed_commit_returns_consumed(
    db_session, session_factory
):
    source = _seed_source(db_session)
    claim = _service(session_factory).claim_next().claim
    assert claim is not None
    commits = []

    class _TrackingSession:
        def __init__(self, inner):
            self._inner = inner

        def commit(self):
            commits.append(True)
            return self._inner.commit()

        def __getattr__(self, name):
            return getattr(self._inner, name)

    def tracking_factory():
        return _TrackingSession(session_factory())

    outcome = _service(tracking_factory).consume_claim_for_run(
        source.id,
        claim.claim_token,
        claim.dispatch_version,
        fencing_version=3,
    )

    assert outcome.status == "consumed"
    assert outcome.error is None
    assert outcome.run_id is not None
    assert outcome.batch_id == claim.batch_id
    assert commits == [True]
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "consumed"
    assert row.consumed_at is not None
    run = db_session.get(DiscoveryRun, outcome.run_id)
    assert run is not None
    assert run.status == "running"
    assert run.source_id == source.id
    assert run.batch_id == claim.batch_id
    assert run.execution_metadata == {"fencing_version": 3}


def test_consume_claim_for_run_pre_commit_failure_rolls_back_without_mutation(
    db_session, session_factory
):
    source = _seed_source(db_session)
    claim = _service(session_factory).claim_next().claim
    assert claim is not None

    class _FlushFailSession:
        def __init__(self, inner):
            self._inner = inner

        def flush(self):
            raise OperationalError(
                "INSERT", {}, RuntimeError("simulated pre-commit failure")
            )

        def __getattr__(self, name):
            return getattr(self._inner, name)

    def failing_factory():
        return _FlushFailSession(session_factory())

    outcome = _service(failing_factory).consume_claim_for_run(
        source.id,
        claim.claim_token,
        claim.dispatch_version,
        fencing_version=2,
    )

    assert outcome.status == "failed"
    assert outcome.error == "ConsumeClaimFailed"
    assert outcome.run_id is None
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None
    assert row.state == "active"
    assert row.dispatch_version == claim.dispatch_version
    assert row.claim_token == claim.claim_token
    assert row.consumed_at is None
    assert row.released_at is None
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []


def test_consume_claim_for_run_commit_ack_lost_returns_outcome_unknown(
    db_session, session_factory
):
    source = _seed_source(db_session)
    claim = _service(session_factory).claim_next().claim
    assert claim is not None
    token = claim.claim_token
    sessions = []

    class _LostAckSession:
        def __init__(self, inner):
            self._inner = inner
            self.commit_calls = 0

        def commit(self):
            self.commit_calls += 1
            self._inner.commit()
            raise OperationalError(
                "COMMIT",
                {"claim_token": token},
                RuntimeError(f"connection lost after commit token={token}"),
            )

        def __getattr__(self, name):
            return getattr(self._inner, name)

    def lossy_factory():
        wrapped = _LostAckSession(session_factory())
        sessions.append(wrapped)
        return wrapped

    outcome = _service(lossy_factory).consume_claim_for_run(
        source.id,
        token,
        claim.dispatch_version,
        fencing_version=5,
    )

    assert outcome.status == "outcome_unknown"
    assert outcome.error == "DispatchConsumeOutcomeUnknown"
    assert outcome.run_id is None
    assert outcome.batch_id is None
    assert token not in repr(outcome)
    assert token not in str(outcome)
    assert len(sessions) == 1
    assert sessions[0].commit_calls == 1
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "consumed"
    assert row.consumed_at is not None
    runs = db_session.execute(select(DiscoveryRun)).scalars().all()
    assert len(runs) == 1
    assert runs[0].status == "running"
    assert runs[0].source_id == source.id
    assert runs[0].batch_id == claim.batch_id
    assert runs[0].execution_metadata == {"fencing_version": 5}
    assert token not in repr(runs[0].execution_metadata)


@pytest.mark.pg
def test_pg_consume_commit_ack_lost_returns_outcome_unknown(
    pg_test_session_factory,
):
    source_id = _pg_seed(pg_test_session_factory, board="pg-ack-lost")
    claim = _pg_service(pg_test_session_factory).claim_next().claim
    assert claim is not None
    token = claim.claim_token
    sessions = []

    class _LostAckSession:
        def __init__(self, inner):
            self._inner = inner
            self.commit_calls = 0

        def commit(self):
            self.commit_calls += 1
            self._inner.commit()
            raise OperationalError(
                "COMMIT",
                {"claim_token": token},
                RuntimeError(f"connection lost after commit token={token}"),
            )

        def __getattr__(self, name):
            return getattr(self._inner, name)

    def lossy_factory():
        wrapped = _LostAckSession(pg_test_session_factory())
        sessions.append(wrapped)
        return wrapped

    outcome = _pg_service(lossy_factory).consume_claim_for_run(
        source_id,
        token,
        claim.dispatch_version,
        fencing_version=4,
    )

    assert outcome.status == "outcome_unknown"
    assert outcome.error == "DispatchConsumeOutcomeUnknown"
    assert outcome.run_id is None
    assert outcome.batch_id is None
    assert token not in repr(outcome)
    assert token not in str(outcome)
    assert len(sessions) == 1
    assert sessions[0].commit_calls == 1

    session = pg_test_session_factory()
    try:
        with session.begin():
            row = session.get(SourceDispatchClaim, source_id)
            assert row is not None and row.state == "consumed"
            assert row.consumed_at is not None
            runs = session.execute(select(DiscoveryRun)).scalars().all()
            assert len(runs) == 1
            assert runs[0].status == "running"
            assert runs[0].source_id == source_id
            assert runs[0].execution_metadata == {"fencing_version": 4}
    finally:
        session.close()


@pytest.mark.pg
def test_pg_head_lock_contention_100_sources_oldest_20_locked(
    pg_test_session_factory,
):
    old = datetime(2026, 1, 1, tzinfo=timezone.utc)
    session = pg_test_session_factory()
    try:
        with session.begin():
            sources = [
                JobSource(
                    ats_provider="greenhouse",
                    api_region="global",
                    board_identifier=f"contended-100-{index}",
                    company_name=f"Contended {index} Corp",
                    is_active=True,
                    failure_count=0,
                    dispatch_eligible_at=old + timedelta(seconds=index),
                )
                for index in range(100)
            ]
            session.add_all(sources)
            session.flush()
            ids = [source.id for source in sources]
    finally:
        session.close()

    holder = pg_test_session_factory()
    try:
        with holder.begin():
            holder.execute(
                select(JobSource.id)
                .where(JobSource.id.in_(ids[:20]))
                .with_for_update()
            ).all()
            outcome = _pg_service(pg_test_session_factory).claim_next()
            assert outcome.status == "claimed"
            assert outcome.claim is not None
            assert outcome.claim.source_id == ids[20]
    finally:
        holder.close()

    later = _pg_service(pg_test_session_factory).claim_next()
    assert later.status == "claimed"
    assert later.claim is not None
    assert later.claim.source_id == ids[0]
