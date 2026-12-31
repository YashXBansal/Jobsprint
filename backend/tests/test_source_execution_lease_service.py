"""Phase 2.5.4 — SourceExecutionLeaseService tests."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import threading
import time as _time
import uuid

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceDispatchClaim,
    SourceExecutionLease,
)
from app.services.source_execution_lease_service import (
    LeaseGrant,
    SourceExecutionLeaseService,
    SourceLeaseLostError,
    SourceLeaseValidationError,
)


_PG_THREAD_JOIN_TIMEOUT_SECONDS = 30.0
_PG_BARRIER_WAIT_TIMEOUT_SECONDS = 15.0
_PG_BARRIER_DONE_WAIT_TIMEOUT_SECONDS = 20.0


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _seed_source(db_session, *, provider="greenhouse", board="acme",
                 is_active=True, company="Acme Corp", region="global"):
    source = JobSource(
        ats_provider=provider, api_region=region, board_identifier=board,
        company_name=company, is_active=is_active, failure_count=0,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _pg_seed_source(factory, *, provider="greenhouse", board="acme",
                    is_active=True, company="Acme Corp", region="global"):
    session = factory()
    try:
        with session.begin():
            source = JobSource(
                ats_provider=provider, api_region=region,
                board_identifier=board, company_name=company,
                is_active=is_active, failure_count=0,
            )
            session.add(source)
            session.flush()
            return source.id
    finally:
        session.close()


@pytest.fixture
def lease_service(db_session):
    factory = sessionmaker(
        bind=db_session.get_bind(), autocommit=False, autoflush=False,
        expire_on_commit=False, future=True,
    )
    return SourceExecutionLeaseService(
        factory, worker_id="worker-test-1", lease_ttl_seconds=300,
        renewal_statement_timeout_ms=5000, renewal_lock_timeout_ms=2000,
    )


def _make_pg_lease_service(factory, *, worker_id="pg-worker-1", lock_timeout_ms=2000):
    return SourceExecutionLeaseService(
        factory, worker_id=worker_id, lease_ttl_seconds=300,
        renewal_statement_timeout_ms=5000, renewal_lock_timeout_ms=lock_timeout_ms,
    )


class _PidCapturingSessionFactory:
    """Session factory that captures the root-transaction backend PID via the
    SQLAlchemy ``after_begin`` event using the active Connection supplied to
    the event. Never executes SQL before the service begins its transaction, so
    SQLAlchemy's autobegin cannot interfere. Nested (savepoint) transactions are
    ignored."""

    def __init__(self, inner_factory):
        self._inner = inner_factory
        self._lock = threading.Lock()
        self._pid: int | None = None
        self.pid_captured = threading.Event()

    def __call__(self):
        session = self._inner()

        def _after_begin(session_, transaction, connection):
            try:
                if getattr(transaction, "nested", False):
                    return
            except Exception:
                return
            with self._lock:
                if self._pid is not None:
                    return
            try:
                pid = connection.execute(text("SELECT pg_backend_pid()")).scalar_one()
            except Exception:
                return
            with self._lock:
                if self._pid is None:
                    self._pid = int(pid)
                    self.pid_captured.set()

        event.listen(session, "after_begin", _after_begin)
        return session

    @property
    def pid(self):
        with self._lock:
            return self._pid


def _run_in_thread(
    target,
    *,
    name: str,
    started: list[tuple[threading.Thread, dict, str]] | None = None,
):
    """Run target() in a daemon thread; capture any exception in a result box.

    When ``started`` is provided, the ``(thread, box, name)`` entry is appended
    immediately after ``thread.start()`` succeeds so cleanup only joins threads
    that actually started.
    """
    box: dict = {"exc": None, "value": None}

    def _runner():
        try:
            box["value"] = target()
        except BaseException as exc:  # noqa: BLE001 — preserved for re-raise
            box["exc"] = exc

    t = threading.Thread(target=_runner, name=name, daemon=True)
    t.start()
    if started is not None:
        started.append((t, box, name))
    return t, box


def _join_bounded(thread: threading.Thread, timeout: float, label: str) -> None:
    thread.join(timeout=timeout)
    assert not thread.is_alive(), f"thread {label} did not terminate within {timeout}s"


def _assert_no_worker_exception(box: dict | None, label: str) -> None:
    if box is None:
        return
    if box.get("exc") is not None:
        raise AssertionError(f"worker {label} raised: {box['exc']!r}") from box["exc"]


def _finalize_threads(
    started: list[tuple[threading.Thread, dict, str]],
    *,
    timeout: float,
    main_exc: BaseException | None = None,
    cleanup_errors: list[tuple[str, BaseException]] | None = None,
) -> None:
    """Join every started thread with a bounded timeout, explicitly assert
    termination for each one, and preserve cleanup/worker exceptions without
    masking ``main_exc``."""
    errors: list[tuple[str, BaseException]] = list(cleanup_errors or [])
    for thread, box, label in started:
        terminated = False
        try:
            _join_bounded(thread, timeout, label)
            terminated = True
        except BaseException as exc:  # noqa: BLE001 — collect all join failures
            errors.append((f"join({label})", exc))
        if terminated:
            try:
                _assert_no_worker_exception(box, label)
            except BaseException as exc:  # noqa: BLE001 — collect all worker failures
                errors.append((f"worker({label})", exc))

    if not errors:
        return

    if main_exc is None:
        if len(errors) == 1:
            label, exc = errors[0]
            if label.startswith(("join(", "worker(")):
                raise exc
            raise AssertionError(f"{label} failed: {exc!r}") from exc
        details = "; ".join(f"{label}: {exc!r}" for label, exc in errors)
        raise AssertionError(f"thread cleanup/worker failures: {details}") from errors[0][1]

    details = "; ".join(f"{label}: {exc!r}" for label, exc in errors)
    main_exc.add_note(f"additional cleanup/worker failures: {details}")
    return


def _wait_until_blocked_by(observer_factory, blocked_pid: int,
                           expected_blocker_pid: int, timeout: float = 15.0) -> bool:
    """Poll pg_stat_activity/pg_blocking_pids until blocked_pid is waiting on a
    Lock held by expected_blocker_pid. Deadline-bounded poll with a tiny
    interval; not a fixed sleep for ordering."""
    deadline = _time.monotonic() + timeout
    observer = observer_factory()
    try:
        while _time.monotonic() < deadline:
            with observer.begin():
                row = observer.execute(
                    text(
                        "SELECT wait_event_type, pg_blocking_pids(:pid) "
                        "FROM pg_stat_activity WHERE pid = :pid"
                    ),
                    {"pid": blocked_pid},
                ).first()
            if row is not None:
                wait_event_type, blockers = row
                if wait_event_type == "Lock" and expected_blocker_pid in list(blockers or []):
                    return True
            _time.sleep(0.02)
        return False
    finally:
        observer.close()


def _read_pid(validation_result: dict) -> int:
    deadline = _time.monotonic() + 5.0
    while _time.monotonic() < deadline:
        if "pid" in validation_result:
            return validation_result["pid"]
        _time.sleep(0.01)
    raise AssertionError("validator pid was not captured in time")


# ---------- SQLite unit tests ----------


def test_worker_id_generated_once():
    from sqlalchemy import create_engine

    e = create_engine("sqlite://")
    f = sessionmaker(bind=e)
    svc = SourceExecutionLeaseService(f)
    assert svc.worker_id == svc.worker_id
    assert len(svc.worker_id) <= 128


def test_worker_id_injected_validated(db_session):
    factory = sessionmaker(bind=db_session.get_bind())
    svc = SourceExecutionLeaseService(factory, worker_id="explicit-worker")
    assert svc.worker_id == "explicit-worker"
    with pytest.raises(ValueError):
        SourceExecutionLeaseService(factory, worker_id="   ")
    with pytest.raises(ValueError):
        SourceExecutionLeaseService(factory, worker_id="x" * 129)


def test_grant_immutable_and_token_hidden(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    grant = lease_service.acquire(source.id).grant
    assert grant is not None
    assert "lease_token" not in repr(grant)
    with pytest.raises(Exception):
        grant.worker_id = "other"  # type: ignore[misc]


def test_acquire_first_creates_lease_sqlite_expiry_matches_persisted(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    outcome = lease_service.acquire(source.id)
    assert outcome.status == "acquired"
    assert outcome.grant.fencing_version == 1
    assert isinstance(outcome.grant.lease_expires_at, datetime)
    assert outcome.grant.ats_provider == "greenhouse"
    assert outcome.grant.api_region == "global"
    assert outcome.grant.board_identifier == "acme"
    assert outcome.grant.company_name == "Acme Corp"
    db_session.expire_all()
    row = db_session.execute(
        select(SourceExecutionLease).where(SourceExecutionLease.source_id == source.id)
    ).scalar_one()
    assert row.fencing_version == 1
    assert _as_utc(outcome.grant.lease_expires_at) == _as_utc(row.lease_expires_at)


def test_manual_admission_rejects_live_dispatch_claim(db_session, lease_service):
    source = _seed_source(db_session, board="manual-claim")
    now = datetime.now(timezone.utc)
    db_session.add(
        SourceDispatchClaim(
            source_id=source.id,
            state="active",
            dispatcher_id="test-dispatcher",
            claim_token="manual-block-token",
            batch_id=uuid.uuid4(),
            dispatch_version=1,
            claimed_at=now,
            reservation_expires_at=now + timedelta(seconds=60),
            authorization_expires_at=now + timedelta(seconds=60),
        )
    )
    db_session.commit()

    outcome = lease_service.acquire_manual(source.id)

    assert outcome.status == "already_leased"
    assert db_session.get(SourceExecutionLease, source.id) is None


def test_manual_admission_rejects_running_run(db_session, lease_service):
    source = _seed_source(db_session, board="manual-run")
    db_session.add(
        DiscoveryRun(
            batch_id=uuid.uuid4(),
            source_id=source.id,
            status="running",
            started_at=datetime.now(timezone.utc),
            execution_metadata={"fencing_version": 1},
        )
    )
    db_session.commit()

    outcome = lease_service.acquire_manual(source.id)

    assert outcome.status == "already_leased"
    assert db_session.get(SourceExecutionLease, source.id) is None


def test_manual_admission_acquires_lease_when_source_is_clear(db_session, lease_service):
    source = _seed_source(db_session, board="manual-clear")
    db_session.commit()

    outcome = lease_service.acquire_manual(source.id)

    assert outcome.status == "acquired"
    assert outcome.grant is not None
    assert db_session.get(SourceExecutionLease, source.id).worker_id == lease_service.worker_id


def test_acquire_unexpired_rejected(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    assert lease_service.acquire(source.id).status == "acquired"
    assert lease_service.acquire(source.id).status == "already_leased"


def test_acquire_inactive_source(db_session, lease_service):
    source = _seed_source(db_session, is_active=False); db_session.commit()
    assert lease_service.acquire(source.id).status == "source_inactive"


def test_acquire_missing_source(db_session, lease_service):
    assert lease_service.acquire(uuid.uuid4()).status == "source_not_found"


def test_release_clears_ownership_retains_fencing(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    grant = lease_service.acquire(source.id).grant
    assert lease_service.release(grant).status == "released"
    db_session.expire_all()
    row = db_session.execute(
        select(SourceExecutionLease).where(SourceExecutionLease.source_id == source.id)
    ).scalar_one()
    assert row.worker_id is None and row.lease_token is None
    assert row.lease_expires_at is None and row.heartbeat_at is None
    assert row.fencing_version == 1


def test_reacquire_after_release_increments_fencing(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    g1 = lease_service.acquire(source.id).grant
    lease_service.release(g1)
    g2 = lease_service.acquire(source.id).grant
    assert g2.fencing_version == 2


def test_expired_takeover_increments_fencing(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    lease_service.acquire(source.id)
    db_session.execute(
        update(SourceExecutionLease).where(SourceExecutionLease.source_id == source.id)
        .values(lease_expires_at=text("datetime('now','-1 hour')"))
    ); db_session.commit()
    g2 = lease_service.acquire(source.id).grant
    assert g2 is not None and g2.fencing_version == 2


def test_stale_owner_cannot_renew(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    g1 = lease_service.acquire(source.id).grant
    db_session.execute(
        update(SourceExecutionLease).where(SourceExecutionLease.source_id == source.id)
        .values(lease_expires_at=text("datetime('now','-1 hour')"))
    ); db_session.commit()
    g2 = lease_service.acquire(source.id).grant
    assert lease_service.renew(g1).status == "lease_lost"
    assert lease_service.renew(g2).status == "renewed"


def test_stale_owner_cannot_release(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    g1 = lease_service.acquire(source.id).grant
    lease_service.release(g1)
    g2 = lease_service.acquire(source.id).grant
    assert lease_service.release(g1).status == "lease_lost"
    db_session.expire_all()
    row = db_session.execute(
        select(SourceExecutionLease).where(SourceExecutionLease.source_id == source.id)
    ).scalar_one()
    assert row.worker_id == g2.worker_id


def test_owner_renews(db_session, lease_service):
    """SQLite CURRENT_TIMESTAMP is second-precision; immediate acquisition and
    renewal can produce identical expiry strings. Set the existing lease expiry
    to a known future value well within the TTL, commit, read the persisted
    expiry, then renew and assert the renewed expiry is strictly greater."""
    source = _seed_source(db_session); db_session.commit()
    source_id = source.id

    grant = lease_service.acquire(source_id).grant
    assert grant is not None
    assert grant.fencing_version == 1

    # Move the existing lease expiry to a known future time (still valid, well
    # within TTL of 300s). Use SQLite database time only.
    db_session.execute(
        update(SourceExecutionLease)
        .where(SourceExecutionLease.source_id == source_id)
        .values(lease_expires_at=text("datetime('now','+60 seconds')"))
    )
    db_session.commit()

    # Read the actual persisted expiry (via SQLite-loaded DateTime)
    row = db_session.execute(
        select(SourceExecutionLease.lease_expires_at)
        .where(SourceExecutionLease.source_id == source_id)
    ).scalar_one()
    assert row is not None
    persisted_expiry = _as_utc(row)

    outcome = lease_service.renew(grant)
    assert outcome.status == "renewed"
    assert outcome.grant.fencing_version == grant.fencing_version
    renewed_expiry = _as_utc(outcome.grant.lease_expires_at)
    assert renewed_expiry > persisted_expiry


def test_expired_owner_cannot_renew(db_session, lease_service):
    source = _seed_source(db_session); db_session.commit()
    grant = lease_service.acquire(source.id).grant
    db_session.execute(
        update(SourceExecutionLease).where(SourceExecutionLease.source_id == source.id)
        .values(lease_expires_at=text("datetime('now','-1 hour')"))
    ); db_session.commit()
    assert lease_service.renew(grant).status == "lease_lost"


def test_validate_grant_valid(db_session, lease_service):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()

    grant = lease_service.acquire(source_id).grant
    assert grant is not None

    with db_session.begin():
        locked = lease_service.validate_grant(db_session, grant)
    assert locked.id == source_id


def test_validate_grant_invalid_token(db_session, lease_service):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()

    grant = lease_service.acquire(source_id).grant
    assert grant is not None
    bad = LeaseGrant(
        source_id=grant.source_id, worker_id=grant.worker_id,
        lease_token="wrong", fencing_version=grant.fencing_version,
        lease_expires_at=grant.lease_expires_at,
        ats_provider=grant.ats_provider, api_region=grant.api_region,
        board_identifier=grant.board_identifier, company_name=grant.company_name,
    )

    with pytest.raises(SourceLeaseLostError):
        with db_session.begin():
            lease_service.validate_grant(db_session, bad)


def test_validate_grant_returns_locked_row_when_source_inactive(db_session, lease_service):
    """validate_grant validates ownership, not source business state."""
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    grant = lease_service.acquire(source_id).grant
    assert grant is not None

    db_session.execute(update(JobSource).where(JobSource.id == source_id).values(is_active=False))
    db_session.commit()

    with db_session.begin():
        locked = lease_service.validate_grant(db_session, grant)
    assert locked.id == source_id
    assert locked.is_active is False


def test_validate_grant_returns_locked_row_when_source_identity_drifts(db_session, lease_service):
    """Identity validation belongs to ingestion, not lease ownership."""
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    grant = lease_service.acquire(source_id).grant
    assert grant is not None

    db_session.execute(
        update(JobSource).where(JobSource.id == source_id).values(company_name="Different Corp")
    )
    db_session.commit()

    with db_session.begin():
        locked = lease_service.validate_grant(db_session, grant)
    assert locked.id == source_id
    assert locked.company_name == "Different Corp"


def test_validation_refreshes_stale_source_orm(db_session, lease_service):
    """A stale ORM object must not conceal an external source update."""
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    grant = lease_service.acquire(source_id).grant
    assert grant is not None

    stale = db_session.get(JobSource, source_id)
    assert stale is not None and stale.is_active is True

    other = sessionmaker(bind=db_session.get_bind(), future=True)()
    try:
        other.execute(update(JobSource).where(JobSource.id == source_id).values(is_active=False))
        other.commit()
    finally:
        other.close()

    # db_session.get() above autobegan the caller's transaction; do not begin
    # another transaction here. validate_grant owns only its savepoints.
    locked = lease_service.validate_grant(db_session, grant)
    assert locked.id == source_id
    assert locked.is_active is False


def test_validation_rejects_stale_token_fencing(db_session, lease_service):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    grant = lease_service.acquire(source_id).grant

    other = sessionmaker(bind=db_session.get_bind(), future=True)()
    try:
        other.execute(
            update(SourceExecutionLease).where(SourceExecutionLease.source_id == source_id)
            .values(lease_token="external-token", fencing_version=grant.fencing_version + 1)
        )
        other.commit()
    finally:
        other.close()

    with pytest.raises(SourceLeaseLostError):
        lease_service.validate_grant(db_session, grant)


def test_validation_refuses_pending_session_state(db_session, lease_service):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    grant = lease_service.acquire(source_id).grant
    pending_source = JobSource(
        ats_provider="greenhouse", api_region="global",
        board_identifier="pending", company_name="Pending", is_active=True,
        failure_count=0,
    )
    db_session.add(pending_source)
    with pytest.raises(SourceLeaseValidationError):
        lease_service.validate_grant(db_session, grant)
    db_session.expunge(pending_source)
    db_session.rollback()


def test_partial_ownership_rejected_by_check(db_session):
    from sqlalchemy.exc import IntegrityError
    source = _seed_source(db_session); db_session.commit()
    db_session.add(SourceExecutionLease(
        source_id=source.id, worker_id="w", lease_token=None,
        lease_expires_at=None, heartbeat_at=None, fencing_version=1,
    ))
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_sqlstate_classification_psycopg2_and_psycopg3():
    from app.services import source_execution_lease_service as mod

    class _O2:
        pgcode = "55P03"

    class _O3:
        sqlstate = "55P03"

    assert mod._is_timeout_error(OperationalError("lock timeout", None, _O2()))
    assert mod._is_timeout_error(OperationalError("lock timeout", None, _O3()))

    class _Other:
        pgcode = "23505"

    assert not mod._is_timeout_error(OperationalError("unique violation", None, _Other()))


def test_sqlite_acquire_recovery_after_trigger_abort(db_session):
    """A real SQLite trigger that RAISE(ABORT)s the lease INSERT must produce
    exactly ``acquisition_failed`` (not ``acquisition_timeout``). After
    removing the trigger, a subsequent acquisition succeeds."""
    from sqlalchemy import text as _text

    source = _seed_source(db_session); db_session.commit()
    factory = sessionmaker(bind=db_session.get_bind(), future=True)
    svc = SourceExecutionLeaseService(factory, worker_id="w", lease_ttl_seconds=300)

    db_session.execute(_text(
        "CREATE TRIGGER abort_lease_insert BEFORE INSERT ON source_execution_leases "
        "BEGIN SELECT RAISE(ABORT, 'forced insert abort'); END"
    ))
    db_session.commit()

    outcome = svc.acquire(source.id)
    assert outcome.status == "acquisition_failed"
    assert outcome.grant is None

    db_session.execute(_text("DROP TRIGGER abort_lease_insert"))
    db_session.commit()
    second = svc.acquire(source.id)
    assert second.status == "acquired"
    assert second.grant is not None


def test_sqlite_release_recovery_after_trigger_abort(db_session):
    """A real SQLite trigger that RAISE(ABORT)s the lease UPDATE must produce
    ``release_failed``, ownership unchanged, and after removing the trigger the
    same grant releases successfully."""
    from sqlalchemy import text as _text

    source = _seed_source(db_session); db_session.commit()
    factory = sessionmaker(bind=db_session.get_bind(), future=True)
    svc = SourceExecutionLeaseService(factory, worker_id="w", lease_ttl_seconds=300)
    grant = svc.acquire(source.id).grant
    assert grant is not None

    db_session.execute(_text(
        "CREATE TRIGGER abort_lease_update BEFORE UPDATE ON source_execution_leases "
        "BEGIN SELECT RAISE(ABORT, 'forced update abort'); END"
    ))
    db_session.commit()

    outcome = svc.release(grant)
    assert outcome.status == "release_failed"

    db_session.expire_all()
    row = db_session.execute(
        select(SourceExecutionLease).where(SourceExecutionLease.source_id == source.id)
    ).scalar_one()
    assert row.worker_id == grant.worker_id
    assert row.lease_token == grant.lease_token
    assert row.fencing_version == grant.fencing_version

    db_session.execute(_text("DROP TRIGGER abort_lease_update"))
    db_session.commit()
    released = svc.release(grant)
    assert released.status == "released"


def test_handled_validation_timeout_leaves_outer_transaction_usable(db_session, lease_service):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()

    grant = lease_service.acquire(source_id).grant
    assert grant is not None
    bad = LeaseGrant(
        source_id=grant.source_id, worker_id=grant.worker_id,
        lease_token="bad", fencing_version=grant.fencing_version,
        lease_expires_at=grant.lease_expires_at,
        ats_provider=grant.ats_provider, api_region=grant.api_region,
        board_identifier=grant.board_identifier, company_name=grant.company_name,
    )

    with db_session.begin():
        with pytest.raises(SourceLeaseLostError):
            lease_service.validate_grant(db_session, bad)
        assert db_session.execute(text("SELECT 1")).scalar_one() == 1
        locked = lease_service.validate_grant(db_session, grant)
        assert locked.id == source_id


# ---------- PostgreSQL concurrency tests ----------


@pytest.mark.pg
def test_pg_read_committed_isolation(pg_test_session_factory):
    session = pg_test_session_factory()
    try:
        with session.begin():
            iso = session.execute(text("SHOW transaction_isolation")).scalar_one()
        assert iso.lower() == "read committed"
    finally:
        session.close()


@pytest.mark.pg
def test_pg_concurrent_first_acquisition_one_owner(pg_test_session_factory):
    source_id = _pg_seed_source(pg_test_session_factory, board="race")
    barrier = threading.Barrier(2)
    barrier_done = threading.Event()
    passed_count = 0
    passed_lock = threading.Lock()
    results: list = []
    results_lock = threading.Lock()
    started: list[tuple[threading.Thread, dict, str]] = []
    main_exc: BaseException | None = None

    def _worker(worker):
        nonlocal passed_count
        try:
            svc = _make_pg_lease_service(pg_test_session_factory, worker_id=worker)
            barrier.wait(timeout=_PG_BARRIER_WAIT_TIMEOUT_SECONDS)
            with passed_lock:
                passed_count += 1
                if passed_count == 2:
                    barrier_done.set()
        except BaseException:
            barrier.abort()
            barrier_done.set()
            raise
        outcome = svc.acquire(source_id).status
        with results_lock:
            results.append(outcome)
        return outcome

    try:
        _run_in_thread(lambda: _worker("pg-worker-1"), name="acquire-1", started=started)
        _run_in_thread(lambda: _worker("pg-worker-2"), name="acquire-2", started=started)
        assert barrier_done.wait(timeout=_PG_BARRIER_DONE_WAIT_TIMEOUT_SECONDS), (
            "workers did not finish barrier phase"
        )
    except BaseException as exc:  # noqa: BLE001 — preserved while finalizing cleanup
        main_exc = exc
        raise
    finally:
        barrier.abort()
        barrier_done.set()
        _finalize_threads(
            started,
            timeout=_PG_THREAD_JOIN_TIMEOUT_SECONDS,
            main_exc=main_exc,
        )
    assert sorted(results) == ["acquired", "already_leased"]


@pytest.mark.pg
def test_pg_renewal_during_posting_transaction(pg_test_session_factory):
    svc = _make_pg_lease_service(pg_test_session_factory)
    source_id = _pg_seed_source(pg_test_session_factory, board="renewal")
    grant = svc.acquire(source_id).grant
    assert grant is not None

    poster = pg_test_session_factory()
    poster_txn = None
    try:
        poster_txn = poster.begin()
        src = poster.execute(
            select(JobSource).where(JobSource.id == source_id).with_for_update()
        ).scalar_one()
        assert src is not None
        outcome = svc.renew(grant)
        assert outcome.status == "renewed"
        poster_txn.commit()
    finally:
        try:
            if poster_txn is not None and poster_txn.is_active:
                poster_txn.rollback()
        except Exception:
            pass
        poster.close()


@pytest.mark.pg
def test_pg_validation_expiry_boundary_waits_for_renewal_commit(pg_test_session_factory):
    """Validator blocks on the renewal's uncommitted lease-row UPDATE. We
    observe this via pg_stat_activity + pg_blocking_pids before committing the
    renewal, then assert validation succeeds. Renewal lock_timeout is generous
    (10s) so the observer has ample time to catch the wait."""
    svc = _make_pg_lease_service(pg_test_session_factory, lock_timeout_ms=10_000)
    source_id = _pg_seed_source(pg_test_session_factory, board="expiry-commit")
    grant = svc.acquire(source_id).grant
    assert grant is not None

    exp = pg_test_session_factory()
    try:
        with exp.begin():
            exp.execute(
                update(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .values(lease_expires_at=text("clock_timestamp() - interval '1 hour'"))
            )
    finally:
        exp.close()

    renewal_started = threading.Event()
    commit_renewal = threading.Event()
    renewal_pid_box: dict = {}
    validation_result: dict = {}
    started: list[tuple[threading.Thread, dict, str]] = []
    main_exc: BaseException | None = None

    def _renew():
        s = pg_test_session_factory()
        try:
            with s.begin():
                renewal_pid_box["pid"] = s.execute(
                    text("SELECT pg_backend_pid()")
                ).scalar_one()
                s.execute(
                    update(SourceExecutionLease)
                    .where(SourceExecutionLease.source_id == source_id)
                    .values(lease_expires_at=text("clock_timestamp() + interval '5 minutes'"))
                )
                renewal_started.set()
                commit_renewal.wait(timeout=15)
        finally:
            s.close()

    def _validate():
        v = pg_test_session_factory()
        try:
            with v.begin():
                validation_result["pid"] = v.execute(
                    text("SELECT pg_backend_pid()")
                ).scalar_one()
                validation_result["locked"] = svc.validate_grant(v, grant)
        except BaseException as exc:
            validation_result["error"] = exc
            raise
        finally:
            v.close()

    try:
        _run_in_thread(_renew, name="renew-commit", started=started)
        assert renewal_started.wait(timeout=5.0), "renewal did not start"
        _run_in_thread(_validate, name="validate-commit", started=started)
        assert _wait_until_blocked_by(
            pg_test_session_factory,
            _read_pid(validation_result),
            renewal_pid_box["pid"],
            timeout=15.0,
        ), "validator was not observed blocked by renewal"
        commit_renewal.set()
    except BaseException as exc:  # noqa: BLE001 — preserved while finalizing cleanup
        main_exc = exc
        raise
    finally:
        commit_renewal.set()
        _finalize_threads(
            started,
            timeout=_PG_THREAD_JOIN_TIMEOUT_SECONDS,
            main_exc=main_exc,
        )
    assert "error" not in validation_result
    assert validation_result["locked"].id == source_id


@pytest.mark.pg
def test_pg_validation_expiry_boundary_waits_for_renewal_rollback(pg_test_session_factory):
    """Same blocking observation; renewal rolls back; validator then sees the
    expired lease and raises SourceLeaseLostError. Renewal lock_timeout is
    generous (10s) so the observer has ample time."""
    class _ForcedRollback(Exception):
        pass

    svc = _make_pg_lease_service(pg_test_session_factory, lock_timeout_ms=10_000)
    source_id = _pg_seed_source(pg_test_session_factory, board="expiry-rollback")
    grant = svc.acquire(source_id).grant
    assert grant is not None

    exp = pg_test_session_factory()
    try:
        with exp.begin():
            exp.execute(
                update(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .values(lease_expires_at=text("clock_timestamp() - interval '1 hour'"))
            )
    finally:
        exp.close()

    renewal_started = threading.Event()
    release_renewal = threading.Event()
    renewal_pid_box: dict = {}
    validation_result: dict = {}
    started: list[tuple[threading.Thread, dict, str]] = []
    main_exc: BaseException | None = None

    def _renew_rollback():
        s = pg_test_session_factory()
        try:
            try:
                with s.begin():
                    renewal_pid_box["pid"] = s.execute(
                        text("SELECT pg_backend_pid()")
                    ).scalar_one()
                    s.execute(
                        update(SourceExecutionLease)
                        .where(SourceExecutionLease.source_id == source_id)
                        .values(lease_expires_at=text("clock_timestamp() + interval '5 minutes'"))
                    )
                    renewal_started.set()
                    release_renewal.wait(timeout=15)
                    raise _ForcedRollback("rollback")
            except _ForcedRollback:
                pass
        finally:
            s.close()

    def _validate():
        v = pg_test_session_factory()
        try:
            with v.begin():
                validation_result["pid"] = v.execute(
                    text("SELECT pg_backend_pid()")
                ).scalar_one()
                validation_result["locked"] = svc.validate_grant(v, grant)
        except SourceLeaseLostError:
            validation_result["error"] = "lost"
        except BaseException as exc:
            validation_result["error"] = exc
            raise
        finally:
            v.close()

    try:
        _run_in_thread(_renew_rollback, name="renew-rollback", started=started)
        assert renewal_started.wait(timeout=5.0), "renewal did not start"
        _run_in_thread(_validate, name="validate-rollback", started=started)
        assert _wait_until_blocked_by(
            pg_test_session_factory,
            _read_pid(validation_result),
            renewal_pid_box["pid"],
            timeout=15.0,
        ), "validator was not observed blocked by renewal"
        release_renewal.set()
    except BaseException as exc:  # noqa: BLE001 — preserved while finalizing cleanup
        main_exc = exc
        raise
    finally:
        release_renewal.set()
        _finalize_threads(
            started,
            timeout=_PG_THREAD_JOIN_TIMEOUT_SECONDS,
            main_exc=main_exc,
        )
    assert validation_result.get("error") == "lost"


@pytest.mark.pg
def test_pg_savepoint_b_releases_lease_lock(pg_test_session_factory):
    """Validator observes an expired lease and enters the FOR UPDATE path; after
    validate_grant returns, another transaction can grab the lease-row lock."""
    svc = _make_pg_lease_service(pg_test_session_factory)
    source_id = _pg_seed_source(pg_test_session_factory, board="sp-b")
    grant = svc.acquire(source_id).grant
    assert grant is not None

    exp = pg_test_session_factory()
    try:
        with exp.begin():
            exp.execute(
                update(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .values(lease_expires_at=text("clock_timestamp() - interval '1 hour'"))
            )
    finally:
        exp.close()

    poster = pg_test_session_factory()
    poster_txn = None
    other = None
    other_txn = None
    try:
        poster_txn = poster.begin()
        with pytest.raises(SourceLeaseLostError):
            svc.validate_grant(poster, grant)
        other = pg_test_session_factory()
        try:
            other_txn = other.begin()
            other.execute(
                select(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .with_for_update()
            )
        finally:
            try:
                if other_txn is not None and other_txn.is_active:
                    other_txn.rollback()
            except Exception:
                pass
    finally:
        if other is not None:
            try:
                other.close()
            except Exception:
                pass
        try:
            if poster_txn is not None and poster_txn.is_active:
                poster_txn.rollback()
        except Exception:
            pass
        poster.close()


@pytest.mark.pg
def test_pg_source_lock_retention_asserts_acquisition_timeout(pg_test_session_factory):
    svc = _make_pg_lease_service(pg_test_session_factory)
    source_id = _pg_seed_source(pg_test_session_factory, board="src-lock-expired")
    grant = svc.acquire(source_id).grant
    assert grant is not None

    poster = pg_test_session_factory()
    poster_txn = None
    try:
        poster_txn = poster.begin()
        locked = svc.validate_grant(poster, grant)
        assert locked.id == source_id
        exp = pg_test_session_factory()
        try:
            with exp.begin():
                exp.execute(
                    update(SourceExecutionLease)
                    .where(SourceExecutionLease.source_id == source_id)
                    .values(lease_expires_at=text("clock_timestamp() - interval '1 hour'"))
                )
        finally:
            exp.close()
        other = _make_pg_lease_service(
            pg_test_session_factory, worker_id="pg-worker-other", lock_timeout_ms=300
        )
        outcome = other.acquire(source_id)
        assert outcome.status == "acquisition_timeout"
    finally:
        try:
            if poster_txn is not None and poster_txn.is_active:
                poster_txn.rollback()
        except Exception:
            pass
        poster.close()


@pytest.mark.pg
def test_pg_release_waits_for_posting_txn(pg_test_session_factory):
    """Grant created by a non-instrumented service. Release uses a dedicated
    instrumented factory; the actual release backend PID is captured via the
    after_begin event (never via Session.execute before begin). Observer proves
    that exact backend is blocked by the poster's source-row lock before the
    poster transaction ends."""
    grant_svc = _make_pg_lease_service(pg_test_session_factory)
    release_factory = _PidCapturingSessionFactory(pg_test_session_factory)
    release_svc = _make_pg_lease_service(release_factory, lock_timeout_ms=10_000)

    source_id = _pg_seed_source(pg_test_session_factory, board="release-wait")
    grant = grant_svc.acquire(source_id).grant
    assert grant is not None

    poster = pg_test_session_factory()
    poster_txn = None
    poster_pid_box: dict = {}
    release_box: dict = {}
    started: list[tuple[threading.Thread, dict, str]] = []
    main_exc: BaseException | None = None
    cleanup_errors: list[tuple[str, BaseException]] = []
    try:
        poster_txn = poster.begin()
        poster_pid_box["pid"] = poster.execute(
            text("SELECT pg_backend_pid()")
        ).scalar_one()
        locked = grant_svc.validate_grant(poster, grant)
        assert locked.id == source_id

        def _release():
            release_box["outcome"] = release_svc.release(grant)
            return release_box["outcome"]

        _run_in_thread(_release, name="release-wait", started=started)
        assert release_factory.pid_captured.wait(timeout=5.0), (
            "release session did not begin a transaction within 5s"
        )
        release_pid = release_factory.pid
        assert release_pid is not None
        assert _wait_until_blocked_by(
            pg_test_session_factory,
            release_pid,
            poster_pid_box["pid"],
            timeout=15.0,
        ), "release backend was not observed blocked on poster's source-row lock"
        poster_txn.commit()
    except BaseException as exc:  # noqa: BLE001 — preserved while finalizing cleanup
        main_exc = exc
        raise
    finally:
        try:
            if poster_txn is not None and poster_txn.is_active:
                poster_txn.rollback()
        except BaseException as exc:  # noqa: BLE001 — recorded without aborting cleanup
            cleanup_errors.append(("poster.rollback", exc))
        finally:
            try:
                poster.close()
            except BaseException as exc:  # noqa: BLE001 — recorded without aborting cleanup
                cleanup_errors.append(("poster.close", exc))
        _finalize_threads(
            started,
            timeout=_PG_THREAD_JOIN_TIMEOUT_SECONDS,
            main_exc=main_exc,
            cleanup_errors=cleanup_errors,
        )
    assert release_box.get("outcome") is not None
    assert release_box["outcome"].status == "released"


@pytest.mark.pg
def test_pg_validation_timeout_leaves_outer_transaction_usable(pg_test_session_factory):
    """Lease row locked by a separate session while the lease is expired;
    validation raises SourceLeaseValidationError via savepoint rollback; the
    caller's outer transaction remains usable (SELECT 1 works)."""
    svc = _make_pg_lease_service(pg_test_session_factory, lock_timeout_ms=200)
    source_id = _pg_seed_source(pg_test_session_factory, board="validation-timeout")
    grant = svc.acquire(source_id).grant
    assert grant is not None

    exp = pg_test_session_factory()
    try:
        with exp.begin():
            exp.execute(
                update(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .values(lease_expires_at=text("clock_timestamp() - interval '1 hour'"))
            )
    finally:
        exp.close()

    blocker = pg_test_session_factory()
    validator = pg_test_session_factory()
    try:
        blocker_txn = blocker.begin()
        try:
            blocker.execute(
                select(SourceExecutionLease)
                .where(SourceExecutionLease.source_id == source_id)
                .with_for_update()
            )
            # Start caller's outer transaction explicitly
            validator_txn = validator.begin()
            try:
                with pytest.raises(SourceLeaseValidationError):
                    svc.validate_grant(validator, grant)
                # Outer transaction must still be usable
                assert validator.execute(text("SELECT 1")).scalar_one() == 1
            finally:
                try:
                    if validator_txn.is_active:
                        validator_txn.rollback()
                except Exception:
                    pass
        finally:
            try:
                if blocker_txn.is_active:
                    blocker_txn.rollback()
            except Exception:
                pass
    finally:
        try:
            validator.close()
        except Exception:
            pass
        try:
            blocker.close()
        except Exception:
            pass
