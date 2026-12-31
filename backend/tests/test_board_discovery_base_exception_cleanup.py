"""Phase 2.5.6 Unit 1 - BaseException-safe discovery lifecycle cleanup tests.

Deterministic. Uses the existing SQLite ``db_session`` fixture; no live ATS
calls or external services. Each test injects a BaseException at a specific
lifecycle boundary and asserts cleanup safety and original-exception
preservation.
"""

from __future__ import annotations

from datetime import datetime, timezone
import threading
import time

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app.models.job import (
    DiscoveryRun,
    JobSource,
    JobSourcePosting,
    SourceExecutionLease,
)
from app.services import board_discovery_service as board_discovery_module
from app.services.board_discovery_service import BoardDiscoveryService
from app.services.connectors.base import (
    BaseConnector,
    ConnectorSourceConfig,
    RawJobPosting,
)
from app.services.entry_level_classifier import EntryLevelClassifier
from app.services.job_ingestion_service import JobIngestionService
from app.services.job_normalizer import JobNormalizer
from app.services.source_execution_lease_service import (
    LeaseGrant,
    ReleaseOutcome,
    RenewOutcome,
    SourceExecutionLeaseService,
)
from app.services.source_lease_heartbeat import SourceLeaseHeartbeat


@pytest.fixture
def session_factory(db_session):
    return sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


class _FakeConnector(BaseConnector):
    def __init__(self, *, postings=None, fetch_fn=None):
        super().__init__(sleep_func=lambda _s: None)
        self._postings = list(postings or [])
        self._fetch_fn = fetch_fn
        self.fetch_count = 0

    def fetch_postings(self, config: ConnectorSourceConfig):
        self.fetch_count += 1
        if self._fetch_fn is not None:
            return self._fetch_fn(config)
        return list(self._postings)


class _ShortBudgetLeaseService(SourceExecutionLeaseService):
    @property
    def max_renewal_operation_seconds(self) -> float:
        return 0.05


def _posting(index: int, board: str = "acme") -> RawJobPosting:
    return RawJobPosting(
        external_job_id=f"p-{index}",
        title="Junior Backend Engineer",
        source_url=f"https://boards.greenhouse.io/{board}/jobs/p-{index}",
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html=None,
        description_text="Entry-level Python role.",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"source": "test"},
    )


def _seed_source(
    db_session,
    *,
    board_identifier: str = "acme",
    failure_count: int = 2,
) -> JobSource:
    source = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier=board_identifier,
        company_name="Acme Corp",
        is_active=True,
        failure_count=failure_count,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _make_services(
    session_factory,
    connector,
    *,
    lease_cls=None,
    heartbeat_interval_seconds: float = 100.0,
    cleanup_margin_seconds: float = 5.0,
):
    lease_service = (lease_cls or SourceExecutionLeaseService)(
        session_factory=session_factory,
        lease_ttl_seconds=300,
    )
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=lambda _provider, _region: connector,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )
    board = BoardDiscoveryService(
        session_factory=session_factory,
        ingestion_service=ingestion,
        lease_service=lease_service,
        clock=lambda: datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
        heartbeat_interval_seconds=heartbeat_interval_seconds,
        cleanup_margin_seconds=cleanup_margin_seconds,
    )
    return board, ingestion, lease_service


def _wait_until(predicate, timeout=2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


def _alive_heartbeat_names() -> list[str]:
    return [
        t.name
        for t in threading.enumerate()
        if t.is_alive() and t.name.startswith("jobsprint-lease-heartbeat-")
    ]


def _notes(exc: BaseException) -> tuple[str, ...]:
    return tuple(getattr(exc, "__notes__", ()))


def _track_grant_calls(lease_service):
    acquired: list[LeaseGrant] = []
    released: list[LeaseGrant] = []
    real_acquire = lease_service.acquire
    real_release = lease_service.release

    def recording_acquire(source_id):
        outcome = real_acquire(source_id)
        if outcome.grant is not None:
            acquired.append(outcome.grant)
        return outcome

    def recording_release(grant):
        released.append(grant)
        return real_release(grant)

    lease_service.acquire_manual = recording_acquire
    lease_service.release = recording_release
    return acquired, released


def _track_stop_and_join(monkeypatch):
    calls = []
    real = SourceLeaseHeartbeat.stop_and_join

    def wrapper(self):
        calls.append(self)
        return real(self)

    monkeypatch.setattr(SourceLeaseHeartbeat, "stop_and_join", wrapper)
    return calls


def _assert_lease_unowned(db_session, source_id) -> None:
    db_session.expire_all()
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease is not None
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert lease.lease_expires_at is None
    assert lease.heartbeat_at is None


def _assert_source_health_untouched(
    db_session, source_id, *, failure_count: int = 2
) -> None:
    db_session.expire_all()
    source = db_session.get(JobSource, source_id)
    assert source is not None
    assert source.last_checked_at is None
    assert source.last_success_at is None
    assert source.failure_count == failure_count


def _assert_run_interrupted(
    db_session,
    *,
    cleanup_failed: bool = False,
    cleanup_error: str | None = None,
    fetched: int = 0,
    inserted: int = 0,
    updated: int = 0,
    skipped: int = 0,
    failed: int = 0,
    unattempted: int = 0,
    counts_complete: bool = True,
    connector_succeeded: bool = False,
) -> DiscoveryRun:
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == "Interrupted"
    assert run.fetched_count == fetched
    assert run.inserted_count == inserted
    assert run.updated_count == updated
    assert run.skipped_count == skipped
    assert run.failed_count == failed
    assert run.execution_metadata["unattempted_count"] == unattempted
    assert run.execution_metadata["connector_succeeded"] is connector_succeeded
    assert run.execution_metadata["interrupted"] is True
    assert run.execution_metadata["counts_complete"] is counts_complete
    assert run.execution_metadata["cleanup_failed"] is cleanup_failed
    if cleanup_error is None:
        assert "cleanup_error" not in run.execution_metadata
    else:
        assert run.execution_metadata["cleanup_error"] == cleanup_error
    return run


# ---------------------------------------------------------------------------
# Interruption points
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_immediately_after_acquisition_releases_exact_grant(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("immediate post-acquire interrupt")

    def interrupt_grant_match(_grant, _snapshot):
        raise original

    board._grant_matches_snapshot = interrupt_grant_match

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(acquired) == 1
    assert len(released) == 1
    assert released[0] is acquired[0]
    assert stop_join_calls == []
    assert connector.fetch_count == 0
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert _alive_heartbeat_names() == []
    _assert_lease_unowned(db_session, source_id)
    _assert_source_health_untouched(db_session, source_id)


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_during_lifecycle_state_construction_releases_exact_grant(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("lifecycle state construction interrupt")
    real_state_cls = board_discovery_module._DiscoveryLifecycleState
    constructor_calls = []

    def fail_first_construction(snapshot_arg, grant_arg):
        constructor_calls.append((snapshot_arg, grant_arg))
        if len(constructor_calls) == 1:
            raise original
        return real_state_cls(snapshot_arg, grant_arg)

    monkeypatch.setattr(
        board_discovery_module,
        "_DiscoveryLifecycleState",
        fail_first_construction,
    )

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(acquired) == 1
    # First construction fails before assignment; outer cleanup builds a
    # minimal lifecycle state successfully on the second call.
    assert len(constructor_calls) == 2
    assert constructor_calls[0][1] is acquired[0]
    assert constructor_calls[1][1] is acquired[0]
    assert len(released) == 1
    assert released[0] is acquired[0]
    assert stop_join_calls == []
    assert connector.fetch_count == 0
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert _alive_heartbeat_names() == []
    _assert_lease_unowned(db_session, source_id)
    _assert_source_health_untouched(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_after_acquire_commit_before_grant_return_relies_on_ttl(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("acquire committed but no grant returned")
    recording_acquire = lease_service.acquire_manual

    def acquire_then_interrupt(source_id_arg):
        recording_acquire(source_id_arg)
        raise original

    lease_service.acquire_manual = acquire_then_interrupt

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(acquired) == 1
    assert released == []
    assert stop_join_calls == []
    assert connector.fetch_count == 0
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert _alive_heartbeat_names() == []
    _assert_source_health_untouched(db_session, source_id)
    db_session.expire_all()
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id is not None
    assert lease.lease_token == acquired[0].lease_token


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_during_run_creation_rolls_back_and_releases(
    db_session, session_factory, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    original = base_exception_type("run creation interrupt")

    def interrupt_clock():
        raise original

    board._clock = interrupt_clock

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(acquired) == 1
    assert released == acquired
    assert released[0] is acquired[0]
    assert connector.fetch_count == 0
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert _alive_heartbeat_names() == []
    _assert_lease_unowned(db_session, source_id)
    _assert_source_health_untouched(db_session, source_id)


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_after_run_commit_before_id_return_leaves_run_for_reconciliation(
    db_session, session_factory, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    original = base_exception_type("post-run-commit interrupt")
    real_create = board._create_running_run

    def create_then_interrupt(source_id_arg, batch_id_arg, *, fencing_version):
        real_create(
            source_id_arg, batch_id_arg, fencing_version=fencing_version
        )
        # The run row committed, but its id never reached the caller. Cleanup
        # must not invent a run id; the row stays running for reconciliation.
        raise original

    board._create_running_run = create_then_interrupt

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(acquired) == 1
    assert released == acquired
    assert released[0] is acquired[0]
    assert connector.fetch_count == 0
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "running"
    assert run.error_message is None
    assert run.finished_at is None
    assert run.execution_metadata["fencing_version"] == acquired[0].fencing_version
    assert _alive_heartbeat_names() == []
    _assert_lease_unowned(db_session, source_id)
    _assert_source_health_untouched(db_session, source_id)


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_immediately_after_heartbeat_start_cleans_up(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    original = base_exception_type("post-heartbeat-start interrupt")
    captured_heartbeats = []
    real_make_heartbeat = board._make_heartbeat

    def capturing_make_heartbeat(grant):
        heartbeat = real_make_heartbeat(grant)
        captured_heartbeats.append(heartbeat)
        return heartbeat

    board._make_heartbeat = capturing_make_heartbeat
    acquired = []
    released = []
    real_acquire = lease_service.acquire
    real_release = lease_service.release

    def recording_acquire(source_id_arg):
        outcome = real_acquire(source_id_arg)
        if outcome.grant is not None:
            acquired.append(outcome.grant)
        return outcome

    def checking_release(grant):
        assert captured_heartbeats
        assert captured_heartbeats[0].is_alive() is False
        assert _alive_heartbeat_names() == []
        released.append(grant)
        return real_release(grant)

    lease_service.acquire_manual = recording_acquire
    lease_service.release = checking_release
    stop_calls = []
    real_stop = SourceLeaseHeartbeat.stop

    def recording_stop(self):
        stop_calls.append(self)
        return real_stop(self)

    monkeypatch.setattr(SourceLeaseHeartbeat, "stop", recording_stop)
    stop_join_calls = []
    real_stop_join = SourceLeaseHeartbeat.stop_and_join

    def tracking_stop_join(self):
        # The thread is alive when the bounded stop/join begins.
        assert self.is_alive()
        stop_join_calls.append(self)
        return real_stop_join(self)

    monkeypatch.setattr(
        SourceLeaseHeartbeat, "stop_and_join", tracking_stop_join
    )
    real_start = SourceLeaseHeartbeat.start

    def start_then_interrupt(self):
        assert real_start(self) is True
        assert self.is_alive()
        raise original

    monkeypatch.setattr(SourceLeaseHeartbeat, "start", start_then_interrupt)

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(captured_heartbeats) == 1
    heartbeat = captured_heartbeats[0]
    assert heartbeat.join_timeout_seconds > 0
    assert stop_calls == [heartbeat]
    assert len(stop_join_calls) == 1
    assert stop_join_calls[0] is heartbeat
    assert len(acquired) == 1
    assert released == acquired
    assert released[0] is acquired[0]
    assert _alive_heartbeat_names() == []
    assert connector.fetch_count == 0
    _assert_run_interrupted(db_session)
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_after_heartbeat_start_live_at_join_timeout_skips_release(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    renew_entered = threading.Event()
    release_renew = threading.Event()
    original = base_exception_type("heartbeat start live timeout interrupt")
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(
        session_factory,
        connector,
        lease_cls=_ShortBudgetLeaseService,
        heartbeat_interval_seconds=0.01,
        cleanup_margin_seconds=0.05,
    )

    def blocking_renew(_grant):
        renew_entered.set()
        release_renew.wait(timeout=3.0)
        return RenewOutcome(status="renewed", grant=_grant)

    lease_service.renew = blocking_renew
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    real_start = SourceLeaseHeartbeat.start

    def start_then_interrupt_during_active_renew(self):
        assert real_start(self) is True
        assert renew_entered.wait(timeout=2.0)
        raise original

    monkeypatch.setattr(
        SourceLeaseHeartbeat,
        "start",
        start_then_interrupt_during_active_renew,
    )

    try:
        with pytest.raises(base_exception_type) as exc_info:
            board.discover_source(source_id)

        assert exc_info.value is original
        assert len(stop_join_calls) == 1
        assert len(acquired) == 1
        assert released == []
        assert _alive_heartbeat_names() != []
        _assert_run_interrupted(
            db_session,
            cleanup_failed=True,
            cleanup_error="HeartbeatThreadAlive",
        )
        _assert_source_health_untouched(db_session, source_id)
        assert any(
            "HeartbeatThreadAlive" in note for note in _notes(original)
        )
        db_session.expire_all()
        lease = db_session.get(SourceExecutionLease, source_id)
        assert lease.worker_id is not None
        assert lease.lease_token is not None
    finally:
        release_renew.set()
        assert _wait_until(lambda: _alive_heartbeat_names() == [])


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_during_fetch_stops_heartbeat_terminalizes_and_releases(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    captured_heartbeats = []
    original = base_exception_type("fetch interrupt")

    def fetch_fn(_config):
        assert _wait_until(
            lambda: bool(captured_heartbeats)
            and captured_heartbeats[0].is_alive()
        )
        raise original

    connector = _FakeConnector(fetch_fn=fetch_fn)
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    original_make_heartbeat = board._make_heartbeat

    def capturing_make_heartbeat(grant):
        heartbeat = original_make_heartbeat(grant)
        captured_heartbeats.append(heartbeat)
        return heartbeat

    board._make_heartbeat = capturing_make_heartbeat
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert connector.fetch_count == 1
    assert released == acquired
    assert released[0] is acquired[0]
    _assert_run_interrupted(
        db_session,
        counts_complete=False,
        connector_succeeded=False,
    )
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_after_valid_list_return_preserves_connector_succeeded(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1), _posting(2)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("fetch bookkeeping interrupt")
    real_clock = board._clock
    clock_calls = []

    def clock_then_interrupt_after_fetch():
        clock_calls.append(1)
        # Call 1 is run creation; call 2 is fetch completion bookkeeping after
        # the valid list has returned; cleanup then uses call 3 normally.
        if len(clock_calls) == 2:
            raise original
        return real_clock()

    board._clock = clock_then_interrupt_after_fetch

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert connector.fetch_count == 1
    assert len(clock_calls) >= 3
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert released == acquired
    assert released[0] is acquired[0]
    _assert_run_interrupted(
        db_session,
        fetched=2,
        unattempted=2,
        counts_complete=False,
        connector_succeeded=True,
    )
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_between_postings_preserves_completed_posting_and_cleans_up(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1), _posting(2)])
    board, ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("between-postings interrupt")
    real_persist = ingestion.persist_discovered_posting
    persisted_calls = []

    def recording_persist(*args, **kwargs):
        result = real_persist(*args, **kwargs)
        persisted_calls.append(result)
        return result

    ingestion.persist_discovered_posting = recording_persist
    real_admit = SourceLeaseHeartbeat.try_admit_posting
    admit_calls = []

    def admit_first_then_interrupt(self):
        admit_calls.append(self)
        if len(admit_calls) == 2:
            # Between posting operations: the first posting is committed and
            # the second has not entered persistence yet.
            raise original
        return real_admit(self)

    monkeypatch.setattr(
        SourceLeaseHeartbeat, "try_admit_posting", admit_first_then_interrupt
    )

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(admit_calls) == 2
    assert len(persisted_calls) == 1
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert released == acquired
    assert released[0] is acquired[0]
    _assert_run_interrupted(
        db_session,
        fetched=2,
        inserted=1,
        unattempted=1,
        counts_complete=True,
        connector_succeeded=True,
    )
    postings = db_session.execute(select(JobSourcePosting)).scalars().all()
    assert len(postings) == 1
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_during_posting_persistence_rolls_back_current_posting(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1), _posting(2)])
    board, ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("posting-persistence interrupt")
    real_upsert = ingestion._upsert_posting_and_job
    upsert_calls = []

    def upsert_first_then_interrupt(*args, **kwargs):
        upsert_calls.append((args, kwargs))
        if len(upsert_calls) == 2:
            # The first posting committed. For the second call the exception
            # may arrive after an unobserved commit, so cleanup must not claim
            # an exact progress count.
            raise original
        return real_upsert(*args, **kwargs)

    ingestion._upsert_posting_and_job = upsert_first_then_interrupt

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(upsert_calls) == 2
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert released == acquired
    assert released[0] is acquired[0]
    _assert_run_interrupted(
        db_session,
        fetched=2,
        inserted=1,
        unattempted=0,
        counts_complete=False,
        connector_succeeded=True,
    )
    postings = db_session.execute(select(JobSourcePosting)).scalars().all()
    assert len(postings) == 1
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_after_posting_commit_before_result_return_marks_counts_incomplete(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1), _posting(2)])
    board, ingestion, lease_service = _make_services(session_factory, connector)
    original = base_exception_type("post-commit before result return interrupt")
    captured_heartbeats = []
    real_make_heartbeat = board._make_heartbeat

    def capturing_make_heartbeat(grant):
        heartbeat = real_make_heartbeat(grant)
        captured_heartbeats.append(heartbeat)
        return heartbeat

    board._make_heartbeat = capturing_make_heartbeat
    acquired = []
    released = []
    real_acquire = lease_service.acquire
    real_release = lease_service.release

    def recording_acquire(source_id_arg):
        outcome = real_acquire(source_id_arg)
        if outcome.grant is not None:
            acquired.append(outcome.grant)
        return outcome

    def checking_release(grant):
        assert captured_heartbeats
        assert captured_heartbeats[0].is_alive() is False
        assert _alive_heartbeat_names() == []
        released.append(grant)
        return real_release(grant)

    lease_service.acquire_manual = recording_acquire
    lease_service.release = checking_release
    stop_join_calls = _track_stop_and_join(monkeypatch)
    run_only_calls = []
    real_finalize_run_only = board._finalize_run_only

    def recording_finalize_run_only(*args, **kwargs):
        run_only_calls.append(kwargs)
        return real_finalize_run_only(*args, **kwargs)

    board._finalize_run_only = recording_finalize_run_only
    finalize_fenced_calls = []
    real_finalize_fenced = board._finalize_fenced

    def recording_finalize_fenced(*args, **kwargs):
        finalize_fenced_calls.append((args, kwargs))
        return real_finalize_fenced(*args, **kwargs)

    board._finalize_fenced = recording_finalize_fenced
    real_persist = ingestion.persist_discovered_posting
    persisted_results = []

    def persist_then_interrupt_after_commit(*args, **kwargs):
        result = real_persist(*args, **kwargs)
        persisted_results.append(result)
        if len(persisted_results) == 2:
            # The second persistence transaction committed inside the real
            # service, but its result never reaches BoardDiscoveryService.
            raise original
        return result

    ingestion.persist_discovered_posting = persist_then_interrupt_after_commit

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(persisted_results) == 2
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert len(acquired) == 1
    assert released == acquired
    assert released[0] is acquired[0]
    _assert_run_interrupted(
        db_session,
        fetched=2,
        inserted=1,
        unattempted=0,
        counts_complete=False,
        connector_succeeded=True,
    )
    postings = db_session.execute(select(JobSourcePosting)).scalars().all()
    assert len(postings) == 2
    assert {posting.external_job_id for posting in postings} == {"p-1", "p-2"}
    assert len(run_only_calls) == 1
    assert run_only_calls[0]["error_message"] == "Interrupted"
    assert finalize_fenced_calls == []
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_during_finalization_rolls_back_health_and_terminalizes_interrupted(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("finalization interrupt")

    def interrupt_apply(*_args, **_kwargs):
        raise original

    board._apply_finalization = interrupt_apply

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    # Heartbeat was stopped once before fenced finalization; cleanup reuses
    # that recorded result instead of joining a second time.
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert released == acquired
    assert released[0] is acquired[0]
    _assert_run_interrupted(
        db_session,
        fetched=1,
        inserted=1,
        counts_complete=True,
        connector_succeeded=True,
    )
    assert len(db_session.execute(select(JobSourcePosting)).scalars().all()) == 1
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_after_finalization_commit_does_not_overwrite_terminal_run(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("post-finalization-commit interrupt")
    real_finalize = board._finalize_fenced

    def finalize_then_interrupt(*args, **kwargs):
        real_finalize(*args, **kwargs)
        raise original

    board._finalize_fenced = finalize_then_interrupt

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert released == acquired
    assert released[0] is acquired[0]
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "completed"
    assert run.error_message is None
    assert run.fetched_count == 1
    assert run.inserted_count == 1
    assert "interrupted" not in run.execution_metadata
    assert "counts_complete" not in run.execution_metadata
    refreshed = db_session.get(JobSource, source_id)
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None
    assert refreshed.failure_count == 0
    _assert_lease_unowned(db_session, source_id)
    assert _notes(original) == ()


def test_base_exception_during_heartbeat_stop_join_skips_release_while_alive(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    renew_entered = threading.Event()
    release_renew = threading.Event()
    original = KeyboardInterrupt("heartbeat stop/join interrupt")
    stop_join_calls = []
    release_calls = []

    def interrupt_stop_join(self):
        stop_join_calls.append(self)
        self.stop()
        raise original

    monkeypatch.setattr(
        SourceLeaseHeartbeat, "stop_and_join", interrupt_stop_join
    )

    def fetch_fn(_config):
        assert renew_entered.wait(timeout=2.0)
        return []

    connector = _FakeConnector(fetch_fn=fetch_fn)
    board, _ingestion, lease_service = _make_services(
        session_factory,
        connector,
        lease_cls=_ShortBudgetLeaseService,
        heartbeat_interval_seconds=0.01,
        cleanup_margin_seconds=0.05,
    )

    def blocking_renew(_grant):
        renew_entered.set()
        release_renew.wait(timeout=3.0)
        return RenewOutcome(status="renewed", grant=_grant)

    lease_service.renew = blocking_renew
    real_release = lease_service.release

    def recording_release(grant):
        release_calls.append(grant)
        return real_release(grant)

    lease_service.release = recording_release

    try:
        with pytest.raises(KeyboardInterrupt) as exc_info:
            board.discover_source(source_id)

        assert exc_info.value is original
        assert len(stop_join_calls) == 1
        assert release_calls == []
        assert _alive_heartbeat_names() != []
        _assert_run_interrupted(
            db_session,
            cleanup_failed=True,
            cleanup_error="HeartbeatThreadAlive",
            connector_succeeded=True,
        )
        _assert_source_health_untouched(db_session, source_id)
        notes = _notes(original)
        assert any("HeartbeatThreadAlive" in note for note in notes)
        db_session.expire_all()
        lease = db_session.get(SourceExecutionLease, source_id)
        assert lease.worker_id is not None
        assert lease.lease_token is not None
    finally:
        release_renew.set()
        assert _wait_until(lambda: _alive_heartbeat_names() == [])


def test_base_exception_with_live_heartbeat_at_join_timeout_skips_release(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    renew_entered = threading.Event()
    release_renew = threading.Event()
    original = KeyboardInterrupt("fetch interrupt during active renewal")

    def blocking_renew(_grant):
        renew_entered.set()
        release_renew.wait(timeout=3.0)
        return RenewOutcome(status="renewed", grant=_grant)

    def fetch_fn(_config):
        assert renew_entered.wait(timeout=2.0)
        raise original

    connector = _FakeConnector(fetch_fn=fetch_fn)
    board, _ingestion, lease_service = _make_services(
        session_factory,
        connector,
        lease_cls=_ShortBudgetLeaseService,
        heartbeat_interval_seconds=0.01,
        cleanup_margin_seconds=0.05,
    )
    lease_service.renew = blocking_renew
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)

    try:
        with pytest.raises(KeyboardInterrupt) as exc_info:
            board.discover_source(source_id)

        assert exc_info.value is original
        assert len(stop_join_calls) == 1
        assert len(acquired) == 1
        assert released == []
        assert _alive_heartbeat_names() != []
        _assert_run_interrupted(
            db_session,
            cleanup_failed=True,
            cleanup_error="HeartbeatThreadAlive",
            counts_complete=False,
        )
        _assert_source_health_untouched(db_session, source_id)
        assert any(
            "HeartbeatThreadAlive" in note for note in _notes(original)
        )
        db_session.expire_all()
        lease = db_session.get(SourceExecutionLease, source_id)
        assert lease.worker_id is not None
        assert lease.lease_token is not None
    finally:
        release_renew.set()
        assert _wait_until(lambda: _alive_heartbeat_names() == [])


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_base_exception_during_release_records_failure_without_retry_or_overwrite(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    original = base_exception_type("release interrupt")
    acquired = []
    release_calls = []
    real_acquire = lease_service.acquire

    def recording_acquire(source_id_arg):
        outcome = real_acquire(source_id_arg)
        if outcome.grant is not None:
            acquired.append(outcome.grant)
        return outcome

    def interrupt_release(grant):
        release_calls.append(grant)
        raise original

    lease_service.acquire_manual = recording_acquire
    lease_service.release = interrupt_release

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert len(acquired) == 1
    assert len(release_calls) == 1
    assert release_calls[0] is acquired[0]
    notes = _notes(original)
    assert any("LeaseReleaseFailed" in note for note in notes)
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "completed"
    assert run.error_message is None
    assert "interrupted" not in run.execution_metadata
    refreshed = db_session.get(JobSource, source_id)
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id is not None
    assert lease.lease_token is not None


@pytest.mark.parametrize(
    "cleanup_failure_mode", ["raises_base_exception", "returns_failed_token"]
)
def test_cleanup_terminalization_failure_keeps_primary_exception_and_reports_cleanup_failure(
    db_session, session_factory, monkeypatch, cleanup_failure_mode
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    primary = KeyboardInterrupt("primary discovery interrupt")
    secondary = SystemExit("secondary cleanup interrupt")

    def fetch_fn(_config):
        raise primary

    connector = _FakeConnector(fetch_fn=fetch_fn)
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)
    cleanup_calls = {"count": 0}

    def failing_terminalization(**_kwargs):
        cleanup_calls["count"] += 1
        if cleanup_failure_mode == "raises_base_exception":
            raise secondary
        return False, "RunOnlyFallbackFailed"

    board._finalize_run_only = failing_terminalization

    service_logger = board_discovery_module.logger
    warning_messages = []
    original_warning = service_logger.warning

    def capture_warning(message, *args, **kwargs):
        warning_messages.append(message % args if args else message)
        return original_warning(message, *args, **kwargs)

    monkeypatch.setattr(service_logger, "warning", capture_warning)
    with pytest.raises(KeyboardInterrupt) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is primary
    assert cleanup_calls["count"] == 1
    assert any("RunOnlyFallbackFailed" in message for message in warning_messages)
    assert len(stop_join_calls) == 1
    assert _alive_heartbeat_names() == []
    assert released == acquired
    assert released[0] is acquired[0]
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "running"
    assert run.error_message is None
    notes = _notes(primary)
    assert any("RunOnlyFallbackFailed" in note for note in notes)
    _assert_source_health_untouched(db_session, source_id)
    _assert_lease_unowned(db_session, source_id)


@pytest.mark.parametrize("release_behavior", ["raises", "release_failed"])
def test_base_exception_cleanup_release_failure_preserves_primary_and_never_leaks_token(
    db_session, session_factory, monkeypatch, caplog, release_behavior
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    primary = KeyboardInterrupt("contains no secret")

    def fetch_fn(_config):
        raise primary

    connector = _FakeConnector(fetch_fn=fetch_fn)
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired = []
    release_calls = []
    real_acquire = lease_service.acquire

    def recording_acquire(source_id_arg):
        outcome = real_acquire(source_id_arg)
        if outcome.grant is not None:
            acquired.append(outcome.grant)
        return outcome

    def failing_release(grant):
        release_calls.append(grant)
        if release_behavior == "raises":
            raise RuntimeError("release cleanup exploded")
        return ReleaseOutcome(status="release_failed", error="ReleaseFailed")

    lease_service.acquire_manual = recording_acquire
    lease_service.release = failing_release

    with caplog.at_level("WARNING"):
        with pytest.raises(KeyboardInterrupt) as exc_info:
            board.discover_source(source_id)

    assert exc_info.value is primary
    assert len(acquired) == 1
    assert len(release_calls) == 1
    assert release_calls[0] is acquired[0]
    token = acquired[0].lease_token
    assert token
    assert token not in "\n".join(_notes(primary))
    assert token not in caplog.text
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == "Interrupted"
    assert token not in (run.error_message or "")
    assert token not in repr(run.execution_metadata)
    notes = _notes(primary)
    assert any("LeaseReleaseFailed" in note for note in notes)
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id is not None
    assert lease.lease_token is not None


def test_normal_discovery_path_remains_unchanged(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    stop_join_calls = _track_stop_and_join(monkeypatch)

    result = board.discover_source(source_id)

    assert result.status == "completed"
    assert result.error is None
    assert result.cleanup_error is None
    assert result.fetched == 1
    assert result.inserted == 1
    assert len(stop_join_calls) == 1
    assert len(acquired) == 1
    assert released == acquired
    assert released[0] is acquired[0]
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "completed"
    assert run.error_message is None
    assert "interrupted" not in run.execution_metadata
    assert run.fetched_count == 1
    assert run.inserted_count == 1
    refreshed = db_session.get(JobSource, source_id)
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None
    assert refreshed.failure_count == 0
    assert len(db_session.execute(select(JobSourcePosting)).scalars().all()) == 1
    assert _alive_heartbeat_names() == []
    _assert_lease_unowned(db_session, source_id)
