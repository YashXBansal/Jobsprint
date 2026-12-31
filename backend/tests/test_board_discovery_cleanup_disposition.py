"""Phase 2.5.6 Unit 2 - machine-readable discovery cleanup disposition tests.

Deterministic. Uses the existing SQLite ``db_session`` fixture; no live ATS
calls or external services. Each test injects a BaseException and asserts the
``DiscoveryCleanupDisposition`` attached to the propagating exception, which is
the only input the one-shot CLI uses to decide whether the shared database
engine may be disposed.
"""

from __future__ import annotations

from datetime import datetime, timezone
import signal
import threading
import time

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app.cli.discover import GracefulShutdown
from app.models.job import (
    DiscoveryRun,
    JobSource,
    SourceExecutionLease,
)
from app.services import board_discovery_service as board_discovery_module
from app.services.board_discovery_service import (
    CLEANUP_DISPOSITION_ATTRIBUTE,
    CLEANUP_ISSUE_ACQUISITION_OUTCOME_UNKNOWN,
    CLEANUP_ISSUE_RUN_CREATION_OUTCOME_UNKNOWN,
    CLEANUP_STATE_DISPOSAL_BLOCKED,
    CLEANUP_STATE_SAFE_TO_DISPOSE,
    CLEANUP_STATE_UNKNOWN,
    BoardDiscoveryService,
    DiscoveryCleanupDisposition,
)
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


def _track_grant_calls(lease_service):
    acquired: list[LeaseGrant] = []
    released: list[LeaseGrant] = []
    real_acquire_manual = lease_service.acquire_manual
    real_release = lease_service.release

    def recording_acquire_manual(source_id):
        outcome = real_acquire_manual(source_id)
        if outcome.grant is not None:
            acquired.append(outcome.grant)
        return outcome

    def recording_release(grant):
        released.append(grant)
        return real_release(grant)

    lease_service.acquire_manual = recording_acquire_manual
    lease_service.release = recording_release
    return acquired, released


def _disposition(exc: BaseException) -> DiscoveryCleanupDisposition:
    disposition = getattr(exc, CLEANUP_DISPOSITION_ATTRIBUTE, None)
    assert isinstance(disposition, DiscoveryCleanupDisposition)
    return disposition


def _interrupt_after_acquisition(board, original: BaseException) -> None:
    """Raise ``original`` once a valid grant has been returned."""

    def interrupt_grant_match(_grant, _snapshot):
        raise original

    board._grant_matches_snapshot = interrupt_grant_match


# ---------------------------------------------------------------------------
# Disposition states
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "base_exception_type", [KeyboardInterrupt, SystemExit]
)
def test_interrupt_during_acquire_publishes_safe_disposition_with_unknown_outcome(
    db_session, session_factory, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector()
    )
    original = base_exception_type("acquire interrupt")

    def interrupt_acquire(_source_id):
        raise original

    lease_service.acquire_manual = interrupt_acquire

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    disposition = _disposition(original)
    assert disposition is board.last_cleanup_disposition
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.clean_shutdown is False
    assert disposition.heartbeat_started is False
    assert disposition.heartbeat_alive is False
    assert disposition.service_heartbeats_alive is False
    assert disposition.release_attempted is False
    assert disposition.release_completed is False
    assert disposition.issues == (CLEANUP_ISSUE_ACQUISITION_OUTCOME_UNKNOWN,)
    assert disposition.source_id == source_id
    assert disposition.run_id is None
    assert board.has_live_heartbeats() is False


@pytest.mark.parametrize(
    "base_exception_type", [KeyboardInterrupt, SystemExit]
)
def test_interrupt_after_acquire_commit_before_return_records_unknown(
    db_session, session_factory, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector()
    )
    original = base_exception_type("post-acquire-commit interrupt")
    real_acquire_manual = lease_service.acquire_manual

    def acquire_manual_then_interrupt(target_source_id):
        outcome = real_acquire_manual(target_source_id)
        assert outcome.status == "acquired"
        assert outcome.grant is not None
        raise original

    lease_service.acquire_manual = acquire_manual_then_interrupt

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.clean_shutdown is False
    assert disposition.heartbeat_started is False
    assert disposition.heartbeat_alive is False
    assert disposition.service_heartbeats_alive is False
    assert disposition.release_attempted is False
    assert disposition.release_completed is False
    assert disposition.issues == (CLEANUP_ISSUE_ACQUISITION_OUTCOME_UNKNOWN,)
    assert disposition.source_id == source_id
    assert disposition.run_id is None
    assert board.has_live_heartbeats() is False
    db_session.expire_all()
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease is not None
    assert lease.worker_id is not None


@pytest.mark.parametrize(
    "base_exception_type", [KeyboardInterrupt, SystemExit]
)
def test_interrupt_during_run_creation_records_unknown_and_leaves_running_row(
    db_session, session_factory, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector(postings=[_posting(1)])
    )
    acquired, released = _track_grant_calls(lease_service)
    original = base_exception_type("run creation interrupt")
    real_create = board._create_running_run
    create_calls: list[object] = []

    def create_then_interrupt(for_source_id, batch_id, *, fencing_version):
        run_id = real_create(
            for_source_id, batch_id, fencing_version=fencing_version
        )
        create_calls.append(run_id)
        assert run_id is not None
        raise original

    board._create_running_run = create_then_interrupt

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert len(create_calls) == 1
    assert create_calls[0] is not None
    assert released == acquired
    assert released[0] is acquired[0]
    assert _alive_heartbeat_names() == []
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.clean_shutdown is False
    assert disposition.heartbeat_started is False
    assert disposition.heartbeat_alive is False
    assert disposition.service_heartbeats_alive is False
    assert disposition.release_attempted is True
    assert disposition.release_completed is True
    assert disposition.issues == (
        CLEANUP_ISSUE_RUN_CREATION_OUTCOME_UNKNOWN,
    )
    assert disposition.source_id == source_id
    assert disposition.run_id is None
    assert disposition.run_id is not create_calls[0]
    assert board.has_live_heartbeats() is False
    db_session.expire_all()
    runs = db_session.execute(select(DiscoveryRun)).scalars().all()
    assert len(runs) == 1
    assert runs[0].id == create_calls[0]
    assert runs[0].status == "running"
    assert runs[0].source_id == source_id
    assert runs[0].finished_at is None


@pytest.mark.parametrize(
    "base_exception_type", [KeyboardInterrupt, SystemExit]
)
def test_interrupt_after_clean_heartbeat_stop_publishes_safe_disposition(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)
    original = base_exception_type("post-heartbeat-start interrupt")
    real_start = SourceLeaseHeartbeat.start

    def start_then_interrupt(self):
        assert real_start(self) is True
        assert self.is_alive()
        raise original

    monkeypatch.setattr(SourceLeaseHeartbeat, "start", start_then_interrupt)

    with pytest.raises(base_exception_type) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert released == acquired
    assert _alive_heartbeat_names() == []
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.clean_shutdown is True
    assert disposition.heartbeat_started is True
    assert disposition.heartbeat_alive is False
    assert disposition.service_heartbeats_alive is False
    assert disposition.release_attempted is True
    assert disposition.release_completed is True
    assert disposition.issues == ()
    assert disposition.source_id == source_id
    assert disposition.run_id is not None
    assert board.has_live_heartbeats() is False


@pytest.mark.parametrize(
    "base_exception_type", [KeyboardInterrupt, SystemExit]
)
def test_interrupt_before_lifecycle_state_exists_publishes_safe_disposition(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector(postings=[_posting(1)])
    )
    acquired, released = _track_grant_calls(lease_service)
    original = base_exception_type("lifecycle state construction interrupt")
    real_state_cls = board_discovery_module._DiscoveryLifecycleState
    constructor_calls: list[object] = []

    def fail_first_construction(snapshot_arg, grant_arg):
        constructor_calls.append(grant_arg)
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
    assert len(constructor_calls) == 2
    assert released == acquired
    assert released[0] is acquired[0]
    assert _alive_heartbeat_names() == []
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.clean_shutdown is True
    assert disposition.heartbeat_started is False
    assert disposition.heartbeat_alive is False
    assert disposition.service_heartbeats_alive is False
    assert disposition.release_attempted is True
    assert disposition.release_completed is True
    assert disposition.issues == ()
    assert disposition.source_id == source_id
    assert disposition.run_id is None
    assert board.has_live_heartbeats() is False


@pytest.mark.parametrize(
    "base_exception_type", [KeyboardInterrupt, SystemExit]
)
def test_live_heartbeat_at_join_timeout_publishes_disposal_blocked(
    db_session, session_factory, monkeypatch, base_exception_type
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    renew_entered = threading.Event()
    release_renew = threading.Event()
    original = base_exception_type("heartbeat live at join timeout")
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
        assert len(acquired) == 1
        assert released == []
        disposition = _disposition(original)
        assert disposition.state == CLEANUP_STATE_DISPOSAL_BLOCKED
        assert disposition.safe_to_dispose is False
        assert disposition.disposal_blocked is True
        assert disposition.clean_shutdown is False
        assert disposition.heartbeat_started is True
        assert disposition.heartbeat_alive is True
        assert disposition.service_heartbeats_alive is True
        assert disposition.release_attempted is False
        assert disposition.release_completed is False
        assert "HeartbeatThreadAlive" in disposition.issues
        assert disposition.source_id == source_id
        assert board.has_live_heartbeats() is True
    finally:
        release_renew.set()
        assert _wait_until(lambda: _alive_heartbeat_names() == [])


def test_release_failure_is_reported_without_blocking_disposal(
    db_session, session_factory
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector()
    )
    original = KeyboardInterrupt("release failure interrupt")

    def failing_release(_grant):
        raise RuntimeError("secret-release-detail")

    lease_service.release = failing_release
    _interrupt_after_acquisition(board, original)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.clean_shutdown is False
    assert disposition.release_attempted is True
    assert disposition.release_completed is False
    assert disposition.issues == ("LeaseReleaseFailed",)
    assert "secret-release-detail" not in repr(disposition)
    assert board.has_live_heartbeats() is False
    assert board.last_cleanup_disposition is disposition
    db_session.expire_all()
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id is not None


def test_cleanup_boundary_failure_publishes_unknown_and_preserves_original(
    db_session, session_factory, caplog
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector()
    )
    acquired, released = _track_grant_calls(lease_service)
    original = KeyboardInterrupt("cleanup boundary failure")

    def exploding_cleanup(_lifecycle, _exc):
        raise RuntimeError("cleanup exploded")

    board._cleanup_after_base_exception = exploding_cleanup
    _interrupt_after_acquisition(board, original)

    with caplog.at_level("WARNING"):
        with pytest.raises(KeyboardInterrupt) as exc_info:
            board.discover_source(source_id)

    assert exc_info.value is original
    assert len(acquired) == 1
    assert released == []
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_UNKNOWN
    assert disposition.safe_to_dispose is False
    assert disposition.clean_shutdown is False
    assert disposition.heartbeat_alive is None
    assert disposition.service_heartbeats_alive is None
    assert disposition.source_id == source_id
    assert "cleanup handler failed" in caplog.text


def test_has_live_heartbeats_fails_closed_when_liveness_check_raises(
    db_session, session_factory
):
    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector()
    )

    class _BrokenHeartbeat:
        def is_alive(self) -> bool:
            raise RuntimeError("liveness unavailable")

    assert board.has_live_heartbeats() is False
    board._live_heartbeats.add(_BrokenHeartbeat())
    assert board.has_live_heartbeats() is True


@pytest.mark.parametrize(
    "make_exception",
    [
        lambda: KeyboardInterrupt("liveness interrupt"),
        lambda: GracefulShutdown(signal.SIGINT),
    ],
)
def test_has_live_heartbeats_propagates_shutdown_signal(
    db_session, session_factory, make_exception
):
    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector()
    )
    original = make_exception()

    class _SignallingHeartbeat:
        def is_alive(self) -> bool:
            raise original

    board._live_heartbeats.add(_SignallingHeartbeat())

    with pytest.raises(type(original)) as exc_info:
        board.has_live_heartbeats()

    assert exc_info.value is original


class _SignalOnAddSet(set):
    def __init__(self, exc: BaseException):
        super().__init__()
        self._exc = exc
        self.add_calls = 0

    def add(self, item):
        self.add_calls += 1
        raise self._exc


class _SignalOnDiscardSet(set):
    def __init__(self, exc: BaseException):
        super().__init__()
        self._exc = exc
        self.discard_calls = 0

    def discard(self, item):
        self.discard_calls += 1
        raise self._exc


def test_signal_during_heartbeat_registration_propagates_without_starting(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(
        session_factory, connector
    )
    acquired, released = _track_grant_calls(lease_service)
    original = GracefulShutdown(signal.SIGTERM)
    registry = _SignalOnAddSet(original)
    board._live_heartbeats = registry
    start_calls: list[SourceLeaseHeartbeat] = []
    real_start = SourceLeaseHeartbeat.start

    def recording_start(self):
        start_calls.append(self)
        return real_start(self)

    monkeypatch.setattr(SourceLeaseHeartbeat, "start", recording_start)

    with pytest.raises(GracefulShutdown) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert registry.add_calls == 1
    assert start_calls == []
    assert released == acquired
    assert _alive_heartbeat_names() == []
    assert board.has_live_heartbeats() is False
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.heartbeat_started is False
    assert disposition.heartbeat_alive is False
    assert disposition.service_heartbeats_alive is False
    assert disposition.release_completed is True
    assert disposition.run_id is not None
    assert disposition.run_id != source_id
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalars().one()
    assert run.status == "failed"
    assert run.error_message == "Interrupted"


def test_heartbeat_registration_failure_is_not_silent_and_never_starts(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector(postings=[_posting(1)])
    )
    acquired, released = _track_grant_calls(lease_service)
    board._live_heartbeats = _SignalOnAddSet(RuntimeError("secret-registry"))
    start_calls: list[SourceLeaseHeartbeat] = []
    real_start = SourceLeaseHeartbeat.start

    def recording_start(self):
        start_calls.append(self)
        return real_start(self)

    monkeypatch.setattr(SourceLeaseHeartbeat, "start", recording_start)

    result = board.discover_source(source_id)

    assert result.status == "failed"
    assert result.error == "RuntimeError"
    assert start_calls == []
    assert released == acquired
    assert _alive_heartbeat_names() == []
    assert board.has_live_heartbeats() is False
    assert result.cleanup_error is None
    # A caught operational failure takes the normal failed-result path, not
    # the BaseException cleanup-disposition path.
    assert board.last_cleanup_disposition is None


def test_signal_during_heartbeat_removal_propagates_and_releases_exact_grant(
    db_session, session_factory
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector(postings=[])
    )
    acquired, released = _track_grant_calls(lease_service)
    original = GracefulShutdown(signal.SIGINT)
    registry = _SignalOnDiscardSet(original)
    board._live_heartbeats = registry

    with pytest.raises(GracefulShutdown) as exc_info:
        board.discover_source(source_id)

    assert exc_info.value is original
    assert registry.discard_calls == 1
    assert released == acquired
    assert _alive_heartbeat_names() == []
    assert board.has_live_heartbeats() is False
    disposition = _disposition(original)
    assert disposition is board.last_cleanup_disposition
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.heartbeat_started is True
    assert disposition.heartbeat_alive is False
    assert disposition.service_heartbeats_alive is False
    assert disposition.release_attempted is True
    assert disposition.release_completed is True
    assert disposition.issues == ()
    assert disposition.clean_shutdown is True
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalars().one()
    assert run.status == "failed"
    assert run.error_message == "Interrupted"


# ---------------------------------------------------------------------------
# Batch and normal-path behavior
# ---------------------------------------------------------------------------


def test_batch_interrupt_stops_batch_before_next_source(
    db_session, session_factory
):
    first = _seed_source(db_session, board_identifier="acme")
    second = _seed_source(db_session, board_identifier="beta")
    db_session.commit()
    assert first.id != second.id
    original = KeyboardInterrupt("batch interrupt")
    fetch_calls: list[int] = []

    def fetch_fn(_config):
        fetch_calls.append(1)
        raise original

    connector = _FakeConnector(fetch_fn=fetch_fn)
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        board.discover_active_sources()

    assert exc_info.value is original
    assert fetch_calls == [1]
    assert len(acquired) == 1
    assert released == acquired
    assert _alive_heartbeat_names() == []
    db_session.expire_all()
    runs = db_session.execute(select(DiscoveryRun)).scalars().all()
    assert len(runs) == 1
    assert runs[0].status == "failed"
    assert runs[0].error_message == "Interrupted"
    disposition = _disposition(original)
    assert disposition.state == CLEANUP_STATE_SAFE_TO_DISPOSE
    assert disposition.safe_to_dispose is True
    assert disposition.clean_shutdown is True
    assert disposition.release_completed is True
    assert board.has_live_heartbeats() is False


def test_normal_discovery_leaves_no_registered_live_heartbeat(
    db_session, session_factory
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    acquired, released = _track_grant_calls(lease_service)

    result = board.discover_source(source_id)

    assert result.status == "completed"
    assert result.cleanup_error is None
    assert released == acquired
    assert _alive_heartbeat_names() == []
    assert board.has_live_heartbeats() is False
    assert board.last_cleanup_disposition is None
