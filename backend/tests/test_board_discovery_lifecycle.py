"""Phase 2.5.4 - BoardDiscoveryService lease-lifecycle integration tests."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import threading
import time
import uuid

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from app.models.job import (
    DiscoveryRun,
    JobSource,
    JobSourcePosting,
    SourceExecutionLease,
)
from app.services.board_discovery_service import (
    BoardDiscoveryService,
    DiscoverySourceResult,
)
from app.services.connectors.base import (
    BaseConnector,
    ConnectorRateLimitError,
    ConnectorSourceConfig,
    RawJobPosting,
)
from app.services.entry_level_classifier import EntryLevelClassifier
from app.services.job_ingestion_service import (
    JobIngestionService,
    SourceConfigurationChangedError,
    SourceInactiveError,
)
from app.services.job_normalizer import JobNormalizer
from app.services.discovery_schedule_policy import DiscoverySchedulePolicy
from app.services.source_execution_lease_service import (
    AcquireLeaseOutcome,
    LeaseGrant,
    ReleaseOutcome,
    RenewOutcome,
    SourceExecutionLeaseService,
    SourceLeaseLostError,
    SourceLeaseValidationError,
    TerminalFailureReason,
)


def _as_utc(value):
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)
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
    def __init__(self, *, postings=None, fetch_fn=None, recorded=None):
        super().__init__(sleep_func=lambda _s: None)
        self._postings = list(postings or [])
        self._fetch_fn = fetch_fn
        self._recorded = recorded
        self.fetch_count = 0

    def fetch_postings(self, config: ConnectorSourceConfig):
        self.fetch_count += 1
        if self._recorded is not None:
            self._recorded.append(config)
        if self._fetch_fn is not None:
            return self._fetch_fn(config)
        return list(self._postings)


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
    provider: str = "greenhouse",
    board_identifier: str = "acme",
    company_name: str = "Acme Corp",
) -> JobSource:
    source = JobSource(
        ats_provider=provider,
        api_region="global",
        board_identifier=board_identifier,
        company_name=company_name,
        is_active=True,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _make_services(session_factory, connector, *, connector_factory=None, clock=None, lease_service=None, lease_cls=None, **board_kwargs):
    if lease_service is None:
        svc_cls = lease_cls or SourceExecutionLeaseService
        lease_service = svc_cls(
            session_factory=session_factory,
            lease_ttl_seconds=300,
        )
    factory = connector_factory or (lambda provider, region: connector)
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=factory,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )
    board_kwargs.setdefault("heartbeat_interval_seconds", 100.0)
    board = BoardDiscoveryService(
        session_factory=session_factory,
        ingestion_service=ingestion,
        lease_service=lease_service,
        clock=clock or (lambda: datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)),
        **board_kwargs,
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


class _ShortBudgetLeaseService(SourceExecutionLeaseService):
    @property
    def max_renewal_operation_seconds(self) -> float:
        return 0.05


class _StubLeaseService:
    lease_ttl_seconds = 300
    max_renewal_operation_seconds = 0.1
    worker_id = "stub-worker"

    def __init__(self, outcomes):
        self._outcomes = outcomes
        self.released = []

    def acquire(self, source_id):
        return self._outcomes[source_id]

    def acquire_manual(self, source_id):
        return self.acquire(source_id)

    def renew(self, grant):
        return RenewOutcome(status="renewed", grant=grant)

    def validate_grant(self, session, grant):
        raise AssertionError("validate_grant must not run for skipped acquisitions")

    def release(self, grant):
        self.released.append(grant.source_id)
        return ReleaseOutcome(status="released")


def test_acquisition_outcomes_and_skipped_counters(db_session, session_factory):
    sources = [
        _seed_source(db_session, board_identifier=f"board-{name}")
        for name in (
            "already",
            "inactive",
            "missing",
            "timeout",
            "failed",
        )
    ]
    db_session.commit()
    outcomes = {
        sources[0].id: AcquireLeaseOutcome(status="already_leased"),
        sources[1].id: AcquireLeaseOutcome(status="source_inactive"),
        sources[2].id: AcquireLeaseOutcome(status="source_not_found"),
        sources[3].id: AcquireLeaseOutcome(status="acquisition_timeout"),
        sources[4].id: AcquireLeaseOutcome(status="acquisition_failed"),
    }
    stub = _StubLeaseService(outcomes)
    fetched = []
    board, _ingestion, _ = _make_services(
        session_factory,
        _FakeConnector(recorded=fetched),
        lease_service=stub,
    )

    summary = board.discover_active_sources()

    assert summary.sources_processed == 5
    assert summary.sources_succeeded == 0
    assert summary.sources_failed == 2
    assert summary.sources_skipped == 3
    assert (
        summary.sources_processed
        == summary.sources_succeeded + summary.sources_failed + summary.sources_skipped
    )
    by_board = {r.board_identifier: r for r in summary.results}
    assert by_board["board-already"].status == "skipped"
    assert by_board["board-already"].error == "AlreadyLeased"
    assert by_board["board-already"].run_id is None
    assert by_board["board-inactive"].status == "skipped"
    assert by_board["board-inactive"].error == "SourceInactive"
    assert by_board["board-missing"].status == "skipped"
    assert by_board["board-missing"].error == "SourceNotFound"
    assert by_board["board-timeout"].status == "failed"
    assert by_board["board-timeout"].error == "AcquisitionTimeout"
    assert by_board["board-timeout"].run_id is None
    assert by_board["board-failed"].status == "failed"
    assert by_board["board-failed"].error == "AcquisitionFailed"
    assert fetched == []
    assert stub.released == []
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert _alive_heartbeat_names() == []


def test_success_partial_and_retry_after_outcomes_update_recurring_schedule(
    db_session, session_factory
):
    policy = DiscoverySchedulePolicy(
        success_interval_seconds=600,
        provider_success_intervals={"greenhouse": 900},
        minimum_interval_seconds=60,
        maximum_interval_seconds=3600,
        retry_base_seconds=10,
        retry_max_seconds=30,
    )

    completed_source = _seed_source(db_session, board_identifier="schedule-empty")
    completed_source.schedule_failure_count = 3
    db_session.commit()
    board, _ingestion, _lease = _make_services(
        session_factory,
        _FakeConnector(postings=[]),
        schedule_policy=policy,
    )
    completed = board.discover_source(completed_source.id)
    assert completed.status == "completed"
    db_session.expire_all()
    completed_row = db_session.get(JobSource, completed_source.id)
    assert completed_row.schedule_failure_count == 0
    completed_now = _as_utc(
        db_session.execute(select(func.current_timestamp())).scalar_one()
    )
    completed_deadline = _as_utc(completed_row.next_discovery_at)
    assert 899 <= (completed_deadline - completed_now).total_seconds() <= 901

    partial_source = _seed_source(db_session, board_identifier="schedule-partial")
    partial_source.schedule_failure_count = 2
    db_session.commit()
    postings = [_posting(11), _posting(12)]
    board, ingestion, _lease = _make_services(
        session_factory,
        _FakeConnector(postings=postings),
        schedule_policy=policy,
    )
    persist = ingestion.persist_discovered_posting
    calls = 0

    def fail_second(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated persistence failure")
        return persist(*args, **kwargs)

    ingestion.persist_discovered_posting = fail_second
    partial = board.discover_source(partial_source.id)
    assert partial.status == "partial"
    db_session.expire_all()
    partial_row = db_session.get(JobSource, partial_source.id)
    assert partial_row.schedule_failure_count == 0
    partial_now = _as_utc(
        db_session.execute(select(func.current_timestamp())).scalar_one()
    )
    partial_deadline = _as_utc(partial_row.next_discovery_at)
    assert 899 <= (partial_deadline - partial_now).total_seconds() <= 901

    failed_source = _seed_source(db_session, board_identifier="schedule-429")
    failed_source.schedule_failure_count = 0
    db_session.commit()

    def rate_limited(_config):
        raise ConnectorRateLimitError(
            "Rate limit exceeded (HTTP 429).",
            retry_after=120,
        )

    board, _ingestion, _lease = _make_services(
        session_factory,
        _FakeConnector(fetch_fn=rate_limited),
        schedule_policy=policy,
    )
    failed = board.discover_source(failed_source.id)
    assert failed.status == "failed"
    db_session.expire_all()
    failed_row = db_session.get(JobSource, failed_source.id)
    assert failed_row.schedule_failure_count == 1
    failed_now = _as_utc(
        db_session.execute(select(func.current_timestamp())).scalar_one()
    )
    failed_deadline = _as_utc(failed_row.next_discovery_at)
    assert 119 <= (failed_deadline - failed_now).total_seconds() <= 121


def test_extreme_success_interval_caps_next_discovery_at_at_max_utc(
    db_session, session_factory
):
    max_delay = 253_402_300_799
    policy = DiscoverySchedulePolicy(
        success_interval_seconds=max_delay,
        provider_success_intervals={},
        minimum_interval_seconds=60,
        maximum_interval_seconds=max_delay,
        retry_base_seconds=60,
        retry_max_seconds=60,
    )
    source = _seed_source(db_session, board_identifier="schedule-max-success")
    source.schedule_failure_count = 4
    db_session.commit()
    board, _ingestion, _lease = _make_services(
        session_factory,
        _FakeConnector(postings=[]),
        schedule_policy=policy,
    )

    result = board.discover_source(source.id)

    assert result.status == "completed"
    db_session.expire_all()
    row = db_session.get(JobSource, source.id)
    assert row.schedule_failure_count == 0
    assert _as_utc(row.next_discovery_at) == datetime.max.replace(
        tzinfo=timezone.utc
    )


def test_extreme_retry_after_caps_next_discovery_at_and_updates_failure_count(
    db_session, session_factory
):
    max_delay = 253_402_300_799
    policy = DiscoverySchedulePolicy(
        success_interval_seconds=600,
        provider_success_intervals={},
        minimum_interval_seconds=60,
        maximum_interval_seconds=3600,
        retry_base_seconds=10,
        retry_max_seconds=30,
    )
    source = _seed_source(db_session, board_identifier="schedule-max-retry")
    source.schedule_failure_count = 2
    db_session.commit()

    def rate_limited(_config):
        raise ConnectorRateLimitError(
            "Rate limit exceeded (HTTP 429).",
            retry_after=max_delay,
        )

    board, _ingestion, _lease = _make_services(
        session_factory,
        _FakeConnector(fetch_fn=rate_limited),
        schedule_policy=policy,
    )

    result = board.discover_source(source.id)

    assert result.status == "failed"
    db_session.expire_all()
    row = db_session.get(JobSource, source.id)
    assert row.schedule_failure_count == 3
    assert _as_utc(row.next_discovery_at) == datetime.max.replace(
        tzinfo=timezone.utc
    )


def test_mixed_skipped_and_completed_sources_counter_invariant(db_session, session_factory):
    active = _seed_source(db_session, board_identifier="acme")
    leaked = _seed_source(db_session, board_identifier="leased-elsewhere")
    db_session.commit()

    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory, lease_ttl_seconds=300
    )
    # Simulate a live lease owned by another worker before discovery selection.
    assert lease_service.acquire(leaked.id).status == "acquired"

    recorded = []
    board, _ingestion, _ = _make_services(
        session_factory,
        _FakeConnector(recorded=recorded),
        lease_service=lease_service,
    )
    summary = board.discover_active_sources()

    assert summary.sources_processed == 2
    assert summary.sources_succeeded == 1
    assert summary.sources_failed == 0
    assert summary.sources_skipped == 1
    assert (
        summary.sources_processed
        == summary.sources_succeeded + summary.sources_failed + summary.sources_skipped
    )
    by_board = {r.board_identifier: r for r in summary.results}
    assert by_board["acme"].status == "completed"
    assert by_board["acme"].run_id is not None
    assert by_board["leased-elsewhere"].status == "skipped"
    assert by_board["leased-elsewhere"].run_id is None
    assert by_board["leased-elsewhere"].error == "AlreadyLeased"
    assert [c.board_identifier for c in recorded] == ["acme"]
    assert len(db_session.execute(select(DiscoveryRun)).scalars().all()) == 1
    assert _alive_heartbeat_names() == []


def test_heartbeat_start_failure_skips_fetch_fails_run_releases_lease(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, _ = _make_services(session_factory, connector)
    monkeypatch.setattr(SourceLeaseHeartbeat, "start", lambda self: False)

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert connector.fetch_count == 0
    assert result.status == "failed"
    assert result.error == "HeartbeatFailed"
    assert result.run_id is not None
    assert result.fetched == 0
    assert result.cleanup_error is None
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == "HeartbeatFailed"
    assert run.execution_metadata["terminal_failure"] == "HeartbeatFailed"
    assert run.execution_metadata["unattempted_count"] == 0
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize(
    "failure_mode,expected_error,expected_metadata",
    [
        ("lease_lost", "LeaseLost", "LeaseLost"),
        ("exception", "HeartbeatFailed", "HeartbeatFailed"),
    ],
)
def test_heartbeat_terminal_during_fetch_blocks_all_postings_and_health(
    db_session,
    session_factory,
    failure_mode,
    expected_error,
    expected_metadata,
):
    source = _seed_source(db_session)
    db_session.commit()
    renew_entered = threading.Event()
    captured_heartbeats = []

    def fetch_fn(_config):
        assert renew_entered.wait(timeout=2.0)
        assert _wait_until(
            lambda: bool(captured_heartbeats)
            and captured_heartbeats[0].terminal_reason is not None,
            timeout=2.0,
        )
        return [_posting(1), _posting(2)]

    connector = _FakeConnector(fetch_fn=fetch_fn)
    board, _ingestion, lease_service = _make_services(
        session_factory,
        connector,
        heartbeat_interval_seconds=0.01,
    )
    original_make_heartbeat = board._make_heartbeat

    def capturing_make_heartbeat(grant):
        heartbeat = original_make_heartbeat(grant)
        captured_heartbeats.append(heartbeat)
        return heartbeat

    board._make_heartbeat = capturing_make_heartbeat

    if failure_mode == "lease_lost":
        def fake_renew(_grant):
            renew_entered.set()
            return RenewOutcome(status="lease_lost")
    else:
        def fake_renew(_grant):
            renew_entered.set()
            raise RuntimeError("transient renewal failure")

    lease_service.renew = fake_renew

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == expected_error
    assert result.fetched == 2
    assert result.inserted == 0
    assert result.failed == 0
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == expected_error
    assert run.fetched_count == 2
    assert run.inserted_count == 0
    assert run.execution_metadata["terminal_failure"] == expected_metadata
    assert run.execution_metadata["unattempted_count"] == 2
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert _alive_heartbeat_names() == []


def test_admitted_posting_finishes_no_new_posting_after_terminal(
    db_session, session_factory
):
    source = _seed_source(db_session)
    db_session.commit()
    renew_entered = threading.Event()
    allow_loss = threading.Event()
    captured_heartbeats = []

    def fetch_fn(_config):
        assert renew_entered.wait(timeout=2.0)
        return [_posting(1), _posting(2)]

    board, ingestion, lease_service = _make_services(
        session_factory,
        _FakeConnector(fetch_fn=fetch_fn),
        heartbeat_interval_seconds=0.01,
    )
    original_make_heartbeat = board._make_heartbeat

    def capturing_make_heartbeat(grant):
        heartbeat = original_make_heartbeat(grant)
        captured_heartbeats.append(heartbeat)
        return heartbeat

    board._make_heartbeat = capturing_make_heartbeat

    def fake_renew(_grant):
        renew_entered.set()
        assert allow_loss.wait(timeout=2.0)
        return RenewOutcome(status="lease_lost")

    lease_service.renew = fake_renew
    original_persist = ingestion.persist_discovered_posting
    persist_calls = {"count": 0}

    def persist_wrapper(*args, **kwargs):
        persisted = original_persist(*args, **kwargs)
        persist_calls["count"] += 1
        if persist_calls["count"] == 1:
            allow_loss.set()
            assert _wait_until(
                lambda: bool(captured_heartbeats)
                and captured_heartbeats[0].terminal_reason is not None,
                timeout=2.0,
            )
        return persisted

    ingestion.persist_discovered_posting = persist_wrapper

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert persist_calls["count"] == 1
    assert result.status == "failed"
    assert result.error == "LeaseLost"
    assert result.fetched == 2
    assert result.inserted == 1
    assert result.failed == 0
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"  # Terminal failure is never partial.
    assert run.error_message == "LeaseLost"
    assert run.fetched_count == 2
    assert run.inserted_count == 1
    assert run.execution_metadata["unattempted_count"] == 1
    assert len(db_session.execute(select(JobSourcePosting)).scalars().all()) == 1
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert _alive_heartbeat_names() == []


def test_validation_failure_at_finalization_uses_run_only_fallback(
    db_session, session_factory
):
    source = _seed_source(db_session)
    db_session.commit()
    db_session.refresh(source)
    original_deadline = _as_utc(source.next_discovery_at)
    board, _ingestion, lease_service = _make_services(
        session_factory,
        _FakeConnector(postings=[]),
    )

    def fail_validation(_session, _grant):
        raise SourceLeaseValidationError()

    lease_service.validate_grant = fail_validation

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == "ValidationFailed"
    assert result.cleanup_error == "RunOnlyFallbackSkipped"
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "running"
    refreshed = db_session.get(JobSource, source.id)
    assert _as_utc(refreshed.next_discovery_at) == original_deadline
    assert refreshed.schedule_failure_count == 0
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert _alive_heartbeat_names() == []


def test_lease_loss_at_finalization_uses_run_only_fallback_and_release_cleanup(
    db_session, session_factory
):
    source = _seed_source(db_session)
    db_session.commit()
    db_session.refresh(source)
    original_deadline = _as_utc(source.next_discovery_at)

    def fetch_fn(_config):
        now = datetime.now(timezone.utc)
        session = session_factory()
        try:
            lease = session.get(SourceExecutionLease, source.id)
            lease.worker_id = "other-worker"
            lease.lease_token = "other-token"
            lease.lease_expires_at = now + timedelta(seconds=300)
            lease.heartbeat_at = now
            session.commit()
        finally:
            session.close()
        return []

    board, _ingestion, _ = _make_services(
        session_factory, _FakeConnector(fetch_fn=fetch_fn)
    )

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == "LeaseLost"
    assert result.cleanup_error == "RunOnlyFallbackSkipped; LeaseReleaseLost"
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "running"
    refreshed = db_session.get(JobSource, source.id)
    assert _as_utc(refreshed.next_discovery_at) == original_deadline
    assert refreshed.schedule_failure_count == 0
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id == "other-worker"
    assert _alive_heartbeat_names() == []


def test_identity_change_between_selection_and_acquire_skips_fetch_and_health(
    db_session, session_factory
):
    source = _seed_source(db_session, company_name="Acme Corp")
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    real_acquire = lease_service.acquire

    def acquire_after_identity_change(source_id):
        session = session_factory()
        try:
            row = session.get(JobSource, source_id)
            row.company_name = "New Corp"
            session.commit()
        finally:
            session.close()
        return real_acquire(source_id)

    lease_service.acquire_manual = acquire_after_identity_change

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert connector.fetch_count == 0
    assert result.status == "failed"
    assert result.error == "SourceConfigurationChanged"
    assert result.run_id is not None
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == "SourceConfigurationChanged"
    assert run.execution_metadata["terminal_failure"] == "SourceConfigurationChanged"
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.company_name == "New Corp"  # Snapshot was not adopted.
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert _alive_heartbeat_names() == []


def test_run_only_fallback_guard_and_db_failure_reporting(
    db_session, session_factory
):
    source = _seed_source(db_session)
    db_session.commit()
    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector(postings=[])
    )
    snapshot = board._select_active_board_sources()[0]

    completed = DiscoveryRun(
        batch_id=uuid.uuid4(),
        source_id=source.id,
        status="completed",
        started_at=datetime.now(timezone.utc),
        finished_at=datetime.now(timezone.utc),
        fetched_count=5,
        inserted_count=5,
        execution_metadata={"original": True},
    )
    db_session.add(completed)
    db_session.commit()
    ok, cleanup = board._finalize_run_only(
        snapshot=snapshot,
        run_id=completed.id,
        finished_at=datetime.now(timezone.utc),
        fetched=1,
        inserted=0,
        updated=0,
        skipped=0,
        failed=1,
        error_message="LeaseLost",
        execution_metadata={"terminal_failure": "LeaseLost"},
    )
    assert ok is False
    assert cleanup == "RunOnlyFallbackSkipped"
    db_session.expire_all()
    row = db_session.get(DiscoveryRun, completed.id)
    assert row.status == "completed"
    assert row.fetched_count == 5
    assert row.inserted_count == 5
    assert row.error_message is None
    assert row.execution_metadata == {"original": True}

    grant = LeaseGrant(
        source_id=source.id,
        worker_id="worker",
        lease_token="token",
        fencing_version=1,
        lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=300),
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        company_name="Acme Corp",
    )
    skipped_result = board._finalize_terminal_fallback(
        snapshot=snapshot,
        run_id=completed.id,
        grant=grant,
        reason=TerminalFailureReason.LEASE_LOST,
        error_message="LeaseLost",
        fetched=0,
        inserted=0,
        updated=0,
        skipped=0,
        failed=0,
        unattempted_count=0,
        connector_succeeded=False,
    )
    assert skipped_result.status == "failed"
    assert skipped_result.error == "LeaseLost"
    assert skipped_result.cleanup_error == "RunOnlyFallbackSkipped"

    def broken_factory():
        raise RuntimeError("database unavailable")

    board._session_factory = broken_factory
    ok, cleanup = board._finalize_run_only(
        snapshot=snapshot,
        run_id=completed.id,
        finished_at=datetime.now(timezone.utc),
        fetched=1,
        inserted=0,
        updated=0,
        skipped=0,
        failed=1,
        error_message="LeaseLost",
        execution_metadata={},
    )
    assert ok is False
    assert cleanup == "RunOnlyFallbackFailed"
    failed_result = board._finalize_terminal_fallback(
        snapshot=snapshot,
        run_id=completed.id,
        grant=grant,
        reason=TerminalFailureReason.LEASE_LOST,
        error_message="LeaseLost",
        fetched=1,
        inserted=0,
        updated=0,
        skipped=0,
        failed=1,
        unattempted_count=0,
        connector_succeeded=False,
    )
    assert failed_result.status == "failed"
    assert failed_result.error == "LeaseLost"
    assert failed_result.cleanup_error == "RunOnlyFallbackFailed"


@pytest.mark.parametrize(
    "failure_type,expected_error,expected_metadata",
    [
        (SourceLeaseLostError, "LeaseLost", "LeaseLost"),
        (SourceLeaseValidationError, "ValidationFailed", "ValidationFailed"),
    ],
)
def test_persist_lease_failure_stops_loop_and_uses_run_only_fallback(
    db_session,
    session_factory,
    failure_type,
    expected_error,
    expected_metadata,
):
    source = _seed_source(db_session)
    db_session.commit()
    board, ingestion, _lease_service = _make_services(
        session_factory,
        _FakeConnector(postings=[_posting(1), _posting(2), _posting(3)]),
    )

    def fail_persist(*args, **kwargs):
        raise failure_type()

    ingestion.persist_discovered_posting = fail_persist

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == expected_error
    assert result.fetched == 3
    assert result.failed == 1
    assert result.inserted == 0
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == expected_error
    assert run.fetched_count == 3
    assert run.failed_count == 1
    assert run.execution_metadata["terminal_failure"] == expected_metadata
    assert run.execution_metadata["unattempted_count"] == 2
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert _alive_heartbeat_names() == []


def test_source_deactivation_before_finalization_does_not_update_health(
    db_session, session_factory
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()

    def deactivate_during_fetch(_config):
        session = session_factory()
        try:
            row = session.get(JobSource, source_id)
            row.is_active = False
            session.commit()
        finally:
            session.close()
        return []

    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector(fetch_fn=deactivate_during_fetch)
    )
    summary = board.discover_active_sources()

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == "SourceInactive"
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == "SourceInactive"
    assert run.execution_metadata["source_inactive"] is True
    refreshed = db_session.get(JobSource, source_id)
    assert refreshed.is_active is False
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize(
    "change_kind,expected_error,metadata_key",
    [
        ("inactive", "SourceInactive", "source_inactive"),
        (
            "configuration",
            "SourceConfigurationChanged",
            "source_configuration_changed",
        ),
    ],
)
def test_source_state_change_during_posting_persistence_is_terminal(
    db_session, session_factory, change_kind, expected_error, metadata_key
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()

    def mutate_source_before_postings(_config):
        session = session_factory()
        try:
            row = session.get(JobSource, source_id)
            if change_kind == "inactive":
                row.is_active = False
            else:
                row.board_identifier = "changed-board"
            session.commit()
        finally:
            session.close()
        return [_posting(1), _posting(2), _posting(3)]

    board, _ingestion, _lease_service = _make_services(
        session_factory,
        _FakeConnector(fetch_fn=mutate_source_before_postings),
    )
    summary = board.discover_active_sources()

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == expected_error
    assert result.fetched == 3
    assert result.failed == 1
    assert result.inserted == 0

    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == expected_error
    assert run.failed_count == 1
    assert run.execution_metadata["terminal_failure"] == expected_error
    assert run.execution_metadata[metadata_key] is True
    assert run.execution_metadata["unattempted_count"] == 2

    refreshed = db_session.get(JobSource, source_id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    if change_kind == "inactive":
        assert refreshed.is_active is False
    else:
        assert refreshed.board_identifier == "changed-board"

    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert _alive_heartbeat_names() == []


def test_unexpected_per_source_exception_does_not_abort_batch(
    db_session, session_factory
):
    _seed_source(db_session, board_identifier="a-board")
    _seed_source(db_session, board_identifier="b-board")
    db_session.commit()
    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector(postings=[])
    )
    original = board._discover_one_source

    def wrapper(snapshot, batch_id):
        if snapshot.board_identifier == "a-board":
            raise RuntimeError("unexpected per-source failure")
        return original(snapshot, batch_id)

    board._discover_one_source = wrapper

    summary = board.discover_active_sources()

    assert summary.sources_processed == 2
    assert summary.sources_failed == 1
    assert summary.sources_succeeded == 1
    assert summary.sources_skipped == 0
    by_board = {r.board_identifier: r for r in summary.results}
    assert by_board["a-board"].status == "failed"
    assert by_board["a-board"].error == "RuntimeError"
    assert by_board["a-board"].run_id is None
    assert by_board["b-board"].status == "completed"
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize(
    "release_behavior,expected_cleanup",
    [
        ("lease_lost", "LeaseReleaseLost"),
        ("release_failed", "LeaseReleaseFailed"),
        ("raises", "LeaseReleaseFailed"),
    ],
)
def test_release_failure_never_overwrites_committed_run_result(
    db_session,
    session_factory,
    release_behavior,
    expected_cleanup,
):
    source = _seed_source(db_session)
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector(postings=[])
    )

    if release_behavior == "lease_lost":
        lease_service.release = lambda grant: ReleaseOutcome(status="lease_lost")
    elif release_behavior == "release_failed":
        lease_service.release = lambda grant: ReleaseOutcome(
            status="release_failed", error="ReleaseTimeout"
        )
    else:
        def fail_release(_grant):
            raise RuntimeError("release exploded")

        lease_service.release = fail_release

    summary = board.discover_active_sources()

    result = summary.results[0]
    assert result.status == "completed"
    assert result.error is None
    assert result.cleanup_error == expected_cleanup
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "completed"
    assert run.error_message is None
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize(
    "fetch_mode,expected_error",
    [
        ("success", "CleanupFailed"),
        ("exception", "RuntimeError"),
        ("invalid", "ConnectorValidationError"),
    ],
)
def test_heartbeat_alive_after_bounded_join_uses_run_only_fallback_and_blocks_release(
    db_session, session_factory, fetch_mode, expected_error
):
    source = _seed_source(db_session)
    db_session.commit()
    renew_entered = threading.Event()
    release_renew = threading.Event()
    release_calls = []

    def fetch_fn(_config):
        assert renew_entered.wait(timeout=2.0)
        if fetch_mode == "exception":
            raise RuntimeError("primary connector failure")
        if fetch_mode == "invalid":
            return {"not": "a posting list"}
        return []

    board, _ingestion, lease_service = _make_services(
        session_factory,
        _FakeConnector(fetch_fn=fetch_fn),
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
        release_calls.append(grant.source_id)
        return real_release(grant)

    lease_service.release = recording_release

    try:
        summary = board.discover_active_sources()
    finally:
        # The already-admitted renewal may finish after the method returns;
        # the service must not release while that heartbeat thread is alive.
        release_renew.set()
        assert _wait_until(lambda: _alive_heartbeat_names() == [])

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == expected_error
    assert result.cleanup_error == "HeartbeatThreadAlive"
    assert release_calls == []

    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == expected_error
    assert run.execution_metadata["cleanup_failed"] is True
    assert (
        run.execution_metadata["cleanup_error"]
        == "HeartbeatThreadAlive"
    )
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is not None
    assert lease.lease_token is not None


def test_constructor_enforces_same_lease_service_and_nominal_ttl():
    class _LeaseProps:
        worker_id = "worker"

        def __init__(self, ttl, max_renewal=45.0):
            self.lease_ttl_seconds = ttl
            self.max_renewal_operation_seconds = max_renewal

    no_session = lambda: None
    lease_a = _LeaseProps(ttl=300)
    lease_b = _LeaseProps(ttl=300)
    ingestion_a = JobIngestionService(session_factory=no_session, lease_service=lease_a)
    ingestion_b = JobIngestionService(session_factory=no_session, lease_service=lease_b)

    with pytest.raises(ValueError):
        BoardDiscoveryService(
            session_factory=no_session,
            ingestion_service=ingestion_a,
            lease_service=lease_b,
        )
    with pytest.raises(ValueError):
        BoardDiscoveryService(
            session_factory=no_session,
            ingestion_service=ingestion_b,
            lease_service=None,
        )

    # TTL 300 / default interval 60 / max_renewal 45 / margin 5 -> valid.
    BoardDiscoveryService(
        session_factory=no_session,
        ingestion_service=ingestion_a,
        lease_service=lease_a,
    )

    short = _LeaseProps(ttl=120)
    ingestion_short = JobIngestionService(
        session_factory=no_session, lease_service=short
    )
    with pytest.raises(ValueError):
        BoardDiscoveryService(
            session_factory=no_session,
            ingestion_service=ingestion_short,
            lease_service=short,
        )


def test_lease_token_not_leaked_in_run_metadata_result_or_error(
    db_session, session_factory
):
    source = _seed_source(db_session)
    db_session.commit()
    observed = {}

    def fetch_fn(_config):
        session = session_factory()
        try:
            lease = session.get(SourceExecutionLease, source.id)
            observed["token"] = lease.lease_token
        finally:
            session.close()
        return []

    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector(fetch_fn=fetch_fn)
    )
    summary = board.discover_active_sources()
    token = observed["token"]
    assert token

    result = summary.results[0]
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert token not in repr(result)
    assert token not in repr(summary)
    assert token not in (run.error_message or "")
    assert token not in repr(run.execution_metadata)
    assert token not in (result.error or "")
    assert token not in (result.cleanup_error or "")
    assert _alive_heartbeat_names() == []


# ---------------------------------------------------------------------------
# Phase 2.5.5 Unit 2 - single-source entry point reaches existing lifecycle
# ---------------------------------------------------------------------------


def test_single_source_heartbeat_start_failure_marks_run_failed_and_releases_lease(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, _lease_service = _make_services(session_factory, connector)
    monkeypatch.setattr(SourceLeaseHeartbeat, "start", lambda self: False)

    result = board.discover_source(source.id)

    assert isinstance(result, DiscoverySourceResult)
    assert result.source_id == source.id
    assert result.status == "failed"
    assert result.error == "HeartbeatFailed"
    assert result.run_id is not None
    assert result.fetched == 0
    assert result.cleanup_error is None
    assert connector.fetch_count == 0

    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.source_id == source.id
    assert run.status == "failed"
    assert run.error_message == "HeartbeatFailed"
    assert run.execution_metadata["terminal_failure"] == "HeartbeatFailed"
    assert run.execution_metadata["unattempted_count"] == 0
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert _alive_heartbeat_names() == []


def test_single_source_lease_loss_during_finalization_uses_run_only_fallback(
    db_session, session_factory
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    db_session.refresh(source)
    original_deadline = _as_utc(source.next_discovery_at)

    def fetch_fn(_config):
        now = datetime.now(timezone.utc)
        session = session_factory()
        try:
            lease = session.get(SourceExecutionLease, source_id)
            lease.worker_id = "other-worker"
            lease.lease_token = "other-token"
            lease.lease_expires_at = now + timedelta(seconds=300)
            lease.heartbeat_at = now
            session.commit()
        finally:
            session.close()
        return []

    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector(fetch_fn=fetch_fn)
    )

    result = board.discover_source(source_id)

    assert result.status == "failed"
    assert result.error == "LeaseLost"
    assert result.cleanup_error == "RunOnlyFallbackSkipped; LeaseReleaseLost"
    assert result.run_id is not None

    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.source_id == source_id
    assert run.status == "running"
    refreshed = db_session.get(JobSource, source_id)
    assert _as_utc(refreshed.next_discovery_at) == original_deadline
    assert refreshed.schedule_failure_count == 0
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id == "other-worker"
    assert lease.lease_token == "other-token"
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize(
    "mutation,expected_error",
    [
        ("delete", "SourceNotFound"),
        ("deactivate", "SourceInactive"),
    ],
)
def test_single_source_removed_or_deactivated_after_load_skips_without_run(
    db_session, session_factory, mutation, expected_error
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, lease_service = _make_services(session_factory, connector)
    real_acquire = lease_service.acquire

    def acquire_after_state_change(requested_id):
        session = session_factory()
        try:
            row = session.get(JobSource, requested_id)
            assert row is not None
            if mutation == "delete":
                session.delete(row)
            else:
                row.is_active = False
            session.commit()
        finally:
            session.close()
        return real_acquire(requested_id)

    lease_service.acquire_manual = acquire_after_state_change

    result = board.discover_source(source_id)

    assert result.status == "skipped"
    assert result.error == expected_error
    assert result.run_id is None
    assert result.fetched == 0
    assert result.cleanup_error is None
    assert connector.fetch_count == 0
    db_session.expire_all()
    rows = db_session.execute(select(DiscoveryRun)).scalars().all()
    assert rows == []
    leases = db_session.execute(select(SourceExecutionLease)).scalars().all()
    assert leases == []
    if mutation == "delete":
        assert db_session.get(JobSource, source_id) is None
    else:
        refreshed = db_session.get(JobSource, source_id)
        assert refreshed.is_active is False
        assert refreshed.last_checked_at is None
        assert refreshed.last_success_at is None
        assert refreshed.failure_count == 0
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize(
    "change_kind,expected_error,metadata_key",
    [
        ("inactive", "SourceInactive", "source_inactive"),
        (
            "configuration",
            "SourceConfigurationChanged",
            "source_configuration_changed",
        ),
    ],
)
def test_single_source_state_change_during_fetch_is_terminal(
    db_session,
    session_factory,
    change_kind,
    expected_error,
    metadata_key,
):
    source = _seed_source(db_session)
    source_id = source.id
    db_session.commit()

    def mutate_source_before_postings(_config):
        session = session_factory()
        try:
            row = session.get(JobSource, source_id)
            if change_kind == "inactive":
                row.is_active = False
            else:
                row.board_identifier = "changed-board"
            session.commit()
        finally:
            session.close()
        return [_posting(1), _posting(2), _posting(3)]

    board, _ingestion, _lease_service = _make_services(
        session_factory,
        _FakeConnector(fetch_fn=mutate_source_before_postings),
    )

    result = board.discover_source(source_id)

    assert result.status == "failed"
    assert result.error == expected_error
    assert result.run_id is not None
    assert result.fetched == 3
    assert result.failed == 1
    assert result.inserted == 0

    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.status == "failed"
    assert run.error_message == expected_error
    assert run.fetched_count == 3
    assert run.failed_count == 1
    assert run.execution_metadata["terminal_failure"] == expected_error
    assert run.execution_metadata[metadata_key] is True
    assert run.execution_metadata["unattempted_count"] == 2
    refreshed = db_session.get(JobSource, source_id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    if change_kind == "inactive":
        assert refreshed.is_active is False
    else:
        assert refreshed.board_identifier == "changed-board"
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    lease = db_session.get(SourceExecutionLease, source_id)
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert _alive_heartbeat_names() == []


def test_single_source_partial_posting_failure_returns_partial_result(
    db_session, session_factory
):
    source = _seed_source(db_session)
    source.failure_count = 2
    db_session.commit()
    bad = RawJobPosting(
        external_job_id="bad-1",
        title="",
        source_url="https://boards.greenhouse.io/acme/jobs/bad-1",
    )
    good = _posting(1)
    connector = _FakeConnector(postings=[bad, good])
    board, _ingestion, _lease_service = _make_services(session_factory, connector)

    result = board.discover_source(source.id)

    assert result.status == "partial"
    assert result.error == "PostingProcessingError"
    assert result.run_id is not None
    assert result.fetched == 2
    assert result.inserted == 1
    assert result.updated == 0
    assert result.skipped == 0
    assert result.failed == 1
    assert result.cleanup_error is None

    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.status == "partial"
    assert run.error_message == "PostingProcessingError"
    assert run.fetched_count == 2
    assert run.inserted_count == 1
    assert run.failed_count == 1
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.failure_count == 0
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize(
    "release_behavior,expected_cleanup",
    [
        ("lease_lost", "LeaseReleaseLost"),
        ("release_failed", "LeaseReleaseFailed"),
        ("raises", "LeaseReleaseFailed"),
    ],
)
def test_single_source_release_failure_preserves_committed_result(
    db_session,
    session_factory,
    release_behavior,
    expected_cleanup,
):
    source = _seed_source(db_session)
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector(postings=[])
    )

    if release_behavior == "lease_lost":
        lease_service.release = lambda grant: ReleaseOutcome(status="lease_lost")
    elif release_behavior == "release_failed":
        lease_service.release = lambda grant: ReleaseOutcome(
            status="release_failed", error="ReleaseTimeout"
        )
    else:
        def fail_release(_grant):
            raise RuntimeError("release exploded")

        lease_service.release = fail_release

    result = board.discover_source(source.id)

    assert result.status == "completed"
    assert result.error is None
    assert result.cleanup_error == expected_cleanup
    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.status == "completed"
    assert run.error_message is None
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None
    assert _alive_heartbeat_names() == []


def test_single_source_preserves_existing_cleanup_error_when_release_fails(
    db_session, session_factory, monkeypatch
):
    source = _seed_source(db_session)
    db_session.commit()
    board, _ingestion, lease_service = _make_services(
        session_factory, _FakeConnector(postings=[])
    )
    board._finalize_run_only = lambda **_kwargs: (
        False,
        "RunOnlyFallbackSkipped",
    )
    lease_service.release = lambda grant: ReleaseOutcome(status="lease_lost")
    monkeypatch.setattr(SourceLeaseHeartbeat, "start", lambda self: False)

    result = board.discover_source(source.id)

    assert result.status == "failed"
    assert result.error == "HeartbeatFailed"
    assert result.cleanup_error == "RunOnlyFallbackSkipped; LeaseReleaseLost"
    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    assert _alive_heartbeat_names() == []


def test_single_source_unexpected_exception_is_converted_by_safe_helper(
    db_session, session_factory
):
    source = _seed_source(db_session, board_identifier="a-board")
    other = _seed_source(db_session, board_identifier="b-board")
    db_session.commit()
    connector = _FakeConnector(postings=[_posting(1)])
    board, _ingestion, _lease_service = _make_services(session_factory, connector)

    def explode(_snapshot, _batch_id):
        raise RuntimeError("unexpected single-source failure")

    board._discover_one_source = explode

    result = board.discover_source(source.id)

    assert isinstance(result, DiscoverySourceResult)
    assert result.status == "failed"
    assert result.error == "RuntimeError"
    assert result.run_id is None
    assert result.source_id == source.id
    assert result.board_identifier == "a-board"
    assert result.cleanup_error is None
    assert connector.fetch_count == 0
    db_session.expire_all()
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(SourceExecutionLease)).scalars().all() == []
    other_refreshed = db_session.get(JobSource, other.id)
    assert other_refreshed.last_checked_at is None
    assert other_refreshed.last_success_at is None
    assert other_refreshed.failure_count == 0
    assert _alive_heartbeat_names() == []


@pytest.mark.parametrize("base_exception_type", [KeyboardInterrupt, SystemExit])
def test_single_source_base_exception_is_not_swallowed(
    db_session, session_factory, base_exception_type
):
    source = _seed_source(db_session)
    db_session.commit()
    board, _ingestion, _lease_service = _make_services(
        session_factory, _FakeConnector(postings=[])
    )

    def abort(_snapshot, _batch_id):
        raise base_exception_type()

    board._discover_one_source = abort

    with pytest.raises(base_exception_type):
        board.discover_source(source.id)

    db_session.expire_all()
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(SourceExecutionLease)).scalars().all() == []
    assert _alive_heartbeat_names() == []
