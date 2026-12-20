"""Phase 2.5.3 — BoardDiscoveryService tests.

Deterministic. No live ATS calls. Uses the existing ``db_session`` fixture
(SQLite, FK PRAGMA on, per-test create/drop). Local fakes only.
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from typing import List, Optional
import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app.models.job import (
    DiscoveryRun,
    Job,
    JobSource,
    JobSourcePosting,
    JobSourcePostingLocation,
    JobSourcePostingRemoteEligibility,
    SourceExecutionLease,
)
from app.services.board_discovery_service import (
    BoardDiscoveryService,
    BoardDiscoverySummary,
    DiscoverySourceNotFoundError,
    DiscoverySourceResult,
    SourceNotDiscoverableError,
)
from app.services.connectors.base import (
    BaseConnector,
    ConnectorError,
    ConnectorSourceConfig,
    ConnectorValidationError,
    RawJobPosting,
)
from app.services.entry_level_classifier import EntryLevelClassifier
from app.services.job_ingestion_service import (
    JobIngestionService,
    PersistenceDisposition,
    SourceConfigurationChangedError,
)
from app.services.job_normalizer import JobNormalizer
from app.services.source_execution_lease_service import (
    SourceExecutionLeaseService,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _as_utc(value: datetime) -> datetime:
    """Normalize a database-loaded datetime to UTC before comparison.

    SQLite strips timezone information on round-trip; the wall-clock value is
    preserved but tzinfo is dropped. This helper restores UTC awareness so
    exact comparisons against UTC-aware expected timestamps remain valid.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Fakes and fixtures
# ---------------------------------------------------------------------------


class _FixedClock:
    def __init__(self, start: datetime):
        self._now = start

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now = self._now + timedelta(seconds=seconds)


class _SequenceClock:
    """Returns a pre-declared sequence of timestamps, one per call.

    Fails loudly if the service calls the clock more often than expected, so a
    test cannot silently pass while the service's clock-call count drifts.
    """

    def __init__(self, timestamps: List[datetime]):
        self._timestamps = list(timestamps)
        self._index = 0

    def __call__(self) -> datetime:
        if self._index >= len(self._timestamps):
            raise AssertionError(
                f"_SequenceClock exhausted after {len(self._timestamps)} calls"
            )
        value = self._timestamps[self._index]
        self._index += 1
        return value

    @property
    def remaining(self) -> int:
        return len(self._timestamps) - self._index


class _FakeConnector(BaseConnector):
    """Fake connector returning a preset list or raising a preset exception."""

    def __init__(
        self,
        *,
        postings: Optional[List[RawJobPosting]] = None,
        error: Optional[Exception] = None,
        record_configs: Optional[list] = None,
    ) -> None:
        super().__init__(sleep_func=lambda _s: None)
        self._postings = list(postings or [])
        self._error = error
        self._record_configs = record_configs

    def fetch_postings(self, config: ConnectorSourceConfig) -> List[RawJobPosting]:
        if self._record_configs is not None:
            self._record_configs.append(config)
        if self._error is not None:
            raise self._error
        return list(self._postings)


def _posting(
    *,
    external_job_id: Optional[str] = "ext-1",
    title: str = "Junior Backend Engineer",
    source_url: str = "https://boards.greenhouse.io/acme/jobs/1",
    description_text: str = "Entry-level Python role.",
    is_prospect: bool = False,
    location_raw: Optional[str] = "Bengaluru, India",
    workplace_type_raw: Optional[str] = "remote",
) -> RawJobPosting:
    return RawJobPosting(
        external_job_id=external_job_id,
        title=title,
        source_url=source_url,
        apply_url=None,
        location_raw=location_raw,
        description_html=None,
        description_text=description_text,
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw=workplace_type_raw,
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=is_prospect,
        raw_payload={"source": "test"},
    )


@pytest.fixture
def session_factory(db_session):
    return sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


def _seed_source(
    db_session,
    *,
    provider: str = "greenhouse",
    api_region: str = "global",
    board_identifier: str = "acme",
    company_name: str = "Acme Corp",
    is_active: bool = True,
    careers_url: Optional[str] = None,
) -> JobSource:
    source = JobSource(
        ats_provider=provider,
        api_region=api_region,
        board_identifier=board_identifier,
        company_name=company_name,
        is_active=is_active,
        careers_url=careers_url,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _service(
    session_factory,
    *,
    connectors_by_provider: dict,
    clock=None,
    recorded_configs: Optional[list] = None,
) -> BoardDiscoveryService:
    def connector_factory(provider: str, api_region: str) -> BaseConnector:
        if recorded_configs is not None:
            recorded_configs.append((provider, api_region))
        if provider in connectors_by_provider:
            return connectors_by_provider[provider]
        raise ConnectorValidationError(f"No fake connector for {provider!r}")

    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory,
        lease_ttl_seconds=300,
    )
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=connector_factory,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )
    return BoardDiscoveryService(
        session_factory=session_factory,
        ingestion_service=ingestion,
        lease_service=lease_service,
        clock=clock or _FixedClock(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)),
        heartbeat_interval_seconds=100.0,  # SQLite tests do not run renewal threads.
    )


# ---------------------------------------------------------------------------
# Existing tests (kept)
# ---------------------------------------------------------------------------


def test_active_board_sources_selected(db_session, session_factory):
    _seed_source(db_session, board_identifier="active")
    db_session.commit()
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
    )
    summary = svc.discover_active_sources()
    assert summary.sources_processed == 1
    assert summary.sources_succeeded == 1
    assert summary.sources_failed == 0
    assert summary.results[0].board_identifier == "active"
    assert summary.results[0].status == "completed"


def test_inactive_sources_excluded(db_session, session_factory):
    _seed_source(db_session, board_identifier="active")
    _seed_source(db_session, board_identifier="inactive", is_active=False)
    db_session.commit()
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
    )
    summary = svc.discover_active_sources()
    assert summary.sources_processed == 1
    assert summary.results[0].board_identifier == "active"


def test_manual_careers_url_only_sources_excluded(db_session, session_factory):
    _seed_source(db_session, board_identifier="active")
    careers_only = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier=None,
        company_name="CareersOnly Corp",
        is_active=True,
        careers_url="https://careersonly.example.com/jobs",
        failure_count=0,
    )
    db_session.add(careers_only)
    db_session.commit()
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
    )
    summary = svc.discover_active_sources()
    assert summary.sources_processed == 1
    assert summary.results[0].board_identifier == "active"


def test_connector_receives_correct_connector_source_config(db_session, session_factory):
    _seed_source(
        db_session,
        provider="lever",
        api_region="eu",
        board_identifier="eu-board",
        company_name="EU Corp",
    )
    db_session.commit()
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={"lever": _FakeConnector(postings=[])},
        recorded_configs=recorded_configs,
    )
    svc.discover_active_sources()
    assert recorded_configs
    provider, region = recorded_configs[0]
    assert provider == "lever"
    assert region == "eu"


def test_connector_records_actual_connector_source_config(db_session, session_factory):
    _seed_source(
        db_session,
        provider="ashby",
        api_region="global",
        board_identifier="ashco",
        company_name="AshCo",
    )
    db_session.commit()
    recorded: list = []
    connector = _FakeConnector(postings=[], record_configs=recorded)
    svc = _service(
        session_factory,
        connectors_by_provider={"ashby": connector},
    )
    svc.discover_active_sources()
    assert len(recorded) == 1
    cfg = recorded[0]
    assert cfg.ats_provider == "ashby"
    assert cfg.api_region == "global"
    assert cfg.board_identifier == "ashco"
    assert cfg.company_name == "AshCo"


@pytest.mark.parametrize(
    "provider,board,external_id,source_url",
    [
        ("greenhouse", "acme", "gh-1", "https://boards.greenhouse.io/acme/jobs/1"),
        ("lever", "globex", "lever-uuid-1", "https://jobs.lever.co/globex/lever-uuid-1"),
        ("ashby", "ashco", None, "https://jobs.ashbyhq.com/ashco/role-1"),
    ],
)
def test_provider_board_discovery_through_fake_connector(
    db_session, session_factory, provider, board, external_id, source_url
):
    _seed_source(db_session, provider=provider, board_identifier=board, company_name="Corp")
    db_session.commit()
    posting = _posting(external_job_id=external_id, source_url=source_url)
    svc = _service(
        session_factory,
        connectors_by_provider={provider: _FakeConnector(postings=[posting])},
    )
    summary = svc.discover_active_sources()
    result = summary.results[0]
    assert result.status == "completed"
    assert result.fetched == 1
    assert result.inserted == 1


def test_new_posting_increments_inserted(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    posting = _posting(external_job_id="new-1", source_url="https://boards.greenhouse.io/acme/jobs/new-1")
    summary = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
    ).discover_active_sources()
    result = summary.results[0]
    assert result.inserted == 1
    assert result.updated == 0
    assert result.skipped == 0
    assert result.failed == 0
    assert result.status == "completed"


def test_existing_changed_posting_increments_updated(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    posting_v1 = _posting(
        external_job_id="chg-1",
        source_url="https://boards.greenhouse.io/acme/jobs/chg-1",
        description_text="Original text.",
    )
    assert _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting_v1])},
    ).discover_active_sources().results[0].inserted == 1

    posting_v2 = _posting(
        external_job_id="chg-1",
        source_url="https://boards.greenhouse.io/acme/jobs/chg-1",
        description_text="Changed description text.",
    )
    result = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting_v2])},
    ).discover_active_sources().results[0]
    assert result.updated == 1
    assert result.inserted == 0


def test_identical_existing_posting_increments_skipped(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    posting = _posting(external_job_id="same-1", source_url="https://boards.greenhouse.io/acme/jobs/same-1")
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
    ).discover_active_sources()
    result = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
    ).discover_active_sources().results[0]
    assert result.skipped == 1
    assert result.inserted == 0
    assert result.updated == 0


def test_second_identical_discovery_is_idempotent(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    posting = _posting(external_job_id="idem-1", source_url="https://boards.greenhouse.io/acme/jobs/idem-1")
    for _ in range(2):
        _service(
            session_factory,
            connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
        ).discover_active_sources()
    jobs = db_session.execute(select(Job)).scalars().all()
    postings = db_session.execute(select(JobSourcePosting)).scalars().all()
    assert len(jobs) == 1
    assert len(postings) == 1


def test_ashby_canonical_url_identity_with_null_external_id(db_session, session_factory):
    _seed_source(db_session, provider="ashby", board_identifier="ashco")
    db_session.commit()
    posting = _posting(
        external_job_id=None,
        source_url="https://jobs.ashbyhq.com/ashco/role-1",
        title="Graduate Engineer",
    )
    summary = _service(
        session_factory,
        connectors_by_provider={"ashby": _FakeConnector(postings=[posting])},
    ).discover_active_sources()
    assert summary.results[0].inserted == 1
    db_session.expire_all()
    stored = db_session.execute(select(JobSourcePosting)).scalars().all()
    assert len(stored) == 1
    assert stored[0].external_job_id is None
    assert stored[0].canonical_url.startswith("https://jobs.ashbyhq.com/ashco/role-1")


def test_greenhouse_prospect_posting_is_persisted(db_session, session_factory):
    _seed_source(db_session, provider="greenhouse", board_identifier="acme")
    db_session.commit()
    prospect = _posting(
        external_job_id="prospect-1",
        source_url="https://boards.greenhouse.io/acme/jobs/prospect-1",
        is_prospect=True,
    )
    summary = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[prospect])},
    ).discover_active_sources()
    assert summary.results[0].inserted == 1


def test_post_level_normalization_failure_continues(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    good = _posting(external_job_id="good-1", source_url="https://boards.greenhouse.io/acme/jobs/good-1")
    bad = RawJobPosting(
        external_job_id="bad-1",
        title="",
        source_url="https://boards.greenhouse.io/acme/jobs/bad-1",
    )
    result = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[bad, good])},
    ).discover_active_sources().results[0]
    assert result.fetched == 2
    assert result.inserted == 1
    assert result.failed == 1
    assert result.status == "partial"


def test_one_connector_failure_does_not_abort_other_sources(db_session, session_factory):
    _seed_source(db_session, provider="greenhouse", board_identifier="failing")
    _seed_source(db_session, provider="lever", board_identifier="ok")
    db_session.commit()
    failing = _FakeConnector(error=ConnectorError("simulated boom"))
    ok_posting = _posting(external_job_id="ok-1", source_url="https://jobs.lever.co/ok/ok-1")
    ok = _FakeConnector(postings=[ok_posting])
    summary = _service(
        session_factory,
        connectors_by_provider={"greenhouse": failing, "lever": ok},
    ).discover_active_sources()
    assert summary.sources_processed == 2
    assert summary.sources_succeeded == 1
    assert summary.sources_failed == 1
    by_provider = {r.ats_provider: r for r in summary.results}
    assert by_provider["greenhouse"].status == "failed"
    assert by_provider["lever"].status == "completed"


def test_discovery_run_created_and_finalized(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    clock = _FixedClock(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc))
    posting = _posting(external_job_id="run-1", source_url="https://boards.greenhouse.io/acme/jobs/run-1")
    summary = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
        clock=clock,
    ).discover_active_sources()
    db_session.expire_all()
    runs = db_session.execute(select(DiscoveryRun)).scalars().all()
    assert len(runs) == 1
    run = runs[0]
    assert str(run.batch_id) == str(summary.batch_id)
    assert run.status == "completed"
    assert run.fetched_count == 1
    assert run.inserted_count == 1
    assert run.started_at is not None
    assert run.finished_at is not None


def test_empty_board_completes_successfully(db_session, session_factory):
    _seed_source(db_session, board_identifier="empty")
    db_session.commit()
    result = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
    ).discover_active_sources().results[0]
    assert result.status == "completed"
    assert result.fetched == 0


def test_successful_fetch_updates_health_and_resets_failure_count(db_session, session_factory):
    source = _seed_source(db_session, board_identifier="acme")
    source.failure_count = 5
    db_session.commit()
    clock = _FixedClock(datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc))
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
        clock=clock,
    ).discover_active_sources()
    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.failure_count == 0
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None


def test_failed_fetch_increments_failure_count_and_leaves_last_success(db_session, session_factory):
    source = _seed_source(db_session, board_identifier="acme")
    previous_success = datetime(2026, 12, 1, tzinfo=timezone.utc)
    source.last_success_at = previous_success
    source.failure_count = 2
    db_session.commit()
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(error=ConnectorError("boom"))},
    ).discover_active_sources()
    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.failure_count == 3
    assert _as_utc(refreshed.last_success_at) == previous_success
    assert refreshed.last_checked_at is not None


def test_discovery_does_not_clear_closed_at_on_existing_posting(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    posting = _posting(external_job_id="closed-1", source_url="https://boards.greenhouse.io/acme/jobs/closed-1")
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
    ).discover_active_sources()
    db_session.expire_all()
    stored = db_session.execute(select(JobSourcePosting)).scalar_one()
    stored.closed_at = datetime(2026, 12, 10, tzinfo=timezone.utc)
    db_session.commit()
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
    ).discover_active_sources()
    db_session.expire_all()
    stored_after = db_session.execute(select(JobSourcePosting)).scalar_one()
    assert stored_after.closed_at is not None


def test_location_and_remote_eligibility_persisted(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    posting = _posting(
        external_job_id="loc-1",
        source_url="https://boards.greenhouse.io/acme/jobs/loc-1",
        location_raw="Bengaluru, India",
        workplace_type_raw="remote",
    )
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
    ).discover_active_sources()
    db_session.expire_all()
    loc = db_session.execute(select(JobSourcePostingLocation)).scalar_one()
    assert loc.raw_text == "Bengaluru, India"
    elig = db_session.execute(select(JobSourcePostingRemoteEligibility)).scalar_one()
    assert elig.remote_type == "fully_remote"


def test_source_health_not_updated_per_posting(db_session, session_factory):
    source = _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    postings = [
        _posting(external_job_id=f"p-{i}", source_url=f"https://boards.greenhouse.io/acme/jobs/p-{i}")
        for i in range(5)
    ]
    clock = _FixedClock(datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc))
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=postings)},
        clock=clock,
    ).discover_active_sources()
    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.failure_count == 0


def test_no_raw_connector_diagnostics_in_error_message(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    secret_text = "SECRET_TOKEN_LEAK psycopg2 password=hunter2"
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(error=ConnectorError(secret_text))},
    ).discover_active_sources()
    db_session.expire_all()
    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message is not None
    assert secret_text not in run.error_message
    assert "password" not in run.error_message.lower()
    assert "hunter2" not in run.error_message
    assert run.error_message == "ConnectorError"


# ---------------------------------------------------------------------------
# New correction tests
# ---------------------------------------------------------------------------


def test_run_creation_failure_returns_run_id_none(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()

    def failing_connector_factory(provider: str, api_region: str):
        return _FakeConnector(postings=[])

    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory,
        lease_ttl_seconds=300,
    )
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=failing_connector_factory,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )

    class _FailCreateService(BoardDiscoveryService):
        def _create_running_run(self, source_id, batch_id):
            return None

    svc = _FailCreateService(
        session_factory=session_factory,
        ingestion_service=ingestion,
        lease_service=lease_service,
        clock=_FixedClock(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)),
        heartbeat_interval_seconds=100.0,
    )
    summary = svc.discover_active_sources()
    result = summary.results[0]
    assert result.run_id is None
    assert result.status == "failed"
    assert result.error == "RunCreationFailed"
    assert summary.sources_failed == 1
    assert summary.sources_succeeded == 0
    db_session.expire_all()
    lease = db_session.get(SourceExecutionLease, result.source_id)
    assert lease is not None
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert lease.lease_expires_at is None
    assert lease.heartbeat_at is None


def test_company_name_mismatch_rejected(db_session, session_factory):
    source = _seed_source(db_session, board_identifier="acme", company_name="Registered Corp")
    db_session.commit()
    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory,
        lease_ttl_seconds=300,
    )
    acquisition = lease_service.acquire(source.id)
    assert acquisition.status == "acquired"
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=lambda p, r: _FakeConnector(postings=[]),
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )
    posting = _posting(external_job_id="cn-1", source_url="https://boards.greenhouse.io/acme/jobs/cn-1")
    mismatched_config = ConnectorSourceConfig(
        ats_provider="greenhouse",
        company_name="Different Corp",
        board_identifier="acme",
        api_region="global",
    )
    with pytest.raises(SourceConfigurationChangedError):
        ingestion.persist_discovered_posting(
            posting,
            mismatched_config,
            source_id=source.id,
            lease_grant=acquisition.grant,
        )


@pytest.mark.parametrize(
    "mismatch_field",
    ["ats_provider", "api_region", "board_identifier", "company_name"],
)
def test_all_four_source_identity_fields_validated(db_session, session_factory, mismatch_field):
    source = _seed_source(db_session, board_identifier="acme", company_name="Registered Corp")
    db_session.commit()
    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory,
        lease_ttl_seconds=300,
    )
    acquisition = lease_service.acquire(source.id)
    assert acquisition.status == "acquired"
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=lambda p, r: _FakeConnector(postings=[]),
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )
    posting = _posting(external_job_id="mismatch-1", source_url="https://boards.greenhouse.io/acme/jobs/mismatch-1")
    config_kwargs = dict(
        ats_provider="greenhouse",
        company_name="Registered Corp",
        board_identifier="acme",
        api_region="global",
    )
    if mismatch_field == "ats_provider":
        config_kwargs["ats_provider"] = "lever"
    elif mismatch_field == "api_region":
        config_kwargs["api_region"] = "eu"
    elif mismatch_field == "board_identifier":
        config_kwargs["board_identifier"] = "different-board"
    elif mismatch_field == "company_name":
        config_kwargs["company_name"] = "Different Corp"
    cfg = ConnectorSourceConfig(**config_kwargs)
    with pytest.raises(SourceConfigurationChangedError):
        ingestion.persist_discovered_posting(
            posting,
            cfg,
            source_id=source.id,
            lease_grant=acquisition.grant,
        )


def test_one_common_fetch_completion_timestamp_used_for_all_postings(db_session, session_factory):
    _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    clock = _FixedClock(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc))
    postings = [
        _posting(external_job_id=f"ts-{i}", source_url=f"https://boards.greenhouse.io/acme/jobs/ts-{i}")
        for i in range(3)
    ]
    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=postings)},
        clock=clock,
    ).discover_active_sources()
    db_session.expire_all()
    stored = db_session.execute(select(JobSourcePosting)).scalars().all()
    assert len(stored) == 3
    first_seen_values = {p.first_seen_at for p in stored}
    assert len(first_seen_values) == 1


# ---------------------------------------------------------------------------
# Fix B (corrected): exact timestamp assertions via a deterministic sequence clock
# ---------------------------------------------------------------------------


def test_last_success_at_equals_fetch_completion_time(db_session, session_factory):
    source = _seed_source(db_session, board_identifier="acme")
    db_session.commit()

    batch_start = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
    run_start = datetime(2026, 12, 20, 10, 0, 1, tzinfo=timezone.utc)
    fetch_completed = datetime(2026, 12, 20, 10, 0, 5, tzinfo=timezone.utc)
    finished = datetime(2026, 12, 20, 10, 0, 9, tzinfo=timezone.utc)
    batch_finished = datetime(2026, 12, 20, 10, 0, 10, tzinfo=timezone.utc)

    # Sequence order matches BoardDiscoveryService:
    # 1. discover_active_sources -> started_at (batch_start)
    # 2. _create_running_run -> started_at (run_start)
    # 3. after connector.fetch_postings -> fetch_completed_at (fetch_completed)
    # 4. _finalize -> finished_at (finished)
    # 5. discover_active_sources -> finished_at (batch_finished)
    clock = _SequenceClock(
        [batch_start, run_start, fetch_completed, finished, batch_finished]
    )

    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
        clock=clock,
    )
    svc.discover_active_sources()

    # Ensure the clock was called exactly the expected number of times.
    assert clock.remaining == 0

    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    run = db_session.execute(select(DiscoveryRun)).scalar_one()

    assert _as_utc(refreshed.last_success_at) == fetch_completed
    assert _as_utc(refreshed.last_checked_at) == finished
    assert _as_utc(run.finished_at) == finished
    assert _as_utc(refreshed.last_checked_at) != _as_utc(refreshed.last_success_at)


def test_last_checked_at_equals_attempt_completion_time(db_session, session_factory):
    source = _seed_source(db_session, board_identifier="acme")
    db_session.commit()

    batch_start = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
    run_start = datetime(2026, 12, 20, 10, 0, 1, tzinfo=timezone.utc)
    after_fetch = datetime(2026, 12, 20, 10, 0, 5, tzinfo=timezone.utc)
    finished = datetime(2026, 12, 20, 10, 0, 12, tzinfo=timezone.utc)
    batch_finished = datetime(2026, 12, 20, 10, 0, 13, tzinfo=timezone.utc)

    # Sequence order for a board with one posting:
    # 1. discover_active_sources -> started_at (batch_start)
    # 2. _create_running_run -> started_at (run_start)
    # 3. after connector.fetch_postings -> fetch_completed_at (after_fetch)
    #    (the posting's discovered_at uses this same value; no extra clock call)
    # 4. _finalize -> finished_at (finished)
    # 5. discover_active_sources -> finished_at (batch_finished)
    clock = _SequenceClock(
        [batch_start, run_start, after_fetch, finished, batch_finished]
    )

    posting = _posting(
        external_job_id="timed-1",
        source_url="https://boards.greenhouse.io/acme/jobs/timed-1",
    )
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[posting])},
        clock=clock,
    )
    svc.discover_active_sources()

    assert clock.remaining == 0

    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    run = db_session.execute(select(DiscoveryRun)).scalar_one()

    assert _as_utc(refreshed.last_success_at) == after_fetch
    assert _as_utc(refreshed.last_checked_at) == finished
    assert _as_utc(run.finished_at) == finished
    assert _as_utc(refreshed.last_success_at) != _as_utc(refreshed.last_checked_at)


# ---------------------------------------------------------------------------
# Fix C (corrected): exercise the real finalization exception handler
# ---------------------------------------------------------------------------


def test_finalization_failure_returns_failed_and_does_not_count_success(db_session, session_factory):
    """Allow run creation to use a normal session. Then, during actual
    finalization, inject a DB failure from session.get(DiscoveryRun, run_id)
    without overriding _finalize itself. Let _finalize's exception handler
    process the failure."""
    source = _seed_source(db_session, board_identifier="acme")
    db_session.commit()

    finalization_lookup_attempts = {"count": 0}

    class _FailingFinalizeSession:
        """Wraps a real Session; raises during DiscoveryRun lookup."""

        def __init__(self, inner):
            self._inner = inner

        def get(self, entity, ident, *args, **kwargs):
            if entity is DiscoveryRun:
                finalization_lookup_attempts["count"] += 1
                raise RuntimeError("Simulated DB failure on DiscoveryRun lookup")
            return self._inner.get(entity, ident, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    class _FinalizationFailingSessionFactory:
        """First session (run creation) is real; subsequent sessions are wrapped."""

        def __init__(self):
            self._calls = 0

        def __call__(self):
            self._calls += 1
            inner = session_factory()
            if self._calls == 1:
                # Run-creation session: real session, no failure injection.
                return inner
            # Finalization session: wrap so session.get(DiscoveryRun, ...) raises.
            return _FailingFinalizeSession(inner)

    failing_factory = _FinalizationFailingSessionFactory()

    def connector_factory(provider: str, api_region: str) -> BaseConnector:
        return _FakeConnector(postings=[])

    lease_service = SourceExecutionLeaseService(
        session_factory=session_factory,
        lease_ttl_seconds=300,
    )
    ingestion = JobIngestionService(
        session_factory=session_factory,
        connector_factory=connector_factory,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )
    svc = BoardDiscoveryService(
        session_factory=failing_factory,
        ingestion_service=ingestion,
        lease_service=lease_service,
        clock=_FixedClock(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)),
    )
    summary = svc.discover_active_sources()

    assert summary.sources_failed == 1
    assert summary.sources_succeeded == 0
    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == "FinalizationFailed"
    assert result.source_id == source.id
    assert result.ats_provider == "greenhouse"
    assert result.api_region == "global"
    assert result.board_identifier == "acme"
    # run_id is retained (the DiscoveryRun was created successfully earlier).
    assert result.run_id is not None
    assert finalization_lookup_attempts["count"] >= 1

    # The normal finalization transaction failed, but the separate run-only
    # fallback durably marks this run failed without updating source health.
    db_session.expire_all()
    persisted_run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert persisted_run.status == "failed"
    assert persisted_run.finished_at is not None
    assert persisted_run.error_message == "FinalizationFailed"
    assert persisted_run.execution_metadata["finalization_failed"] is True
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0


def test_discovery_run_exists_before_connector_fetch_begins(db_session, session_factory):
    source = _seed_source(db_session, board_identifier="acme")
    db_session.commit()

    class _CheckingConnector(_FakeConnector):
        def fetch_postings(self, config):
            runs = db_session.execute(select(DiscoveryRun)).scalars().all()
            assert len(runs) == 1
            assert runs[0].status == "running"
            assert runs[0].source_id == source.id
            return []

    _service(
        session_factory,
        connectors_by_provider={"greenhouse": _CheckingConnector()},
    ).discover_active_sources()


def test_deterministic_source_ordering(db_session, session_factory):
    _seed_source(db_session, provider="ashby", board_identifier="c-board", company_name="C")
    _seed_source(db_session, provider="greenhouse", board_identifier="a-board", company_name="A")
    _seed_source(db_session, provider="lever", board_identifier="b-board", company_name="B")
    db_session.commit()
    summary = _service(
        session_factory,
        connectors_by_provider={
            "ashby": _FakeConnector(postings=[]),
            "greenhouse": _FakeConnector(postings=[]),
            "lever": _FakeConnector(postings=[]),
        },
    ).discover_active_sources()
    providers = [r.ats_provider for r in summary.results]
    assert providers == sorted(providers)


def test_all_postings_failing_after_successful_fetch_is_failed_run_with_healthy_source(
    db_session, session_factory
):
    source = _seed_source(db_session, board_identifier="acme")
    db_session.commit()
    bad_postings = [
        RawJobPosting(
            external_job_id=f"bad-{i}",
            title="",
            source_url=f"https://boards.greenhouse.io/acme/jobs/bad-{i}",
        )
        for i in range(3)
    ]
    summary = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=bad_postings)},
    ).discover_active_sources()
    result = summary.results[0]
    assert result.status == "failed"
    assert result.failed == 3
    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.failure_count == 0
    assert refreshed.last_success_at is not None


# ---------------------------------------------------------------------------
# Fix A: source-configuration changes during finalization
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mutate_field",
    ["ats_provider", "api_region", "board_identifier", "company_name"],
)
def test_source_configuration_change_during_fetch_fails_finalization(
    db_session, session_factory, mutate_field
):
    source = _seed_source(
        db_session,
        provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        company_name="Acme Corp",
    )
    db_session.commit()

    new_values = {
        "ats_provider": "lever",
        "api_region": "eu",
        "board_identifier": "different-board",
        "company_name": "Different Corp",
    }

    class _MutatingConnector(_FakeConnector):
        def fetch_postings(self, config):
            s = db_session.get(JobSource, source.id)
            setattr(s, mutate_field, new_values[mutate_field])
            db_session.commit()
            return []

    summary = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _MutatingConnector()},
    ).discover_active_sources()

    result = summary.results[0]
    assert result.status == "failed"
    assert result.error == "SourceConfigurationChanged"
    assert summary.sources_failed == 1
    assert summary.sources_succeeded == 0

    db_session.expire_all()
    refreshed = db_session.get(JobSource, source.id)
    # Health fields must not have been written by finalization.
    assert refreshed.last_checked_at is None
    assert refreshed.last_success_at is None
    assert refreshed.failure_count == 0
    # Changed identity was not overwritten or reverted.
    assert getattr(refreshed, mutate_field) == new_values[mutate_field]
    # Source was not reactivated.
    assert refreshed.is_active is True

    run = db_session.execute(select(DiscoveryRun)).scalar_one()
    assert run.status == "failed"
    assert run.error_message == "SourceConfigurationChanged"
    assert run.execution_metadata["source_configuration_changed"] is True


# ---------------------------------------------------------------------------
# Phase 2.5.5 Unit 2 - public per-source discovery API
# ---------------------------------------------------------------------------


def test_discover_source_happy_path_returns_result_updates_health_and_releases_lease(
    db_session, session_factory
):
    source = _seed_source(db_session, board_identifier="acme")
    source.failure_count = 3
    other = _seed_source(db_session, board_identifier="other-board")
    db_session.commit()
    postings = [
        _posting(
            external_job_id="single-1",
            source_url="https://boards.greenhouse.io/acme/jobs/single-1",
        ),
        _posting(
            external_job_id="single-2",
            source_url="https://boards.greenhouse.io/acme/jobs/single-2",
        ),
    ]
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=postings)},
        clock=_FixedClock(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)),
        recorded_configs=recorded_configs,
    )

    result = svc.discover_source(source.id)

    assert isinstance(result, DiscoverySourceResult)
    assert result.source_id == source.id
    assert result.ats_provider == "greenhouse"
    assert result.api_region == "global"
    assert result.board_identifier == "acme"
    assert result.status == "completed"
    assert result.run_id is not None
    assert result.fetched == 2
    assert result.inserted == 2
    assert result.updated == 0
    assert result.skipped == 0
    assert result.failed == 0
    assert result.error is None
    assert result.cleanup_error is None
    assert recorded_configs == [("greenhouse", "global")]

    db_session.expire_all()
    run = db_session.get(DiscoveryRun, result.run_id)
    assert run is not None
    assert run.source_id == source.id
    assert run.status == "completed"
    assert run.fetched_count == 2
    assert run.inserted_count == 2
    assert run.failed_count == 0
    runs = db_session.execute(select(DiscoveryRun)).scalars().all()
    assert [r.source_id for r in runs] == [source.id]

    refreshed = db_session.get(JobSource, source.id)
    assert refreshed.failure_count == 0
    assert refreshed.last_checked_at is not None
    assert refreshed.last_success_at is not None
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease is not None
    assert lease.worker_id is None
    assert lease.lease_token is None
    assert lease.lease_expires_at is None
    assert lease.heartbeat_at is None

    other_refreshed = db_session.get(JobSource, other.id)
    assert other_refreshed.last_checked_at is None
    assert other_refreshed.last_success_at is None
    assert other_refreshed.failure_count == 0
    assert db_session.get(SourceExecutionLease, other.id) is None
    assert len(db_session.execute(select(JobSourcePosting)).scalars().all()) == 2


def test_discover_source_uses_shared_snapshot_normalization(
    db_session, session_factory
):
    source = _seed_source(
        db_session,
        provider=" Greenhouse ",
        api_region=" EU ",
        board_identifier=" board-1 ",
        company_name=" Acme Corp ",
    )
    db_session.commit()
    recorded_configs: list = []
    connector = _FakeConnector(postings=[], record_configs=recorded_configs)
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": connector},
    )

    result = svc.discover_source(source.id)

    assert result.status == "completed"
    assert result.ats_provider == "greenhouse"
    assert result.api_region == "eu"
    assert result.board_identifier == "board-1"
    assert len(recorded_configs) == 1
    config = recorded_configs[0]
    assert config.ats_provider == "greenhouse"
    assert config.api_region == "eu"
    assert config.board_identifier == "board-1"
    assert config.company_name == "Acme Corp"


def test_discover_source_missing_raises_not_found_without_lease_or_run(
    db_session, session_factory
):
    missing_id = uuid.uuid4()
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
        recorded_configs=recorded_configs,
    )

    with pytest.raises(DiscoverySourceNotFoundError):
        svc.discover_source(missing_id)

    assert recorded_configs == []
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(SourceExecutionLease)).scalars().all() == []


@pytest.mark.parametrize(
    "overrides",
    [
        {
            "board_identifier": None,
            "careers_url": "https://acme.example.com/careers",
        },
        {"board_identifier": "   "},
        {"provider": "   "},
        {"company_name": "   "},
    ],
)
def test_discover_source_not_discoverable_raises_without_lease_or_run(
    db_session, session_factory, overrides
):
    source = _seed_source(db_session, **overrides)
    db_session.commit()
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
        recorded_configs=recorded_configs,
    )

    with pytest.raises(SourceNotDiscoverableError):
        svc.discover_source(source.id)

    assert recorded_configs == []
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(SourceExecutionLease)).scalars().all() == []
    db_session.expire_all()
    unchanged = db_session.get(JobSource, source.id)
    assert unchanged.last_checked_at is None
    assert unchanged.last_success_at is None
    assert unchanged.failure_count == 0


def test_discover_source_inactive_returns_skipped_without_run(
    db_session, session_factory
):
    source = _seed_source(db_session, board_identifier="inactive", is_active=False)
    db_session.commit()
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
        recorded_configs=recorded_configs,
    )

    result = svc.discover_source(source.id)

    assert result.status == "skipped"
    assert result.error == "SourceInactive"
    assert result.run_id is None
    assert result.fetched == 0
    assert result.inserted == 0
    assert result.updated == 0
    assert result.skipped == 0
    assert result.failed == 0
    assert result.cleanup_error is None
    assert recorded_configs == []
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(SourceExecutionLease)).scalars().all() == []
    db_session.expire_all()
    unchanged = db_session.get(JobSource, source.id)
    assert unchanged.last_checked_at is None
    assert unchanged.last_success_at is None
    assert unchanged.failure_count == 0


def test_discover_source_already_leased_returns_skipped_without_run(
    db_session, session_factory
):
    source = _seed_source(db_session, board_identifier="leased")
    db_session.commit()
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
        recorded_configs=recorded_configs,
    )
    acquired = svc._lease_service.acquire(source.id)
    assert acquired.status == "acquired"
    assert acquired.grant is not None

    result = svc.discover_source(source.id)

    assert result.status == "skipped"
    assert result.error == "AlreadyLeased"
    assert result.run_id is None
    assert result.fetched == 0
    assert recorded_configs == []
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    db_session.expire_all()
    unchanged = db_session.get(JobSource, source.id)
    assert unchanged.last_checked_at is None
    assert unchanged.last_success_at is None
    assert unchanged.failure_count == 0
    lease = db_session.get(SourceExecutionLease, source.id)
    assert lease.worker_id is not None
    assert lease.lease_token is not None
    svc._lease_service.release(acquired.grant)


@pytest.mark.parametrize("invalid_source_id", ["not-a-uuid", None, 123])
def test_discover_source_rejects_non_uuid_without_database_side_effects(
    db_session, session_factory, invalid_source_id
):
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={"greenhouse": _FakeConnector(postings=[])},
        recorded_configs=recorded_configs,
    )

    with pytest.raises(TypeError, match="uuid.UUID"):
        svc.discover_source(invalid_source_id)

    assert recorded_configs == []
    assert db_session.execute(select(DiscoveryRun)).scalars().all() == []
    assert db_session.execute(select(SourceExecutionLease)).scalars().all() == []


def test_batch_discovery_selection_ordering_and_aggregation_remain_unchanged(
    db_session, session_factory
):
    first = _seed_source(
        db_session, provider="greenhouse", board_identifier="a-board"
    )
    second = _seed_source(
        db_session, provider="greenhouse", board_identifier="b-board"
    )
    third = _seed_source(db_session, provider="lever", board_identifier="a-board")
    _seed_source(db_session, provider="greenhouse", board_identifier="inactive", is_active=False)
    db_session.commit()
    recorded_configs: list = []
    svc = _service(
        session_factory,
        connectors_by_provider={
            "greenhouse": _FakeConnector(postings=[]),
            "lever": _FakeConnector(postings=[]),
        },
        recorded_configs=recorded_configs,
    )

    summary = svc.discover_active_sources()

    assert isinstance(summary, BoardDiscoverySummary)
    assert [r.source_id for r in summary.results] == [
        first.id,
        second.id,
        third.id,
    ]
    assert summary.sources_processed == 3
    assert summary.sources_succeeded == 3
    assert summary.sources_failed == 0
    assert summary.sources_skipped == 0
    assert (
        summary.sources_processed
        == summary.sources_succeeded
        + summary.sources_failed
        + summary.sources_skipped
    )
    assert recorded_configs == [
        ("greenhouse", "global"),
        ("greenhouse", "global"),
        ("lever", "global"),
    ]
