from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import math
from typing import Any, Optional
import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.models.job import (
    GeographicPlace,
    Job,
    JobSource,
    JobSourcePosting,
    JobSourcePostingLocation,
    JobSourcePostingRemoteEligibility,
    SourceExecutionLease,
)
from app.schemas.job import JobIngestRequest, JobIngestResponse
from app.services.connectors.base import ConnectorError, ConnectorSourceConfig, RawJobPosting
from app.services.job_ingestion_service import (
    AtsRetrievalError,
    CONTENT_HASH_VERSION,
    IngestionPersistenceError,
    JobIngestionService,
    LeaseServiceNotConfiguredError,
    MissingCompanyNameError,
    PostingIdentityConflictError,
    PostingNormalizationError,
    PersistenceDisposition,
    SourceConfigurationChangedError,
    SourceInactiveError,
    _PreparedIngestion,
    _build_normalized_snapshot,
    _compute_content_hash,
    _json_safe,
)
from app.services.entry_level_classifier import EntryLevelClassifier
from app.services.job_normalizer import JobNormalizer
from app.services.job_url_resolver import ResolvedJobUrl
from app.services.source_execution_lease_service import (
    LeaseGrant,
    SourceExecutionLeaseService,
    SourceLeaseLostError,
)


@dataclass
class _FakeNormalizedJob:
    title: Optional[str]
    normalized_title: Optional[str]
    company_name: Optional[str]
    description_html: Optional[str]
    description_text: Optional[str]
    location_raw: Optional[str]
    location_normalized: Optional[str]
    employment_type: Optional[str]
    workplace_type: Optional[str]
    salary_min: Optional[Decimal]
    salary_max: Optional[Decimal]
    salary_currency: Optional[str]
    salary_period: Optional[str]
    external_job_id: Optional[str]
    requisition_id: Optional[str]
    source_url: Optional[str]
    apply_url: Optional[str]
    dedupe_key: Optional[str]
    published_at: Optional[datetime]


@dataclass
class _FakeClassificationResult:
    entry_level_classification: str
    entry_level_reason: Optional[str]
    entry_level_confidence: Optional[Decimal]


class _FakeNormalizer:
    def __init__(
        self,
        *,
        custom_dedupe_key: Optional[str] = None,
        force_blank_dedupe_key: bool = False,
    ) -> None:
        self.received_configs: list[ConnectorSourceConfig] = []
        self._custom_dedupe_key = custom_dedupe_key
        self._force_blank_dedupe_key = force_blank_dedupe_key

    def normalize(
        self,
        raw_posting: RawJobPosting,
        connector_source_config: ConnectorSourceConfig,
    ) -> _FakeNormalizedJob:
        self.received_configs.append(connector_source_config)
        title = raw_posting.title.strip() if isinstance(raw_posting.title, str) else None
        loc_raw = (
            raw_posting.location_raw.strip()
            if isinstance(raw_posting.location_raw, str) and raw_posting.location_raw.strip()
            else None
        )
        if self._force_blank_dedupe_key:
            dedupe_key: Optional[str] = "   "
        elif self._custom_dedupe_key is not None:
            dedupe_key = self._custom_dedupe_key
        else:
            dedupe_key = f"dk:{connector_source_config.ats_provider}:{title}:{loc_raw}"
        return _FakeNormalizedJob(
            title=title,
            normalized_title=title.lower() if title else None,
            company_name=connector_source_config.company_name,
            description_html=raw_posting.description_html,
            description_text=raw_posting.description_text,
            location_raw=loc_raw,
            location_normalized=loc_raw.lower() if loc_raw else None,
            employment_type=raw_posting.employment_type_raw,
            workplace_type=raw_posting.workplace_type_raw,
            salary_min=raw_posting.salary_min,
            salary_max=raw_posting.salary_max,
            salary_currency=raw_posting.salary_currency,
            salary_period=raw_posting.salary_period,
            external_job_id=raw_posting.external_job_id,
            requisition_id=raw_posting.requisition_id,
            source_url=raw_posting.source_url,
            apply_url=raw_posting.apply_url,
            dedupe_key=dedupe_key,
            published_at=raw_posting.published_at,
        )


class _FakeClassifier:
    def classify(self, normalized: _FakeNormalizedJob) -> _FakeClassificationResult:
        return _FakeClassificationResult(
            entry_level_classification="likely_entry_level",
            entry_level_reason="Matches early-career role signals",
            entry_level_confidence=Decimal("0.910"),
        )


class _FakeConnector:
    def __init__(
        self,
        *,
        posting: Optional[RawJobPosting] = None,
        error: Optional[Exception] = None,
        board_metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        self._posting = posting
        self._error = error
        self._board_metadata = board_metadata
        self.calls: list[tuple[str, Any]] = []

    def fetch_board_metadata(
        self,
        config: ConnectorSourceConfig,
    ) -> Optional[dict[str, Any]]:
        self.calls.append(("fetch_board_metadata", config))
        if self._error is not None:
            raise self._error
        return self._board_metadata

    def fetch_posting(
        self,
        config: ConnectorSourceConfig,
        posting_or_job_id: str,
    ) -> RawJobPosting:
        self.calls.append(("fetch_posting", posting_or_job_id))
        if self._error is not None:
            raise self._error
        assert self._posting is not None
        return self._posting

    def lookup_posting_by_canonical_url(
        self,
        config: ConnectorSourceConfig,
        canonical_url: str,
    ) -> Optional[RawJobPosting]:
        self.calls.append(("lookup_posting_by_canonical_url", canonical_url))
        if self._error is not None:
            raise self._error
        return self._posting


def _resolved_url(
    *,
    provider: str,
    board_token: str,
    api_region: str = "global",
    external_job_id: Optional[str] = None,
    url_path_identifier: str = "job-1",
    original_url: str = "https://boards.greenhouse.io/acme/jobs/101",
    normalized_submitted_url: str = "https://boards.greenhouse.io/acme/jobs/101",
    canonical_posting_url: str = "https://boards.greenhouse.io/acme/jobs/101",
    is_apply_url: bool = False,
    api_endpoint_url: str = "https://boards-api.greenhouse.io/v1/boards/acme/jobs/101",
    stripped_tracking_params: Optional[dict[str, str]] = None,
) -> ResolvedJobUrl:
    return ResolvedJobUrl(
        provider=provider,
        board_token=board_token,
        api_region=api_region,
        external_job_id=external_job_id,
        url_path_identifier=url_path_identifier,
        original_url=original_url,
        normalized_submitted_url=normalized_submitted_url,
        canonical_posting_url=canonical_posting_url,
        is_apply_url=is_apply_url,
        api_endpoint_url=api_endpoint_url,
        stripped_tracking_params=stripped_tracking_params or {},
    )


def _fresh_session_factory(db_session: Session):
    bind = db_session.get_bind()
    return sessionmaker(
        bind=bind,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
        future=True,
    )


def _seed_job(
    db_session: Session,
    *,
    company_name: str = "Seeded Corp",
    title: str = "Seeded Engineer",
    normalized_title: Optional[str] = None,
    dedupe_key: Optional[str] = None,
    entry_level_classification: str = "likely_entry_level",
    location_raw: Optional[str] = None,
    location_normalized: Optional[str] = None,
) -> Job:
    norm_title = normalized_title if normalized_title is not None else title.lower()
    norm_loc = (
        location_normalized
        if location_normalized is not None
        else (location_raw.lower() if location_raw else None)
    )
    dk = dedupe_key if dedupe_key is not None else f"seed:{company_name.lower()}:{norm_title}"
    job = Job(
        company_name=company_name,
        title=title,
        normalized_title=norm_title,
        dedupe_key=dk,
        entry_level_classification=entry_level_classification,
        location_raw=location_raw,
        location_normalized=norm_loc,
    )
    db_session.add(job)
    db_session.flush()
    return job



def _make_lease_service(db_session: Session) -> SourceExecutionLeaseService:
    """Create a lease service against the same test database."""
    return SourceExecutionLeaseService(
        _fresh_session_factory(db_session),
        worker_id="ingestion-test-worker",
        lease_ttl_seconds=300,
        renewal_statement_timeout_ms=5000,
        renewal_lock_timeout_ms=2000,
    )


def _seed_discovery_source(
    db_session: Session,
    *,
    provider: str = "greenhouse",
    api_region: str = "global",
    board_identifier: str = "acme",
    company_name: str = "Acme Corp",
    is_active: bool = True,
) -> JobSource:
    source = JobSource(
        ats_provider=provider,
        api_region=api_region,
        board_identifier=board_identifier,
        company_name=company_name,
        is_active=is_active,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()
    return source


def _posting(
    *,
    external_job_id: str,
    source_url: str,
    title: str = "Backend Engineer",
) -> RawJobPosting:
    """Build a valid provider-neutral raw posting for discovery persistence tests."""
    return RawJobPosting(
        external_job_id=external_job_id,
        title=title,
        source_url=source_url,
        apply_url=None,
        location_raw="Delhi, India",
        description_html=None,
        description_text="Build and maintain backend services.",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"id": external_job_id, "title": title},
    )


def _assert_no_persisted_discovery_records(db_session: Session) -> None:
    db_session.expire_all()
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingLocation)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingRemoteEligibility)).scalars().all() == []


def test_ingest_greenhouse_success_and_metadata_config(db_session):
    factory = _fresh_session_factory(db_session)
    raw = RawJobPosting(
        external_job_id="101",
        title="Backend Software Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/101",
        apply_url="https://boards.greenhouse.io/acme/jobs/101#app",
        location_raw="Bengaluru, India",
        description_html="<p>Python role</p>",
        description_text="Python role",
        published_at=datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc),
        employment_type_raw="full_time",
        workplace_type_raw="hybrid",
        requisition_id="GH-REQ-101",
        salary_min=Decimal("1200000.00"),
        salary_max=Decimal("1800000.00"),
        salary_currency="INR",
        salary_period="yearly",
        is_prospect=False,
        raw_payload={"id": 101, "title": "Backend Software Engineer"},
    )
    connector = _FakeConnector(
        posting=raw,
        board_metadata={
            "name": "Acme Technologies",
            "raw_payload": {"name": "Acme Technologies"},
        },
    )
    normalizer = _FakeNormalizer()
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="101",
        url_path_identifier="101",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/101",
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=normalizer,
        classifier=_FakeClassifier(),
    )

    resp = service.ingest(
        JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/101?gh_jid=101")
    )
    db_session.expire_all()
    assert isinstance(resp, JobIngestResponse)
    assert resp.created is True
    assert resp.source.ats_provider == "greenhouse"
    assert resp.source.board_identifier == "acme"
    assert resp.source.api_region == "global"
    assert resp.source.company_name == "Acme Technologies"
    assert resp.job.normalized_title == "backend software engineer"
    assert resp.job.location_normalized == "bengaluru, india"
    assert resp.job.entry_level_classification == "likely_entry_level"
    assert resp.posting.external_job_id == "101"

    metadata_calls = [arg for name, arg in connector.calls if name == "fetch_board_metadata"]
    assert len(metadata_calls) == 1
    assert isinstance(metadata_calls[0], ConnectorSourceConfig)
    assert metadata_calls[0].ats_provider == "greenhouse"
    assert metadata_calls[0].board_identifier == "acme"
    assert metadata_calls[0].api_region == "global"
    assert ("fetch_posting", "101") in connector.calls
    assert len(normalizer.received_configs) == 1
    assert normalizer.received_configs[0].company_name == "Acme Technologies"


def test_ingest_lever_success(db_session):
    factory = _fresh_session_factory(db_session)
    raw = RawJobPosting(
        external_job_id="a1b2c3d4-e5f6-7890-abcd-ef1234567890",
        title="Platform Engineer",
        source_url="https://jobs.lever.co/globex/a1b2c3d4-e5f6-7890-abcd-ef1234567890",
        apply_url="https://jobs.lever.co/globex/a1b2c3d4-e5f6-7890-abcd-ef1234567890/apply",
        location_raw=None,
        description_html=None,
        description_text="Platform role",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890"},
    )
    connector = _FakeConnector(posting=raw)
    resolved = _resolved_url(
        provider="lever",
        board_token="globex",
        api_region="eu",
        external_job_id="a1b2c3d4-e5f6-7890-abcd-ef1234567890",
        url_path_identifier="a1b2c3d4-e5f6-7890-abcd-ef1234567890",
        canonical_posting_url="https://jobs.lever.co/globex/a1b2c3d4-e5f6-7890-abcd-ef1234567890",
        api_endpoint_url="https://api.eu.lever.co/v0/postings/globex/a1b2c3d4-e5f6-7890-abcd-ef1234567890",
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    resp = service.ingest(
        JobIngestRequest(
            url="https://jobs.lever.co/globex/a1b2c3d4-e5f6-7890-abcd-ef1234567890",
            company_name="Globex EU",
        )
    )
    db_session.expire_all()
    assert resp.created is True
    assert resp.source.ats_provider == "lever"
    assert resp.source.api_region == "eu"
    assert resp.source.company_name == "Globex EU"
    assert resp.posting.external_job_id == "a1b2c3d4-e5f6-7890-abcd-ef1234567890"
    assert connector.calls == [("fetch_posting", "a1b2c3d4-e5f6-7890-abcd-ef1234567890")]


def test_ingest_ashby_null_external_id_and_canonical_identity(db_session):
    factory = _fresh_session_factory(db_session)
    canonical = "https://jobs.ashbyhq.com/ashco/grad-software-engineer"
    raw = RawJobPosting(
        external_job_id=None,
        title="Graduate Software Engineer",
        source_url=canonical,
        apply_url=None,
        location_raw="New Delhi, India",
        description_html=None,
        description_text="Graduate role",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="onsite",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"title": "Graduate Software Engineer"},
    )
    connector = _FakeConnector(posting=raw)
    resolved = _resolved_url(
        provider="ashby",
        board_token="ashco",
        api_region="global",
        external_job_id=None,
        url_path_identifier="grad-software-engineer",
        canonical_posting_url=canonical,
        api_endpoint_url="https://api.ashbyhq.com/posting-api/job-board/ashco",
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    first = service.ingest(JobIngestRequest(url=canonical, company_name="AshCo"))
    assert first.created is True
    assert first.posting.external_job_id is None
    assert first.posting.canonical_url == canonical
    assert connector.calls == [("lookup_posting_by_canonical_url", canonical)]

    second = service.ingest(JobIngestRequest(url=canonical, company_name="AshCo"))
    db_session.expire_all()
    assert second.created is False
    assert second.posting.id == first.posting.id
    assert second.job.id == first.job.id


def test_existing_source_company_name_takes_precedence(db_session):
    factory = _fresh_session_factory(db_session)
    existing = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        company_name="Authoritative Existing Company",
        is_active=True,
        failure_count=0,
    )
    db_session.add(existing)
    db_session.commit()

    raw = RawJobPosting(
        external_job_id="200",
        title="Backend Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/200",
        apply_url=None,
        location_raw="Remote",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"id": 200},
    )
    connector = _FakeConnector(
        posting=raw,
        board_metadata={"name": "Different Board Metadata Name", "raw_payload": {}},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="200",
        url_path_identifier="200",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/200",
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    resp = service.ingest(
        JobIngestRequest(
            url="https://boards.greenhouse.io/acme/jobs/200",
            company_name="Request Fallback Name",
        )
    )
    db_session.expire_all()
    assert resp.source.company_name == "Authoritative Existing Company"
    assert resp.job.company_name == "Authoritative Existing Company"


def test_new_source_uses_fallback_when_verified_metadata_unavailable(db_session):
    factory = _fresh_session_factory(db_session)
    raw = RawJobPosting(
        external_job_id="201",
        title="Backend Engineer",
        source_url="https://boards.greenhouse.io/fallbackboard/jobs/201",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw=None,
        workplace_type_raw=None,
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    connector = _FakeConnector(posting=raw, board_metadata={"name": "", "raw_payload": {}})
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="fallbackboard",
        api_region="global",
        external_job_id="201",
        url_path_identifier="201",
        canonical_posting_url="https://boards.greenhouse.io/fallbackboard/jobs/201",
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    resp = service.ingest(
        JobIngestRequest(
            url="https://boards.greenhouse.io/fallbackboard/jobs/201",
            company_name="Fallback Company Inc",
        )
    )
    db_session.expire_all()
    assert resp.source.company_name == "Fallback Company Inc"
    assert resp.job.company_name == "Fallback Company Inc"


def test_missing_company_name_fails_without_creating_records(db_session):
    factory = _fresh_session_factory(db_session)
    raw = RawJobPosting(
        external_job_id="202",
        title="Backend Engineer",
        source_url="https://boards.greenhouse.io/unknownboard/jobs/202",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw=None,
        workplace_type_raw=None,
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    connector = _FakeConnector(posting=raw, board_metadata={"name": None, "raw_payload": {}})
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="unknownboard",
        api_region="global",
        external_job_id="202",
        url_path_identifier="202",
        canonical_posting_url="https://boards.greenhouse.io/unknownboard/jobs/202",
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(MissingCompanyNameError):
        service.ingest(JobIngestRequest(url="https://boards.greenhouse.io/unknownboard/jobs/202"))

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []


def test_resolver_canonical_url_and_apply_url_handling(db_session):
    factory = _fresh_session_factory(db_session)
    resolver_canonical = "https://boards.greenhouse.io/acme/jobs/300"
    raw = RawJobPosting(
        external_job_id="300",
        title="API Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/300?utm_source=test",
        apply_url="https://boards.greenhouse.io/acme/jobs/300/apply",
        location_raw=None,
        description_html=None,
        description_text="API",
        published_at=None,
        employment_type_raw=None,
        workplace_type_raw=None,
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    connector = _FakeConnector(posting=raw, board_metadata={"name": "Acme", "raw_payload": {}})
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="300",
        url_path_identifier="300",
        canonical_posting_url=resolver_canonical,
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    resp = service.ingest(
        JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/300?utm_source=test")
    )
    db_session.expire_all()
    assert resp.posting.canonical_url == resolver_canonical
    assert resp.posting.apply_url == "https://boards.greenhouse.io/acme/jobs/300/apply"
    assert not hasattr(resp.posting, "application_url")


def test_idempotency_timestamps_content_hash_version_and_canonical_url_update(db_session):
    factory = _fresh_session_factory(db_session)
    current_raw = RawJobPosting(
        external_job_id="400",
        title="Initial Title",
        source_url="https://boards.greenhouse.io/acme/jobs/400",
        apply_url=None,
        location_raw="Delhi, India",
        description_html=None,
        description_text="v1 description",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"v": 1},
    )
    connector = _FakeConnector(posting=current_raw, board_metadata={"name": "Acme", "raw_payload": {}})
    current_canonical = "https://boards.greenhouse.io/acme/jobs/400"
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="400",
        url_path_identifier="400",
        canonical_posting_url=current_canonical,
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    first = service.ingest(JobIngestRequest(url=current_canonical))
    db_session.expire_all()
    first_posting = db_session.get(JobSourcePosting, first.posting.id)
    assert first_posting is not None
    initial_first_seen = first_posting.first_seen_at
    initial_last_seen = first_posting.last_seen_at
    initial_last_verified = first_posting.last_verified_at
    initial_hash = first_posting.content_hash

    first_posting.closed_at = datetime(2026, 10, 1, 0, 0, tzinfo=timezone.utc)
    first_posting.content_hash_version = "legacy-v0"
    db_session.commit()

    second = service.ingest(JobIngestRequest(url=current_canonical))
    db_session.expire_all()
    assert second.created is False
    second_posting = db_session.get(JobSourcePosting, first.posting.id)
    assert second_posting is not None
    assert second_posting.first_seen_at == initial_first_seen
    assert second_posting.last_seen_at >= initial_last_seen
    assert second_posting.last_verified_at >= initial_last_verified
    assert second_posting.closed_at is None
    assert second_posting.content_hash == initial_hash
    assert second_posting.content_hash_version == "v1"
    assert len(db_session.execute(select(Job)).scalars().all()) == 1
    assert len(db_session.execute(select(JobSourcePosting)).scalars().all()) == 1

    updated_canonical = "https://boards.greenhouse.io/acme/jobs/400-renamed"
    connector._posting = RawJobPosting(
        external_job_id="400",
        title="Updated Title",
        source_url=updated_canonical,
        apply_url=None,
        location_raw="Mumbai, India",
        description_html=None,
        description_text="v2 description",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"v": 2},
    )
    resolved_renamed = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="400",
        url_path_identifier="400-renamed",
        canonical_posting_url=updated_canonical,
    )
    service_renamed = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_renamed,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    third = service_renamed.ingest(JobIngestRequest(url=updated_canonical))
    db_session.expire_all()
    assert third.created is False
    third_posting = db_session.get(JobSourcePosting, first.posting.id)
    assert third_posting is not None
    assert third_posting.canonical_url == updated_canonical
    assert third_posting.content_hash != initial_hash
    assert third_posting.normalized_snapshot["title"] == "Updated Title"
    assert third_posting.normalized_snapshot["normalized_title"] == "updated title"
    assert third_posting.normalized_snapshot["location_normalized"] == "mumbai, india"
    assert third_posting.raw_payload == {"v": 2}
    third_job = db_session.get(Job, first.job.id)
    assert third_job is not None
    assert third_job.title == "Updated Title"
    assert third_job.normalized_title == "updated title"
    assert third_job.location_normalized == "mumbai, india"


def test_raw_payload_preserves_finite_floats_and_rejects_non_finite_floats(db_session):
    factory = _fresh_session_factory(db_session)
    canonical = "https://boards.greenhouse.io/acme/jobs/410"
    raw = RawJobPosting(
        external_job_id="410",
        title="Float Payload Engineer",
        source_url=canonical,
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"compensation": 1.5, "nested": {"ratio": 0.25}},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="410",
        url_path_identifier="410",
        canonical_posting_url=canonical,
    )
    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    resp = service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()
    posting = db_session.get(JobSourcePosting, resp.posting.id)
    assert posting is not None
    assert isinstance(posting.raw_payload["compensation"], float)
    assert posting.raw_payload["compensation"] == 1.5
    assert posting.raw_payload["compensation"] != "1.5"
    assert isinstance(posting.raw_payload["nested"]["ratio"], float)
    assert posting.raw_payload["nested"]["ratio"] == 0.25

    assert _json_safe({"compensation": 1.5, "flag": True, "count": 3, "empty": None}) == {
        "compensation": 1.5,
        "flag": True,
        "count": 3,
        "empty": None,
    }
    assert isinstance(_json_safe(1.5), float)

    with pytest.raises(PostingNormalizationError):
        _json_safe({"bad": math.nan})

    with pytest.raises(PostingNormalizationError):
        _json_safe({"bad": math.inf})

    with pytest.raises(PostingNormalizationError):
        _json_safe({"bad": -math.inf})


def test_dedupe_key_short_preserved_oversized_hashed_and_blank_rejected(db_session):
    factory = _fresh_session_factory(db_session)
    short_key = "dk:greenhouse:acme:backend-engineer:delhi"
    assert len(short_key) <= 128

    raw_short = RawJobPosting(
        external_job_id="450",
        title="Backend Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/450",
        apply_url=None,
        location_raw="Delhi",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved_short = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="450",
        url_path_identifier="450",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/450",
    )
    service_short = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_short,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_short, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(custom_dedupe_key=short_key),
        classifier=_FakeClassifier(),
    )
    resp_short = service_short.ingest(
        JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/450")
    )
    db_session.expire_all()
    job_short = db_session.get(Job, resp_short.job.id)
    posting_short = db_session.get(JobSourcePosting, resp_short.posting.id)
    assert job_short is not None and posting_short is not None
    assert job_short.dedupe_key == short_key
    assert posting_short.normalized_snapshot["dedupe_key"] == short_key

    oversized_key = "dk:" + ("x" * 200)
    assert len(oversized_key) > 128
    expected_digest = hashlib.sha256(oversized_key.encode("utf-8")).hexdigest()

    raw_long = RawJobPosting(
        external_job_id="451",
        title="Long Key Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/451",
        apply_url=None,
        location_raw="Bengaluru",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved_long = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="451",
        url_path_identifier="451",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/451",
    )
    service_long = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_long,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_long, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(custom_dedupe_key=oversized_key),
        classifier=_FakeClassifier(),
    )
    resp_long = service_long.ingest(
        JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/451")
    )
    db_session.expire_all()
    job_long = db_session.get(Job, resp_long.job.id)
    posting_long = db_session.get(JobSourcePosting, resp_long.posting.id)
    assert job_long is not None and posting_long is not None
    assert job_long.dedupe_key == expected_digest
    assert posting_long.normalized_snapshot["dedupe_key"] == expected_digest

    raw_blank = RawJobPosting(
        external_job_id="452",
        title="Blank Key Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/452",
        apply_url=None,
        location_raw="Delhi",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved_blank = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="452",
        url_path_identifier="452",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/452",
    )
    service_blank = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_blank,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_blank, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(force_blank_dedupe_key=True),
        classifier=_FakeClassifier(),
    )
    with pytest.raises(PostingNormalizationError):
        service_blank.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/452"))


def test_identity_conflict_between_external_id_and_canonical_url(db_session):
    factory = _fresh_session_factory(db_session)
    source = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        company_name="Acme",
        is_active=True,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()

    job_a = _seed_job(db_session, company_name="Acme", title="Job A")
    job_b = _seed_job(db_session, company_name="Acme", title="Job B")

    posting_by_ext = JobSourcePosting(
        source_id=source.id,
        job_id=job_a.id,
        external_job_id="999",
        source_url="https://boards.greenhouse.io/acme/jobs/999",
        canonical_url="https://boards.greenhouse.io/acme/jobs/999",
        content_hash="hash-a",
        content_hash_version="v1",
    )
    posting_by_canon = JobSourcePosting(
        source_id=source.id,
        job_id=job_b.id,
        external_job_id="998",
        source_url="https://boards.greenhouse.io/acme/jobs/alias",
        canonical_url="https://boards.greenhouse.io/acme/jobs/alias",
        content_hash="hash-b",
        content_hash_version="v1",
    )
    db_session.add_all([posting_by_ext, posting_by_canon])
    db_session.commit()

    raw = RawJobPosting(
        external_job_id="999",
        title="Conflicting Job",
        source_url="https://boards.greenhouse.io/acme/jobs/alias",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw=None,
        workplace_type_raw=None,
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    connector = _FakeConnector(posting=raw, board_metadata={"name": "Acme", "raw_payload": {}})
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="999",
        url_path_identifier="alias",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/alias",
    )

    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(PostingIdentityConflictError):
        service.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/alias"))


def test_canonical_match_with_differing_non_null_external_id_raises_conflict(db_session):
    factory = _fresh_session_factory(db_session)
    source = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        company_name="Acme",
        is_active=True,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()

    seeded_job = _seed_job(db_session, company_name="Acme", title="Existing Canonical Role")
    canonical_url = "https://boards.greenhouse.io/acme/jobs/shared-canonical"
    existing_posting = JobSourcePosting(
        source_id=source.id,
        job_id=seeded_job.id,
        external_job_id="ext-old",
        source_url=canonical_url,
        canonical_url=canonical_url,
        content_hash="hash-existing",
        content_hash_version="v1",
    )
    db_session.add(existing_posting)
    db_session.commit()

    raw = RawJobPosting(
        external_job_id="ext-new",
        title="Different External ID Role",
        source_url=canonical_url,
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw=None,
        workplace_type_raw=None,
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="ext-new",
        url_path_identifier="shared-canonical",
        canonical_posting_url=canonical_url,
    )
    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(PostingIdentityConflictError):
        service.ingest(JobIngestRequest(url=canonical_url))

    db_session.expire_all()
    persisted = db_session.get(JobSourcePosting, existing_posting.id)
    assert persisted is not None
    assert persisted.external_job_id == "ext-old"


def test_location_and_remote_eligibility_handling(db_session):
    factory = _fresh_session_factory(db_session)

    raw_no_loc = RawJobPosting(
        external_job_id="501",
        title="No Location Role",
        source_url="https://boards.greenhouse.io/acme/jobs/501",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw=None,
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved_no_loc = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="501",
        url_path_identifier="501",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/501",
    )
    service_no_loc = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_no_loc,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_no_loc, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )
    resp_no_loc = service_no_loc.ingest(
        JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/501")
    )
    db_session.expire_all()
    assert (
        db_session.execute(
            select(JobSourcePostingLocation).where(
                JobSourcePostingLocation.posting_id == resp_no_loc.posting.id
            )
        ).scalars().all()
        == []
    )
    elig_no_loc = db_session.execute(
        select(JobSourcePostingRemoteEligibility).where(
            JobSourcePostingRemoteEligibility.posting_id == resp_no_loc.posting.id
        )
    ).scalar_one()
    assert elig_no_loc.remote_type == "unknown"
    assert elig_no_loc.scope_type == "unknown"
    assert elig_no_loc.allowed_countries == []
    assert elig_no_loc.allowed_regions == []

    raw_with_loc = RawJobPosting(
        external_job_id="502",
        title="Delhi Role",
        source_url="https://boards.greenhouse.io/acme/jobs/502",
        apply_url=None,
        location_raw="New Delhi, DL",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved_with_loc = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="502",
        url_path_identifier="502",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/502",
    )
    service_with_loc = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_with_loc,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_with_loc, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )
    resp_with_loc = service_with_loc.ingest(
        JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/502")
    )
    db_session.expire_all()
    loc = db_session.execute(
        select(JobSourcePostingLocation).where(
            JobSourcePostingLocation.posting_id == resp_with_loc.posting.id
        )
    ).scalar_one()
    assert loc.raw_text == "New Delhi, DL"
    assert loc.resolution_status == "unresolved"
    assert loc.place_id is None
    assert loc.region_id is None

    elig_remote = db_session.execute(
        select(JobSourcePostingRemoteEligibility).where(
            JobSourcePostingRemoteEligibility.posting_id == resp_with_loc.posting.id
        )
    ).scalar_one()
    assert elig_remote.remote_type == "fully_remote"
    assert elig_remote.scope_type == "unknown"
    assert elig_remote.allowed_countries == []
    assert elig_remote.allowed_regions == []


def test_preserves_existing_location_and_remote_enrichment_and_resets_on_loc_change(db_session):
    factory = _fresh_session_factory(db_session)

    place = GeographicPlace(
        identity_key="geonames:1277333",
        name="Bengaluru",
        normalized_name="bengaluru",
        place_type="city",
        country_code="IN",
        geonames_id=1277333,
        latitude=Decimal("12.971940"),
        longitude=Decimal("77.593690"),
        population=8443675,
    )
    db_session.add(place)
    db_session.commit()
    seeded_place_id = place.id

    raw_initial = RawJobPosting(
        external_job_id="510",
        title="Enriched Role",
        source_url="https://boards.greenhouse.io/acme/jobs/510",
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html=None,
        description_text="Desc v1",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"v": 1},
    )
    canonical = "https://boards.greenhouse.io/acme/jobs/510"
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="510",
        url_path_identifier="510",
        canonical_posting_url=canonical,
    )
    connector = _FakeConnector(posting=raw_initial, board_metadata={"name": "Acme", "raw_payload": {}})
    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    first = service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()

    loc_row = db_session.execute(
        select(JobSourcePostingLocation).where(JobSourcePostingLocation.posting_id == first.posting.id)
    ).scalar_one()
    loc_row.resolution_status = "resolved"
    loc_row.place_id = seeded_place_id
    loc_row.region_id = None
    loc_row.resolution_metadata = {"source": "geonames", "confidence": 0.99}

    elig_row = db_session.execute(
        select(JobSourcePostingRemoteEligibility).where(
            JobSourcePostingRemoteEligibility.posting_id == first.posting.id
        )
    ).scalar_one()
    elig_row.scope_type = "country_list"
    elig_row.allowed_countries = ["IN", "SG"]
    elig_row.allowed_regions = []
    db_session.commit()

    # Re-ingest unchanged posting: enrichment must be preserved
    service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()
    loc_after_same = db_session.execute(
        select(JobSourcePostingLocation).where(JobSourcePostingLocation.posting_id == first.posting.id)
    ).scalar_one()
    assert loc_after_same.raw_text == "Bengaluru, India"
    assert loc_after_same.resolution_status == "resolved"
    assert loc_after_same.place_id == seeded_place_id
    assert loc_after_same.region_id is None
    assert loc_after_same.resolution_metadata == {"source": "geonames", "confidence": 0.99}

    elig_after_same = db_session.execute(
        select(JobSourcePostingRemoteEligibility).where(
            JobSourcePostingRemoteEligibility.posting_id == first.posting.id
        )
    ).scalar_one()
    assert elig_after_same.remote_type == "fully_remote"
    assert elig_after_same.scope_type == "country_list"
    assert elig_after_same.allowed_countries == ["IN", "SG"]
    assert elig_after_same.allowed_regions == []

    # Re-ingest with changed location and workplace type: location resets to unresolved,
    # remote_type updates to hybrid, while existing scope/country/region enrichment stays preserved
    connector._posting = RawJobPosting(
        external_job_id="510",
        title="Enriched Role",
        source_url=canonical,
        apply_url=None,
        location_raw="New Delhi, India",
        description_html=None,
        description_text="Desc v2",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="hybrid",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"v": 2},
    )
    service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()

    loc_after_change = db_session.execute(
        select(JobSourcePostingLocation).where(JobSourcePostingLocation.posting_id == first.posting.id)
    ).scalar_one()
    assert loc_after_change.raw_text == "New Delhi, India"
    assert loc_after_change.resolution_status == "unresolved"
    assert loc_after_change.place_id is None
    assert loc_after_change.region_id is None
    assert loc_after_change.resolution_metadata == {}

    elig_after_change = db_session.execute(
        select(JobSourcePostingRemoteEligibility).where(
            JobSourcePostingRemoteEligibility.posting_id == first.posting.id
        )
    ).scalar_one()
    assert elig_after_change.remote_type == "hybrid"
    assert elig_after_change.scope_type == "country_list"
    assert elig_after_change.allowed_countries == ["IN", "SG"]
    assert elig_after_change.allowed_regions == []


def test_preserves_multiple_enriched_locations_on_same_loc_and_resets_on_loc_change(db_session):
    factory = _fresh_session_factory(db_session)

    place = GeographicPlace(
        identity_key="geonames:1277333",
        name="Bengaluru",
        normalized_name="bengaluru",
        place_type="city",
        country_code="IN",
        geonames_id=1277333,
        latitude=Decimal("12.971940"),
        longitude=Decimal("77.593690"),
        population=8443675,
    )
    db_session.add(place)
    db_session.commit()
    seeded_place_id = place.id

    canonical = "https://boards.greenhouse.io/acme/jobs/515"
    raw_initial = RawJobPosting(
        external_job_id="515",
        title="Multi-Location Enriched Role",
        source_url=canonical,
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html=None,
        description_text="Desc v1",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="hybrid",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"v": 1},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="515",
        url_path_identifier="515",
        canonical_posting_url=canonical,
    )
    connector = _FakeConnector(posting=raw_initial, board_metadata={"name": "Acme", "raw_payload": {}})
    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    first = service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()

    primary_row = db_session.execute(
        select(JobSourcePostingLocation).where(JobSourcePostingLocation.posting_id == first.posting.id)
    ).scalar_one()
    primary_row.ordinal = 0
    primary_row.resolution_status = "resolved"
    primary_row.place_id = seeded_place_id
    primary_row.region_id = None
    primary_row.resolution_metadata = {"source": "geonames", "role": "primary", "confidence": 0.99}

    secondary_row = JobSourcePostingLocation(
        posting_id=first.posting.id,
        raw_text="Bengaluru Hub, India",
        resolution_status="resolved",
        place_id=seeded_place_id,
        region_id=None,
        ordinal=1,
        resolution_metadata={"source": "geonames", "role": "secondary", "confidence": 0.95},
    )
    db_session.add(secondary_row)
    db_session.commit()
    primary_id = primary_row.id
    secondary_id = secondary_row.id

    # Re-ingest with unchanged location text: both rows and their enrichment must stay intact
    service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()

    rows_after_same = list(
        db_session.execute(
            select(JobSourcePostingLocation)
            .where(JobSourcePostingLocation.posting_id == first.posting.id)
            .order_by(JobSourcePostingLocation.ordinal.asc(), JobSourcePostingLocation.id.asc())
        ).scalars()
    )
    assert len(rows_after_same) == 2
    assert rows_after_same[0].id == primary_id
    assert rows_after_same[0].ordinal == 0
    assert rows_after_same[0].raw_text == "Bengaluru, India"
    assert rows_after_same[0].resolution_status == "resolved"
    assert rows_after_same[0].place_id == seeded_place_id
    assert rows_after_same[0].region_id is None
    assert rows_after_same[0].resolution_metadata == {
        "source": "geonames",
        "role": "primary",
        "confidence": 0.99,
    }

    assert rows_after_same[1].id == secondary_id
    assert rows_after_same[1].ordinal == 1
    assert rows_after_same[1].raw_text == "Bengaluru Hub, India"
    assert rows_after_same[1].resolution_status == "resolved"
    assert rows_after_same[1].place_id == seeded_place_id
    assert rows_after_same[1].region_id is None
    assert rows_after_same[1].resolution_metadata == {
        "source": "geonames",
        "role": "secondary",
        "confidence": 0.95,
    }

    # Re-ingest with changed location text: primary row resets and stale secondary row is deleted
    connector._posting = RawJobPosting(
        external_job_id="515",
        title="Multi-Location Enriched Role",
        source_url=canonical,
        apply_url=None,
        location_raw="New Delhi, India",
        description_html=None,
        description_text="Desc v2",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="hybrid",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={"v": 2},
    )
    service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()

    rows_after_change = list(
        db_session.execute(
            select(JobSourcePostingLocation)
            .where(JobSourcePostingLocation.posting_id == first.posting.id)
            .order_by(JobSourcePostingLocation.ordinal.asc(), JobSourcePostingLocation.id.asc())
        ).scalars()
    )
    assert len(rows_after_change) == 1
    assert rows_after_change[0].id == primary_id
    assert rows_after_change[0].ordinal == 0
    assert rows_after_change[0].raw_text == "New Delhi, India"
    assert rows_after_change[0].resolution_status == "unresolved"
    assert rows_after_change[0].place_id is None
    assert rows_after_change[0].region_id is None
    assert rows_after_change[0].resolution_metadata == {}


def test_failed_retrieval_creates_no_records_and_classifier_persisted(db_session):
    factory = _fresh_session_factory(db_session)
    failing_connector = _FakeConnector(error=ConnectorError("upstream 503"))
    resolved_fail = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="600",
        url_path_identifier="600",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/600",
    )
    service_fail = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_fail,
        connector_factory=lambda _p, _r: failing_connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(AtsRetrievalError):
        service_fail.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/600"))

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []

    raw_ok = RawJobPosting(
        external_job_id="601",
        title="Entry SWE",
        source_url="https://boards.greenhouse.io/acme/jobs/601",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Entry SWE",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="onsite",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved_ok = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="601",
        url_path_identifier="601",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/601",
    )
    service_ok = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_ok,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_ok, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )
    resp_ok = service_ok.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/601"))
    db_session.expire_all()
    assert resp_ok.job.entry_level_classification == "likely_entry_level"
    job_row = db_session.get(Job, resp_ok.job.id)
    assert job_row is not None
    assert job_row.entry_level_classification == "likely_entry_level"
    assert job_row.entry_level_confidence == Decimal("0.910")


def test_column_length_enforcement_rejects_oversized_fields(db_session):
    factory = _fresh_session_factory(db_session)
    oversized_title = "T" * 1024
    raw = RawJobPosting(
        external_job_id="800",
        title=oversized_title,
        source_url="https://boards.greenhouse.io/acme/jobs/800",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="800",
        url_path_identifier="800",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/800",
    )
    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(PostingNormalizationError):
        service.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/800"))

    raw_bad_currency = RawJobPosting(
        external_job_id="801",
        title="Valid Title",
        source_url="https://boards.greenhouse.io/acme/jobs/801",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=Decimal("100.00"),
        salary_max=Decimal("200.00"),
        salary_currency="X" * 32,
        salary_period="yearly",
        is_prospect=False,
        raw_payload={},
    )
    resolved_bad_currency = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="801",
        url_path_identifier="801",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/801",
    )
    service_bad_currency = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_bad_currency,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_bad_currency, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(PostingNormalizationError):
        service_bad_currency.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/801"))

    raw_bad_period = RawJobPosting(
        external_job_id="802",
        title="Valid Title",
        source_url="https://boards.greenhouse.io/acme/jobs/802",
        apply_url=None,
        location_raw=None,
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=Decimal("100.00"),
        salary_max=Decimal("200.00"),
        salary_currency="INR",
        salary_period="P" * 21,
        is_prospect=False,
        raw_payload={},
    )
    resolved_bad_period = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="802",
        url_path_identifier="802",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/802",
    )
    service_bad_period = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved_bad_period,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw_bad_period, board_metadata={"name": "Acme", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(PostingNormalizationError):
        service_bad_period.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/802"))

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []


def test_real_database_unique_constraint_enforced(db_session):
    source = JobSource(
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="uniqco",
        company_name="UniqCo",
        is_active=True,
        failure_count=0,
    )
    db_session.add(source)
    db_session.flush()

    job_existing = _seed_job(db_session, company_name="UniqCo", title="Existing Job")
    existing_posting = JobSourcePosting(
        source_id=source.id,
        job_id=job_existing.id,
        external_job_id="700",
        source_url="https://boards.greenhouse.io/uniqco/jobs/700",
        canonical_url="https://boards.greenhouse.io/uniqco/jobs/700",
        content_hash="existing-hash",
        content_hash_version="v1",
    )
    db_session.add(existing_posting)
    db_session.flush()

    duplicate_posting = JobSourcePosting(
        source_id=source.id,
        job_id=job_existing.id,
        external_job_id="700",
        source_url="https://boards.greenhouse.io/uniqco/jobs/700",
        canonical_url="https://boards.greenhouse.io/uniqco/jobs/700",
        content_hash="duplicate-hash",
        content_hash_version="v1",
    )
    db_session.add(duplicate_posting)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_posting_identity_unique_race_maps_to_conflict_and_non_unique_posting_error_maps_to_persistence_error(
    db_session,
):
    bind = db_session.get_bind()

    class _UniqueRaceSession(Session):
        def flush(self, objects=None):
            for obj in list(self.new):
                if isinstance(obj, JobSourcePosting):
                    raise IntegrityError(
                        "INSERT INTO job_source_postings ...",
                        params=None,
                        orig=Exception(
                            "UNIQUE constraint failed: job_source_postings.source_id, job_source_postings.external_job_id"
                        ),
                    )
            return super().flush(objects)

    unique_race_factory = sessionmaker(
        bind=bind,
        class_=_UniqueRaceSession,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
        future=True,
    )

    raw = RawJobPosting(
        external_job_id="704",
        title="Race Role",
        source_url="https://boards.greenhouse.io/raceco/jobs/704",
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="raceco",
        api_region="global",
        external_job_id="704",
        url_path_identifier="704",
        canonical_posting_url="https://boards.greenhouse.io/raceco/jobs/704",
    )
    race_service = JobIngestionService(
        unique_race_factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw, board_metadata={"name": "RaceCo", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(PostingIdentityConflictError):
        race_service.ingest(JobIngestRequest(url="https://boards.greenhouse.io/raceco/jobs/704"))

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []

    class _GenericPostingIntegritySession(Session):
        def flush(self, objects=None):
            for obj in list(self.new):
                if isinstance(obj, JobSourcePosting):
                    raise IntegrityError(
                        "INSERT INTO job_source_postings ...",
                        params=None,
                        orig=Exception(
                            "NOT NULL constraint failed: job_source_postings.source_id"
                        ),
                    )
            return super().flush(objects)

    generic_posting_factory = sessionmaker(
        bind=bind,
        class_=_GenericPostingIntegritySession,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
        future=True,
    )
    generic_service = JobIngestionService(
        generic_posting_factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw, board_metadata={"name": "RaceCo", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(IngestionPersistenceError):
        generic_service.ingest(JobIngestRequest(url="https://boards.greenhouse.io/raceco/jobs/704"))

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []


def test_service_rollback_leaves_no_partial_records_on_generic_persistence_failure(db_session):
    bind = db_session.get_bind()

    class _RollbackOnEligibilitySession(Session):
        def flush(self, objects=None):
            for obj in list(self.new):
                if isinstance(obj, JobSourcePostingRemoteEligibility):
                    raise IntegrityError(
                        "not-null or foreign key failure on remote eligibility",
                        params=None,
                        orig=Exception("NOT NULL constraint failed: job_source_posting_remote_eligibility.other_col"),
                    )
            return super().flush(objects)

    failing_factory = sessionmaker(
        bind=bind,
        class_=_RollbackOnEligibilitySession,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
        future=True,
    )

    raw = RawJobPosting(
        external_job_id="705",
        title="Atomic Rollback Role",
        source_url="https://boards.greenhouse.io/rollbackco/jobs/705",
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html=None,
        description_text="Desc",
        published_at=None,
        employment_type_raw="full_time",
        workplace_type_raw="remote",
        requisition_id=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        is_prospect=False,
        raw_payload={},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="rollbackco",
        api_region="global",
        external_job_id="705",
        url_path_identifier="705",
        canonical_posting_url="https://boards.greenhouse.io/rollbackco/jobs/705",
    )
    service = JobIngestionService(
        failing_factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw, board_metadata={"name": "RollbackCo", "raw_payload": {}}
        ),
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    with pytest.raises(IngestionPersistenceError):
        service.ingest(JobIngestRequest(url="https://boards.greenhouse.io/rollbackco/jobs/705"))

    db_session.expire_all()
    assert db_session.execute(select(JobSource)).scalars().all() == []
    assert db_session.execute(select(Job)).scalars().all() == []
    assert db_session.execute(select(JobSourcePosting)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingLocation)).scalars().all() == []
    assert db_session.execute(select(JobSourcePostingRemoteEligibility)).scalars().all() == []


def test_greenhouse_html_only_ingestion_derives_and_persists_description_text(db_session):
    factory = _fresh_session_factory(db_session)
    gh_html = (
        "&lt;div class=&quot;content-intro&quot;&gt;"
        "&lt;h3&gt;Role Overview&lt;/h3&gt;"
        "&lt;p&gt;Build reliable backend APIs.&lt;/p&gt;"
        "&lt;ul&gt;&lt;li&gt;0-2 years experience&lt;/li&gt;&lt;/ul&gt;"
        "&lt;/div&gt;"
    )
    raw = RawJobPosting(
        external_job_id="901",
        title="Junior Backend Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/901",
        apply_url=None,
        location_raw="New York, NY",
        description_html=gh_html,
        description_text=None,
        published_at=datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc),
        employment_type_raw="full_time",
        workplace_type_raw="hybrid",
        raw_payload={"id": 901, "content": gh_html},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="901",
        url_path_identifier="901",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/901",
    )
    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: _FakeConnector(
            posting=raw, board_metadata={"name": "Acme Corp", "raw_payload": {}}
        ),
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
    )

    resp = service.ingest(JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/901"))
    db_session.expire_all()

    job_row = db_session.get(Job, resp.job.id)
    posting_row = db_session.get(JobSourcePosting, resp.posting.id)
    assert job_row is not None and posting_row is not None
    assert posting_row.apply_url is None
    assert job_row.description_html == gh_html
    assert job_row.description_text == (
        "Role Overview\n\nBuild reliable backend APIs.\n\n- 0-2 years experience"
    )
    assert posting_row.normalized_snapshot["description_text"] == job_row.description_text
    assert posting_row.content_hash_version == CONTENT_HASH_VERSION


def test_description_persistence_protection_against_script_style_and_empty_updates(db_session):
    factory = _fresh_session_factory(db_session)
    canonical = "https://boards.greenhouse.io/acme/jobs/902"
    initial_html = "<h3>About the Role</h3><p>Initial comprehensive job description.</p>"
    connector = _FakeConnector(
        posting=RawJobPosting(
            external_job_id="902",
            title="Junior Platform Engineer",
            source_url=canonical,
            apply_url=None,
            location_raw="Bengaluru, India",
            description_html=initial_html,
            description_text=None,
            raw_payload={"id": 902, "content": initial_html},
        ),
        board_metadata={"name": "Acme Corp", "raw_payload": {}},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="902",
        url_path_identifier="902",
        canonical_posting_url=canonical,
    )
    service = JobIngestionService(
        factory,
        url_resolver=lambda _u: resolved,
        connector_factory=lambda _p, _r: connector,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
    )

    first = service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()
    job_row = db_session.get(Job, first.job.id)
    posting_row = db_session.get(JobSourcePosting, first.posting.id)
    assert job_row is not None and posting_row is not None

    original_job_id = job_row.id
    original_posting_id = posting_row.id
    original_dedupe_key = job_row.dedupe_key
    original_first_seen = posting_row.first_seen_at
    initial_hash = posting_row.content_hash
    expected_initial_text = "About the Role\n\nInitial comprehensive job description."
    assert job_row.description_html == initial_html
    assert job_row.description_text == expected_initial_text

    # 1. Incoming <script>...</script> HTML must not overwrite valid existing HTML or text
    connector._posting = RawJobPosting(
        external_job_id="902",
        title="Junior Platform Engineer",
        source_url=canonical,
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html="<script>window.__DATA__ = { secret: 1 };</script>",
        description_text=None,
        raw_payload={"id": 902, "content": "<script>window.__DATA__ = { secret: 1 };</script>"},
    )
    service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()
    job_after_script = db_session.get(Job, original_job_id)
    assert job_after_script is not None
    assert job_after_script.description_html == initial_html
    assert job_after_script.description_text == expected_initial_text

    # 2. Incoming <style>...</style> HTML must not overwrite valid existing HTML or text
    connector._posting = RawJobPosting(
        external_job_id="902",
        title="Junior Platform Engineer",
        source_url=canonical,
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html="<style>.hidden-banner { display: none; }</style>",
        description_text=None,
        raw_payload={"id": 902, "content": "<style>.hidden-banner { display: none; }</style>"},
    )
    service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()
    job_after_style = db_session.get(Job, original_job_id)
    assert job_after_style is not None
    assert job_after_style.description_html == initial_html
    assert job_after_style.description_text == expected_initial_text

    # 3. Incoming null, empty, and whitespace-only descriptions remain non-destructive on Job,
    # while normalized_snapshot and content_hash reflect the latest upstream fetch payload
    for empty_html, empty_text in [(None, None), ("", ""), ("   \n\t  ", "   \n  ")]:
        connector._posting = RawJobPosting(
            external_job_id="902",
            title="Junior Platform Engineer",
            source_url=canonical,
            apply_url=None,
            location_raw="Bengaluru, India",
            description_html=empty_html,
            description_text=empty_text,
            raw_payload={"id": 902, "content": empty_html},
        )
        service.ingest(JobIngestRequest(url=canonical))
        db_session.expire_all()

        job_after_empty = db_session.get(Job, original_job_id)
        posting_after_empty = db_session.get(JobSourcePosting, original_posting_id)
        assert job_after_empty is not None and posting_after_empty is not None
        assert job_after_empty.description_html == initial_html
        assert job_after_empty.description_text == expected_initial_text
        assert posting_after_empty.normalized_snapshot["description_text"] is None
        assert posting_after_empty.normalized_snapshot["description_html"] == empty_html
        assert posting_after_empty.content_hash != initial_hash

    # 4. Incoming valid readable HTML updates existing HTML, plain text, snapshot, and hash in place
    updated_html = "<h3>Updated Scope</h3><p>Design distributed job ingestion services.</p>"
    connector._posting = RawJobPosting(
        external_job_id="902",
        title="Junior Platform Engineer",
        source_url=canonical,
        apply_url=None,
        location_raw="Bengaluru, India",
        description_html=updated_html,
        description_text=None,
        raw_payload={"id": 902, "content": updated_html},
    )
    service.ingest(JobIngestRequest(url=canonical))
    db_session.expire_all()

    job_updated = db_session.get(Job, original_job_id)
    posting_updated = db_session.get(JobSourcePosting, original_posting_id)
    assert job_updated is not None and posting_updated is not None
    assert job_updated.id == original_job_id
    assert posting_updated.id == original_posting_id
    assert job_updated.dedupe_key == original_dedupe_key
    assert posting_updated.first_seen_at == original_first_seen
    assert job_updated.description_html == updated_html
    assert job_updated.description_text == "Updated Scope\n\nDesign distributed job ingestion services."
    assert posting_updated.normalized_snapshot["description_text"] == job_updated.description_text


def test_apply_normalized_to_job_directly_with_prepared_ingestion(db_session):
    factory = _fresh_session_factory(db_session)
    service = JobIngestionService(
        factory,
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
    )
    job = _seed_job(
        db_session,
        company_name="Acme Corp",
        title="Backend Engineer",
        dedupe_key="acme corp|backend engineer|unknown",
    )
    job.description_html = "<p>Known good HTML</p>"
    job.description_text = "Known good HTML"
    db_session.flush()

    config = ConnectorSourceConfig(
        ats_provider="greenhouse",
        company_name="Acme Corp",
        board_identifier="acme",
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        external_job_id="903",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/903",
    )
    bad_raw = RawJobPosting(
        external_job_id="903",
        title="Backend Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/903",
        description_html="<script>alert(1)</script>",
        description_text="   ",
    )
    bad_norm = JobNormalizer.normalize(bad_raw, config)
    bad_cls = EntryLevelClassifier().classify(bad_norm)
    snapshot = _build_normalized_snapshot(
        normalized=bad_norm,
        canonical_url=resolved.canonical_posting_url,
        company_name="Acme Corp",
        external_job_id="903",
        dedupe_key=bad_norm.dedupe_key,
        classification_label=bad_cls.classification,
        classification_reason=bad_cls.reason,
        classification_confidence=Decimal(str(bad_cls.confidence)),
    )
    prepared = _PreparedIngestion(
        resolved=resolved,
        raw_posting=bad_raw,
        normalized=bad_norm,
        classification=bad_cls,
        source_config=config,
        company_name="Acme Corp",
        api_region="global",
        canonical_url=resolved.canonical_posting_url,
        external_job_id="903",
        dedupe_key=bad_norm.dedupe_key,
        content_hash=_compute_content_hash(snapshot),
        normalized_snapshot=snapshot,
        fetched_at=datetime.now(timezone.utc),
    )

    service._apply_normalized_to_job(job, prepared)
    assert job.description_html == "<p>Known good HTML</p>"
    assert job.description_text == "Known good HTML"


# ---------------------------------------------------------------------------
# Phase 2.5.4 — Stage 3 discovery-persistence lease fencing
# ---------------------------------------------------------------------------


def _discovery_config(
    *,
    ats_provider: str = "greenhouse",
    api_region: str = "global",
    board_identifier: str = "acme",
    company_name: str = "Acme Corp",
) -> ConnectorSourceConfig:
    return ConnectorSourceConfig(
        ats_provider=ats_provider,
        api_region=api_region,
        board_identifier=board_identifier,
        company_name=company_name,
    )


def _discovery_ingestion(
    db_session: Session,
    lease_service: Optional[SourceExecutionLeaseService] = None,
    *,
    session_factory=None,
) -> JobIngestionService:
    return JobIngestionService(
        session_factory=session_factory or _fresh_session_factory(db_session),
        connector_factory=lambda _provider, _region: _FakeConnector(),
        normalizer=JobNormalizer(),
        classifier=EntryLevelClassifier(),
        lease_service=lease_service,
    )


def test_discovery_persistence_requires_configured_lease_service(db_session):
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None

    ingestion = _discovery_ingestion(db_session, lease_service=None)
    with pytest.raises(LeaseServiceNotConfiguredError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id="no-service-1",
                source_url="https://boards.greenhouse.io/acme/jobs/no-service-1",
            ),
            _discovery_config(),
            source_id=source.id,
            lease_grant=grant,
        )
    _assert_no_persisted_discovery_records(db_session)


def test_discovery_persistence_requires_lease_grant(db_session):
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    ingestion = _discovery_ingestion(db_session, lease_service)

    with pytest.raises(LeaseServiceNotConfiguredError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id="no-grant-1",
                source_url="https://boards.greenhouse.io/acme/jobs/no-grant-1",
            ),
            _discovery_config(),
            source_id=source.id,
            lease_grant=None,  # type: ignore[arg-type]
        )
    _assert_no_persisted_discovery_records(db_session)


def test_manual_ingest_works_without_lease_service(db_session):
    """The manual URL-ingestion path must not acquire or require a lease."""
    raw = _posting(
        external_job_id="manual-lease-free-1",
        source_url="https://boards.greenhouse.io/acme/jobs/manual-lease-free-1",
    )
    connector = _FakeConnector(
        posting=raw,
        board_metadata={"name": "Acme Corp", "raw_payload": {}},
    )
    resolved = _resolved_url(
        provider="greenhouse",
        board_token="acme",
        api_region="global",
        external_job_id="manual-lease-free-1",
        url_path_identifier="manual-lease-free-1",
        canonical_posting_url="https://boards.greenhouse.io/acme/jobs/manual-lease-free-1",
    )
    service = JobIngestionService(
        _fresh_session_factory(db_session),
        url_resolver=lambda _url: resolved,
        connector_factory=lambda _provider, _region: connector,
        normalizer=_FakeNormalizer(),
        classifier=_FakeClassifier(),
    )

    response = service.ingest(
        JobIngestRequest(url="https://boards.greenhouse.io/acme/jobs/manual-lease-free-1")
    )
    assert response.created is True
    assert response.job.title == "Backend Engineer"


def test_inactive_source_raises_source_inactive_error(db_session):
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None

    source.is_active = False
    db_session.commit()

    ingestion = _discovery_ingestion(db_session, lease_service)
    with pytest.raises(SourceInactiveError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id="inactive-1",
                source_url="https://boards.greenhouse.io/acme/jobs/inactive-1",
            ),
            _discovery_config(),
            source_id=source.id,
            lease_grant=grant,
        )
    _assert_no_persisted_discovery_records(db_session)


def test_valid_grant_permits_discovery_persistence(db_session):
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None

    ingestion = _discovery_ingestion(db_session, lease_service)
    result = ingestion.persist_discovered_posting(
        _posting(
            external_job_id="valid-grant-1",
            source_url="https://boards.greenhouse.io/acme/jobs/valid-grant-1",
        ),
        _discovery_config(),
        source_id=source.id,
        lease_grant=grant,
    )
    assert result.disposition is PersistenceDisposition.INSERTED
    db_session.expire_all()
    assert db_session.execute(select(Job)).scalars().all()
    assert db_session.execute(select(JobSourcePosting)).scalars().all()


def test_grant_for_source_a_cannot_authorize_source_b(db_session):
    source_a = _seed_discovery_source(db_session, board_identifier="board-a")
    source_b = _seed_discovery_source(db_session, board_identifier="board-b")
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant_a = lease_service.acquire(source_a.id).grant
    assert grant_a is not None

    ingestion = _discovery_ingestion(db_session, lease_service)
    with pytest.raises(SourceLeaseLostError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id="source-b-1",
                source_url="https://boards.greenhouse.io/board-b/jobs/source-b-1",
            ),
            _discovery_config(board_identifier="board-b"),
            source_id=source_b.id,
            lease_grant=grant_a,
        )
    _assert_no_persisted_discovery_records(db_session)


@pytest.mark.parametrize("violation", ["invalid_token", "fencing_mismatch", "expired"])
def test_invalid_token_fencing_or_expiry_raises_lease_lost(db_session, violation):
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None

    if violation == "invalid_token":
        bad_grant = LeaseGrant(
            source_id=grant.source_id,
            worker_id=grant.worker_id,
            lease_token="invalid-token",
            fencing_version=grant.fencing_version,
            lease_expires_at=grant.lease_expires_at,
            ats_provider=grant.ats_provider,
            api_region=grant.api_region,
            board_identifier=grant.board_identifier,
            company_name=grant.company_name,
        )
    elif violation == "fencing_mismatch":
        bad_grant = LeaseGrant(
            source_id=grant.source_id,
            worker_id=grant.worker_id,
            lease_token=grant.lease_token,
            fencing_version=grant.fencing_version + 1,
            lease_expires_at=grant.lease_expires_at,
            ats_provider=grant.ats_provider,
            api_region=grant.api_region,
            board_identifier=grant.board_identifier,
            company_name=grant.company_name,
        )
    else:
        db_session.execute(
            update(SourceExecutionLease)
            .where(SourceExecutionLease.source_id == source.id)
            .values(lease_expires_at=text("datetime('now', '-1 hour')"))
        )
        db_session.commit()
        bad_grant = grant

    ingestion = _discovery_ingestion(db_session, lease_service)
    with pytest.raises(SourceLeaseLostError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id=f"lease-{violation}-1",
                source_url=f"https://boards.greenhouse.io/acme/jobs/lease-{violation}-1",
            ),
            _discovery_config(),
            source_id=source.id,
            lease_grant=bad_grant,
        )
    _assert_no_persisted_discovery_records(db_session)


def test_rejected_attempts_leave_no_partial_records(db_session):
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None
    source.is_active = False
    db_session.commit()

    ingestion = _discovery_ingestion(db_session, lease_service)
    with pytest.raises(SourceInactiveError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id="no-partial-1",
                source_url="https://boards.greenhouse.io/acme/jobs/no-partial-1",
            ),
            _discovery_config(),
            source_id=source.id,
            lease_grant=grant,
        )
    _assert_no_persisted_discovery_records(db_session)


@pytest.mark.parametrize(
    ("dimension", "changed_value"),
    [
        ("ats_provider", "lever"),
        ("api_region", "eu"),
        ("board_identifier", "changed-board"),
        ("company_name", "Changed Corp"),
    ],
)
def test_single_identity_dimension_drift_rejected(db_session, dimension, changed_value):
    """Each immutable grant identity dimension is checked independently.

    The prepared config deliberately matches the changed DB row, so only the
    comparison against the original lease-grant snapshot can reject drift.
    """
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None

    setattr(source, dimension, changed_value)
    db_session.commit()

    current_config = _discovery_config(
        ats_provider=source.ats_provider,
        api_region=source.api_region,
        board_identifier=source.board_identifier,
        company_name=source.company_name,
    )
    ingestion = _discovery_ingestion(db_session, lease_service)
    with pytest.raises(SourceConfigurationChangedError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id=f"drift-{dimension}-1",
                source_url=f"https://boards.greenhouse.io/{source.board_identifier}/jobs/drift-{dimension}-1",
            ),
            current_config,
            source_id=source.id,
            lease_grant=grant,
        )
    _assert_no_persisted_discovery_records(db_session)


@pytest.mark.parametrize(
    ("dimension", "changed_value"),
    [
        ("ats_provider", "lever"),
        ("api_region", "eu"),
        ("board_identifier", "different-board"),
        ("company_name", "Different Corp"),
    ],
)
def test_prepared_config_mismatch_on_each_identity_dimension_rejected(
    db_session, dimension, changed_value
):
    """A valid grant cannot authorize a prepared config that differs from DB."""
    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None

    config_values = {
        "ats_provider": source.ats_provider,
        "api_region": source.api_region,
        "board_identifier": source.board_identifier,
        "company_name": source.company_name,
    }
    config_values[dimension] = changed_value
    mismatched_config = _discovery_config(**config_values)

    ingestion = _discovery_ingestion(db_session, lease_service)
    with pytest.raises(SourceConfigurationChangedError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id=f"config-drift-{dimension}-1",
                source_url="https://boards.greenhouse.io/acme/jobs/config-drift-1",
            ),
            mismatched_config,
            source_id=source.id,
            lease_grant=grant,
        )
    _assert_no_persisted_discovery_records(db_session)


def test_every_retry_revalidates_grant(db_session, monkeypatch):
    """A retry after a uniqueness race must validate the original grant again."""
    from sqlalchemy.exc import IntegrityError

    source = _seed_discovery_source(db_session)
    db_session.commit()
    lease_service = _make_lease_service(db_session)
    grant = lease_service.acquire(source.id).grant
    assert grant is not None

    session_creations = {"n": 0}
    race_injections = {"n": 0}
    invalidated = {"done": False}
    validate_calls: list[int] = []
    original_validate = lease_service.validate_grant

    def recording_validate(session, candidate_grant):
        validate_calls.append(candidate_grant.fencing_version)
        return original_validate(session, candidate_grant)

    monkeypatch.setattr(lease_service, "validate_grant", recording_validate)

    class _RetryRaceSession(Session):
        def flush(self, objects=None):
            for obj in list(self.new):
                if isinstance(obj, JobSourcePosting):
                    race_injections["n"] += 1
                    if race_injections["n"] == 1:
                        raise IntegrityError(
                            "INSERT INTO job_source_postings ...",
                            params=None,
                            orig=Exception(
                                "UNIQUE constraint failed: job_source_postings.source_id, "
                                "job_source_postings.external_job_id"
                            ),
                        )
            return super().flush(objects)

    race_session_factory = sessionmaker(
        bind=db_session.get_bind(),
        class_=_RetryRaceSession,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
        future=True,
    )

    def invalidate_lease_after_outer_rollback():
        if invalidated["done"]:
            return
        invalidated["done"] = True
        other = _fresh_session_factory(db_session)()
        try:
            with other.begin():
                other.execute(
                    update(SourceExecutionLease)
                    .where(SourceExecutionLease.source_id == source.id)
                    .values(
                        lease_token="stolen-by-other-worker",
                        fencing_version=grant.fencing_version + 1,
                    )
                )
        finally:
            other.close()

    def counting_session_factory():
        session_creations["n"] += 1
        session = race_session_factory()

        @event.listens_for(session, "after_rollback")
        def after_rollback(_session):
            # Nested savepoint rollbacks happen before the injected posting
            # race; only the outer rollback after that race may steal the lease.
            if race_injections["n"] == 1:
                invalidate_lease_after_outer_rollback()

        return session

    ingestion = _discovery_ingestion(
        db_session,
        lease_service,
        session_factory=counting_session_factory,
    )
    with pytest.raises(SourceLeaseLostError):
        ingestion.persist_discovered_posting(
            _posting(
                external_job_id="retry-fence-1",
                source_url="https://boards.greenhouse.io/acme/jobs/retry-fence-1",
            ),
            _discovery_config(),
            source_id=source.id,
            lease_grant=grant,
        )

    assert session_creations["n"] == 2
    assert race_injections["n"] == 1
    assert validate_calls == [grant.fencing_version, grant.fencing_version]
    assert invalidated["done"] is True
    _assert_no_persisted_discovery_records(db_session)
