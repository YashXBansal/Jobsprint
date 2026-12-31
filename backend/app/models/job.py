import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional, List, Dict, Any
from sqlalchemy import String, Text, Integer, BigInteger, Numeric, Boolean, ForeignKey, UniqueConstraint, CheckConstraint, Index, DateTime, func, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from app.models.base import Base, UUIDMixin, TimestampMixin
from app.models.types import JSONType


class JobSource(Base, UUIDMixin, TimestampMixin):
    __tablename__ = "job_sources"

    company_name: Mapped[str] = mapped_column(String(255), nullable=False)
    ats_provider: Mapped[str] = mapped_column(String(50), nullable=False)
    board_identifier: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    careers_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    api_region: Mapped[str] = mapped_column(String(20), nullable=False, server_default="global", default="global")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    # Database-clock timestamp when this source became dispatch-eligible.
    # No application-clock Python default: the database server default covers
    # direct inserts, and registry lifecycle transitions refresh it using DB time.
    dispatch_eligible_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    next_discovery_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True, server_default=func.now()
    )
    schedule_failure_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    failure_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    postings = relationship("JobSourcePosting", back_populates="source", passive_deletes="all")
    discovery_runs = relationship("DiscoveryRun", back_populates="source", passive_deletes="all")
    lease = relationship("SourceExecutionLease", back_populates="source", uselist=False, passive_deletes="all")
    dispatch_claim = relationship(
        "SourceDispatchClaim", back_populates="source", uselist=False, passive_deletes="all"
    )

    __table_args__ = (
        UniqueConstraint("ats_provider", "api_region", "board_identifier", name="uq_job_source_provider_region_board"),
        CheckConstraint("board_identifier IS NOT NULL OR careers_url IS NOT NULL", name="ck_job_source_identifier_or_url"),
        CheckConstraint("failure_count >= 0", name="ck_job_sources_failure_count"),
        CheckConstraint(
            "schedule_failure_count >= 0",
            name="ck_job_sources_schedule_failure_count",
        ),
        Index("ix_job_sources_active", "is_active"),
        Index("ix_job_sources_active_dispatch_eligible", "is_active", "dispatch_eligible_at"),
        Index(
            "ix_job_sources_active_next_discovery",
            "is_active",
            "next_discovery_at",
            "id",
        ),
        Index("ix_job_sources_company_name", "company_name"),
        Index("ix_job_sources_ats_provider", "ats_provider"),
        Index(
            "ix_uq_job_source_manual_careers_url",
            "ats_provider",
            "api_region",
            "careers_url",
            unique=True,
            postgresql_where=text("board_identifier IS NULL AND careers_url IS NOT NULL"),
            sqlite_where=text("board_identifier IS NULL AND careers_url IS NOT NULL"),
        )
    )


class Job(Base, UUIDMixin, TimestampMixin):
    __tablename__ = "jobs"

    company_name: Mapped[str] = mapped_column(String(255), nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    normalized_title: Mapped[str] = mapped_column(String(255), nullable=False)
    description_html: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    description_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    location_raw: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    location_normalized: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    employment_type: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    workplace_type: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    experience_text: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    min_experience_years: Mapped[Optional[Decimal]] = mapped_column(Numeric(4, 1), nullable=True)
    max_experience_years: Mapped[Optional[Decimal]] = mapped_column(Numeric(4, 1), nullable=True)
    salary_min: Mapped[Optional[Decimal]] = mapped_column(Numeric(12, 2), nullable=True)
    salary_max: Mapped[Optional[Decimal]] = mapped_column(Numeric(12, 2), nullable=True)
    salary_currency: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    salary_period: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    dedupe_key: Mapped[str] = mapped_column(String(128), nullable=False)
    entry_level_classification: Mapped[str] = mapped_column(String(50), nullable=False, default="unknown")
    entry_level_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    entry_level_confidence: Mapped[Optional[Decimal]] = mapped_column(Numeric(3, 2), nullable=True)

    postings = relationship("JobSourcePosting", back_populates="job", cascade="all, delete-orphan")
    job_skills = relationship("JobSkill", back_populates="job", cascade="all, delete-orphan")

    __table_args__ = (
        CheckConstraint("min_experience_years IS NULL OR min_experience_years >= 0", name="ck_jobs_min_experience_non_negative"),
        CheckConstraint("max_experience_years IS NULL OR max_experience_years >= 0", name="ck_jobs_max_experience_non_negative"),
        CheckConstraint("salary_min IS NULL OR salary_min >= 0", name="ck_jobs_salary_min_non_negative"),
        CheckConstraint("salary_max IS NULL OR salary_max >= 0", name="ck_jobs_salary_max_non_negative"),
        CheckConstraint("min_experience_years IS NULL OR max_experience_years IS NULL OR min_experience_years <= max_experience_years", name="ck_jobs_min_max_experience"),
        CheckConstraint("salary_min IS NULL OR salary_max IS NULL OR salary_min <= salary_max", name="ck_jobs_min_max_salary"),
        CheckConstraint("entry_level_confidence IS NULL OR (entry_level_confidence >= 0 AND entry_level_confidence <= 1)", name="ck_jobs_entry_level_confidence"),
        CheckConstraint("employment_type IS NULL OR employment_type IN ('full_time', 'part_time', 'contract', 'internship', 'apprenticeship', 'temporary', 'unknown')", name="ck_jobs_employment_type"),
        CheckConstraint("workplace_type IS NULL OR workplace_type IN ('onsite', 'hybrid', 'remote', 'unknown')", name="ck_jobs_workplace_type"),
        CheckConstraint("entry_level_classification IN ('likely_entry_level', 'not_entry_level', 'unknown', 'needs_review')", name="ck_jobs_entry_level_classification"),
        Index("ix_jobs_company_name", "company_name"),
        Index("ix_jobs_normalized_title", "normalized_title"),
        Index("ix_jobs_location_normalized", "location_normalized"),
        Index("ix_jobs_entry_level_classification", "entry_level_classification"),
        Index("ix_jobs_dedupe_key", "dedupe_key"),
    )


class JobSourcePosting(Base, UUIDMixin, TimestampMixin):
    __tablename__ = "job_source_postings"

    job_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False)
    source_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("job_sources.id", ondelete="RESTRICT"), nullable=False)
    external_job_id: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    requisition_id: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    source_url: Mapped[str] = mapped_column(String(512), nullable=False)
    apply_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    canonical_url: Mapped[str] = mapped_column(String(512), nullable=False)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    last_verified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    closed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    content_hash_version: Mapped[str] = mapped_column(String(20), nullable=False, server_default="legacy", default="legacy")
    normalized_snapshot: Mapped[dict] = mapped_column(JSONType, nullable=False, server_default="{}", default=dict)
    raw_payload: Mapped[dict] = mapped_column(JSONType, nullable=False, default=dict)

    job = relationship("Job", back_populates="postings")
    source = relationship("JobSource", back_populates="postings")
    posting_locations = relationship("JobSourcePostingLocation", back_populates="posting", cascade="all, delete-orphan")
    remote_eligibility = relationship("JobSourcePostingRemoteEligibility", back_populates="posting", uselist=False, cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("source_id", "external_job_id", name="uq_posting_source_external_id"),
        UniqueConstraint("source_id", "canonical_url", name="uq_posting_source_canonical_url"),
        Index("ix_postings_job_id", "job_id"),
        Index("ix_postings_canonical_url", "canonical_url"),
        Index("ix_postings_requisition_id", "requisition_id"),
    )


class JobSkill(Base, UUIDMixin):
    __tablename__ = "job_skills"

    job_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False)
    skill_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("skills.id", ondelete="RESTRICT"), nullable=False)
    requirement_type: Mapped[str] = mapped_column(String(30), nullable=False, default="required")
    confidence: Mapped[Optional[Decimal]] = mapped_column(Numeric(3, 2), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))

    job = relationship("Job", back_populates="job_skills")
    skill = relationship("Skill")

    __table_args__ = (
        UniqueConstraint("job_id", "skill_id", name="uq_job_skill_pair"),
        CheckConstraint("requirement_type IN ('required', 'preferred')", name="ck_job_skills_requirement_type"),
        CheckConstraint("confidence IS NULL OR (confidence >= 0 AND confidence <= 1)", name="ck_job_skills_confidence"),
        Index("ix_job_skills_job_id", "job_id"),
        Index("ix_job_skills_skill_id", "skill_id"),
    )


class DiscoveryRun(Base, UUIDMixin):
    __tablename__ = "discovery_runs"

    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    source_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("job_sources.id", ondelete="RESTRICT"), nullable=False)
    status: Mapped[str] = mapped_column(String(30), nullable=False, default="running")
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    fetched_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    inserted_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    execution_metadata: Mapped[dict] = mapped_column(JSONType, nullable=False, default=dict)

    source = relationship("JobSource", back_populates="discovery_runs")

    __table_args__ = (
        UniqueConstraint("batch_id", "source_id", name="uq_discovery_run_batch_source"),
        CheckConstraint("status IN ('queued', 'running', 'completed', 'failed', 'partial')", name="ck_discovery_runs_status"),
        CheckConstraint("fetched_count >= 0", name="ck_discovery_runs_fetched_count"),
        CheckConstraint("inserted_count >= 0", name="ck_discovery_runs_inserted_count"),
        CheckConstraint("updated_count >= 0", name="ck_discovery_runs_updated_count"),
        CheckConstraint("skipped_count >= 0", name="ck_discovery_runs_skipped_count"),
        CheckConstraint("failed_count >= 0", name="ck_discovery_runs_failed_count"),
        Index("ix_discovery_runs_batch_id", "batch_id"),
        Index("ix_discovery_runs_source_id", "source_id"),
    )


class SourceExecutionLease(Base):
    __tablename__ = "source_execution_leases"

    source_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("job_sources.id", ondelete="CASCADE"), primary_key=True)
    worker_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    lease_token: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    fencing_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0", default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc), nullable=False)

    source = relationship("JobSource", back_populates="lease")

    __table_args__ = (
        CheckConstraint("fencing_version >= 0", name="ck_source_lease_fencing_non_negative"),
        CheckConstraint(
            "(worker_id IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL AND heartbeat_at IS NULL) OR "
            "(worker_id IS NOT NULL AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL AND heartbeat_at IS NOT NULL)",
            name="ck_source_lease_state",
        ),
        Index("ix_source_execution_leases_expires_at", "lease_expires_at"),
    )


class SourceDispatchClaim(Base):
    __tablename__ = "source_dispatch_claims"

    source_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("job_sources.id", ondelete="CASCADE"),
        primary_key=True,
    )
    state: Mapped[str] = mapped_column(String(16), nullable=False)
    dispatcher_id: Mapped[str] = mapped_column(String(128), nullable=False)
    claim_token: Mapped[str] = mapped_column(String(128), nullable=False)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    dispatch_version: Mapped[int] = mapped_column(Integer, nullable=False)
    claimed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    reservation_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    authorization_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    consumed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    released_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    source = relationship("JobSource", back_populates="dispatch_claim")

    __table_args__ = (
        CheckConstraint(
            "state IN ('active', 'consumed', 'released')",
            name="ck_source_dispatch_claim_state",
        ),
        CheckConstraint(
            "(state = 'active' AND consumed_at IS NULL AND released_at IS NULL) OR "
            "(state = 'consumed' AND consumed_at IS NOT NULL AND released_at IS NULL) OR "
            "(state = 'released' AND released_at IS NOT NULL AND consumed_at IS NULL)",
            name="ck_source_dispatch_claim_state_consistency",
        ),
        CheckConstraint(
            "dispatch_version >= 1",
            name="ck_source_dispatch_claim_version_positive",
        ),
        CheckConstraint(
            "reservation_expires_at > claimed_at",
            name="ck_source_dispatch_claim_reservation_after_claim",
        ),
        CheckConstraint(
            "authorization_expires_at >= reservation_expires_at",
            name="ck_source_dispatch_claim_authorization_after_reservation",
        ),
        CheckConstraint(
            "published_at IS NULL OR published_at >= claimed_at",
            name="ck_source_dispatch_claim_published_after_claim",
        ),
        CheckConstraint(
            "consumed_at IS NULL OR consumed_at >= claimed_at",
            name="ck_source_dispatch_claim_consumed_after_claim",
        ),
        CheckConstraint(
            "released_at IS NULL OR released_at >= claimed_at",
            name="ck_source_dispatch_claim_released_after_claim",
        ),
        CheckConstraint(
            "length(dispatcher_id) > 0",
            name="ck_source_dispatch_claim_dispatcher_nonblank",
        ),
        CheckConstraint(
            "length(claim_token) > 0",
            name="ck_source_dispatch_claim_token_nonblank",
        ),
        Index("ix_source_dispatch_claims_authorization_expires_at", "authorization_expires_at"),
        Index("ix_source_dispatch_claims_reservation_expires_at", "reservation_expires_at"),
        Index("ix_source_dispatch_claims_rotation", "claimed_at", "source_id"),
    )


class TransactionalOutbox(Base, UUIDMixin):
    __tablename__ = "transactional_outbox"

    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    aggregate_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONType, nullable=False, server_default="{}", default=dict)
    status: Mapped[str] = mapped_column(String(30), nullable=False, server_default="pending", default="pending")
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0", default=0)
    locked_by: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), nullable=False)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc), nullable=False)

    __table_args__ = (
        CheckConstraint("status IN ('pending', 'processing', 'published', 'failed')", name="ck_outbox_status"),
        CheckConstraint("attempt_count >= 0", name="ck_outbox_attempt_count"),
        Index("ix_outbox_status_next_attempt", "status", "next_attempt_at"),
        Index("ix_outbox_aggregate_id", "aggregate_id"),
    )


class GeographicPlace(Base, UUIDMixin):
    __tablename__ = "geographic_places"

    identity_key: Mapped[str] = mapped_column(String(255), nullable=False)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    normalized_name: Mapped[str] = mapped_column(String(120), nullable=False)
    place_type: Mapped[str] = mapped_column(String(30), nullable=False)
    country_code: Mapped[str] = mapped_column(String(2), nullable=False)
    subdivision_code: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    parent_place_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True), ForeignKey("geographic_places.id", ondelete="RESTRICT"), nullable=True)
    latitude: Mapped[Optional[Decimal]] = mapped_column(Numeric(9, 6), nullable=True)
    longitude: Mapped[Optional[Decimal]] = mapped_column(Numeric(9, 6), nullable=True)
    geonames_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    population: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    is_curated: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc), nullable=False)

    parent = relationship("GeographicPlace", remote_side="GeographicPlace.id", back_populates="children")
    children = relationship("GeographicPlace", back_populates="parent")
    aliases = relationship("GeographicPlaceAlias", back_populates="place", cascade="all, delete-orphan")
    posting_locations = relationship("JobSourcePostingLocation", back_populates="place")
    region_memberships = relationship("GeographicRegionMembership", back_populates="place", cascade="all, delete-orphan")
    candidate_preferences = relationship("CandidateLocationPreference", back_populates="place", cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("identity_key", name="uq_geographic_places_identity_key"),
        UniqueConstraint("geonames_id", name="uq_geographic_places_geonames_id"),
        CheckConstraint("place_type IN ('country', 'subdivision', 'city', 'district')", name="ck_geographic_places_type"),
        CheckConstraint("population IS NULL OR population >= 0", name="ck_geographic_places_population_non_negative"),
        Index("ix_geographic_places_country_norm_name", "country_code", "normalized_name"),
        Index("ix_geographic_places_parent_id", "parent_place_id"),
    )

class GeographicPlaceAlias(Base, UUIDMixin):
    __tablename__ = "geographic_place_aliases"

    place_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("geographic_places.id", ondelete="CASCADE"), nullable=False)
    alias_name: Mapped[str] = mapped_column(String(120), nullable=False)
    normalized_alias: Mapped[str] = mapped_column(String(120), nullable=False)
    language_code: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    geonames_alternate_name_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    source: Mapped[str] = mapped_column(String(30), nullable=False, server_default=text("'geonames'"), default="geonames")
    is_preferred: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    is_short: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    is_colloquial: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    is_historic: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    valid_from: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    valid_to: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    is_curated: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)

    place = relationship("GeographicPlace", back_populates="aliases")

    __table_args__ = (
        UniqueConstraint("place_id", "normalized_alias", "language_code", name="uq_place_alias_norm_lang_code"),
        CheckConstraint("source IN ('geonames', 'iso', 'curated', 'legacy')", name="ck_place_alias_source"),
        Index(
            "ix_uq_place_alias_norm_null_lang",
            "place_id",
            "normalized_alias",
            unique=True,
            postgresql_where=text("language_code IS NULL"),
            sqlite_where=text("language_code IS NULL"),
        ),
        Index(
            "ix_uq_alias_geonames_alt_id",
            "geonames_alternate_name_id",
            unique=True,
            postgresql_where=text("geonames_alternate_name_id IS NOT NULL"),
            sqlite_where=text("geonames_alternate_name_id IS NOT NULL"),
        ),
        Index("ix_geographic_place_aliases_norm", "normalized_alias"),
    )

class GeographicRegion(Base, UUIDMixin):
    __tablename__ = "geographic_regions"

    country_code: Mapped[Optional[str]] = mapped_column(String(2), nullable=True)
    region_name: Mapped[str] = mapped_column(String(120), nullable=False)
    normalized_name: Mapped[str] = mapped_column(String(120), nullable=False)
    region_type: Mapped[str] = mapped_column(String(50), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc), nullable=False)

    memberships = relationship("GeographicRegionMembership", back_populates="region", cascade="all, delete-orphan")
    posting_locations = relationship("JobSourcePostingLocation",back_populates="region",)
    candidate_preferences = relationship("CandidateLocationPreference", back_populates="region", cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("country_code", "normalized_name", name="uq_geographic_region_country_name"),
        Index("ix_geographic_regions_norm_name", "normalized_name"),
        Index(
            "ix_uq_supranational_geographic_region_name",
            "normalized_name",
            unique=True,
            postgresql_where=text("country_code IS NULL"),
            sqlite_where=text("country_code IS NULL"),
        )
    )


class GeographicRegionMembership(Base, UUIDMixin):
    __tablename__ = "geographic_region_memberships"

    region_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("geographic_regions.id", ondelete="CASCADE"), nullable=False)
    place_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("geographic_places.id", ondelete="CASCADE"), nullable=False)

    region = relationship("GeographicRegion", back_populates="memberships")
    place = relationship("GeographicPlace", back_populates="region_memberships")

    __table_args__ = (
        UniqueConstraint("region_id", "place_id", name="uq_region_place_membership"),
        Index("ix_region_memberships_place_id", "place_id"),
    )


class JobSourcePostingLocation(Base, UUIDMixin):
    __tablename__ = "job_source_posting_locations"

    posting_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("job_source_postings.id", ondelete="CASCADE"), nullable=False)
    place_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True), ForeignKey("geographic_places.id", ondelete="RESTRICT"), nullable=True)
    region_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True),ForeignKey("geographic_regions.id", ondelete="RESTRICT"),nullable=True,)
    raw_text: Mapped[str] = mapped_column(Text, nullable=False)
    resolution_status: Mapped[str] = mapped_column(String(30), nullable=False, server_default="unresolved", default="unresolved")
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0", default=0)
    resolution_metadata: Mapped[dict] = mapped_column(JSONType,nullable=False,server_default="{}",default=dict,)
    posting = relationship("JobSourcePosting", back_populates="posting_locations")
    place = relationship("GeographicPlace", back_populates="posting_locations")
    region = relationship("GeographicRegion", back_populates="posting_locations")
    __table_args__ = (
        CheckConstraint(
            "resolution_status IN ('resolved', 'unresolved', 'ambiguous')",
            name="ck_posting_loc_resolution_status",
        ),
        CheckConstraint(
            "ordinal >= 0",
            name="ck_posting_loc_ordinal",
        ),
        CheckConstraint(
            "(resolution_status = 'resolved' AND "
            "((place_id IS NOT NULL AND region_id IS NULL) OR "
            "(place_id IS NULL AND region_id IS NOT NULL))) OR "
            "(resolution_status IN ('unresolved', 'ambiguous') "
            "AND place_id IS NULL AND region_id IS NULL)",
            name="ck_posting_loc_resolution_consistency",
        ),
        Index("ix_posting_locations_posting_id", "posting_id"),
        Index("ix_posting_locations_place_id", "place_id"),
        Index("ix_posting_locations_region_id", "region_id"),
    )


class JobSourcePostingRemoteEligibility(Base, UUIDMixin):
    __tablename__ = "job_source_posting_remote_eligibility"

    posting_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("job_source_postings.id", ondelete="CASCADE"), nullable=False)
    remote_type: Mapped[str] = mapped_column(String(30), nullable=False, server_default="unknown", default="unknown")
    scope_type: Mapped[str] = mapped_column(String(30), nullable=False, server_default="unknown", default="unknown")
    allowed_countries: Mapped[List[str]] = mapped_column(JSONType, nullable=False, server_default="[]", default=list)
    allowed_regions: Mapped[List[str]] = mapped_column(JSONType, nullable=False, server_default="[]", default=list)

    posting = relationship("JobSourcePosting", back_populates="remote_eligibility")

    __table_args__ = (
        UniqueConstraint("posting_id", name="uq_posting_remote_eligibility_posting_id"),
        CheckConstraint("remote_type IN ('onsite_only', 'hybrid', 'fully_remote', 'unknown')", name="ck_posting_remote_type"),
        CheckConstraint("scope_type IN ('none', 'worldwide', 'country_list', 'region_list', 'unknown')", name="ck_posting_remote_scope_type"),
    )


class CandidateLocationPreference(Base, UUIDMixin):
    __tablename__ = "candidate_location_preferences"

    profile_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("candidate_profiles.id", ondelete="CASCADE"), nullable=False)
    place_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True), ForeignKey("geographic_places.id", ondelete="CASCADE"), nullable=True)
    region_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True), ForeignKey("geographic_regions.id", ondelete="CASCADE"), nullable=True)
    is_worldwide: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="false", default=False)
    preference_type: Mapped[str] = mapped_column(String(20), nullable=False, server_default="include", default="include")
    work_mode: Mapped[str] = mapped_column(String(20), nullable=False, server_default="any", default="any")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc), nullable=False)

    profile = relationship("CandidateProfile", back_populates="location_preferences")
    place = relationship("GeographicPlace", back_populates="candidate_preferences")
    region = relationship("GeographicRegion", back_populates="candidate_preferences")

    __table_args__ = (
        CheckConstraint("preference_type IN ('include', 'exclude')", name="ck_cand_loc_pref_type"),
        CheckConstraint("work_mode IN ('onsite', 'hybrid', 'remote', 'any')", name="ck_cand_loc_pref_work_mode"),
        CheckConstraint(
            "((CASE WHEN place_id IS NOT NULL THEN 1 ELSE 0 END) + "
            "(CASE WHEN region_id IS NOT NULL THEN 1 ELSE 0 END) + "
            "(CASE WHEN is_worldwide IS TRUE THEN 1 ELSE 0 END)) = 1",
            name="ck_cand_loc_pref_single_target",
        ),
        Index("ix_cand_loc_prefs_profile_id", "profile_id"),
    )