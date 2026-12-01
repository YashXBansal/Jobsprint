import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional
from sqlalchemy import String, Text, Integer, Numeric, Boolean, ForeignKey, UniqueConstraint, CheckConstraint, Index, DateTime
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
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    failure_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    postings = relationship("JobSourcePosting", back_populates="source", passive_deletes="all")
    discovery_runs = relationship("DiscoveryRun", back_populates="source", passive_deletes="all")

    __table_args__ = (
        UniqueConstraint("ats_provider", "board_identifier", name="uq_job_source_provider_board"),
        CheckConstraint("failure_count >= 0", name="ck_job_sources_failure_count"),
        Index("ix_job_sources_active", "is_active"),
        Index("ix_job_sources_company_name", "company_name"),
        Index("ix_job_sources_ats_provider", "ats_provider"),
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
        CheckConstraint("min_experience_years IS NULL OR max_experience_years IS NULL OR min_experience_years <= max_experience_years",name="ck_jobs_min_max_experience"),
        CheckConstraint("salary_min IS NULL OR salary_max IS NULL OR salary_min <= salary_max",name="ck_jobs_min_max_salary"),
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
    source_url: Mapped[str] = mapped_column(String(512), nullable=False)
    apply_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    canonical_url: Mapped[str] = mapped_column(String(512), nullable=False)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    last_verified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    closed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    raw_payload: Mapped[dict] = mapped_column(JSONType, nullable=False, default=dict)

    job = relationship("Job", back_populates="postings")
    source = relationship("JobSource", back_populates="postings")

    __table_args__ = (
        UniqueConstraint("source_id", "external_job_id", name="uq_posting_source_external_id"),
        UniqueConstraint("source_id", "canonical_url", name="uq_posting_source_canonical_url"),
        Index("ix_postings_job_id", "job_id"),
        Index("ix_postings_canonical_url", "canonical_url"),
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
        CheckConstraint("status IN ('running', 'completed', 'failed', 'partial')", name="ck_discovery_runs_status"),
        CheckConstraint("fetched_count >= 0", name="ck_discovery_runs_fetched_count"),
        CheckConstraint("inserted_count >= 0", name="ck_discovery_runs_inserted_count"),
        CheckConstraint("updated_count >= 0", name="ck_discovery_runs_updated_count"),
        CheckConstraint("skipped_count >= 0", name="ck_discovery_runs_skipped_count"),
        CheckConstraint("failed_count >= 0", name="ck_discovery_runs_failed_count"),
        Index("ix_discovery_runs_batch_id", "batch_id"),
        Index("ix_discovery_runs_source_id", "source_id"),
    )