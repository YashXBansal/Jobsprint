"""Add Phase 2 job discovery tables (job_sources, jobs, job_source_postings, job_skills, discovery_runs)

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-01 00:00:00.000000
"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from app.models.types import JSONType

revision: str = "0003"
down_revision: Union[str, None] = "0002"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. job_sources
    op.create_table(
        "job_sources",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("company_name", sa.String(255), nullable=False),
        sa.Column("ats_provider", sa.String(50), nullable=False),
        sa.Column("board_identifier", sa.String(120), nullable=True),
        sa.Column("careers_url", sa.String(512), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("last_checked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_success_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("failure_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("ats_provider", "board_identifier", name="uq_job_source_provider_board"),
        sa.CheckConstraint("failure_count >= 0", name="ck_job_sources_failure_count"),
    )
    op.create_index("ix_job_sources_active", "job_sources", ["is_active"])
    op.create_index("ix_job_sources_company_name", "job_sources", ["company_name"])
    op.create_index("ix_job_sources_ats_provider", "job_sources", ["ats_provider"])

    # 2. jobs (canonical)
    op.create_table(
        "jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("company_name", sa.String(255), nullable=False),
        sa.Column("title", sa.String(255), nullable=False),
        sa.Column("normalized_title", sa.String(255), nullable=False),
        sa.Column("description_html", sa.Text(), nullable=True),
        sa.Column("description_text", sa.Text(), nullable=True),
        sa.Column("location_raw", sa.String(255), nullable=True),
        sa.Column("location_normalized", sa.String(120), nullable=True),
        sa.Column("employment_type", sa.String(50), nullable=True),
        sa.Column("workplace_type", sa.String(50), nullable=True),
        sa.Column("experience_text", sa.String(120), nullable=True),
        sa.Column("min_experience_years", sa.Numeric(4, 1), nullable=True),
        sa.Column("max_experience_years", sa.Numeric(4, 1), nullable=True),
        sa.Column("salary_min", sa.Numeric(12, 2), nullable=True),
        sa.Column("salary_max", sa.Numeric(12, 2), nullable=True),
        sa.Column("salary_currency", sa.String(10), nullable=True),
        sa.Column("salary_period", sa.String(20), nullable=True),
        sa.Column("dedupe_key", sa.String(128), nullable=False),
        sa.Column("entry_level_classification", sa.String(50), nullable=False, server_default="unknown"),
        sa.Column("entry_level_reason", sa.Text(), nullable=True),
        sa.Column("entry_level_confidence", sa.Numeric(3, 2), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("min_experience_years IS NULL OR max_experience_years IS NULL OR min_experience_years <= max_experience_years", name="ck_jobs_min_max_experience"),
        sa.CheckConstraint("salary_min IS NULL OR salary_max IS NULL OR salary_min <= salary_max", name="ck_jobs_min_max_salary"),
        sa.CheckConstraint("entry_level_confidence IS NULL OR (entry_level_confidence >= 0 AND entry_level_confidence <= 1)", name="ck_jobs_entry_level_confidence"),
        sa.CheckConstraint("employment_type IS NULL OR employment_type IN ('full_time', 'part_time', 'contract', 'internship', 'apprenticeship', 'temporary', 'unknown')", name="ck_jobs_employment_type"),
        sa.CheckConstraint("workplace_type IS NULL OR workplace_type IN ('onsite', 'hybrid', 'remote', 'unknown')", name="ck_jobs_workplace_type"),
        sa.CheckConstraint("entry_level_classification IN ('likely_entry_level', 'not_entry_level', 'unknown', 'needs_review')", name="ck_jobs_entry_level_classification"),
    )
    op.create_index("ix_jobs_company_name", "jobs", ["company_name"])
    op.create_index("ix_jobs_normalized_title", "jobs", ["normalized_title"])
    op.create_index("ix_jobs_location_normalized", "jobs", ["location_normalized"])
    op.create_index("ix_jobs_entry_level_classification", "jobs", ["entry_level_classification"])
    op.create_index("ix_jobs_dedupe_key", "jobs", ["dedupe_key"])

    # 3. job_source_postings
    op.create_table(
        "job_source_postings",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("job_sources.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("external_job_id", sa.String(120), nullable=True),
        sa.Column("source_url", sa.String(512), nullable=False),
        sa.Column("apply_url", sa.String(512), nullable=True),
        sa.Column("canonical_url", sa.String(512), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("last_verified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("closed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("raw_payload", JSONType, nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("source_id", "external_job_id", name="uq_posting_source_external_id"),
        sa.UniqueConstraint("source_id", "canonical_url", name="uq_posting_source_canonical_url"),
    )
    op.create_index("ix_postings_job_id", "job_source_postings", ["job_id"])
    op.create_index("ix_postings_canonical_url", "job_source_postings", ["canonical_url"])

    # 4. job_skills
    op.create_table(
        "job_skills",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False),
        sa.Column("skill_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("skills.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("requirement_type", sa.String(30), nullable=False, server_default="required"),
        sa.Column("confidence", sa.Numeric(3, 2), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("job_id", "skill_id", name="uq_job_skill_pair"),
        sa.CheckConstraint("requirement_type IN ('required', 'preferred')", name="ck_job_skills_requirement_type"),
        sa.CheckConstraint("confidence IS NULL OR (confidence >= 0 AND confidence <= 1)", name="ck_job_skills_confidence"),
    )
    op.create_index("ix_job_skills_job_id", "job_skills", ["job_id"])
    op.create_index("ix_job_skills_skill_id", "job_skills", ["skill_id"])

    # 5. discovery_runs
    op.create_table(
        "discovery_runs",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("job_sources.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("status", sa.String(30), nullable=False, server_default="running"),
        sa.Column("started_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("fetched_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("inserted_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("updated_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("skipped_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("execution_metadata", JSONType, nullable=False, server_default="{}"),
        sa.CheckConstraint("status IN ('running', 'completed', 'failed', 'partial')", name="ck_discovery_runs_status"),
        sa.CheckConstraint("fetched_count >= 0", name="ck_discovery_runs_fetched_count"),
        sa.CheckConstraint("inserted_count >= 0", name="ck_discovery_runs_inserted_count"),
        sa.CheckConstraint("updated_count >= 0", name="ck_discovery_runs_updated_count"),
        sa.CheckConstraint("skipped_count >= 0", name="ck_discovery_runs_skipped_count"),
        sa.CheckConstraint("failed_count >= 0", name="ck_discovery_runs_failed_count"),
    )
    op.create_index("ix_discovery_runs_batch_id", "discovery_runs", ["batch_id"])
    op.create_index("ix_discovery_runs_source_id", "discovery_runs", ["source_id"])


def downgrade() -> None:
    op.drop_index("ix_discovery_runs_source_id", table_name="discovery_runs")
    op.drop_index("ix_discovery_runs_batch_id", table_name="discovery_runs")
    op.drop_table("discovery_runs")
    op.drop_index("ix_job_skills_skill_id", table_name="job_skills")
    op.drop_index("ix_job_skills_job_id", table_name="job_skills")
    op.drop_table("job_skills")
    op.drop_index("ix_postings_canonical_url", table_name="job_source_postings")
    op.drop_index("ix_postings_job_id", table_name="job_source_postings")
    op.drop_table("job_source_postings")
    op.drop_index("ix_jobs_dedupe_key", table_name="jobs")
    op.drop_index("ix_jobs_entry_level_classification", table_name="jobs")
    op.drop_index("ix_jobs_location_normalized", table_name="jobs")
    op.drop_index("ix_jobs_normalized_title", table_name="jobs")
    op.drop_index("ix_jobs_company_name", table_name="jobs")
    op.drop_table("jobs")
    op.drop_index("ix_job_sources_ats_provider", table_name="job_sources")
    op.drop_index("ix_job_sources_company_name", table_name="job_sources")
    op.drop_index("ix_job_sources_active", table_name="job_sources")
    op.drop_table("job_sources")