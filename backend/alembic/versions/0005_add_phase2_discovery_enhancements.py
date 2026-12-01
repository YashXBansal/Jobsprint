"""Add Phase 2.4 discovery enhancements: leases, outbox, global locations, snapshots, and constraints

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-01 00:00:00.000000
"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy import JSON
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0005"
down_revision: Union[str, None] = "0004"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

JSONType = JSON().with_variant(JSONB(), "postgresql")


def upgrade() -> None:
    bind = op.get_bind()

    # 1. Migration Preflight Validation: job_sources NULL identifiers check
    null_identifiers = bind.execute(
        sa.text("SELECT id, company_name, ats_provider FROM job_sources WHERE board_identifier IS NULL AND careers_url IS NULL")
    ).fetchall()
    if null_identifiers:
        records_str = ", ".join([f"ID: {r[0]} (Company: {r[1]}, Provider: {r[2]})" for r in null_identifiers])
        raise RuntimeError(
            f"Migration preflight failed: Found job_sources records where both board_identifier and careers_url are NULL: {records_str}. "
            "Resolve these records by supplying a board identifier or careers URL before running migration 0005."
        )

    # Add api_region with server_default
    op.add_column(
        "job_sources",
        sa.Column("api_region", sa.String(20), nullable=False, server_default="global"),
    )

    # Migration Preflight Validation: Regional duplicate check for manual sources
    duplicates = bind.execute(
        sa.text(
            """
            SELECT ats_provider, api_region, careers_url, COUNT(*) as cnt
            FROM job_sources
            WHERE board_identifier IS NULL AND careers_url IS NOT NULL
            GROUP BY ats_provider, api_region, careers_url
            HAVING COUNT(*) > 1
            """
        )
    ).fetchall()
    if duplicates:
        dups_str = ", ".join([f"Provider: {d[0]}, Region: {d[1]}, URL: {d[2]} (Count: {d[3]})" for d in duplicates])
        raise RuntimeError(
            f"Migration preflight failed: Duplicate job_sources found for (ats_provider, api_region, careers_url) with NULL board_identifier: {dups_str}. "
            "Resolve these duplicates before running migration 0005."
        )

    # Apply constraints and indexes to job_sources
    op.drop_constraint("uq_job_source_provider_board", "job_sources", type_="unique")
    op.create_unique_constraint(
        "uq_job_source_provider_region_board",
        "job_sources",
        ["ats_provider", "api_region", "board_identifier"],
    )
    op.create_check_constraint(
        "ck_job_source_identifier_or_url",
        "job_sources",
        "board_identifier IS NOT NULL OR careers_url IS NOT NULL",
    )
    op.create_index(
        "ix_uq_job_source_manual_careers_url",
        "job_sources",
        ["ats_provider", "api_region", "careers_url"],
        unique=True,
        postgresql_where=sa.text("board_identifier IS NULL AND careers_url IS NOT NULL"),
    )

    # 2. job_source_postings: requisition_id, normalized_snapshot, content_hash_version + Backfill
    op.add_column(
        "job_source_postings",
        sa.Column("requisition_id", sa.String(120), nullable=True),
    )
    op.add_column(
        "job_source_postings",
        sa.Column("normalized_snapshot", JSONType, nullable=False, server_default="{}"),
    )
    op.add_column(
        "job_source_postings",
        sa.Column("content_hash_version", sa.String(20), nullable=False, server_default="legacy"),
    )
    op.create_index("ix_postings_requisition_id", "job_source_postings", ["requisition_id"])

    # Complete v1 snapshot backfill
    op.execute(
        sa.text(
            """
            UPDATE job_source_postings AS p
            SET 
                normalized_snapshot = jsonb_build_object(
                    'schema_version', 'v1',
                    'company_name', j.company_name,
                    'title', j.title,
                    'normalized_title', j.normalized_title,
                    'source_url', p.source_url,
                    'canonical_url', p.canonical_url,
                    'apply_url', p.apply_url,
                    'description_html', j.description_html,
                    'description_text', j.description_text,
                    'location_raw', j.location_raw,
                    'location_normalized', j.location_normalized,
                    'employment_type', COALESCE(j.employment_type, 'unknown'),
                    'workplace_type', COALESCE(j.workplace_type, 'unknown'),
                    'experience_text', j.experience_text,
                    'min_experience_years', j.min_experience_years,
                    'max_experience_years', j.max_experience_years,
                    'salary_min', j.salary_min,
                    'salary_max', j.salary_max,
                    'salary_currency', j.salary_currency,
                    'salary_period', j.salary_period,
                    'published_at', p.published_at,
                    'requisition_id', p.requisition_id,
                    'is_prospect', NULL,
                    'structured_locations', CASE 
                        WHEN j.location_raw IS NOT NULL AND j.location_raw != '' THEN 
                            jsonb_build_array(jsonb_build_object('place_id', NULL, 'raw_text', j.location_raw, 'resolution_status', 'unresolved'))
                        ELSE '[]'::jsonb
                    END,
                    'remote_eligibility', jsonb_build_object(
                        'remote_type', 'unknown',
                        'scope_type', 'unknown',
                        'allowed_countries', '[]'::jsonb,
                        'allowed_regions', '[]'::jsonb
                    )
                ),
                content_hash_version = 'legacy'
            FROM jobs AS j
            WHERE p.job_id = j.id
            """
        )
    )

    # 3. discovery_runs: preflight check for (batch_id, source_id) duplicates, then apply constraints
    run_duplicates = bind.execute(
        sa.text(
            """
            SELECT batch_id, source_id, COUNT(*) as cnt
            FROM discovery_runs
            GROUP BY batch_id, source_id
            HAVING COUNT(*) > 1
            """
        )
    ).fetchall()
    if run_duplicates:
        run_dups_str = ", ".join([f"Batch ID: {d[0]}, Source ID: {d[1]} (Count: {d[2]})" for d in run_duplicates])
        raise RuntimeError(
            f"Migration preflight failed: Duplicate discovery_runs found for (batch_id, source_id): {run_dups_str}. "
            "Resolve these duplicate run records before running migration 0005."
        )

    op.drop_constraint("ck_discovery_runs_status", "discovery_runs", type_="check")
    op.create_check_constraint(
        "ck_discovery_runs_status",
        "discovery_runs",
        "status IN ('queued', 'running', 'completed', 'failed', 'partial')",
    )
    op.create_unique_constraint(
        "uq_discovery_run_batch_source",
        "discovery_runs",
        ["batch_id", "source_id"],
    )

    # 4. source_execution_leases & transactional_outbox
    op.create_table(
        "source_execution_leases",
        sa.Column("source_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("job_sources.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("worker_id", sa.String(128), nullable=True),
        sa.Column("lease_token", sa.String(128), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("fencing_version", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("fencing_version >= 0", name="ck_source_lease_fencing_non_negative"),
        sa.CheckConstraint(
            "(worker_id IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL AND heartbeat_at IS NULL) OR "
            "(worker_id IS NOT NULL AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL AND heartbeat_at IS NOT NULL)",
            name="ck_source_lease_state",
        ),
    )
    op.create_index("ix_source_execution_leases_expires_at", "source_execution_leases", ["lease_expires_at"])

    op.create_table(
        "transactional_outbox",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("payload", JSONType, nullable=False, server_default="{}"),
        sa.Column("status", sa.String(30), nullable=False, server_default="pending"),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("locked_by", sa.String(128), nullable=True),
        sa.Column("locked_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("status IN ('pending', 'processing', 'published', 'failed')", name="ck_outbox_status"),
        sa.CheckConstraint("attempt_count >= 0", name="ck_outbox_attempt_count"),
    )
    op.create_index("ix_outbox_status_next_attempt", "transactional_outbox", ["status", "next_attempt_at"])
    op.create_index("ix_outbox_aggregate_id", "transactional_outbox", ["aggregate_id"])

    # 5. Geographic schema & posting locations (Text raw_text, with updated_at on geographic_regions)
    op.create_table(
        "geographic_places",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("name", sa.String(120), nullable=False),
        sa.Column("normalized_name", sa.String(120), nullable=False),
        sa.Column("place_type", sa.String(30), nullable=False),
        sa.Column("country_code", sa.String(2), nullable=False),
        sa.Column("subdivision_code", sa.String(10), nullable=True),
        sa.Column("parent_place_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("geographic_places.id", ondelete="RESTRICT"), nullable=True),
        sa.Column("latitude", sa.Numeric(9, 6), nullable=True),
        sa.Column("longitude", sa.Numeric(9, 6), nullable=True),
        sa.Column("geonames_id", sa.Integer(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("geonames_id", name="uq_geographic_places_geonames_id"),
        sa.CheckConstraint("place_type IN ('country', 'subdivision', 'city', 'district')", name="ck_geographic_places_type"),
    )
    op.create_index("ix_geographic_places_country_norm_name", "geographic_places", ["country_code", "normalized_name"])
    op.create_index("ix_geographic_places_parent_id", "geographic_places", ["parent_place_id"])

    op.create_table(
        "geographic_place_aliases",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("place_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("geographic_places.id", ondelete="CASCADE"), nullable=False),
        sa.Column("alias_name", sa.String(120), nullable=False),
        sa.Column("normalized_alias", sa.String(120), nullable=False),
        sa.Column("language_code", sa.String(10), nullable=True),
        sa.UniqueConstraint("place_id", "normalized_alias", name="uq_place_alias_normalized"),
    )
    op.create_index("ix_geographic_place_aliases_norm", "geographic_place_aliases", ["normalized_alias"])

    op.create_table(
        "geographic_regions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("country_code", sa.String(2), nullable=True),
        sa.Column("region_name", sa.String(120), nullable=False),
        sa.Column("normalized_name", sa.String(120), nullable=False),
        sa.Column("region_type", sa.String(50), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("country_code", "normalized_name", name="uq_geographic_region_country_name"),
    )
    op.create_index("ix_geographic_regions_norm_name", "geographic_regions", ["normalized_name"])
    op.create_index(
        "ix_uq_supranational_geographic_region_name",
        "geographic_regions",
        ["normalized_name"],
        unique=True,
        postgresql_where=sa.text("country_code IS NULL"),
    )

    op.create_table(
        "geographic_region_memberships",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("region_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("geographic_regions.id", ondelete="CASCADE"), nullable=False),
        sa.Column("place_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("geographic_places.id", ondelete="CASCADE"), nullable=False),
        sa.UniqueConstraint("region_id", "place_id", name="uq_region_place_membership"),
    )
    op.create_index("ix_region_memberships_place_id", "geographic_region_memberships", ["place_id"])

    # job_source_posting_locations with Text raw_text
    op.create_table(
        "job_source_posting_locations",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("posting_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("job_source_postings.id", ondelete="CASCADE"), nullable=False),
        sa.Column("place_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("geographic_places.id", ondelete="RESTRICT"), nullable=True),
        sa.Column("raw_text", sa.Text(), nullable=False),
        sa.Column("resolution_status", sa.String(30), nullable=False, server_default="unresolved"),
        sa.Column("ordinal", sa.Integer(), nullable=False, server_default="0"),
        sa.CheckConstraint("resolution_status IN ('resolved', 'unresolved', 'ambiguous')", name="ck_posting_loc_resolution_status"),
        sa.CheckConstraint("ordinal >= 0", name="ck_posting_loc_ordinal"),
        sa.CheckConstraint(
            "(resolution_status = 'resolved' AND place_id IS NOT NULL) OR "
            "(resolution_status IN ('unresolved', 'ambiguous') AND place_id IS NULL)",
            name="ck_posting_loc_resolution_place_consistency",
        ),
    )
    op.create_index("ix_posting_locations_posting_id", "job_source_posting_locations", ["posting_id"])
    op.create_index("ix_posting_locations_place_id", "job_source_posting_locations", ["place_id"])

    op.execute(
        sa.text(
            """
            INSERT INTO job_source_posting_locations (id, posting_id, place_id, raw_text, resolution_status, ordinal)
            SELECT gen_random_uuid(), p.id, NULL, j.location_raw, 'unresolved', 0
            FROM job_source_postings AS p
            JOIN jobs AS j ON p.job_id = j.id
            WHERE j.location_raw IS NOT NULL AND j.location_raw != ''
            """
        )
    )

    op.create_table(
        "job_source_posting_remote_eligibility",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("posting_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("job_source_postings.id", ondelete="CASCADE"), nullable=False),
        sa.Column("remote_type", sa.String(30), nullable=False, server_default="unknown"),
        sa.Column("scope_type", sa.String(30), nullable=False, server_default="unknown"),
        sa.Column("allowed_countries", JSONType, nullable=False, server_default="[]"),
        sa.Column("allowed_regions", JSONType, nullable=False, server_default="[]"),
        sa.UniqueConstraint("posting_id", name="uq_posting_remote_eligibility_posting_id"),
        sa.CheckConstraint("remote_type IN ('onsite_only', 'hybrid', 'fully_remote', 'unknown')", name="ck_posting_remote_type"),
        sa.CheckConstraint("scope_type IN ('none', 'worldwide', 'country_list', 'region_list', 'unknown')", name="ck_posting_remote_scope_type"),
    )

    op.execute(
        sa.text(
            """
            INSERT INTO job_source_posting_remote_eligibility (id, posting_id, remote_type, scope_type, allowed_countries, allowed_regions)
            SELECT gen_random_uuid(), p.id, 'unknown', 'unknown', '[]'::jsonb, '[]'::jsonb
            FROM job_source_postings AS p
            """
        )
    )

    # 6. Candidate Location Preferences
    op.create_table(
        "candidate_location_preferences",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("profile_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("candidate_profiles.id", ondelete="CASCADE"), nullable=False),
        sa.Column("place_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("geographic_places.id", ondelete="CASCADE"), nullable=True),
        sa.Column("region_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("geographic_regions.id", ondelete="CASCADE"), nullable=True),
        sa.Column("is_worldwide", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("preference_type", sa.String(20), nullable=False, server_default="include"),
        sa.Column("work_mode", sa.String(20), nullable=False, server_default="any"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("preference_type IN ('include', 'exclude')", name="ck_cand_loc_pref_type"),
        sa.CheckConstraint("work_mode IN ('onsite', 'hybrid', 'remote', 'any')", name="ck_cand_loc_pref_work_mode"),
        sa.CheckConstraint(
            "((CASE WHEN place_id IS NOT NULL THEN 1 ELSE 0 END) + "
            "(CASE WHEN region_id IS NOT NULL THEN 1 ELSE 0 END) + "
            "(CASE WHEN is_worldwide IS TRUE THEN 1 ELSE 0 END)) = 1",
            name="ck_candidate_loc_pref_single_target",
        ),
    )
    op.create_index("ix_cand_loc_prefs_profile_id", "candidate_location_preferences", ["profile_id"])


def downgrade() -> None:
    bind = op.get_bind()

    # Downgrade Preflight Safety Checks
    region_conflicts = bind.execute(
        sa.text(
            """
            SELECT ats_provider, board_identifier, COUNT(DISTINCT api_region) as region_cnt
            FROM job_sources
            WHERE board_identifier IS NOT NULL
            GROUP BY ats_provider, board_identifier
            HAVING COUNT(DISTINCT api_region) > 1
            """
        )
    ).fetchall()
    if region_conflicts:
        conflicts_str = ", ".join([f"Provider: {c[0]}, Board: {c[1]} (Regions: {c[2]})" for c in region_conflicts])
        raise RuntimeError(
            f"Downgrade preflight failed: Found job_sources records with the same board_identifier across multiple api_regions: {conflicts_str}. "
            "Cannot restore legacy uq_job_source_provider_board constraint while regional duplicates exist."
        )

    queued_runs = bind.execute(
        sa.text("SELECT id, batch_id, source_id FROM discovery_runs WHERE status = 'queued'")
    ).fetchall()
    if queued_runs:
        runs_str = ", ".join([f"ID: {r[0]} (Batch: {r[1]})" for r in queued_runs])
        raise RuntimeError(
            f"Downgrade preflight failed: Found discovery_runs with status='queued': {runs_str}. "
            "Cannot restore legacy status check constraint while 'queued' runs exist."
        )

    op.drop_index("ix_cand_loc_prefs_profile_id", table_name="candidate_location_preferences")
    op.drop_table("candidate_location_preferences")
    op.drop_table("job_source_posting_remote_eligibility")
    op.drop_index("ix_posting_locations_place_id", table_name="job_source_posting_locations")
    op.drop_index("ix_posting_locations_posting_id", table_name="job_source_posting_locations")
    op.drop_table("job_source_posting_locations")
    op.drop_index("ix_region_memberships_place_id", table_name="geographic_region_memberships")
    op.drop_table("geographic_region_memberships")
    op.drop_index("ix_uq_supranational_geographic_region_name", table_name="geographic_regions")
    op.drop_index("ix_geographic_regions_norm_name", table_name="geographic_regions")
    op.drop_table("geographic_regions")
    op.drop_index("ix_geographic_place_aliases_norm", table_name="geographic_place_aliases")
    op.drop_table("geographic_place_aliases")
    op.drop_index("ix_geographic_places_parent_id", table_name="geographic_places")
    op.drop_index("ix_geographic_places_country_norm_name", table_name="geographic_places")
    op.drop_table("geographic_places")
    op.drop_index("ix_outbox_aggregate_id", table_name="transactional_outbox")
    op.drop_index("ix_outbox_status_next_attempt", table_name="transactional_outbox")
    op.drop_table("transactional_outbox")
    op.drop_index("ix_source_execution_leases_expires_at", table_name="source_execution_leases")
    op.drop_table("source_execution_leases")

    op.drop_constraint("uq_discovery_run_batch_source", "discovery_runs", type_="unique")
    op.drop_constraint("ck_discovery_runs_status", "discovery_runs", type_="check")
    op.create_check_constraint(
        "ck_discovery_runs_status",
        "discovery_runs",
        "status IN ('running', 'completed', 'failed', 'partial')",
    )

    op.drop_index("ix_postings_requisition_id", table_name="job_source_postings")
    op.drop_column("job_source_postings", "content_hash_version")
    op.drop_column("job_source_postings", "normalized_snapshot")
    op.drop_column("job_source_postings", "requisition_id")

    op.drop_index("ix_uq_job_source_manual_careers_url", table_name="job_sources")
    op.drop_constraint("ck_job_source_identifier_or_url", "job_sources", type_="check")
    op.drop_constraint("uq_job_source_provider_region_board", "job_sources", type_="unique")
    op.create_unique_constraint(
        "uq_job_source_provider_board",
        "job_sources",
        ["ats_provider", "board_identifier"],
    )
    op.drop_column("job_sources", "api_region")