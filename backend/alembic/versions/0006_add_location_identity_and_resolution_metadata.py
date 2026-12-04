"""Add location identity_key, is_curated flags, region_id, and resolution_metadata

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-04 00:00:00.000000
"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy import JSON
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0006"
down_revision: Union[str, None] = "0005"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

JSONType = JSON().with_variant(JSONB(), "postgresql")


def _backfill_identity_keys(bind) -> None:
    """Backfill existing geographic_places rows using portable SQL with strict precedence:
    1. Confirmed country -> country:<ISO_ALPHA2>
    2. Subdivisions -> legacy:place:<uuid> (unverified subdivisions take precedence over GeoNames IDs)
    3. GeoNames populated places -> geoname:<id>
    4. Unverified or unmatched legacy rows -> legacy:place:<existing_uuid>
    """
    bind.execute(
        sa.text(
            """
            UPDATE geographic_places
            SET identity_key = CASE
                WHEN place_type = 'country'
                     AND country_code IS NOT NULL
                     AND LENGTH(TRIM(country_code)) = 2
                THEN 'country:' || UPPER(TRIM(country_code))

                WHEN place_type = 'subdivision'
                THEN 'legacy:place:' || CAST(id AS VARCHAR)

                WHEN geonames_id IS NOT NULL
                THEN 'geoname:' || CAST(geonames_id AS VARCHAR)

                ELSE 'legacy:place:' || CAST(id AS VARCHAR)
            END
            WHERE identity_key IS NULL
            """
        )
    )


def _assert_no_duplicate_identity_keys(bind) -> None:
    """Preflight check: query geographic_places, detect actual duplicate identity_key values,
    and raise RuntimeError with diagnostic details if duplicates exist.
    """
    duplicate_keys = bind.execute(
        sa.text(
            """
            SELECT identity_key, COUNT(*) AS cnt
            FROM geographic_places
            GROUP BY identity_key
            HAVING COUNT(*) > 1
            """
        )
    ).fetchall()
    if duplicate_keys:
        dups_str = ", ".join([f"Key: {row[0]} (count={row[1]})" for row in duplicate_keys])
        raise RuntimeError(
            f"Migration 0006 preflight failed: Duplicate identity_key values detected in geographic_places: {dups_str}. "
            "Resolve duplicate geographic places before applying migration 0006."
        )


def upgrade() -> None:
    bind = op.get_bind()

    # 1. Add nullable identity_key
    op.add_column(
        "geographic_places",
        sa.Column("identity_key", sa.String(255), nullable=True),
    )
    # 2. Add is_curated to places and aliases
    op.add_column(
        "geographic_places",
        sa.Column("is_curated", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("is_curated", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )

    # 3. Call backfill helper
    _backfill_identity_keys(bind)

    # 4. Call duplicate preflight helper
    _assert_no_duplicate_identity_keys(bind)

    # 5. Alter identity_key to NOT NULL
    op.alter_column("geographic_places", "identity_key", nullable=False)

    # 6. Create the named unique constraint
    op.create_unique_constraint(
        "uq_geographic_places_identity_key",
        "geographic_places",
        ["identity_key"],
    )

    # 7. Add region_id, resolution_metadata, and update location consistency constraint
    op.add_column(
        "job_source_posting_locations",
        sa.Column(
            "region_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("geographic_regions.id", ondelete="RESTRICT"),
            nullable=True,
        ),
    )
    op.create_index(
        "ix_posting_locations_region_id",
        "job_source_posting_locations",
        ["region_id"],
    )
    op.add_column(
        "job_source_posting_locations",
        sa.Column(
            "resolution_metadata",
            JSONType,
            nullable=False,
            server_default="{}",
        ),
    )

    op.drop_constraint(
        "ck_posting_loc_resolution_place_consistency",
        "job_source_posting_locations",
        type_="check",
    )
    op.create_check_constraint(
        "ck_posting_loc_resolution_consistency",
        "job_source_posting_locations",
        "(resolution_status = 'resolved' AND ((place_id IS NOT NULL AND region_id IS NULL) OR (place_id IS NULL AND region_id IS NOT NULL))) OR "
        "(resolution_status IN ('unresolved', 'ambiguous') AND place_id IS NULL AND region_id IS NULL)",
    )


def downgrade() -> None:
    bind = op.get_bind()

    region_bound_rows = bind.execute(
        sa.text("SELECT id, posting_id, region_id FROM job_source_posting_locations WHERE region_id IS NOT NULL")
    ).fetchall()
    if region_bound_rows:
        raise RuntimeError(
            f"Downgrade preflight failed: Found {len(region_bound_rows)} job_source_posting_locations rows referencing region_id. "
            "Cannot restore legacy place-only consistency constraint without data loss."
        )

    op.drop_constraint(
        "ck_posting_loc_resolution_consistency",
        "job_source_posting_locations",
        type_="check",
    )
    op.create_check_constraint(
        "ck_posting_loc_resolution_place_consistency",
        "job_source_posting_locations",
        "(resolution_status = 'resolved' AND place_id IS NOT NULL) OR "
        "(resolution_status IN ('unresolved', 'ambiguous') AND place_id IS NULL)",
    )

    op.drop_column("job_source_posting_locations", "resolution_metadata")
    op.drop_index("ix_posting_locations_region_id", table_name="job_source_posting_locations")
    op.drop_column("job_source_posting_locations", "region_id")

    op.drop_column("geographic_place_aliases", "is_curated")

    op.drop_constraint("uq_geographic_places_identity_key", "geographic_places", type_="unique")
    op.drop_column("geographic_places", "is_curated")
    op.drop_column("geographic_places", "identity_key")