"""Add population to geographic_places and extend geographic_place_aliases with provenance and flags

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-04 00:00:00.000000
"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0007"
down_revision: Union[str, None] = "0006"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _backfill_alias_sources(bind) -> None:
    """Backfill existing geographic_place_aliases rows with 'legacy' provenance where source is NULL."""
    bind.execute(
        sa.text("UPDATE geographic_place_aliases SET source = 'legacy' WHERE source IS NULL")
    )


def _assert_downgrade_safe(bind) -> None:
    """Preflight safety checks before executing downgrade DDL:
    A. Abort if any geographic_places.population IS NOT NULL.
    B. Abort if rich GeoNames metadata or non-legacy provenance exists in aliases.
    C. Abort if conflicting multi-language aliases exist that violate legacy uniqueness.
    """
    # A. Population check
    pop_check = bind.execute(
        sa.text("SELECT COUNT(*) FROM geographic_places WHERE population IS NOT NULL")
    ).scalar()
    if pop_check and pop_check > 0:
        raise RuntimeError(
            f"Downgrade preflight failed: Found {pop_check} geographic_places rows with populated population figures. "
            "Downgrading migration 0007 would result in population data loss."
        )

    # B. Alias provenance and rich metadata check (using portable IS TRUE predicate)
    meta_check = bind.execute(
        sa.text(
            """
            SELECT COUNT(*) FROM geographic_place_aliases
            WHERE geonames_alternate_name_id IS NOT NULL
               OR source != 'legacy'
               OR is_preferred IS TRUE
               OR is_short IS TRUE
               OR is_colloquial IS TRUE
               OR is_historic IS TRUE
               OR valid_from IS NOT NULL
               OR valid_to IS NOT NULL
            """
        )
    ).scalar()
    if meta_check and meta_check > 0:
        raise RuntimeError(
            f"Downgrade preflight failed: Found {meta_check} geographic_place_aliases rows with rich metadata or non-legacy provenance. "
            "Downgrading would destroy provenance and alternate name flags."
        )

    # C. Legacy uniqueness collision check (collisions across different language codes)
    duplicates = bind.execute(
        sa.text(
            """
            SELECT place_id, normalized_alias, COUNT(*) AS cnt
            FROM geographic_place_aliases
            GROUP BY place_id, normalized_alias
            HAVING COUNT(*) > 1
            """
        )
    ).fetchall()
    if duplicates:
        dups_str = ", ".join([f"Place: {row[0]}, Alias: {row[1]} (count={row[2]})" for row in duplicates])
        raise RuntimeError(
            f"Downgrade preflight failed: Cannot restore legacy uq_place_alias_normalized constraint because "
            f"conflicting multi-language aliases exist for: {dups_str}. Removing language differentiation "
            "would violate legacy uniqueness."
        )


def upgrade() -> None:
    bind = op.get_bind()

    # 1. GeographicPlace: add population and non-negative check constraint
    op.add_column(
        "geographic_places",
        sa.Column("population", sa.BigInteger(), nullable=True),
    )
    op.create_check_constraint(
        "ck_geographic_places_population_non_negative",
        "geographic_places",
        "population IS NULL OR population >= 0",
    )

    # 2. GeographicPlaceAlias: add metadata & provenance columns
    op.add_column(
        "geographic_place_aliases",
        sa.Column("geonames_alternate_name_id", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("source", sa.String(30), nullable=True),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("is_preferred", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("is_short", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("is_colloquial", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("is_historic", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("valid_from", sa.String(20), nullable=True),
    )
    op.add_column(
        "geographic_place_aliases",
        sa.Column("valid_to", sa.String(20), nullable=True),
    )

    # 3. Call alias source backfill helper
    _backfill_alias_sources(bind)

    # 4. Alter source to NOT NULL with explicit SQL literal server default 'geonames' and add source check constraint
    op.alter_column("geographic_place_aliases", "source", nullable=False, server_default=sa.text("'geonames'"))
    op.create_check_constraint(
        "ck_place_alias_source",
        "geographic_place_aliases",
        "source IN ('geonames', 'iso', 'curated', 'legacy')",
    )

    # 5. Replace legacy unique constraint with language-aware uniqueness and alternate_name_id index
    op.drop_constraint("uq_place_alias_normalized", "geographic_place_aliases", type_="unique")

    op.create_unique_constraint(
        "uq_place_alias_norm_lang_code",
        "geographic_place_aliases",
        ["place_id", "normalized_alias", "language_code"],
    )
    op.create_index(
        "ix_uq_place_alias_norm_null_lang",
        "geographic_place_aliases",
        ["place_id", "normalized_alias"],
        unique=True,
        postgresql_where=sa.text("language_code IS NULL"),
        sqlite_where=sa.text("language_code IS NULL"),
    )
    op.create_index(
        "ix_uq_alias_geonames_alt_id",
        "geographic_place_aliases",
        ["geonames_alternate_name_id"],
        unique=True,
        postgresql_where=sa.text("geonames_alternate_name_id IS NOT NULL"),
        sqlite_where=sa.text("geonames_alternate_name_id IS NOT NULL"),
    )


def downgrade() -> None:
    bind = op.get_bind()

    # Invoke downgrade preflight safety helper FIRST before any DDL
    _assert_downgrade_safe(bind)

    op.drop_index("ix_uq_alias_geonames_alt_id", table_name="geographic_place_aliases")
    op.drop_index("ix_uq_place_alias_norm_null_lang", table_name="geographic_place_aliases")
    op.drop_constraint("uq_place_alias_norm_lang_code", "geographic_place_aliases", type_="unique")
    op.drop_constraint("ck_place_alias_source", "geographic_place_aliases", type_="check")

    # Restore legacy unique constraint
    op.create_unique_constraint(
        "uq_place_alias_normalized",
        "geographic_place_aliases",
        ["place_id", "normalized_alias"],
    )

    op.drop_column("geographic_place_aliases", "valid_to")
    op.drop_column("geographic_place_aliases", "valid_from")
    op.drop_column("geographic_place_aliases", "is_historic")
    op.drop_column("geographic_place_aliases", "is_colloquial")
    op.drop_column("geographic_place_aliases", "is_short")
    op.drop_column("geographic_place_aliases", "is_preferred")
    op.drop_column("geographic_place_aliases", "source")
    op.drop_column("geographic_place_aliases", "geonames_alternate_name_id")

    op.drop_constraint("ck_geographic_places_population_non_negative", "geographic_places", type_="check")
    op.drop_column("geographic_places", "population")