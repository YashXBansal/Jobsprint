"""Add source dispatch claims table and job_sources dispatch eligibility timestamp

Revision ID: 0008
Revises: 0007
Create Date: 2026-12-24 00:00:00.000000
"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0008"
down_revision: Union[str, None] = "0007"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _backfill_dispatch_eligible_at(bind) -> None:
    """Backfill existing job_sources rows with the database clock.

    PostgreSQL uses clock_timestamp() so the value is the actual migration
    statement time rather than the transaction-start now(). SQLite's
    CURRENT_TIMESTAMP is the transactional time value supported by its SQL
    dialect and is sufficient for the functional test dialect.
    """
    if bind.dialect.name == "postgresql":
        sql = (
            "UPDATE job_sources "
            "SET dispatch_eligible_at = clock_timestamp() "
            "WHERE dispatch_eligible_at IS NULL"
        )
    else:
        sql = (
            "UPDATE job_sources "
            "SET dispatch_eligible_at = CURRENT_TIMESTAMP "
            "WHERE dispatch_eligible_at IS NULL"
        )
    bind.execute(sa.text(sql))


def _assert_downgrade_safe(bind) -> None:
    """Fail closed before dropping dispatch protection state.

    Downgrading removes the claim table and its duplicate-dispatch protection.
    Refuse the downgrade while any active dispatch claim exists.
    """
    active_count = bind.execute(
        sa.text(
            "SELECT COUNT(*) FROM source_dispatch_claims WHERE state = 'active'"
        )
    ).scalar()
    if active_count and active_count > 0:
        raise RuntimeError(
            f"Downgrade preflight failed: Found {active_count} active "
            "source_dispatch_claims rows. Release, consume, or wait for these "
            "claims to expire and reconcile before downgrading migration 0008; "
            "dropping the claim table would lose duplicate-dispatch protection."
        )


def _enforce_dispatch_eligible_at_not_null() -> None:
    """Set NOT NULL and DB-clock server default, with SQLite batch support.

    PostgreSQL supports ``ALTER COLUMN`` directly. SQLite does not support
    ``ALTER COLUMN``, so use Alembic batch table recreation (copy and move)
    for SQLite to preserve existing rows and table structure.
    """
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table(
            "job_sources", recreate="always"
        ) as batch_op:
            batch_op.alter_column(
                "dispatch_eligible_at",
                existing_type=sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.func.now(),
            )
        return
    op.alter_column(
        "job_sources",
        "dispatch_eligible_at",
        existing_type=sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    )


def upgrade() -> None:
    bind = op.get_bind()

    # 1. Add nullable column, backfill every existing row using DB time, then
    # enforce NOT NULL with a DB-clock server default for future inserts.
    op.add_column(
        "job_sources",
        sa.Column("dispatch_eligible_at", sa.DateTime(timezone=True), nullable=True),
    )
    _backfill_dispatch_eligible_at(bind)
    _enforce_dispatch_eligible_at_not_null()
    op.create_index(
        "ix_job_sources_active_dispatch_eligible",
        "job_sources",
        ["is_active", "dispatch_eligible_at"],
    )

    # 2. Per-source dispatch claim state row.
    op.create_table(
        "source_dispatch_claims",
        sa.Column(
            "source_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("job_sources.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("dispatcher_id", sa.String(128), nullable=False),
        sa.Column("claim_token", sa.String(128), nullable=False),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("dispatch_version", sa.Integer(), nullable=False),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("reservation_expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("authorization_expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("consumed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("released_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "state IN ('active', 'consumed', 'released')",
            name="ck_source_dispatch_claim_state",
        ),
        sa.CheckConstraint(
            "(state = 'active' AND consumed_at IS NULL AND released_at IS NULL) OR "
            "(state = 'consumed' AND consumed_at IS NOT NULL AND released_at IS NULL) OR "
            "(state = 'released' AND released_at IS NOT NULL AND consumed_at IS NULL)",
            name="ck_source_dispatch_claim_state_consistency",
        ),
        sa.CheckConstraint(
            "dispatch_version >= 1",
            name="ck_source_dispatch_claim_version_positive",
        ),
        sa.CheckConstraint(
            "reservation_expires_at > claimed_at",
            name="ck_source_dispatch_claim_reservation_after_claim",
        ),
        sa.CheckConstraint(
            "authorization_expires_at >= reservation_expires_at",
            name="ck_source_dispatch_claim_authorization_after_reservation",
        ),
        sa.CheckConstraint(
            "published_at IS NULL OR published_at >= claimed_at",
            name="ck_source_dispatch_claim_published_after_claim",
        ),
        sa.CheckConstraint(
            "consumed_at IS NULL OR consumed_at >= claimed_at",
            name="ck_source_dispatch_claim_consumed_after_claim",
        ),
        sa.CheckConstraint(
            "released_at IS NULL OR released_at >= claimed_at",
            name="ck_source_dispatch_claim_released_after_claim",
        ),
        sa.CheckConstraint(
            "length(dispatcher_id) > 0",
            name="ck_source_dispatch_claim_dispatcher_nonblank",
        ),
        sa.CheckConstraint(
            "length(claim_token) > 0",
            name="ck_source_dispatch_claim_token_nonblank",
        ),
    )
    op.create_index(
        "ix_source_dispatch_claims_authorization_expires_at",
        "source_dispatch_claims",
        ["authorization_expires_at"],
    )
    op.create_index(
        "ix_source_dispatch_claims_reservation_expires_at",
        "source_dispatch_claims",
        ["reservation_expires_at"],
    )
    op.create_index(
        "ix_source_dispatch_claims_rotation",
        "source_dispatch_claims",
        ["claimed_at", "source_id"],
    )


def downgrade() -> None:
    bind = op.get_bind()
    _assert_downgrade_safe(bind)

    op.drop_index(
        "ix_source_dispatch_claims_rotation",
        table_name="source_dispatch_claims",
    )
    op.drop_index(
        "ix_source_dispatch_claims_reservation_expires_at",
        table_name="source_dispatch_claims",
    )
    op.drop_index(
        "ix_source_dispatch_claims_authorization_expires_at",
        table_name="source_dispatch_claims",
    )
    op.drop_table("source_dispatch_claims")

    op.drop_index(
        "ix_job_sources_active_dispatch_eligible",
        table_name="job_sources",
    )
    op.drop_column("job_sources", "dispatch_eligible_at")
