"""Add durable recurring scheduling state to job_sources.

Revision ID: 0009
Revises: 0008
Create Date: 2026-12-31 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "0009"
down_revision: Union[str, None] = "0008"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _assert_downgrade_safe(bind) -> None:
    scheduled_count = bind.execute(
        sa.text(
            "SELECT COUNT(*) FROM job_sources "
            "WHERE next_discovery_at IS NOT NULL "
            "OR schedule_failure_count <> 0"
        )
    ).scalar()
    if scheduled_count:
        raise RuntimeError(
            f"Downgrade preflight failed: {scheduled_count} job_sources rows "
            "contain scheduling state. Clear or otherwise preserve that state "
            "before downgrading migration 0009."
        )


def upgrade() -> None:
    op.add_column(
        "job_sources",
        sa.Column("next_discovery_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "job_sources",
        sa.Column(
            "schedule_failure_count",
            sa.Integer(),
            server_default="0",
            nullable=False,
        ),
    )
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("job_sources", recreate="always") as batch_op:
            batch_op.create_check_constraint(
                "ck_job_sources_schedule_failure_count",
                "schedule_failure_count >= 0",
            )
            batch_op.alter_column(
                "next_discovery_at",
                existing_type=sa.DateTime(timezone=True),
                nullable=True,
                server_default=sa.func.now(),
            )
    else:
        op.create_check_constraint(
            "ck_job_sources_schedule_failure_count",
            "job_sources",
            "schedule_failure_count >= 0",
        )
        op.alter_column(
            "job_sources",
            "next_discovery_at",
            existing_type=sa.DateTime(timezone=True),
            nullable=True,
            server_default=sa.func.now(),
        )

    op.create_index(
        "ix_job_sources_active_next_discovery",
        "job_sources",
        ["is_active", "next_discovery_at", "id"],
    )


def downgrade() -> None:
    bind = op.get_bind()
    _assert_downgrade_safe(bind)

    op.drop_index(
        "ix_job_sources_active_next_discovery",
        table_name="job_sources",
    )
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("job_sources", recreate="always") as batch_op:
            batch_op.drop_constraint(
                "ck_job_sources_schedule_failure_count",
                type_="check",
            )
            batch_op.drop_column("schedule_failure_count")
            batch_op.drop_column("next_discovery_at")
    else:
        op.drop_constraint(
            "ck_job_sources_schedule_failure_count",
            "job_sources",
            type_="check",
        )
        op.drop_column("job_sources", "schedule_failure_count")
        op.drop_column("job_sources", "next_discovery_at")
