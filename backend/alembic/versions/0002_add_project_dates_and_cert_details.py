"""Add project dates and certification description

Revision ID: 0002
Revises: 0001
Create Date: 2026-11-30 22:00:00.000000
"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa

revision: str = "0002"
down_revision: Union[str, None] = "0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column("projects", sa.Column("start_date", sa.String(50), nullable=True))
    op.add_column("projects", sa.Column("end_date", sa.String(50), nullable=True))
    op.add_column("certifications", sa.Column("description", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("certifications", "description")
    op.drop_column("projects", "end_date")
    op.drop_column("projects", "start_date")