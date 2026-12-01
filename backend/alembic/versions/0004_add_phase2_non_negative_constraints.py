"""Add non-negative check constraints for experience and salary fields in jobs table

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-01 00:00:00.000000
"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa

revision: str = "0004"
down_revision: Union[str, None] = "0003"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_check_constraint(
        "ck_jobs_min_experience_non_negative",
        "jobs",
        "min_experience_years IS NULL OR min_experience_years >= 0"
    )
    op.create_check_constraint(
        "ck_jobs_max_experience_non_negative",
        "jobs",
        "max_experience_years IS NULL OR max_experience_years >= 0"
    )
    op.create_check_constraint(
        "ck_jobs_salary_min_non_negative",
        "jobs",
        "salary_min IS NULL OR salary_min >= 0"
    )
    op.create_check_constraint(
        "ck_jobs_salary_max_non_negative",
        "jobs",
        "salary_max IS NULL OR salary_max >= 0"
    )


def downgrade() -> None:
    op.drop_constraint("ck_jobs_salary_max_non_negative", "jobs", type_="check")
    op.drop_constraint("ck_jobs_salary_min_non_negative", "jobs", type_="check")
    op.drop_constraint("ck_jobs_max_experience_non_negative", "jobs", type_="check")
    op.drop_constraint("ck_jobs_min_experience_non_negative", "jobs", type_="check")