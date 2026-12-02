"""Add durable cursor_restart_count column to processing_tasks.

Revision ID: 0005_add_cursor_restart_count
Revises: 0004_harden_reservations_tasks
Create Date: 2026-12-01 02:54:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "0005_add_cursor_restart_count"
down_revision: Union[str, None] = "0004_harden_reservations_tasks"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "processing_tasks",
        sa.Column(
            "cursor_restart_count",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )
    op.create_check_constraint(
        "ck_processing_tasks_cursor_restart_count_non_negative",
        "processing_tasks",
        "cursor_restart_count >= 0",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_processing_tasks_cursor_restart_count_non_negative",
        "processing_tasks",
        type_="check",
    )
    op.drop_column("processing_tasks", "cursor_restart_count")
