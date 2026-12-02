"""Add composite indexes for job_rows FK cascade and fair-share task claiming.

Revision ID: 0006_add_performance_indexes
Revises: 0005_add_cursor_restart_count
Create Date: 2026-12-01
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "0006_add_performance_indexes"
down_revision = "0005_add_cursor_restart_count"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.create_index(
            "ix_job_rows_job_id_job_shipment_id",
            "job_rows",
            ["job_id", "job_shipment_id"],
            unique=False,
            if_not_exists=True,
            postgresql_concurrently=True,
        )
        op.create_index(
            "ix_processing_tasks_ready_job_id",
            "processing_tasks",
            ["job_id", "available_at", "created_at"],
            unique=False,
            if_not_exists=True,
            postgresql_concurrently=True,
            postgresql_where=sa.text("status IN ('queued', 'retry_wait')"),
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index(
            "ix_processing_tasks_ready_job_id",
            table_name="processing_tasks",
            if_exists=True,
            postgresql_concurrently=True,
        )
        op.drop_index(
            "ix_job_rows_job_id_job_shipment_id",
            table_name="job_rows",
            if_exists=True,
            postgresql_concurrently=True,
        )
