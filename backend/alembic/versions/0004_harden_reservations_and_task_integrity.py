"""Add in_flight_reservations, enforce task item/event uniqueness, and drop fixed-window 429 columns.

Revision ID: 0004_harden_reservations_tasks
Revises: 0003_concurrency_batch_limits
Create Date: 2026-11-30 16:56:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0004_harden_reservations_tasks"
down_revision: Union[str, None] = "0003_concurrency_batch_limits"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. Crash-recoverable global concurrency reservations
    op.create_table(
        "in_flight_reservations",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("worker_id", sa.String(length=128), nullable=False),
        sa.Column("bucket_name", sa.String(length=32), nullable=True),
        sa.Column("endpoint", sa.String(length=255), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            "bucket_name IS NULL OR bucket_name IN ('core', 'validate')",
            name="ck_in_flight_reservations_bucket_valid",
        ),
        sa.CheckConstraint(
            "expires_at > created_at",
            name="ck_in_flight_reservations_expires_after_created",
        ),
    )
    op.create_index(
        "ix_in_flight_reservations_expires_at",
        "in_flight_reservations",
        ["expires_at"],
    )
    op.create_index(
        "ix_in_flight_reservations_worker_id",
        "in_flight_reservations",
        ["worker_id"],
    )

    # 2. Positional uniqueness on processing_task_items
    op.create_unique_constraint(
        "uq_processing_task_items_task_id_item_index",
        "processing_task_items",
        ["task_id", "item_index"],
    )

    # 3. Event task target check + single active events_page per job_shipment
    op.create_check_constraint(
        "ck_processing_tasks_events_page_requires_shipment",
        "processing_tasks",
        "task_type != 'events_page' OR job_shipment_id IS NOT NULL",
    )
    op.create_index(
        "uq_processing_tasks_active_events_page",
        "processing_tasks",
        ["job_shipment_id"],
        unique=True,
        postgresql_where=sa.text(
            "task_type = 'events_page' AND status IN ('queued', 'running', 'retry_wait')"
        ),
    )

    # 4. Drop unused fixed-window 429 columns from rate_limit_state
    op.drop_constraint(
        "ck_rate_limit_state_429_non_negative",
        "rate_limit_state",
        type_="check",
    )
    op.drop_column("rate_limit_state", "recent_429_window_start")
    op.drop_column("rate_limit_state", "recent_429_count")


def downgrade() -> None:
    op.add_column(
        "rate_limit_state",
        sa.Column(
            "recent_429_count", sa.Integer(), server_default="0", nullable=False
        ),
    )
    op.add_column(
        "rate_limit_state",
        sa.Column("recent_429_window_start", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_check_constraint(
        "ck_rate_limit_state_429_non_negative",
        "rate_limit_state",
        "recent_429_count >= 0",
    )

    op.drop_index(
        "uq_processing_tasks_active_events_page", table_name="processing_tasks"
    )
    op.drop_constraint(
        "ck_processing_tasks_events_page_requires_shipment",
        "processing_tasks",
        type_="check",
    )

    op.drop_constraint(
        "uq_processing_task_items_task_id_item_index",
        "processing_task_items",
        type_="unique",
    )

    op.drop_index(
        "ix_in_flight_reservations_worker_id", table_name="in_flight_reservations"
    )
    op.drop_index(
        "ix_in_flight_reservations_expires_at", table_name="in_flight_reservations"
    )
    op.drop_table("in_flight_reservations")
