"""Create core job tables (jobs, job_shipments, job_rows).

Revision ID: 0001_core_job_tables
Revises:
Create Date: 2026-11-30 14:25:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0001_core_job_tables"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("filename", sa.String(length=512), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default="queued",
            nullable=False,
        ),
        sa.Column("total_rows", sa.Integer(), server_default="0", nullable=False),
        sa.Column("processed_rows", sa.Integer(), server_default="0", nullable=False),
        sa.Column("successful_rows", sa.Integer(), server_default="0", nullable=False),
        sa.Column("not_found_rows", sa.Integer(), server_default="0", nullable=False),
        sa.Column("failed_rows", sa.Integer(), server_default="0", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cancel_requested_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            "status IN ('queued', 'running', 'paused', 'done', 'failed', 'cancelled')",
            name="ck_jobs_status_valid",
        ),
        sa.CheckConstraint("total_rows >= 0", name="ck_jobs_total_rows_non_negative"),
        sa.CheckConstraint(
            "processed_rows >= 0", name="ck_jobs_processed_rows_non_negative"
        ),
        sa.CheckConstraint(
            "successful_rows >= 0", name="ck_jobs_successful_rows_non_negative"
        ),
        sa.CheckConstraint(
            "not_found_rows >= 0", name="ck_jobs_not_found_rows_non_negative"
        ),
        sa.CheckConstraint("failed_rows >= 0", name="ck_jobs_failed_rows_non_negative"),
    )

    op.create_table(
        "job_shipments",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("normalized_tracking_number", sa.String(length=64), nullable=False),
        sa.Column(
            "lookup_status",
            sa.String(length=32),
            server_default="pending",
            nullable=False,
        ),
        sa.Column(
            "events_status",
            sa.String(length=32),
            server_default="pending",
            nullable=False,
        ),
        sa.Column(
            "address_status",
            sa.String(length=32),
            server_default="pending",
            nullable=False,
        ),
        sa.Column(
            "overall_status",
            sa.String(length=32),
            server_default="pending",
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("job_id", "id", name="uq_job_shipments_job_id_id"),
        sa.UniqueConstraint(
            "job_id",
            "normalized_tracking_number",
            name="uq_job_shipments_job_id_tracking_number",
        ),
        sa.CheckConstraint(
            "lookup_status IN ('pending', 'processing', 'completed', 'failed')",
            name="ck_job_shipments_lookup_status_valid",
        ),
        sa.CheckConstraint(
            "events_status IN ('pending', 'processing', 'completed', 'failed', 'skipped')",
            name="ck_job_shipments_events_status_valid",
        ),
        sa.CheckConstraint(
            "address_status IN ('pending', 'processing', 'completed', 'failed', 'skipped')",
            name="ck_job_shipments_address_status_valid",
        ),
        sa.CheckConstraint(
            "overall_status IN ('pending', 'processing', 'ok', 'not_found', 'failed')",
            name="ck_job_shipments_overall_status_valid",
        ),
    )
    op.create_index("ix_job_shipments_job_id", "job_shipments", ["job_id"])
    op.create_index(
        "ix_job_shipments_overall_status", "job_shipments", ["overall_status"]
    )

    op.create_table(
        "job_rows",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("row_index", sa.Integer(), nullable=False),
        sa.Column("raw_tracking_number", sa.String(length=255), nullable=False),
        sa.Column("normalized_tracking_number", sa.String(length=64), nullable=True),
        sa.Column("order_id", sa.String(length=255), nullable=True),
        sa.Column("parse_status", sa.String(length=32), nullable=False),
        sa.Column(
            "processing_status",
            sa.String(length=32),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("job_shipment_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("job_id", "row_index", name="uq_job_rows_job_id_row_index"),
        sa.CheckConstraint("row_index >= 1", name="ck_job_rows_row_index_positive"),
        sa.CheckConstraint(
            "parse_status IN ('valid', 'duplicate', 'invalid')",
            name="ck_job_rows_parse_status_valid",
        ),
        sa.CheckConstraint(
            "processing_status IN ('pending', 'processing', 'ok', 'not_found', 'failed')",
            name="ck_job_rows_processing_status_valid",
        ),
        sa.CheckConstraint(
            "parse_status != 'invalid' OR job_shipment_id IS NULL",
            name="ck_job_rows_invalid_no_shipment",
        ),
    )
    op.create_index("ix_job_rows_job_id", "job_rows", ["job_id"])
    op.create_index(
        "ix_job_rows_processing_status", "job_rows", ["processing_status"]
    )
    op.create_index("ix_job_rows_job_shipment_id", "job_rows", ["job_shipment_id"])
    # PostgreSQL 15+ column-scoped ON DELETE SET NULL preserves non-null job_id
    # while clearing job_shipment_id if a job_shipment is deleted directly.
    op.execute(
        "ALTER TABLE job_rows "
        "ADD CONSTRAINT fk_job_rows_job_id_job_shipment_id "
        "FOREIGN KEY (job_id, job_shipment_id) "
        "REFERENCES job_shipments (job_id, id) "
        "ON DELETE SET NULL (job_shipment_id)"
    )


def downgrade() -> None:
    op.drop_index("ix_job_rows_job_shipment_id", table_name="job_rows")
    op.drop_index("ix_job_rows_processing_status", table_name="job_rows")
    op.drop_index("ix_job_rows_job_id", table_name="job_rows")
    op.drop_table("job_rows")

    op.drop_index("ix_job_shipments_overall_status", table_name="job_shipments")
    op.drop_index("ix_job_shipments_job_id", table_name="job_shipments")
    op.drop_table("job_shipments")

    op.drop_table("jobs")
