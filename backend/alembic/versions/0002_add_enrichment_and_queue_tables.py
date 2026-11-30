"""Add canonical shipments, events, address validations, durable queue, rate limit, and API logs.

Revision ID: 0002_enrichment_and_queue
Revises: 0001_core_job_tables
Create Date: 2026-11-30 16:14:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0002_enrichment_and_queue"
down_revision: Union[str, None] = "0001_core_job_tables"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. Canonical shipments
    op.create_table(
        "shipments",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("parcelo_shipment_id", sa.String(length=64), nullable=False),
        sa.Column("normalized_tracking_number", sa.String(length=64), nullable=False),
        sa.Column("carrier", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=64), nullable=False),
        sa.Column("origin", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("destination", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("event_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("latest_event_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("latest_event_description", sa.Text(), nullable=True),
        sa.Column("latest_event_location", sa.String(length=255), nullable=True),
        sa.Column("raw_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "fetched_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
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
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("parcelo_shipment_id", name="uq_shipments_parcelo_shipment_id"),
        sa.UniqueConstraint(
            "normalized_tracking_number",
            "carrier",
            name="uq_shipments_tracking_number_carrier",
        ),
        sa.CheckConstraint("event_count >= 0", name="ck_shipments_event_count_non_negative"),
    )

    # 2. Shipment events
    op.create_table(
        "shipment_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("shipment_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("upstream_event_id", sa.String(length=128), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("location", sa.String(length=255), nullable=True),
        sa.Column("raw_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["shipment_id"], ["shipments.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "shipment_id",
            "upstream_event_id",
            name="uq_shipment_events_shipment_id_upstream_event_id",
        ),
    )
    op.create_index(
        "ix_shipment_events_shipment_id_occurred_at",
        "shipment_events",
        ["shipment_id", "occurred_at"],
    )

    # 3. Per-job address validations
    op.create_table(
        "address_validations",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("address_fingerprint", sa.String(length=128), nullable=False),
        sa.Column(
            "normalization_version", sa.Integer(), server_default="1", nullable=False
        ),
        sa.Column(
            "normalized_address", postgresql.JSONB(astext_type=sa.Text()), nullable=False
        ),
        sa.Column(
            "validation_status",
            sa.String(length=32),
            server_default="pending",
            nullable=False,
        ),
        sa.Column(
            "validation_result", postgresql.JSONB(astext_type=sa.Text()), nullable=True
        ),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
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
        sa.UniqueConstraint("job_id", "id", name="uq_address_validations_job_id_id"),
        sa.UniqueConstraint(
            "job_id",
            "address_fingerprint",
            name="uq_address_validations_job_id_fingerprint",
        ),
        sa.CheckConstraint(
            "normalization_version >= 1",
            name="ck_address_validations_norm_version_positive",
        ),
        sa.CheckConstraint(
            "validation_status IN ('pending', 'valid', 'corrected', 'invalid', 'failed')",
            name="ck_address_validations_status_valid",
        ),
    )

    # 4. Link job_shipments to canonical shipments and per-job address_validations
    op.add_column(
        "job_shipments",
        sa.Column("shipment_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "job_shipments",
        sa.Column("address_validation_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.create_foreign_key(
        "fk_job_shipments_shipment_id",
        "job_shipments",
        "shipments",
        ["shipment_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index("ix_job_shipments_shipment_id", "job_shipments", ["shipment_id"])
    op.execute(
        "ALTER TABLE job_shipments "
        "ADD CONSTRAINT fk_job_shipments_job_id_address_validation_id "
        "FOREIGN KEY (job_id, address_validation_id) "
        "REFERENCES address_validations (job_id, id) "
        "ON DELETE SET NULL (address_validation_id)"
    )

    # 5. Durable processing_tasks queue
    op.create_table(
        "processing_tasks",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("task_type", sa.String(length=32), nullable=False),
        sa.Column(
            "status", sa.String(length=32), server_default="queued", nullable=False
        ),
        sa.Column("job_shipment_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("locked_by", sa.String(length=128), nullable=True),
        sa.Column("lease_token", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("lease_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_cursor", sa.Text(), nullable=True),
        sa.Column("pages_completed", sa.Integer(), server_default="0", nullable=False),
        sa.Column("records_fetched", sa.Integer(), server_default="0", nullable=False),
        sa.Column("last_page_fetched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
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
        sa.CheckConstraint(
            "task_type IN ('lookup_batch', 'events_page', 'address_validate_batch')",
            name="ck_processing_tasks_task_type_valid",
        ),
        sa.CheckConstraint(
            "status IN ('queued', 'running', 'retry_wait', 'completed', 'failed')",
            name="ck_processing_tasks_status_valid",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0", name="ck_processing_tasks_attempt_count_non_negative"
        ),
        sa.CheckConstraint(
            "pages_completed >= 0",
            name="ck_processing_tasks_pages_completed_non_negative",
        ),
        sa.CheckConstraint(
            "records_fetched >= 0",
            name="ck_processing_tasks_records_fetched_non_negative",
        ),
    )
    op.execute(
        "ALTER TABLE processing_tasks "
        "ADD CONSTRAINT fk_processing_tasks_job_id_job_shipment_id "
        "FOREIGN KEY (job_id, job_shipment_id) "
        "REFERENCES job_shipments (job_id, id) "
        "ON DELETE SET NULL (job_shipment_id)"
    )
    op.create_index("ix_processing_tasks_job_id", "processing_tasks", ["job_id"])
    op.create_index(
        "ix_processing_tasks_ready",
        "processing_tasks",
        ["available_at", "created_at"],
        postgresql_where=sa.text("status IN ('queued', 'retry_wait')"),
    )
    op.create_index(
        "ix_processing_tasks_expired_leases",
        "processing_tasks",
        ["lease_until"],
        postgresql_where=sa.text("status = 'running'"),
    )

    # 6. Batch processing_task_items
    op.create_table(
        "processing_task_items",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("task_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("item_index", sa.Integer(), nullable=False),
        sa.Column("job_shipment_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("address_fingerprint", sa.String(length=128), nullable=True),
        sa.Column(
            "status", sa.String(length=32), server_default="pending", nullable=False
        ),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("result_reference", sa.String(length=128), nullable=True),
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
        sa.ForeignKeyConstraint(["task_id"], ["processing_tasks.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            "(job_shipment_id IS NOT NULL AND address_fingerprint IS NULL) OR "
            "(job_shipment_id IS NULL AND address_fingerprint IS NOT NULL)",
            name="ck_processing_task_items_single_target",
        ),
        sa.CheckConstraint(
            "item_index >= 0 AND item_index < 25",
            name="ck_processing_task_items_index_range",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'completed', 'not_found', 'failed', 'retryable')",
            name="ck_processing_task_items_status_valid",
        ),
    )
    op.execute(
        "ALTER TABLE processing_task_items "
        "ADD CONSTRAINT fk_task_items_job_id_job_shipment_id "
        "FOREIGN KEY (job_id, job_shipment_id) "
        "REFERENCES job_shipments (job_id, id) "
        "ON DELETE SET NULL (job_shipment_id)"
    )
    op.execute(
        "ALTER TABLE processing_task_items "
        "ADD CONSTRAINT fk_task_items_job_id_address_fingerprint "
        "FOREIGN KEY (job_id, address_fingerprint) "
        "REFERENCES address_validations (job_id, address_fingerprint) "
        "ON DELETE SET NULL (address_fingerprint)"
    )
    op.create_index(
        "ix_processing_task_items_task_id", "processing_task_items", ["task_id"]
    )
    op.create_index(
        "uq_task_items_task_id_job_shipment_id",
        "processing_task_items",
        ["task_id", "job_shipment_id"],
        unique=True,
        postgresql_where=sa.text("job_shipment_id IS NOT NULL"),
    )
    op.create_index(
        "uq_task_items_task_id_address_fingerprint",
        "processing_task_items",
        ["task_id", "address_fingerprint"],
        unique=True,
        postgresql_where=sa.text("address_fingerprint IS NOT NULL"),
    )

    # 7. Shared rate_limit_state
    op.create_table(
        "rate_limit_state",
        sa.Column("bucket_name", sa.String(length=32), nullable=False),
        sa.Column("sustained_rate_per_sec", sa.Numeric(precision=10, scale=2), nullable=False),
        sa.Column("burst_capacity", sa.Integer(), nullable=False),
        sa.Column("available_tokens", sa.Numeric(precision=10, scale=4), nullable=False),
        sa.Column("max_concurrency", sa.Integer(), server_default="16", nullable=False),
        sa.Column("in_flight_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column(
            "last_refill_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("recent_429_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("recent_429_window_start", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retry_after_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lockout_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("bucket_name"),
        sa.CheckConstraint(
            "bucket_name IN ('core', 'validate')",
            name="ck_rate_limit_state_bucket_name_valid",
        ),
        sa.CheckConstraint(
            "sustained_rate_per_sec > 0", name="ck_rate_limit_state_rate_positive"
        ),
        sa.CheckConstraint(
            "burst_capacity > 0", name="ck_rate_limit_state_burst_positive"
        ),
        sa.CheckConstraint(
            "available_tokens >= 0", name="ck_rate_limit_state_tokens_non_negative"
        ),
        sa.CheckConstraint(
            "max_concurrency > 0", name="ck_rate_limit_state_max_concurrency_positive"
        ),
        sa.CheckConstraint(
            "in_flight_count >= 0", name="ck_rate_limit_state_in_flight_non_negative"
        ),
        sa.CheckConstraint(
            "recent_429_count >= 0", name="ck_rate_limit_state_429_non_negative"
        ),
    )
    op.execute(
        "INSERT INTO rate_limit_state "
        "(bucket_name, sustained_rate_per_sec, burst_capacity, available_tokens, max_concurrency) "
        "VALUES "
        "('core', 50.00, 100, 100.0000, 16), "
        "('validate', 2.00, 2, 2.0000, 16) "
        "ON CONFLICT (bucket_name) DO NOTHING"
    )

    # 8. API request logs
    op.create_table(
        "api_request_logs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("task_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("endpoint", sa.String(length=255), nullable=False),
        sa.Column("attempt_number", sa.Integer(), server_default="1", nullable=False),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=False),
        sa.Column(
            "request_timestamp",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("error_type", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["task_id"], ["processing_tasks.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            "attempt_number >= 1", name="ck_api_request_logs_attempt_positive"
        ),
        sa.CheckConstraint(
            "duration_ms >= 0", name="ck_api_request_logs_duration_non_negative"
        ),
    )
    op.create_index("ix_api_request_logs_task_id", "api_request_logs", ["task_id"])
    op.create_index(
        "ix_api_request_logs_http_status_ts",
        "api_request_logs",
        ["http_status", "request_timestamp"],
    )
    op.create_index(
        "ix_api_request_logs_endpoint_ts",
        "api_request_logs",
        ["endpoint", "request_timestamp"],
    )


def downgrade() -> None:
    op.drop_index("ix_api_request_logs_endpoint_ts", table_name="api_request_logs")
    op.drop_index("ix_api_request_logs_http_status_ts", table_name="api_request_logs")
    op.drop_index("ix_api_request_logs_task_id", table_name="api_request_logs")
    op.drop_table("api_request_logs")

    op.drop_table("rate_limit_state")

    op.drop_index(
        "uq_task_items_task_id_address_fingerprint", table_name="processing_task_items"
    )
    op.drop_index(
        "uq_task_items_task_id_job_shipment_id", table_name="processing_task_items"
    )
    op.drop_index("ix_processing_task_items_task_id", table_name="processing_task_items")
    op.drop_table("processing_task_items")

    op.drop_index("ix_processing_tasks_expired_leases", table_name="processing_tasks")
    op.drop_index("ix_processing_tasks_ready", table_name="processing_tasks")
    op.drop_index("ix_processing_tasks_job_id", table_name="processing_tasks")
    op.drop_table("processing_tasks")

    op.drop_constraint(
        "fk_job_shipments_job_id_address_validation_id",
        "job_shipments",
        type_="foreignkey",
    )
    op.drop_index("ix_job_shipments_shipment_id", table_name="job_shipments")
    op.drop_constraint(
        "fk_job_shipments_shipment_id", "job_shipments", type_="foreignkey"
    )
    op.drop_column("job_shipments", "address_validation_id")
    op.drop_column("job_shipments", "shipment_id")

    op.drop_table("address_validations")

    op.drop_index(
        "ix_shipment_events_shipment_id_occurred_at", table_name="shipment_events"
    )
    op.drop_table("shipment_events")

    op.drop_table("shipments")
