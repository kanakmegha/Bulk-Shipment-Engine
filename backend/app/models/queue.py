"""SQLAlchemy ORM models for durable processing tasks and batch task items."""

from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database.base import Base


class TaskType(str, Enum):
    """Supported enrichment workflow task types."""

    LOOKUP_BATCH = "lookup_batch"
    EVENTS_PAGE = "events_page"
    ADDRESS_VALIDATE_BATCH = "address_validate_batch"


class TaskStatus(str, Enum):
    """Execution lifecycle state for a durable processing task."""

    QUEUED = "queued"
    RUNNING = "running"
    RETRY_WAIT = "retry_wait"
    COMPLETED = "completed"
    FAILED = "failed"


class TaskItemStatus(str, Enum):
    """Outcome state for an individual item within a batch processing task."""

    PENDING = "pending"
    COMPLETED = "completed"
    NOT_FOUND = "not_found"
    FAILED = "failed"
    RETRYABLE = "retryable"


class ProcessingTask(Base):
    """Durable PostgreSQL-backed processing task with lease and pagination state."""

    __tablename__ = "processing_tasks"
    __table_args__ = (
        ForeignKeyConstraint(
            ["job_id", "job_shipment_id"],
            ["job_shipments.job_id", "job_shipments.id"],
            name="fk_processing_tasks_job_id_job_shipment_id",
        ),
        CheckConstraint(
            "task_type IN ('lookup_batch', 'events_page', 'address_validate_batch')",
            name="ck_processing_tasks_task_type_valid",
        ),
        CheckConstraint(
            "status IN ('queued', 'running', 'retry_wait', 'completed', 'failed')",
            name="ck_processing_tasks_status_valid",
        ),
        CheckConstraint(
            "attempt_count >= 0", name="ck_processing_tasks_attempt_count_non_negative"
        ),
        CheckConstraint(
            "pages_completed >= 0",
            name="ck_processing_tasks_pages_completed_non_negative",
        ),
        CheckConstraint(
            "records_fetched >= 0",
            name="ck_processing_tasks_records_fetched_non_negative",
        ),
        CheckConstraint(
            "cursor_restart_count >= 0",
            name="ck_processing_tasks_cursor_restart_count_non_negative",
        ),
        CheckConstraint(
            "task_type != 'events_page' OR job_shipment_id IS NOT NULL",
            name="ck_processing_tasks_events_page_requires_shipment",
        ),
        Index("ix_processing_tasks_job_id", "job_id"),
        Index(
            "ix_processing_tasks_ready",
            "available_at",
            "created_at",
            postgresql_where=text("status IN ('queued', 'retry_wait')"),
        ),
        Index(
            "ix_processing_tasks_expired_leases",
            "lease_until",
            postgresql_where=text("status = 'running'"),
        ),
        Index(
            "uq_processing_tasks_active_events_page",
            "job_shipment_id",
            unique=True,
            postgresql_where=text(
                "task_type = 'events_page' AND status IN ('queued', 'running', 'retry_wait')"
            ),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
    )
    task_type: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=TaskStatus.QUEUED.value,
        server_default=TaskStatus.QUEUED.value,
    )
    job_shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )

    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_token: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    lease_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    heartbeat_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    next_cursor: Mapped[str | None] = mapped_column(Text, nullable=True)
    pages_completed: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    records_fetched: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_page_fetched_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    cursor_restart_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )

    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    items: Mapped[list["ProcessingTaskItem"]] = relationship(
        back_populates="task",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class ProcessingTaskItem(Base):
    """Individual shipment or address item belonging to a batch processing task."""

    __tablename__ = "processing_task_items"
    __table_args__ = (
        ForeignKeyConstraint(
            ["job_id", "job_shipment_id"],
            ["job_shipments.job_id", "job_shipments.id"],
            name="fk_task_items_job_id_job_shipment_id",
        ),
        ForeignKeyConstraint(
            ["job_id", "address_fingerprint"],
            ["address_validations.job_id", "address_validations.address_fingerprint"],
            name="fk_task_items_job_id_address_fingerprint",
        ),
        CheckConstraint(
            "(job_shipment_id IS NOT NULL AND address_fingerprint IS NULL) OR "
            "(job_shipment_id IS NULL AND address_fingerprint IS NOT NULL)",
            name="ck_processing_task_items_single_target",
        ),
        UniqueConstraint(
            "task_id",
            "item_index",
            name="uq_processing_task_items_task_id_item_index",
        ),
        CheckConstraint(
            "item_index >= 0 AND item_index < 25",
            name="ck_processing_task_items_index_range",
        ),
        CheckConstraint(
            "address_fingerprint IS NULL OR item_index < 10",
            name="ck_processing_task_items_address_batch_limit",
        ),
        CheckConstraint(
            "status IN ('pending', 'completed', 'not_found', 'failed', 'retryable')",
            name="ck_processing_task_items_status_valid",
        ),
        Index("ix_processing_task_items_task_id", "task_id"),
        Index(
            "uq_task_items_task_id_job_shipment_id",
            "task_id",
            "job_shipment_id",
            unique=True,
            postgresql_where=text("job_shipment_id IS NOT NULL"),
        ),
        Index(
            "uq_task_items_task_id_address_fingerprint",
            "task_id",
            "address_fingerprint",
            unique=True,
            postgresql_where=text("address_fingerprint IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    task_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("processing_tasks.id", ondelete="CASCADE"),
        nullable=False,
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
    )
    item_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    job_shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    address_fingerprint: Mapped[str | None] = mapped_column(String(128), nullable=True)

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=TaskItemStatus.PENDING.value,
        server_default=TaskItemStatus.PENDING.value,
    )
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    result_reference: Mapped[str | None] = mapped_column(String(128), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    task: Mapped["ProcessingTask"] = relationship(back_populates="items")
