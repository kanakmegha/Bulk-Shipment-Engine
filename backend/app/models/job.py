"""SQLAlchemy ORM models for core job tracking tables."""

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
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database.base import Base


class JobStatus(str, Enum):
    """Lifecycle status of an uploaded CSV enrichment job."""

    QUEUED = "queued"
    RUNNING = "running"
    PAUSED = "paused"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ParseStatus(str, Enum):
    """CSV parsing classification matching ``csv_parser.RowStatus``."""

    VALID = "valid"
    DUPLICATE = "duplicate"
    INVALID = "invalid"


class ProcessingStatus(str, Enum):
    """Enrichment processing status for a job row or job shipment."""

    PENDING = "pending"
    PROCESSING = "processing"
    OK = "ok"
    NOT_FOUND = "not_found"
    FAILED = "failed"


class LookupStatus(str, Enum):
    """Status of the Parcelo shipment lookup step."""

    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class EnrichmentStepStatus(str, Enum):
    """Status of secondary Parcelo enrichment steps (events, address)."""

    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


class Job(Base):
    """One record for every uploaded CSV job."""

    __tablename__ = "jobs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('queued', 'running', 'paused', 'done', 'failed', 'cancelled')",
            name="ck_jobs_status_valid",
        ),
        CheckConstraint("total_rows >= 0", name="ck_jobs_total_rows_non_negative"),
        CheckConstraint("processed_rows >= 0", name="ck_jobs_processed_rows_non_negative"),
        CheckConstraint("successful_rows >= 0", name="ck_jobs_successful_rows_non_negative"),
        CheckConstraint("not_found_rows >= 0", name="ck_jobs_not_found_rows_non_negative"),
        CheckConstraint("failed_rows >= 0", name="ck_jobs_failed_rows_non_negative"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    filename: Mapped[str] = mapped_column(String(512), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=JobStatus.QUEUED.value,
        server_default=JobStatus.QUEUED.value,
    )

    total_rows: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    processed_rows: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    successful_rows: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    not_found_rows: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    failed_rows: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    cancel_requested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    rows: Mapped[list["JobRow"]] = relationship(
        back_populates="job",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    shipments: Mapped[list["JobShipment"]] = relationship(
        back_populates="job",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class JobShipment(Base):
    """One record per unique, valid normalized tracking number within a job."""

    __tablename__ = "job_shipments"
    __table_args__ = (
        UniqueConstraint("job_id", "id", name="uq_job_shipments_job_id_id"),
        UniqueConstraint(
            "job_id",
            "normalized_tracking_number",
            name="uq_job_shipments_job_id_tracking_number",
        ),
        ForeignKeyConstraint(
            ["job_id", "address_validation_id"],
            ["address_validations.job_id", "address_validations.id"],
            name="fk_job_shipments_job_id_address_validation_id",
        ),
        CheckConstraint(
            "lookup_status IN ('pending', 'processing', 'completed', 'failed')",
            name="ck_job_shipments_lookup_status_valid",
        ),
        CheckConstraint(
            "events_status IN ('pending', 'processing', 'completed', 'failed', 'skipped')",
            name="ck_job_shipments_events_status_valid",
        ),
        CheckConstraint(
            "address_status IN ('pending', 'processing', 'completed', 'failed', 'skipped')",
            name="ck_job_shipments_address_status_valid",
        ),
        CheckConstraint(
            "overall_status IN ('pending', 'processing', 'ok', 'not_found', 'failed')",
            name="ck_job_shipments_overall_status_valid",
        ),
        Index("ix_job_shipments_job_id", "job_id"),
        Index("ix_job_shipments_overall_status", "overall_status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
    )
    normalized_tracking_number: Mapped[str] = mapped_column(
        String(64), nullable=False
    )
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("shipments.id", ondelete="SET NULL"),
        nullable=True,
    )
    address_validation_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )

    lookup_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=LookupStatus.PENDING.value,
        server_default=LookupStatus.PENDING.value,
    )
    events_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=EnrichmentStepStatus.PENDING.value,
        server_default=EnrichmentStepStatus.PENDING.value,
    )
    address_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=EnrichmentStepStatus.PENDING.value,
        server_default=EnrichmentStepStatus.PENDING.value,
    )
    overall_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=ProcessingStatus.PENDING.value,
        server_default=ProcessingStatus.PENDING.value,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    job: Mapped["Job"] = relationship(back_populates="shipments")
    rows: Mapped[list["JobRow"]] = relationship(
        back_populates="job_shipment",
        passive_deletes=True,
        overlaps="job,rows",
    )


class JobRow(Base):
    """Preserves every non-blank input CSV row, including duplicates and invalid records."""

    __tablename__ = "job_rows"
    __table_args__ = (
        UniqueConstraint("job_id", "row_index", name="uq_job_rows_job_id_row_index"),
        ForeignKeyConstraint(
            ["job_id", "job_shipment_id"],
            ["job_shipments.job_id", "job_shipments.id"],
            name="fk_job_rows_job_id_job_shipment_id",
        ),
        CheckConstraint("row_index >= 1", name="ck_job_rows_row_index_positive"),
        CheckConstraint(
            "parse_status IN ('valid', 'duplicate', 'invalid')",
            name="ck_job_rows_parse_status_valid",
        ),
        CheckConstraint(
            "processing_status IN ('pending', 'processing', 'ok', 'not_found', 'failed')",
            name="ck_job_rows_processing_status_valid",
        ),
        CheckConstraint(
            "parse_status != 'invalid' OR job_shipment_id IS NULL",
            name="ck_job_rows_invalid_no_shipment",
        ),
        Index("ix_job_rows_job_id", "job_id"),
        Index("ix_job_rows_processing_status", "processing_status"),
        Index("ix_job_rows_job_shipment_id", "job_shipment_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
    )
    row_index: Mapped[int] = mapped_column(Integer, nullable=False)
    raw_tracking_number: Mapped[str] = mapped_column(String(255), nullable=False)
    normalized_tracking_number: Mapped[str | None] = mapped_column(
        String(64), nullable=True
    )
    order_id: Mapped[str | None] = mapped_column(String(255), nullable=True)

    parse_status: Mapped[str] = mapped_column(String(32), nullable=False)
    processing_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=ProcessingStatus.PENDING.value,
        server_default=ProcessingStatus.PENDING.value,
    )
    error: Mapped[str | None] = mapped_column(Text, nullable=True)

    job_shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    job: Mapped["Job"] = relationship(back_populates="rows")
    job_shipment: Mapped["JobShipment | None"] = relationship(
        back_populates="rows",
        overlaps="job,rows",
    )
