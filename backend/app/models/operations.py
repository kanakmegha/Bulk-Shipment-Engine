"""SQLAlchemy ORM models for shared rate-limit state and API request logs."""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.database.base import Base


class RateLimitState(Base):
    """Shared PostgreSQL token-bucket and lockout state for Parcelo API coordination."""

    __tablename__ = "rate_limit_state"
    __table_args__ = (
        CheckConstraint(
            "bucket_name IN ('global', 'core', 'validate')",
            name="ck_rate_limit_state_bucket_name_valid",
        ),
        CheckConstraint(
            "sustained_rate_per_sec > 0", name="ck_rate_limit_state_rate_positive"
        ),
        CheckConstraint(
            "burst_capacity > 0", name="ck_rate_limit_state_burst_positive"
        ),
        CheckConstraint(
            "available_tokens >= 0", name="ck_rate_limit_state_tokens_non_negative"
        ),
        CheckConstraint(
            "max_concurrency > 0", name="ck_rate_limit_state_max_concurrency_positive"
        ),
        CheckConstraint(
            "in_flight_count >= 0", name="ck_rate_limit_state_in_flight_non_negative"
        ),
        CheckConstraint(
            "in_flight_count <= max_concurrency",
            name="ck_rate_limit_state_in_flight_lte_max",
        ),
    )

    bucket_name: Mapped[str] = mapped_column(String(32), primary_key=True)
    sustained_rate_per_sec: Mapped[Decimal] = mapped_column(
        Numeric(10, 2), nullable=False
    )
    burst_capacity: Mapped[int] = mapped_column(Integer, nullable=False)
    available_tokens: Mapped[Decimal] = mapped_column(Numeric(10, 4), nullable=False)
    max_concurrency: Mapped[int] = mapped_column(
        Integer, nullable=False, default=16, server_default="16"
    )
    in_flight_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_refill_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    retry_after_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lockout_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class InFlightReservation(Base):
    """Expiring lease for a single global Parcelo HTTP concurrency slot (max 16)."""

    __tablename__ = "in_flight_reservations"
    __table_args__ = (
        CheckConstraint(
            "bucket_name IS NULL OR bucket_name IN ('core', 'validate')",
            name="ck_in_flight_reservations_bucket_valid",
        ),
        CheckConstraint(
            "expires_at > created_at",
            name="ck_in_flight_reservations_expires_after_created",
        ),
        Index("ix_in_flight_reservations_expires_at", "expires_at"),
        Index("ix_in_flight_reservations_worker_id", "worker_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    worker_id: Mapped[str] = mapped_column(String(128), nullable=False)
    bucket_name: Mapped[str | None] = mapped_column(String(32), nullable=True)
    endpoint: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )


class ApiRequestLog(Base):
    """Structured log of outbound Parcelo API calls for debugging and observability."""

    __tablename__ = "api_request_logs"
    __table_args__ = (
        CheckConstraint(
            "attempt_number >= 1", name="ck_api_request_logs_attempt_positive"
        ),
        CheckConstraint(
            "duration_ms >= 0", name="ck_api_request_logs_duration_non_negative"
        ),
        Index("ix_api_request_logs_task_id", "task_id"),
        Index(
            "ix_api_request_logs_http_status_ts", "http_status", "request_timestamp"
        ),
        Index("ix_api_request_logs_endpoint_ts", "endpoint", "request_timestamp"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    task_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("processing_tasks.id", ondelete="SET NULL"),
        nullable=True,
    )
    endpoint: Mapped[str] = mapped_column(String(255), nullable=False)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    duration_ms: Mapped[int] = mapped_column(Integer, nullable=False)
    request_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    error_type: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
