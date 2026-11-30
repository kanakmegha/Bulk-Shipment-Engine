"""SQLAlchemy ORM models for canonical shipments, events, and per-job address validations."""

from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database.base import Base


class AddressValidationStatus(str, Enum):
    """Validation status for a per-job deduplicated destination address."""

    PENDING = "pending"
    VALID = "valid"
    CORRECTED = "corrected"
    INVALID = "invalid"
    FAILED = "failed"


class Shipment(Base):
    """Canonical shipment record returned by Parcelo."""

    __tablename__ = "shipments"
    __table_args__ = (
        UniqueConstraint("parcelo_shipment_id", name="uq_shipments_parcelo_shipment_id"),
        UniqueConstraint(
            "normalized_tracking_number",
            "carrier",
            name="uq_shipments_tracking_number_carrier",
        ),
        CheckConstraint("event_count >= 0", name="ck_shipments_event_count_non_negative"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    parcelo_shipment_id: Mapped[str] = mapped_column(String(64), nullable=False)
    normalized_tracking_number: Mapped[str] = mapped_column(String(64), nullable=False)
    carrier: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(64), nullable=False)

    origin: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    destination: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    event_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    latest_event_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    latest_event_description: Mapped[str | None] = mapped_column(Text, nullable=True)
    latest_event_location: Mapped[str | None] = mapped_column(String(255), nullable=True)
    raw_payload: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    fetched_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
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

    events: Mapped[list["ShipmentEvent"]] = relationship(
        back_populates="shipment",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class ShipmentEvent(Base):
    """Individual tracking event associated with a canonical shipment."""

    __tablename__ = "shipment_events"
    __table_args__ = (
        UniqueConstraint(
            "shipment_id",
            "upstream_event_id",
            name="uq_shipment_events_shipment_id_upstream_event_id",
        ),
        Index("ix_shipment_events_shipment_id_occurred_at", "shipment_id", "occurred_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    shipment_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("shipments.id", ondelete="CASCADE"),
        nullable=False,
    )
    upstream_event_id: Mapped[str] = mapped_column(String(128), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    location: Mapped[str | None] = mapped_column(String(255), nullable=True)
    raw_payload: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    shipment: Mapped["Shipment"] = relationship(back_populates="events")


class AddressValidation(Base):
    """Per-job cached address validation result deduplicated by fingerprint."""

    __tablename__ = "address_validations"
    __table_args__ = (
        UniqueConstraint("job_id", "id", name="uq_address_validations_job_id_id"),
        UniqueConstraint(
            "job_id",
            "address_fingerprint",
            name="uq_address_validations_job_id_fingerprint",
        ),
        CheckConstraint(
            "normalization_version >= 1",
            name="ck_address_validations_norm_version_positive",
        ),
        CheckConstraint(
            "validation_status IN ('pending', 'valid', 'corrected', 'invalid', 'failed')",
            name="ck_address_validations_status_valid",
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
    address_fingerprint: Mapped[str] = mapped_column(String(128), nullable=False)
    normalization_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    normalized_address: Mapped[dict] = mapped_column(JSONB, nullable=False)
    validation_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=AddressValidationStatus.PENDING.value,
        server_default=AddressValidationStatus.PENDING.value,
    )
    validation_result: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    fetched_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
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
