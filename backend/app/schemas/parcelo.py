"""Pydantic v2 request/response schemas and metadata for the Parcelo API."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class ParceloAddress(BaseModel):
    """Destination address payload used by Parcelo shipments and validation."""

    line1: str
    city: str
    postal_code: str
    country: str


class ParceloOrigin(BaseModel):
    """Shipment origin payload returned by Parcelo."""

    city: str
    state: str
    country: str


class ParceloShipment(BaseModel):
    """Canonical shipment object returned by POST /v1/shipments:batchLookup."""

    id: str
    tracking_number: str
    carrier: str
    status: Literal[
        "label_created",
        "in_transit",
        "out_for_delivery",
        "delivered",
        "exception",
    ]
    origin: ParceloOrigin
    destination: ParceloAddress


class BatchLookupItem(BaseModel):
    """Single item in POST /v1/shipments:batchLookup response."""

    tracking_number: str
    found: bool | None = None
    error: Literal["temporarily_unavailable", "invalid_tracking_number"] | None = None
    shipment: ParceloShipment | None = None


class BatchLookupResponse(BaseModel):
    """Response body for POST /v1/shipments:batchLookup."""

    results: list[BatchLookupItem]


class ParceloEvent(BaseModel):
    """Single tracking event returned by GET /v1/shipments/{id}/events."""

    event_id: str
    occurred_at: datetime
    description: str
    location: str


class EventsPageResponse(BaseModel):
    """Response body for GET /v1/shipments/{id}/events."""

    shipment_id: str
    events: list[ParceloEvent]
    next_cursor: str | None = None


class AddressValidationResultItem(BaseModel):
    """Single item in POST /v1/addresses:validate response."""

    index: int
    status: Literal["valid", "corrected", "invalid"]
    normalized: ParceloAddress | None = None


class AddressValidateResponse(BaseModel):
    """Response body for POST /v1/addresses:validate."""

    results: list[AddressValidationResultItem]


class RateLimitHeaders(BaseModel):
    """Parsed Parcelo rate-limit and Retry-After response headers."""

    model_config = ConfigDict(frozen=True)

    limit: int | None = None
    remaining: int | None = None
    reset: int | None = None
    retry_after: int | None = None


class RequestLogRecord(BaseModel):
    """Sanitized request metadata suitable for ApiRequestLog persistence.

    Never contains API keys or authorization headers.
    """

    model_config = ConfigDict(frozen=True)

    endpoint: str
    attempt_number: int
    http_status: int | None = None
    duration_ms: int
    request_timestamp: datetime
    error_type: str | None = None
    error_message: str | None = None
    task_id: uuid.UUID | None = None
