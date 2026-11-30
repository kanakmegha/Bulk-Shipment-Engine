"""Pydantic response schemas for job creation and inspection endpoints."""

from __future__ import annotations

import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict


class JobResponse(BaseModel):
    """Job summary returned by POST /jobs and GET /jobs/{id}.

    Includes both ``state`` (required by run_scenario.sh) and ``status``.
    """

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    filename: str
    state: str
    status: str
    total_rows: int
    unique_shipments: int
    processed_rows: int
    successful_rows: int
    not_found_rows: int
    failed_rows: int
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None


class JobRowResponse(BaseModel):
    """Individual ingested CSV row representation."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    row_index: int
    raw_tracking_number: str
    normalized_tracking_number: str | None
    order_id: str | None
    parse_status: str
    processing_status: str
    error: str | None
    job_shipment_id: uuid.UUID | None


class JobRowsPageResponse(BaseModel):
    """Paginated list of ingested rows for a job."""

    job_id: uuid.UUID
    total: int
    limit: int
    offset: int
    items: list[JobRowResponse]
