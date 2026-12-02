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


class StageTaskCounts(BaseModel):
    """Task status counts and completion percentage for a single pipeline stage."""

    queued: int = 0
    running: int = 0
    retry_wait: int = 0
    completed: int = 0
    failed: int = 0
    total: int = 0
    progress_percentage: float = 0.0


class PipelineStagesProgress(BaseModel):
    """Task-level progress grouped by the three enrichment pipeline stages."""

    lookup_batch: StageTaskCounts
    events_page: StageTaskCounts
    address_validate_batch: StageTaskCounts


class TaskActivityItem(BaseModel):
    """Compact task activity row for the live monitor's task table."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    task_type: str
    status: str
    attempt_count: int
    last_error: str | None = None
    available_at: datetime
    updated_at: datetime


class RetrySummary(BaseModel):
    """Aggregate retry and error visibility for the job."""

    retrying_tasks: int = 0
    failed_tasks: int = 0
    next_retry_at: datetime | None = None
    recent_errors: list[str] = []


class JobProgressResponse(BaseModel):
    """Compact live progress snapshot returned by GET /jobs/{job_id}/progress."""

    job_id: uuid.UUID
    status: str
    state: str
    total_rows: int
    unique_shipments: int
    processed_rows: int
    successful_rows: int
    not_found_rows: int
    failed_rows: int
    pending_rows: int
    progress_percentage: float
    stages: PipelineStagesProgress
    retry_summary: RetrySummary
    last_activity_at: datetime | None = None
    tasks_total: int = 0
    tasks_limit: int = 25
    tasks_offset: int = 0
    recent_tasks: list[TaskActivityItem] = []
