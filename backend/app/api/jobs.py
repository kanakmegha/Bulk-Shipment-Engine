"""Job upload and inspection API endpoints.

Mounted at both ``/jobs`` (evaluator run_scenario.sh contract) and ``/api/v1/jobs``.
"""

from __future__ import annotations

from datetime import datetime
import uuid

from fastapi import APIRouter, Depends, File, HTTPException, Query, Request, UploadFile, status
from fastapi.responses import StreamingResponse
from sqlalchemy import case, func, select
from sqlalchemy.orm import Session

from app.database.session import get_db
from app.models import (
    Job,
    JobRow,
    JobShipment,
    JobStatus,
    ParseStatus,
    ProcessingStatus,
    ProcessingTask,
    TaskStatus,
    TaskType,
)
from app.schemas.job import (
    JobProgressResponse,
    JobResponse,
    JobRowResponse,
    JobRowsPageResponse,
    PipelineStagesProgress,
    RetrySummary,
    StageTaskCounts,
    TaskActivityItem,
)
from app.services.csv_parser import CSVParseError
from app.services.job_ingestion import UploadTooLargeError, ingest_csv_job
from app.services.result_export import iter_job_result_csv

router = APIRouter(tags=["jobs"])


def _to_job_response(job: Job, unique_shipments: int) -> JobResponse:
    return JobResponse(
        id=job.id,
        filename=job.filename,
        state=job.status,
        status=job.status,
        total_rows=job.total_rows,
        unique_shipments=unique_shipments,
        processed_rows=job.processed_rows,
        successful_rows=job.successful_rows,
        not_found_rows=job.not_found_rows,
        failed_rows=job.failed_rows,
        created_at=job.created_at,
        started_at=job.started_at,
        completed_at=job.completed_at,
    )


def _count_unique_shipments(db: Session, job_id: uuid.UUID) -> int:
    count = db.scalar(
        select(func.count(JobShipment.id)).where(JobShipment.job_id == job_id)
    )
    return int(count or 0)


@router.post("", response_model=JobResponse, status_code=status.HTTP_201_CREATED)
def create_job(
    request: Request,
    file: UploadFile = File(...),
    db: Session = Depends(get_db),
) -> JobResponse:
    """Upload a CSV file and create a new enrichment job."""
    try:
        job, unique_shipments = ingest_csv_job(
            db=db,
            filename=file.filename or "upload.csv",
            stream=file.file,
        )
        pool = getattr(request.app.state, "worker_pool", None)
        if pool is not None:
            pool.notify_work_available()
        return _to_job_response(job, unique_shipments)
    except UploadTooLargeError as exc:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=str(exc),
        ) from exc
    except CSVParseError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    finally:
        file.file.close()


@router.get("", response_model=list[JobResponse])
def list_jobs(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> list[JobResponse]:
    """List recent jobs ordered by creation time descending."""
    jobs = db.scalars(
        select(Job).order_by(Job.created_at.desc()).limit(limit).offset(offset)
    ).all()
    if not jobs:
        return []

    job_ids = [j.id for j in jobs]
    counts_rows = db.execute(
        select(JobShipment.job_id, func.count(JobShipment.id))
        .where(JobShipment.job_id.in_(job_ids))
        .group_by(JobShipment.job_id)
    ).all()
    counts_by_job = {job_id: int(cnt) for job_id, cnt in counts_rows}
    return [_to_job_response(j, counts_by_job.get(j.id, 0)) for j in jobs]


def _get_live_job_row_counts(
    db: Session, job: Job
) -> tuple[int, int, int, int, int]:
    """Return authoritative (total, processed, ok, not_found, failed) row counts.

    For running/queued jobs, aggregates directly from ``job_rows`` in one SQL
    GROUP BY query without writing to the shared ``jobs`` row. For terminal jobs,
    returns the finalized ``jobs`` counters.
    """
    if job.status not in (JobStatus.QUEUED.value, JobStatus.RUNNING.value):
        return (
            job.total_rows,
            job.processed_rows,
            job.successful_rows,
            job.not_found_rows,
            job.failed_rows,
        )
    rows = db.execute(
        select(JobRow.processing_status, func.count(JobRow.id))
        .where(JobRow.job_id == job.id)
        .group_by(JobRow.processing_status)
    ).all()
    if not rows:
        return (
            job.total_rows,
            job.processed_rows,
            job.successful_rows,
            job.not_found_rows,
            job.failed_rows,
        )
    counts = {str(st): int(cnt or 0) for st, cnt in rows}
    ok = counts.get(ProcessingStatus.OK.value, 0)
    nf = counts.get(ProcessingStatus.NOT_FOUND.value, 0)
    failed = counts.get(ProcessingStatus.FAILED.value, 0)
    processed = ok + nf + failed
    return (job.total_rows, processed, ok, nf, failed)


@router.get("/{job_id}", response_model=JobResponse)
def get_job(
    job_id: uuid.UUID,
    db: Session = Depends(get_db),
) -> JobResponse:
    """Retrieve metadata and counters for a single job."""
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found",
        )
    total_rows, processed_rows, ok_rows, nf_rows, failed_rows = _get_live_job_row_counts(
        db, job
    )
    resp = _to_job_response(job, _count_unique_shipments(db, job.id))
    return resp.model_copy(
        update={
            "total_rows": total_rows,
            "processed_rows": processed_rows,
            "successful_rows": ok_rows,
            "not_found_rows": nf_rows,
            "failed_rows": failed_rows,
        }
    )


@router.get("/{job_id}/rows", response_model=JobRowsPageResponse)
def get_job_rows(
    job_id: uuid.UUID,
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    parse_status: ParseStatus | None = Query(default=None),
    processing_status: ProcessingStatus | None = Query(default=None),
    db: Session = Depends(get_db),
) -> JobRowsPageResponse:
    """Retrieve paginated input rows for a job ordered by original row_index."""
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found",
        )

    filters = [JobRow.job_id == job_id]
    if parse_status is not None:
        filters.append(JobRow.parse_status == parse_status.value)
    if processing_status is not None:
        filters.append(JobRow.processing_status == processing_status.value)

    total = int(
        db.scalar(select(func.count(JobRow.id)).where(*filters)) or 0
    )
    rows = db.scalars(
        select(JobRow)
        .where(*filters)
        .order_by(JobRow.row_index.asc())
        .limit(limit)
        .offset(offset)
    ).all()

    return JobRowsPageResponse(
        job_id=job_id,
        total=total,
        limit=limit,
        offset=offset,
        items=[JobRowResponse.model_validate(r) for r in rows],
    )


def _build_stage_counts(status_map: dict[str, int]) -> StageTaskCounts:
    queued = status_map.get(TaskStatus.QUEUED.value, 0)
    running = status_map.get(TaskStatus.RUNNING.value, 0)
    retry_wait = status_map.get(TaskStatus.RETRY_WAIT.value, 0)
    completed = status_map.get(TaskStatus.COMPLETED.value, 0)
    failed = status_map.get(TaskStatus.FAILED.value, 0)
    total = queued + running + retry_wait + completed + failed
    pct = round((completed / total) * 100.0, 2) if total > 0 else 0.0
    return StageTaskCounts(
        queued=queued,
        running=running,
        retry_wait=retry_wait,
        completed=completed,
        failed=failed,
        total=total,
        progress_percentage=pct,
    )


@router.get("/{job_id}/progress", response_model=JobProgressResponse)
def get_job_progress(
    job_id: uuid.UUID,
    task_type: TaskType | None = Query(default=None),
    task_status: TaskStatus | None = Query(default=None),
    tasks_limit: int = Query(default=25, ge=1, le=100),
    tasks_offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> JobProgressResponse:
    """Return a compact, SQL-aggregated live progress snapshot for a job.

    Never loads JobRows or all ProcessingTasks into memory.
    """
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found",
        )

    unique_shipments = _count_unique_shipments(db, job_id)

    # Single SQL GROUP BY aggregation for all task counts, last activity, and next retry.
    agg_rows = db.execute(
        select(
            ProcessingTask.task_type,
            ProcessingTask.status,
            func.count(ProcessingTask.id),
            func.max(ProcessingTask.updated_at),
            func.min(
                case(
                    (
                        ProcessingTask.status == TaskStatus.RETRY_WAIT.value,
                        ProcessingTask.available_at,
                    ),
                    else_=None,
                )
            ),
        )
        .where(ProcessingTask.job_id == job_id)
        .group_by(ProcessingTask.task_type, ProcessingTask.status)
    ).all()

    by_type: dict[str, dict[str, int]] = {
        TaskType.LOOKUP_BATCH.value: {},
        TaskType.EVENTS_PAGE.value: {},
        TaskType.ADDRESS_VALIDATE_BATCH.value: {},
    }
    last_activity_at: datetime | None = job.completed_at or job.started_at or job.created_at
    next_retry_at: datetime | None = None
    retrying_tasks = 0
    failed_tasks = 0

    for t_type, t_status, cnt, max_upd, min_retry in agg_rows:
        count_int = int(cnt or 0)
        if t_type in by_type:
            by_type[t_type][t_status] = count_int
        if t_status == TaskStatus.RETRY_WAIT.value:
            retrying_tasks += count_int
            if min_retry is not None and (
                next_retry_at is None or min_retry < next_retry_at
            ):
                next_retry_at = min_retry
        elif t_status == TaskStatus.FAILED.value:
            failed_tasks += count_int
        if max_upd is not None and (
            last_activity_at is None or max_upd > last_activity_at
        ):
            last_activity_at = max_upd

    # Filtered, paginated recent task activity (bounded by tasks_limit <= 100).
    task_filters = [ProcessingTask.job_id == job_id]
    if task_type is not None:
        task_filters.append(ProcessingTask.task_type == task_type.value)
    if task_status is not None:
        task_filters.append(ProcessingTask.status == task_status.value)

    tasks_total = int(
        db.scalar(select(func.count(ProcessingTask.id)).where(*task_filters)) or 0
    )
    recent_task_rows = db.scalars(
        select(ProcessingTask)
        .where(*task_filters)
        .order_by(ProcessingTask.updated_at.desc(), ProcessingTask.created_at.desc())
        .limit(tasks_limit)
        .offset(tasks_offset)
    ).all()

    recent_errors = list(
        dict.fromkeys(
            t.last_error
            for t in recent_task_rows
            if t.last_error
            and t.status in (TaskStatus.RETRY_WAIT.value, TaskStatus.FAILED.value)
        )
    )[:5]

    total_rows, processed_rows, ok_rows, nf_rows, failed_rows = _get_live_job_row_counts(
        db, job
    )
    pending_rows = max(0, total_rows - processed_rows)
    progress_pct = (
        round((processed_rows / total_rows) * 100.0, 2)
        if total_rows > 0
        else 0.0
    )

    return JobProgressResponse(
        job_id=job.id,
        status=job.status,
        state=job.status,
        total_rows=total_rows,
        unique_shipments=unique_shipments,
        processed_rows=processed_rows,
        successful_rows=ok_rows,
        not_found_rows=nf_rows,
        failed_rows=failed_rows,
        pending_rows=pending_rows,
        progress_percentage=progress_pct,
        stages=PipelineStagesProgress(
            lookup_batch=_build_stage_counts(by_type[TaskType.LOOKUP_BATCH.value]),
            events_page=_build_stage_counts(by_type[TaskType.EVENTS_PAGE.value]),
            address_validate_batch=_build_stage_counts(
                by_type[TaskType.ADDRESS_VALIDATE_BATCH.value]
            ),
        ),
        retry_summary=RetrySummary(
            retrying_tasks=retrying_tasks,
            failed_tasks=failed_tasks,
            next_retry_at=next_retry_at,
            recent_errors=recent_errors,
        ),
        last_activity_at=last_activity_at,
        tasks_total=tasks_total,
        tasks_limit=tasks_limit,
        tasks_offset=tasks_offset,
        recent_tasks=[TaskActivityItem.model_validate(t) for t in recent_task_rows],
    )


@router.get("/{job_id}/results")
def download_job_results_csv(
    job_id: uuid.UUID,
    db: Session = Depends(get_db),
) -> StreamingResponse:
    """Stream the enriched Result CSV (one row per original input row, supports partial results)."""
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found",
        )

    filename = f"job-{job_id}-results.csv"
    return StreamingResponse(
        iter_job_result_csv(db, job_id),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )
