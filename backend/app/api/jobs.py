"""Job upload and inspection API endpoints.

Mounted at both ``/jobs`` (evaluator run_scenario.sh contract) and ``/api/v1/jobs``.
"""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.database.session import get_db
from app.models import Job, JobRow, JobShipment, ParseStatus, ProcessingStatus
from app.schemas.job import JobResponse, JobRowResponse, JobRowsPageResponse
from app.services.csv_parser import CSVParseError
from app.services.job_ingestion import UploadTooLargeError, ingest_csv_job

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
async def create_job(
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
        await file.close()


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
    return _to_job_response(job, _count_unique_shipments(db, job.id))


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
