"""Regression tests for terminal lease-expiry failure propagation and live JobRow progress."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import delete

from app.api.jobs import get_job, get_job_progress
from app.database.session import SessionLocal
from app.models import (
    EnrichmentStepStatus,
    Job,
    JobRow,
    JobShipment,
    JobStatus,
    LookupStatus,
    ParseStatus,
    ProcessingStatus,
    ProcessingTask,
    TaskStatus,
    TaskType,
)
from app.services.task_scheduler import reclaim_expired_leases


@pytest.fixture()
def cleanup_jobs():
    job_ids: list[uuid.UUID] = []
    yield job_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
        db.commit()


def test_reclaim_expired_events_page_terminal_propagates_to_shipment_duplicate_rows_and_job(
    cleanup_jobs,
) -> None:
    """When the last events_page task hits max lease-expiry attempts, shipment, duplicate rows, and job finalize."""
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        job = Job(
            filename="term_fail.csv",
            total_rows=2,
            processed_rows=0,
            status=JobStatus.RUNNING.value,
        )
        db.add(job)
        db.flush()
        cleanup_jobs.append(job.id)

        js = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PXTERM000001",
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.PENDING.value,
            address_status=EnrichmentStepStatus.SKIPPED.value,
            overall_status=ProcessingStatus.PROCESSING.value,
        )
        db.add(js)
        db.flush()

        # Two duplicate JobRows pointing to the same JobShipment.
        r1 = JobRow(
            job_id=job.id,
            job_shipment_id=js.id,
            row_index=1,
            raw_tracking_number="PXTERM000001",
            normalized_tracking_number="PXTERM000001",
            parse_status=ParseStatus.VALID.value,
            processing_status=ProcessingStatus.PENDING.value,
        )
        r2 = JobRow(
            job_id=job.id,
            job_shipment_id=js.id,
            row_index=2,
            raw_tracking_number="pxterm000001",
            normalized_tracking_number="PXTERM000001",
            parse_status=ParseStatus.VALID.value,
            processing_status=ProcessingStatus.PENDING.value,
        )
        task = ProcessingTask(
            job_id=job.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.RUNNING.value,
            attempt_count=5,
            lease_token=uuid.uuid4(),
            lease_until=now - timedelta(seconds=10),
        )
        db.add_all([r1, r2, task])
        db.commit()

        reclaimed = reclaim_expired_leases(db, max_attempts=5, now=now)
        db.commit()
        assert reclaimed == 1

        # Calling reclaim_expired_leases again is a strict no-op (idempotent).
        assert reclaim_expired_leases(db, max_attempts=5, now=now) == 0

        reloaded_task = db.get(ProcessingTask, task.id)
        reloaded_js = db.get(JobShipment, js.id)
        reloaded_r1 = db.get(JobRow, r1.id)
        reloaded_r2 = db.get(JobRow, r2.id)
        reloaded_job = db.get(Job, job.id)

        assert reloaded_task is not None and reloaded_task.status == TaskStatus.FAILED.value
        assert reloaded_js is not None
        assert reloaded_js.events_status == EnrichmentStepStatus.FAILED.value
        assert reloaded_js.overall_status == ProcessingStatus.FAILED.value
        assert reloaded_r1 is not None and reloaded_r1.processing_status == ProcessingStatus.FAILED.value
        assert reloaded_r2 is not None and reloaded_r2.processing_status == ProcessingStatus.FAILED.value
        assert reloaded_job is not None
        assert reloaded_job.status == JobStatus.DONE.value
        assert reloaded_job.processed_rows == 2
        assert reloaded_job.failed_rows == 2


def test_reclaim_expired_events_page_retry_wait_does_not_propagate_failure(
    cleanup_jobs,
) -> None:
    """Tasks reclaimed to retry_wait (attempt_count < max_attempts) must NOT fail shipment or rows."""
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        job = Job(filename="retry_only.csv", total_rows=1, status=JobStatus.RUNNING.value)
        db.add(job)
        db.flush()
        cleanup_jobs.append(job.id)

        js = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PXRETRY00001",
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.PENDING.value,
            overall_status=ProcessingStatus.PROCESSING.value,
        )
        db.add(js)
        db.flush()

        r1 = JobRow(
            job_id=job.id,
            job_shipment_id=js.id,
            row_index=1,
            raw_tracking_number="PXRETRY00001",
            normalized_tracking_number="PXRETRY00001",
            parse_status=ParseStatus.VALID.value,
            processing_status=ProcessingStatus.PENDING.value,
        )
        task = ProcessingTask(
            job_id=job.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.RUNNING.value,
            attempt_count=2,
            lease_token=uuid.uuid4(),
            lease_until=now - timedelta(seconds=10),
        )
        db.add_all([r1, task])
        db.commit()

        reclaimed = reclaim_expired_leases(db, max_attempts=5, now=now)
        db.commit()
        assert reclaimed == 1

        reloaded_task = db.get(ProcessingTask, task.id)
        reloaded_js = db.get(JobShipment, js.id)
        reloaded_r1 = db.get(JobRow, r1.id)
        assert reloaded_task is not None and reloaded_task.status == TaskStatus.RETRY_WAIT.value
        assert reloaded_js is not None and reloaded_js.overall_status == ProcessingStatus.PROCESSING.value
        assert reloaded_r1 is not None and reloaded_r1.processing_status == ProcessingStatus.PENDING.value


def test_live_progress_aggregates_authoritative_job_rows_for_running_job(
    cleanup_jobs,
) -> None:
    """Running job endpoints must reflect authoritative JobRow counts even when jobs.processed_rows is stale."""
    with SessionLocal() as db:
        # Simulate stale jobs counters (0 processed) while JobRows already have 2 ok, 1 nf, 1 failed, 1 pending.
        job = Job(
            filename="live_prog.csv",
            total_rows=5,
            processed_rows=0,
            successful_rows=0,
            not_found_rows=0,
            failed_rows=0,
            status=JobStatus.RUNNING.value,
        )
        db.add(job)
        db.flush()
        cleanup_jobs.append(job.id)

        statuses = [
            ProcessingStatus.OK.value,
            ProcessingStatus.OK.value,
            ProcessingStatus.NOT_FOUND.value,
            ProcessingStatus.FAILED.value,
            ProcessingStatus.PENDING.value,
        ]
        for idx, st in enumerate(statuses, start=1):
            db.add(
                JobRow(
                    job_id=job.id,
                    row_index=idx,
                    raw_tracking_number=f"PXLIVE{idx:06d}",
                    normalized_tracking_number=f"PXLIVE{idx:06d}",
                    parse_status=ParseStatus.VALID.value,
                    processing_status=st,
                )
            )
        db.commit()

        job_resp = get_job(job.id, db=db)
        assert job_resp.total_rows == 5
        assert job_resp.processed_rows == 4
        assert job_resp.successful_rows == 2
        assert job_resp.not_found_rows == 1
        assert job_resp.failed_rows == 1

        prog_resp = get_job_progress(
            job.id,
            task_type=None,
            task_status=None,
            tasks_limit=25,
            tasks_offset=0,
            db=db,
        )
        assert prog_resp.total_rows == 5
        assert prog_resp.processed_rows == 4
        assert prog_resp.successful_rows == 2
        assert prog_resp.not_found_rows == 1
        assert prog_resp.failed_rows == 1
        assert prog_resp.pending_rows == 1
        assert prog_resp.progress_percentage == 80.0
