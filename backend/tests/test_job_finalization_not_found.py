"""Focused regression tests for events_page shipment_not_found, not_found propagation, and stale-job recovery."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import uuid

import httpx
import pytest
from sqlalchemy import delete, select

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
    Shipment,
    TaskStatus,
    TaskType,
)
from app.services.job_finalization import finalize_job_state, recover_completed_jobs
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import ParceloRateLimiter
from app.services.worker import EnrichmentWorker


@pytest.fixture()
def cleanup_jobs():
    job_ids: list[uuid.UUID] = []
    parcelo_ids: list[str] = []
    yield job_ids, parcelo_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
        if parcelo_ids:
            db.execute(
                delete(Shipment).where(Shipment.parcelo_shipment_id.in_(parcelo_ids))
            )
        db.commit()


def _seed_events_job(
    job_ids: list[uuid.UUID],
    parcelo_ids: list[str],
    *,
    num_rows: int = 2,
    created_offset_s: int = 0,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]:
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    tn = f"PX{uuid.uuid4().int % 10**10:010d}"
    parcelo_ids.append(p_id)
    with SessionLocal() as db:
        shipment = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number=tn,
            carrier="UPS",
            status="in_transit",
        )
        job = Job(
            filename="not_found_reg.csv",
            status=JobStatus.RUNNING.value,
            total_rows=num_rows,
            created_at=datetime.now(timezone.utc) - timedelta(seconds=created_offset_s),
        )
        db.add_all([shipment, job])
        db.flush()
        job_ids.append(job.id)

        js = JobShipment(
            job_id=job.id,
            normalized_tracking_number=tn,
            shipment_id=shipment.id,
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.PENDING.value,
            address_status=EnrichmentStepStatus.PENDING.value,
            overall_status=ProcessingStatus.PROCESSING.value,
        )
        db.add(js)
        db.flush()

        for idx in range(1, num_rows + 1):
            db.add(
                JobRow(
                    job_id=job.id,
                    job_shipment_id=js.id,
                    row_index=idx,
                    raw_tracking_number=tn,
                    normalized_tracking_number=tn,
                    parse_status=ParseStatus.VALID.value if idx == 1 else ParseStatus.DUPLICATE.value,
                    processing_status=ProcessingStatus.PENDING.value,
                )
            )

        task = ProcessingTask(
            job_id=job.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.QUEUED.value,
        )
        db.add(task)
        db.commit()
        return job.id, js.id, task.id, p_id


def test_events_page_shipment_not_found_transitions_multiple_rows_and_finalizes(cleanup_jobs) -> None:
    job_ids, parcelo_ids = cleanup_jobs
    job_id, js_id, _, _ = _seed_events_job(job_ids, parcelo_ids, num_rows=3)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": "shipment_not_found"})

    client = ParceloClient(
        base_url="http://parcelo.test",
        api_key="test",
        transport=httpx.MockTransport(handler),
    )
    limiter = ParceloRateLimiter(SessionLocal, worker_id="w-nf")
    worker = EnrichmentWorker(SessionLocal, client, limiter, worker_id="w-nf", max_attempts=3)

    asyncio.run(worker.run_once())
    asyncio.run(client.aclose())

    with SessionLocal() as db:
        js = db.get(JobShipment, js_id)
        job = db.get(Job, job_id)
        rows = db.scalars(select(JobRow).where(JobRow.job_id == job_id)).all()
        assert js is not None and job is not None
        assert js.events_status == EnrichmentStepStatus.SKIPPED.value
        assert js.address_status == EnrichmentStepStatus.SKIPPED.value
        assert js.overall_status == ProcessingStatus.NOT_FOUND.value
        assert all(r.processing_status == ProcessingStatus.NOT_FOUND.value for r in rows)
        assert job.not_found_rows == 3
        assert job.processed_rows == 3
        assert job.failed_rows == 0
        assert job.status == JobStatus.DONE.value


def test_events_page_permanent_non_404_error_marks_failed_and_finalizes(cleanup_jobs) -> None:
    job_ids, parcelo_ids = cleanup_jobs
    job_id, js_id, _, _ = _seed_events_job(job_ids, parcelo_ids, num_rows=2)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"error": "internal_error"})

    client = ParceloClient(
        base_url="http://parcelo.test",
        api_key="test",
        transport=httpx.MockTransport(handler),
    )
    limiter = ParceloRateLimiter(SessionLocal, worker_id="w-err")
    worker = EnrichmentWorker(SessionLocal, client, limiter, worker_id="w-err", max_attempts=1)

    asyncio.run(worker.run_once())
    asyncio.run(client.aclose())

    with SessionLocal() as db:
        js = db.get(JobShipment, js_id)
        job = db.get(Job, job_id)
        rows = db.scalars(select(JobRow).where(JobRow.job_id == job_id)).all()
        assert js is not None and job is not None
        assert js.events_status == EnrichmentStepStatus.FAILED.value
        assert js.overall_status == ProcessingStatus.FAILED.value
        assert all(r.processing_status == ProcessingStatus.FAILED.value for r in rows)
        assert job.failed_rows == 2
        assert job.processed_rows == 2
        assert job.status == JobStatus.DONE.value


def test_not_found_finalization_idempotent_and_concurrent_safe(cleanup_jobs) -> None:
    job_ids, parcelo_ids = cleanup_jobs
    job_id, js_id, task_id, _ = _seed_events_job(job_ids, parcelo_ids, num_rows=4)

    with SessionLocal() as db:
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        assert js is not None and task is not None
        js.overall_status = ProcessingStatus.NOT_FOUND.value
        task.status = TaskStatus.FAILED.value
        db.commit()

    def _run_finalize() -> None:
        with SessionLocal() as db:
            finalize_job_state(db, job_id, job_shipment_ids=[js_id], check_completion=True)
            db.commit()

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _: _run_finalize(), range(4)))
    # Repeated call after completion must not double-count
    _run_finalize()

    with SessionLocal() as db:
        job = db.get(Job, job_id)
        assert job is not None
        assert job.not_found_rows == 4
        assert job.processed_rows == 4
        assert job.status == JobStatus.DONE.value


def test_recover_completed_jobs_finalizes_stale_job_and_skips_missing_rows(cleanup_jobs) -> None:
    job_ids, parcelo_ids = cleanup_jobs
    # 1. Stale job with terminal JobShipment, 0 active tasks, and matching JobRows -> should finalize
    job_ok_id, js_ok_id, task_ok_id, _ = _seed_events_job(
        job_ids, parcelo_ids, num_rows=2, created_offset_s=120
    )
    # 2. Malformed fixture job with total_rows=1 but 0 JobRows -> must NOT be marked done
    job_bad_id = uuid.uuid4()
    job_ids.append(job_bad_id)

    with SessionLocal() as db:
        js = db.get(JobShipment, js_ok_id)
        task = db.get(ProcessingTask, task_ok_id)
        assert js is not None and task is not None
        js.overall_status = ProcessingStatus.NOT_FOUND.value
        task.status = TaskStatus.FAILED.value

        db.add(
            Job(
                id=job_bad_id,
                filename="malformed_no_rows.csv",
                status=JobStatus.RUNNING.value,
                total_rows=1,
                created_at=datetime.now(timezone.utc) - timedelta(seconds=120),
            )
        )
        db.commit()

    with SessionLocal() as db:
        recovered = recover_completed_jobs(db, stale_grace_seconds=30.0, max_candidates=20)
        db.commit()

    assert recovered >= 1
    with SessionLocal() as db:
        j_ok = db.get(Job, job_ok_id)
        j_bad = db.get(Job, job_bad_id)
        assert j_ok is not None and j_bad is not None
        assert j_ok.status == JobStatus.DONE.value
        assert j_ok.not_found_rows == 2
        assert j_bad.status == JobStatus.RUNNING.value
        assert j_bad.processed_rows == 0
