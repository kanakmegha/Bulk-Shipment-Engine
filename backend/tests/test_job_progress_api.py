"""Tests for GET /jobs/{job_id}/progress live progress aggregation endpoint."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import io
import uuid

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import delete

from app.database.session import SessionLocal
from app.main import create_app
from app.models import (
    Job,
    JobShipment,
    JobStatus,
    ProcessingTask,
    TaskStatus,
    TaskType,
)
from app.services.job_ingestion import ingest_csv_job


@pytest.fixture()
def client():
    app = create_app()
    return TestClient(app)


@pytest.fixture()
def cleanup_jobs():
    job_ids: list[uuid.UUID] = []
    yield job_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
            db.commit()


def test_progress_missing_job_returns_404(client: TestClient) -> None:
    resp = client.get(f"/jobs/{uuid.uuid4()}/progress")
    assert resp.status_code == 404


def test_progress_aggregation_grouping_and_filtering(
    client: TestClient, cleanup_jobs: list[uuid.UUID]
) -> None:
    now = datetime.now(timezone.utc)
    next_retry = now + timedelta(seconds=15)

    with SessionLocal() as db:
        job = Job(
            filename="agg.csv",
            status=JobStatus.RUNNING.value,
            total_rows=100,
            processed_rows=45,
            successful_rows=30,
            not_found_rows=10,
            failed_rows=5,
            started_at=now - timedelta(seconds=60),
        )
        db.add(job)
        db.flush()
        cleanup_jobs.append(job.id)
        job_id = job.id

        js1 = JobShipment(job_id=job_id, normalized_tracking_number="PX9000000001")
        js2 = JobShipment(job_id=job_id, normalized_tracking_number="PX9000000002")
        db.add_all([js1, js2])
        db.flush()

        db.add_all(
            [
                ProcessingTask(
                    job_id=job_id,
                    task_type=TaskType.LOOKUP_BATCH.value,
                    status=TaskStatus.COMPLETED.value,
                    attempt_count=1,
                ),
                ProcessingTask(
                    job_id=job_id,
                    task_type=TaskType.LOOKUP_BATCH.value,
                    status=TaskStatus.RETRY_WAIT.value,
                    attempt_count=2,
                    last_error="timeout:Request timed out",
                    available_at=next_retry,
                ),
                ProcessingTask(
                    job_id=job_id,
                    job_shipment_id=js1.id,
                    task_type=TaskType.EVENTS_PAGE.value,
                    status=TaskStatus.QUEUED.value,
                    attempt_count=0,
                ),
                ProcessingTask(
                    job_id=job_id,
                    job_shipment_id=js2.id,
                    task_type=TaskType.EVENTS_PAGE.value,
                    status=TaskStatus.RUNNING.value,
                    attempt_count=1,
                ),
                ProcessingTask(
                    job_id=job_id,
                    task_type=TaskType.ADDRESS_VALIDATE_BATCH.value,
                    status=TaskStatus.FAILED.value,
                    attempt_count=1,
                    last_error="ambiguous_billable_outcome:timeout",
                ),
            ]
        )
        db.commit()

    resp = client.get(f"/jobs/{job_id}/progress")
    assert resp.status_code == 200
    body = resp.json()

    assert body["job_id"] == str(job_id)
    assert body["status"] == "running"
    assert body["total_rows"] == 100
    assert body["processed_rows"] == 45
    assert body["successful_rows"] == 30
    assert body["not_found_rows"] == 10
    assert body["failed_rows"] == 5
    assert body["pending_rows"] == 55
    assert body["progress_percentage"] == 45.0

    # Stage counts grouped accurately
    assert body["stages"]["lookup_batch"]["completed"] == 1
    assert body["stages"]["lookup_batch"]["retry_wait"] == 1
    assert body["stages"]["lookup_batch"]["total"] == 2
    assert body["stages"]["lookup_batch"]["progress_percentage"] == 50.0

    assert body["stages"]["events_page"]["queued"] == 1
    assert body["stages"]["events_page"]["running"] == 1
    assert body["stages"]["events_page"]["total"] == 2
    assert body["stages"]["events_page"]["progress_percentage"] == 0.0

    assert body["stages"]["address_validate_batch"]["failed"] == 1
    assert body["stages"]["address_validate_batch"]["total"] == 1

    # Retry summary
    assert body["retry_summary"]["retrying_tasks"] == 1
    assert body["retry_summary"]["failed_tasks"] == 1
    assert body["retry_summary"]["next_retry_at"] is not None
    assert "timeout:Request timed out" in body["retry_summary"]["recent_errors"]
    assert body["tasks_total"] == 5
    assert len(body["recent_tasks"]) == 5

    # Filtering by task_type and task_status
    filtered = client.get(
        f"/jobs/{job_id}/progress",
        params={"task_type": "lookup_batch", "task_status": "retry_wait", "tasks_limit": 10},
    )
    assert filtered.status_code == 200
    fbody = filtered.json()
    assert fbody["tasks_total"] == 1
    assert len(fbody["recent_tasks"]) == 1
    assert fbody["recent_tasks"][0]["last_error"] == "timeout:Request timed out"


def test_progress_duplicate_rows_not_counted_as_tasks(
    client: TestClient, cleanup_jobs: list[uuid.UUID]
) -> None:
    csv_bytes = (
        b"tracking_number\n"
        b"PX1000000801\n"
        b"px-1000000801\n"
        b"PX1000000801\n"
        b"PX1000000802\n"
    )
    with SessionLocal() as db:
        job, unique_count = ingest_csv_job(db, "dups.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        assert unique_count == 2

    resp = client.get(f"/api/v1/jobs/{job_id}/progress")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total_rows"] == 4
    assert body["unique_shipments"] == 2
    # 2 unique shipments -> 1 lookup_batch task (not 4).
    assert body["stages"]["lookup_batch"]["total"] == 1
    assert body["stages"]["lookup_batch"]["queued"] == 1


def test_progress_empty_and_completed_jobs(
    client: TestClient, cleanup_jobs: list[uuid.UUID]
) -> None:
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        empty_job = Job(filename="empty.csv", status=JobStatus.QUEUED.value, total_rows=0)
        done_job = Job(
            filename="done.csv",
            status=JobStatus.DONE.value,
            total_rows=10,
            processed_rows=10,
            successful_rows=8,
            not_found_rows=1,
            failed_rows=1,
            completed_at=now,
        )
        db.add_all([empty_job, done_job])
        db.flush()
        cleanup_jobs.extend([empty_job.id, done_job.id])
        empty_id, done_id = empty_job.id, done_job.id
        db.commit()

    r_empty = client.get(f"/jobs/{empty_id}/progress")
    assert r_empty.status_code == 200
    assert r_empty.json()["progress_percentage"] == 0.0
    assert r_empty.json()["pending_rows"] == 0

    r_done = client.get(f"/jobs/{done_id}/progress")
    assert r_done.status_code == 200
    assert r_done.json()["progress_percentage"] == 100.0
    assert r_done.json()["pending_rows"] == 0
    assert r_done.json()["status"] == "done"
