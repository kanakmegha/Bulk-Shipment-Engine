"""Focused tests for Change 10A: fair-share batch claiming and in-memory dispatcher."""

from __future__ import annotations

import asyncio
import time
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import delete

from app.database.session import SessionLocal
from app.models import (
    Job,
    JobShipment,
    JobStatus,
    ProcessingTask,
    TaskStatus,
    TaskType,
)
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import ParceloRateLimiter
from app.services.task_scheduler import claim_tasks_batch, release_unstarted_leases
from app.services.worker import DispatchedTask, EnrichmentWorker


@pytest.fixture()
def cleanup_jobs():
    job_ids: list[uuid.UUID] = []
    yield job_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
        db.commit()


def test_batch_claim_fair_share_across_uneven_jobs(cleanup_jobs) -> None:
    """Water-filling fair-share must balance tasks across ALL jobs in a single batch."""
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        job_large = Job(filename="large.csv", total_rows=10, status=JobStatus.RUNNING.value)
        job_small = Job(filename="small.csv", total_rows=2, status=JobStatus.QUEUED.value)
        db.add_all([job_large, job_small])
        db.flush()
        cleanup_jobs.extend([job_large.id, job_small.id])

        # Job large has 4 already-running tasks and 6 queued tasks.
        for _ in range(4):
            db.add(
                ProcessingTask(
                    job_id=job_large.id,
                    task_type=TaskType.LOOKUP_BATCH.value,
                    status=TaskStatus.RUNNING.value,
                    available_at=now - timedelta(seconds=10),
                )
            )
        for i in range(6):
            db.add(
                ProcessingTask(
                    job_id=job_large.id,
                    task_type=TaskType.LOOKUP_BATCH.value,
                    status=TaskStatus.QUEUED.value,
                    available_at=now - timedelta(seconds=5 - i * 0.1),
                )
            )
        # Job small has 0 running tasks and 3 queued tasks.
        for i in range(3):
            db.add(
                ProcessingTask(
                    job_id=job_small.id,
                    task_type=TaskType.LOOKUP_BATCH.value,
                    status=TaskStatus.QUEUED.value,
                    available_at=now - timedelta(seconds=1),
                )
            )
        db.commit()

        claimed = claim_tasks_batch(db, "disp-fair", limit=5, now=now)
        db.commit()

        assert len(claimed) == 5
        small_claimed = [t for t in claimed if t.job_id == job_small.id]
        large_claimed = [t for t in claimed if t.job_id == job_large.id]
        # Job small had 0 running vs job large's 4 running -> ALL 3 of job_small's tasks
        # must be claimed before job_large gets the remaining 2 slots.
        assert len(small_claimed) == 3
        assert len(large_claimed) == 2
        # Unique lease tokens across the batch.
        tokens = {t.lease_token for t in claimed}
        assert len(tokens) == 5
        assert None not in tokens
        # Queued job transitioned to running.
        reloaded_small = db.get(Job, job_small.id)
        assert reloaded_small is not None
        assert reloaded_small.status == JobStatus.RUNNING.value


def test_batch_claim_caps_validate_tasks_and_prioritizes_lookup(cleanup_jobs) -> None:
    """Batch claim prioritizes lookup_batch and caps address_validate_batch to avoid memory buildup."""
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        job = Job(filename="cap.csv", total_rows=10, status=JobStatus.RUNNING.value)
        db.add(job)
        db.flush()
        cleanup_jobs.append(job.id)

        db.add(
            ProcessingTask(
                job_id=job.id,
                task_type=TaskType.LOOKUP_BATCH.value,
                status=TaskStatus.QUEUED.value,
                available_at=now,
            )
        )
        for _ in range(5):
            db.add(
                ProcessingTask(
                    job_id=job.id,
                    task_type=TaskType.ADDRESS_VALIDATE_BATCH.value,
                    status=TaskStatus.QUEUED.value,
                    available_at=now - timedelta(seconds=5),
                )
            )
        db.commit()

        claimed = claim_tasks_batch(
            db, "disp-cap", limit=6, max_validate_per_batch=2, now=now
        )
        db.commit()

        types = [t.task_type for t in claimed]
        assert types.count(TaskType.LOOKUP_BATCH.value) == 1
        assert types.count(TaskType.ADDRESS_VALIDATE_BATCH.value) == 2


def test_release_unstarted_leases_restores_queued_state(cleanup_jobs) -> None:
    """Graceful shutdown releases unstarted in-memory tasks back to queued without burning attempts."""
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        job = Job(filename="rel.csv", total_rows=2, status=JobStatus.RUNNING.value)
        db.add(job)
        db.flush()
        cleanup_jobs.append(job.id)
        t = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.LOOKUP_BATCH.value,
            status=TaskStatus.QUEUED.value,
            available_at=now,
        )
        db.add(t)
        db.commit()

        claimed = claim_tasks_batch(db, "disp-rel", limit=2, now=now)
        db.commit()
        assert len(claimed) == 1
        assert claimed[0].attempt_count == 1

        released = release_unstarted_leases(
            db, [(claimed[0].id, claimed[0].lease_token)], now=now
        )
        db.commit()
        assert released == 1

        reloaded = db.get(ProcessingTask, claimed[0].id)
        assert reloaded is not None
        assert reloaded.status == TaskStatus.QUEUED.value
        assert reloaded.lease_token is None
        assert reloaded.attempt_count == 0


def test_stale_dispatched_task_is_dropped_before_http() -> None:
    """A task whose lease is within 5s of expiry must be dropped without sending HTTP."""
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200, json={})

    async def _go() -> bool:
        limiter = ParceloRateLimiter(SessionLocal, worker_id="test-stale")
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(SessionLocal, client, limiter, worker_id="test-stale")
            stale = DispatchedTask(
                task_id=uuid.uuid4(),
                job_id=uuid.uuid4(),
                task_type=TaskType.LOOKUP_BATCH.value,
                lease_token=uuid.uuid4(),
                attempt=1,
                job_shipment_id=None,
                next_cursor=None,
                last_page_fetched_at=None,
                preloaded_shipment_id=None,
                preloaded_parcelo_id=None,
                lease_until=datetime.now(timezone.utc) + timedelta(seconds=2.0),
                enqueued_at=time.perf_counter(),
            )
            return await worker.execute_dispatched(stale)

    did_work = asyncio.run(_go())
    assert did_work is False
    assert called is False
