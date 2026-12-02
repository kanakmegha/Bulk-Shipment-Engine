"""Regression tests for validate reservation ordering, conservative pacing, and fair scheduling."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import uuid

import httpx
import pytest
from sqlalchemy import delete, func, select, update

from app.database.session import SessionLocal
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    InFlightReservation,
    Job,
    JobShipment,
    ProcessingTask,
    ProcessingTaskItem,
    RateLimitState,
    TaskStatus,
    TaskType,
)
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import ParceloRateLimiter
from app.services.worker import EnrichmentWorker


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def cleanup_state():
    job_ids: list[uuid.UUID] = []
    yield job_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
        db.execute(delete(InFlightReservation))
        db.execute(
            update(RateLimitState).values(
                available_tokens=RateLimitState.burst_capacity,
                retry_after_until=None,
                lockout_until=None,
            )
        )
        db.commit()


def test_empty_address_batch_does_not_consume_validate_token(
    cleanup_state: list[uuid.UUID],
) -> None:
    """Empty address_validate_batch completes without calling try_acquire('validate')."""
    with SessionLocal() as db:
        job = Job(filename="empty_av.csv", total_rows=1)
        db.add(job)
        db.flush()
        cleanup_state.append(job.id)
        task = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.ADDRESS_VALIDATE_BATCH.value,
            status=TaskStatus.QUEUED.value,
            available_at=datetime.now(timezone.utc) - timedelta(hours=1),
        )
        db.add(task)
        db.commit()
        task_id = task.id

    acquire_called = False

    class SpyLimiter:
        def try_acquire(self, bucket: str, *, endpoint: str | None = None):
            nonlocal acquire_called
            acquire_called = True
            raise AssertionError("try_acquire must not be called for empty address batch")

        def release_reservation(self, reservation_id: uuid.UUID) -> bool:
            return True

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as client:
            worker = EnrichmentWorker(
                SessionLocal, client, SpyLimiter(), worker_id="w-empty-av"  # type: ignore[arg-type]
            )
            assert await worker.run_once() is True

    _run(_go())
    assert acquire_called is False
    with SessionLocal() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None and t.status == TaskStatus.COMPLETED.value


def test_validate_conservative_pacing_burst_1_and_no_retry_after_burst(
    cleanup_state: list[uuid.UUID],
) -> None:
    """Client-side validate pacing caps burst at 1 (1.8 req/s) and prevents Retry-After bursts."""
    t_now = datetime.now(timezone.utc)
    clock = lambda: t_now

    with SessionLocal() as db:
        db.execute(
            update(RateLimitState)
            .where(RateLimitState.bucket_name == "validate")
            .values(
                available_tokens=Decimal("2"),
                last_refill_at=t_now - timedelta(seconds=10),
                retry_after_until=None,
            )
        )
        db.commit()

    limiter1 = ParceloRateLimiter(SessionLocal, worker_id="w-pace-1", clock=clock)
    limiter2 = ParceloRateLimiter(SessionLocal, worker_id="w-pace-2", clock=clock)

    # First acquire succeeds (burst capped at 1); immediate second acquire from another worker is denied!
    r1 = limiter1.try_acquire("validate", endpoint="address_validate_batch")
    assert r1.acquired is True and r1.reservation_id is not None
    r2 = limiter2.try_acquire("validate", endpoint="address_validate_batch")
    assert r2.acquired is False
    assert r2.reason == "rate_limit"
    assert r2.wait_seconds >= 0.5  # 1 / 1.8 ~= 0.556s
    limiter1.release_reservation(r1.reservation_id)

    # Record 429 with Retry-After=3s -> tokens must NOT accumulate during pause!
    limiter1.record_429("validate", retry_after_seconds=3, log_429=False)

    # Right at t_now + 3s (pause just ended): 0 tokens available -> must still wait ~0.556s, no burst!
    t_now = t_now + timedelta(seconds=3)
    r3 = limiter2.try_acquire("validate", endpoint="address_validate_batch")
    assert r3.acquired is False
    assert r3.reason == "rate_limit"

    # At t_now + 0.6s (after 1/1.8s refill): exactly 1 worker acquires, second is denied!
    t_now = t_now + timedelta(milliseconds=600)
    r4 = limiter1.try_acquire("validate", endpoint="address_validate_batch")
    assert r4.acquired is True and r4.reservation_id is not None
    r5 = limiter2.try_acquire("validate", endpoint="address_validate_batch")
    assert r5.acquired is False
    limiter1.release_reservation(r4.reservation_id)


def test_concurrent_workers_respect_shared_validate_burst_1(
    cleanup_state: list[uuid.UUID],
) -> None:
    """4 concurrent workers attempting validate acquire simultaneously yield at most 1 acquisition."""
    t_now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        db.execute(
            update(RateLimitState)
            .where(RateLimitState.bucket_name == "validate")
            .values(
                available_tokens=Decimal("2"),
                last_refill_at=t_now - timedelta(seconds=5),
                retry_after_until=None,
            )
        )
        db.commit()

    def _try(idx: int) -> bool:
        lim = ParceloRateLimiter(SessionLocal, worker_id=f"w-c-{idx}", clock=lambda: t_now)
        res = lim.try_acquire("validate", endpoint="address_validate_batch")
        if res.acquired and res.reservation_id is not None:
            lim.release_reservation(res.reservation_id)
            return True
        return False

    with ThreadPoolExecutor(max_workers=4) as pool:
        outcomes = list(pool.map(_try, range(4)))

    assert outcomes.count(True) == 1
