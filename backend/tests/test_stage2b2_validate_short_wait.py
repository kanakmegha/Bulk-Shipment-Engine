"""Focused tests for Stage 2B-2: address-validation short rate-limit wait."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import uuid
from unittest.mock import patch

from alembic import command
from alembic.config import Config
import httpx
import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.core.config import get_settings
from app.database.session import engine
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    EnrichmentStepStatus,
    InFlightReservation,
    Job,
    JobRow,
    JobShipment,
    LookupStatus,
    ProcessingTask,
    ProcessingTaskItem,
    Shipment,
    TaskItemStatus,
    TaskStatus,
    TaskType,
)
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import AcquireAttemptResult, ParceloRateLimiter
from app.services.worker import EnrichmentWorker, LeaseLostError, TaskTimings


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def isolated_session_factory():
    base_url = make_url(get_settings().database_url)
    temp_db = f"stg2b2_{uuid.uuid4().hex[:8]}"
    temp_url = base_url.set(database=temp_db).render_as_string(hide_password=False)

    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    alembic_cfg = Config(str(alembic_ini))
    previous_env = os.environ.get("DATABASE_URL")
    temp_engine = None

    try:
        os.environ["DATABASE_URL"] = temp_url
        get_settings.cache_clear()
        command.upgrade(alembic_cfg, "head")
        temp_engine = create_engine(temp_url, pool_pre_ping=True)
        yield sessionmaker(bind=temp_engine, autoflush=False, autocommit=False)
    finally:
        if temp_engine is not None:
            temp_engine.dispose()
        if previous_env is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_env
        get_settings.cache_clear()
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db AND pid <> pg_backend_pid()"
                ),
                {"db": temp_db},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{temp_db}"'))


def _seed_validate_job(TempSession) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    fp = f"fp_{uuid.uuid4().hex[:12]}"
    tracking = f"PX{uuid.uuid4().hex[:10].upper()}"
    with TempSession() as db:
        job = Job(filename="stg2b2.csv", total_rows=1)
        shipment = Shipment(
            parcelo_shipment_id=f"shp_{uuid.uuid4().hex[:10]}",
            normalized_tracking_number=tracking,
            carrier="UPS",
            status="in_transit",
        )
        db.add_all([job, shipment])
        db.flush()

        av = AddressValidation(
            job_id=job.id,
            address_fingerprint=fp,
            normalization_version=1,
            normalized_address={
                "line1": "123 Main St",
                "city": "Austin",
                "postal_code": "78701",
                "country": "US",
            },
            validation_status=AddressValidationStatus.PENDING.value,
        )
        db.add(av)
        db.flush()

        js = JobShipment(
            job_id=job.id,
            shipment_id=shipment.id,
            normalized_tracking_number=tracking,
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.COMPLETED.value,
            address_status=EnrichmentStepStatus.PENDING.value,
            address_validation_id=av.id,
        )
        db.add(js)
        db.flush()

        row = JobRow(
            job_id=job.id,
            row_index=1,
            raw_tracking_number=tracking,
            normalized_tracking_number=tracking,
            parse_status="valid",
            job_shipment_id=js.id,
        )
        task = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.ADDRESS_VALIDATE_BATCH.value,
            status=TaskStatus.QUEUED.value,
        )
        db.add_all([row, task])
        db.flush()
        db.add(
            ProcessingTaskItem(
                task_id=task.id,
                job_id=job.id,
                item_index=0,
                address_fingerprint=fp,
                status=TaskItemStatus.PENDING.value,
            )
        )
        db.commit()
        return job.id, task.id, av.id


def _ok_validate_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "results": [
                {
                    "index": 0,
                    "status": "valid",
                    "normalized": {
                        "line1": "123 MAIN ST",
                        "city": "AUSTIN",
                        "postal_code": "78701",
                        "country": "US",
                    },
                }
            ]
        },
    )


def test_short_rate_limit_wait_succeeds_without_requeue(isolated_session_factory) -> None:
    """1. Short rate_limit denial (<=1.0s) sleeps once, retries acquire, and completes without requeue."""
    TempSession = isolated_session_factory
    _, task_id, _ = _seed_validate_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-2b2")
    orig_acquire = limiter.try_acquire
    calls = 0

    def flaky_acquire(bucket_name, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return AcquireAttemptResult(acquired=False, wait_seconds=0.02, reason="rate_limit")
        return orig_acquire(bucket_name, **kwargs)

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(_ok_validate_handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-2b2")
            with patch.object(limiter, "try_acquire", side_effect=flaky_acquire):
                assert await worker.run_once() is True

    _run(scenario())
    assert calls == 2
    with TempSession() as db:
        task = db.get(ProcessingTask, task_id)
        assert task is not None
        assert task.status == TaskStatus.COMPLETED.value
        assert task.attempt_count == 1
        assert int(db.scalar(select(func.count(InFlightReservation.id))) or 0) == 0


def test_second_denial_falls_back_to_reschedule(isolated_session_factory) -> None:
    """2. Second rate_limit denial falls back to reschedule_task with attempt refund and no leaks."""
    TempSession = isolated_session_factory
    _, task_id, _ = _seed_validate_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-2b2-2")
    calls = 0
    http_calls = 0

    def always_denied(bucket_name, **kwargs):
        nonlocal calls
        calls += 1
        return AcquireAttemptResult(acquired=False, wait_seconds=0.02, reason="rate_limit")

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return _ok_validate_handler(request)

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-2b2-2")
            with patch.object(limiter, "try_acquire", side_effect=always_denied):
                assert await worker.run_once() is True

    _run(scenario())
    assert calls == 2
    assert http_calls == 0
    with TempSession() as db:
        task = db.get(ProcessingTask, task_id)
        assert task is not None
        assert task.status == TaskStatus.RETRY_WAIT.value
        assert task.attempt_count == 0
        assert int(db.scalar(select(func.count(InFlightReservation.id))) or 0) == 0


@pytest.mark.parametrize(
    ("reason", "wait_seconds"),
    [
        ("lockout", 0.5),
        ("retry_after", 0.5),
        ("concurrency_limit", 0.05),
        ("rate_limit", 1.5),
    ],
)
def test_non_short_rate_limit_denials_reschedule_immediately(
    isolated_session_factory,
    reason: str,
    wait_seconds: float,
) -> None:
    """3-5. Lockout, retry_after, concurrency_limit, and wait > 1.0s reschedule immediately without sleeping."""
    TempSession = isolated_session_factory
    _, task_id, _ = _seed_validate_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-2b2-imm")
    acquire_calls = 0
    sleep_calls: list[float] = []

    def deny(bucket_name, **kwargs):
        nonlocal acquire_calls
        acquire_calls += 1
        return AcquireAttemptResult(acquired=False, wait_seconds=wait_seconds, reason=reason)

    async def spy_sleep(delay: float) -> None:
        if delay <= 2.0:
            sleep_calls.append(delay)

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(_ok_validate_handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-2b2-imm")
            with (
                patch.object(limiter, "try_acquire", side_effect=deny),
                patch("app.services.worker.asyncio.sleep", side_effect=spy_sleep),
            ):
                assert await worker.run_once() is True

    _run(scenario())
    assert acquire_calls == 1
    assert sleep_calls == []
    with TempSession() as db:
        task = db.get(ProcessingTask, task_id)
        assert task is not None
        assert task.status == TaskStatus.RETRY_WAIT.value
        assert task.attempt_count == 0


def test_lease_lost_before_and_during_sleep_prevents_retry_and_http(
    isolated_session_factory,
) -> None:
    """6-7. lease_lost before sleep or during sleep raises LeaseLostError without retry or HTTP."""
    TempSession = isolated_session_factory
    job_id, task_id, _ = _seed_validate_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-2b2-ll")
    http_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return _ok_validate_handler(request)

    async def scenario(lose_during_sleep: bool) -> int:
        acquire_calls = 0
        lease_lost = asyncio.Event()
        if not lose_during_sleep:
            # Set lease_lost right inside first try_acquire (before sleep check)
            pass

        def deny(bucket_name, **kwargs):
            nonlocal acquire_calls
            acquire_calls += 1
            if not lose_during_sleep:
                lease_lost.set()
            return AcquireAttemptResult(acquired=False, wait_seconds=0.05, reason="rate_limit")

        async def sleep_and_lose(delay: float) -> None:
            if lose_during_sleep:
                lease_lost.set()

        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-2b2-ll")
            with (
                patch.object(limiter, "try_acquire", side_effect=deny),
                patch("app.services.worker.asyncio.sleep", side_effect=sleep_and_lose),
            ):
                with pytest.raises(LeaseLostError):
                    await worker._handle_address_validate_batch(
                        task_id, job_id, uuid.uuid4(), 1, lease_lost, TaskTimings()
                    )
        return acquire_calls

    assert _run(scenario(lose_during_sleep=False)) == 1
    assert _run(scenario(lose_during_sleep=True)) == 1
    assert http_calls == 0


def test_cancellation_during_sleep_is_safe_with_no_leaked_reservations(
    isolated_session_factory,
) -> None:
    """8. asyncio.CancelledError during validate short-wait sleep propagates cleanly with 0 leaked slots."""
    TempSession = isolated_session_factory
    job_id, task_id, _ = _seed_validate_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-2b2-cancel")
    http_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return _ok_validate_handler(request)

    def deny(bucket_name, **kwargs):
        return AcquireAttemptResult(acquired=False, wait_seconds=0.5, reason="rate_limit")

    async def cancel_sleep(delay: float) -> None:
        raise asyncio.CancelledError()

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-2b2-cancel")
            with (
                patch.object(limiter, "try_acquire", side_effect=deny),
                patch("app.services.worker.asyncio.sleep", side_effect=cancel_sleep),
            ):
                with pytest.raises(asyncio.CancelledError):
                    await worker._handle_address_validate_batch(
                        task_id, job_id, uuid.uuid4(), 1, asyncio.Event(), TaskTimings()
                    )

    _run(scenario())
    assert http_calls == 0
    with TempSession() as db:
        assert int(db.scalar(select(func.count(InFlightReservation.id))) or 0) == 0
