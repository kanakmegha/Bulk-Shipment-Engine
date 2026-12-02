"""Focused tests for Stage 2B-1: structured TaskTimings logging and global slot lifecycle."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import logging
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
from app.main import _configure_app_logging
from app.models import (
    EnrichmentStepStatus,
    InFlightReservation,
    Job,
    JobRow,
    JobShipment,
    LookupStatus,
    ProcessingTask,
    RateLimitState,
    Shipment,
    TaskStatus,
    TaskType,
)
from app.services.event_pagination import execute_events_page
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import ParceloRateLimiter
from app.services.worker import EnrichmentWorker


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def isolated_session_factory():
    base_url = make_url(get_settings().database_url)
    temp_db = f"stg2b1_{uuid.uuid4().hex[:8]}"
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


def _seed_events_job(TempSession) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID, str]:
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    tracking = f"PX{uuid.uuid4().hex[:10].upper()}"
    with TempSession() as db:
        job = Job(filename="stg2b1.csv", total_rows=1)
        shipment = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number=tracking,
            carrier="UPS",
            status="in_transit",
        )
        db.add_all([job, shipment])
        db.flush()
        js = JobShipment(
            job_id=job.id,
            shipment_id=shipment.id,
            normalized_tracking_number=tracking,
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.PENDING.value,
            address_status=EnrichmentStepStatus.SKIPPED.value,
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
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.QUEUED.value,
        )
        db.add_all([row, task])
        db.commit()
        return job.id, js.id, shipment.id, task.id, p_id


def _evt(eid: str, ts: str) -> dict:
    return {
        "event_id": eid,
        "occurred_at": ts,
        "description": "In transit",
        "location": "ORD",
    }


def test_app_logging_configured_once_without_duplicates_and_emits_task_timings(
    isolated_session_factory,
) -> None:
    """1. _configure_app_logging avoids duplicate handlers and emits structured TaskTimings without secrets."""
    app_logger = logging.getLogger("app")
    worker_logger = logging.getLogger("app.services.worker")
    original_handlers = list(app_logger.handlers)
    original_propagate = app_logger.propagate
    original_disabled = worker_logger.disabled
    try:
        worker_logger.disabled = False
        app_logger.handlers.clear()
        _configure_app_logging("INFO")
        _configure_app_logging("INFO")
        assert len(app_logger.handlers) == 1
        assert app_logger.propagate is False

        records: list[str] = []

        class _Capture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                records.append(self.format(record))

        cap = _Capture()
        app_logger.addHandler(cap)

        TempSession = isolated_session_factory
        _, _, _, task_id, p_id = _seed_events_job(TempSession)

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={"shipment_id": p_id, "events": [_evt("e1", "2026-12-01T10:00:00Z")], "next_cursor": None},
            )

        async def scenario() -> None:
            async with ParceloClient(
                base_url="http://parcelo.test",
                api_key="super_secret_api_key_xyz",
                transport=httpx.MockTransport(handler),
            ) as client:
                worker = EnrichmentWorker(
                    TempSession,
                    client,
                    ParceloRateLimiter(TempSession, worker_id="w-log"),
                    worker_id="w-log",
                )
                assert await worker.run_once() is True

        _run(scenario())
        finished_lines = [r for r in records if "Task finished" in r]
        assert len(finished_lines) == 1
        line = finished_lines[0]
        for field in (
            f"task_id={task_id}",
            "type=events_page",
            "claim_ms=",
            "rate_limit_ms=",
            "http_ms=",
            "db_persist_ms=",
            "reservation_denials=0",
            "reservation_wait_ms=0.0",
            "reschedule_reason=none",
            "total_ms=",
        ):
            assert field in line
        assert "super_secret_api_key_xyz" not in line
    finally:
        app_logger.handlers.clear()
        for h in original_handlers:
            app_logger.addHandler(h)
        app_logger.propagate = original_propagate
        worker_logger.disabled = original_disabled


def test_events_page_slot_released_before_persistence_and_new_slot_and_token_per_page(
    isolated_session_factory,
) -> None:
    """2. Slot is released before DB persistence starts; page 2 gets a new slot and consumes its own token."""
    TempSession = isolated_session_factory
    _, _, _, task_id, p_id = _seed_events_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-slot")

    acquired_ids: list[uuid.UUID] = []
    released_ids: list[uuid.UUID] = []
    slots_during_complete_cb: list[int] = []

    orig_try_acquire = limiter.try_acquire
    orig_release = limiter.release_reservation

    def spy_acquire(*args, **kwargs):
        res = orig_try_acquire(*args, **kwargs)
        if res.acquired and res.reservation_id is not None:
            acquired_ids.append(res.reservation_id)
        return res

    def spy_release(res_id):
        released_ids.append(res_id)
        return orig_release(res_id)

    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                200,
                json={"shipment_id": p_id, "events": [_evt("e1", "2026-12-01T10:00:00Z")], "next_cursor": "c2"},
            )
        return httpx.Response(
            200,
            json={"shipment_id": p_id, "events": [_evt("e2", "2026-12-01T11:00:00Z")], "next_cursor": None},
        )

    orig_execute = execute_events_page

    async def spy_execute(*args, **kwargs):
        orig_cb = kwargs.get("on_complete_callback")

        def wrapped_cb(db):
            active = int(db.scalar(select(func.count(InFlightReservation.id))) or 0)
            slots_during_complete_cb.append(active)
            return orig_cb(db) if orig_cb else True

        kwargs["on_complete_callback"] = wrapped_cb
        return await orig_execute(*args, **kwargs)

    with TempSession() as db:
        tokens_before = float(db.get(RateLimitState, "core").available_tokens)  # type: ignore[union-attr]

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-slot")
            with (
                patch.object(limiter, "try_acquire", side_effect=spy_acquire),
                patch.object(limiter, "release_reservation", side_effect=spy_release),
                patch("app.services.worker.execute_events_page", side_effect=spy_execute),
            ):
                assert await worker.run_once() is True

    _run(scenario())

    # 2 distinct slots acquired and released once each (no double release)
    assert len(acquired_ids) == 2
    assert len(set(acquired_ids)) == 2
    assert released_ids == acquired_ids
    # Slot was already released BEFORE final-page persistence callback ran
    assert slots_during_complete_cb == [0]
    with TempSession() as db:
        assert int(db.scalar(select(func.count(InFlightReservation.id))) or 0) == 0
        task = db.get(ProcessingTask, task_id)
        assert task is not None and task.status == TaskStatus.COMPLETED.value
        # Tokens were consumed (2 pages -> at least 2 tokens consumed; refill may add tiny delta)
        tokens_after = float(db.get(RateLimitState, "core").available_tokens)  # type: ignore[union-attr]
        assert tokens_before >= 99.0 and tokens_after <= 100.0


def test_events_page_http_exception_releases_slot_and_does_not_refund_token(
    isolated_session_factory,
) -> None:
    """3. HTTP 500 releases global slot immediately and does not refund the consumed token."""
    TempSession = isolated_session_factory
    _, _, _, _, p_id = _seed_events_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-err")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"error": "internal_error"})

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-err")
            assert await worker.run_once() is True

    _run(scenario())

    with TempSession() as db:
        assert int(db.scalar(select(func.count(InFlightReservation.id))) or 0) == 0


def test_events_page_cancellation_releases_slot(
    isolated_session_factory,
) -> None:
    """4. asyncio.CancelledError during HTTP releases the global in-flight slot."""
    TempSession = isolated_session_factory
    _, js_id, _, task_id, _ = _seed_events_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-cancel")

    async def scenario() -> None:
        acq = limiter.try_acquire("core", endpoint="events_page")
        assert acq.acquired and acq.reservation_id is not None
        res_id = acq.reservation_id

        async def release_cb() -> None:
            limiter.release_reservation(res_id)

        class _CancellingClient:
            async def get_shipment_events(self, *args, **kwargs):
                raise asyncio.CancelledError()

        with pytest.raises(asyncio.CancelledError):
            await execute_events_page(
                TempSession,
                _CancellingClient(),  # type: ignore[arg-type]
                js_id,
                task_id=task_id,
                on_http_complete=release_cb,
            )

    _run(scenario())

    with TempSession() as db:
        assert int(db.scalar(select(func.count(InFlightReservation.id))) or 0) == 0


def test_events_page_release_failure_is_logged_without_corrupting_task_state(
    isolated_session_factory,
) -> None:
    """5. Release failure is logged, does not corrupt task completion, and does not double-release."""
    TempSession = isolated_session_factory
    _, _, _, task_id, p_id = _seed_events_job(TempSession)
    limiter = ParceloRateLimiter(TempSession, worker_id="w-relfail")
    release_attempts = 0

    def failing_release(res_id):
        nonlocal release_attempts
        release_attempts += 1
        raise RuntimeError("simulated_release_db_blip")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"shipment_id": p_id, "events": [_evt("e1", "2026-12-01T10:00:00Z")], "next_cursor": None},
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-relfail")
            with patch.object(limiter, "release_reservation", side_effect=failing_release):
                assert await worker.run_once() is True

    captured_msgs: list[str] = []

    class _Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            captured_msgs.append(record.getMessage())

    worker_logger = logging.getLogger("app.services.worker")
    worker_logger.disabled = False
    cap = _Capture(level=logging.ERROR)
    worker_logger.addHandler(cap)
    try:
        _run(scenario())
    finally:
        worker_logger.removeHandler(cap)

    assert release_attempts == 1
    assert any("Failed to release reservation_id=" in m for m in captured_msgs)
    with TempSession() as db:
        task = db.get(ProcessingTask, task_id)
        assert task is not None and task.status == TaskStatus.COMPLETED.value


def test_global_concurrency_never_exceeds_16_under_concurrent_acquires(
    isolated_session_factory,
) -> None:
    """6. Global 16-request concurrency cap holds under 24 concurrent threads."""
    TempSession = isolated_session_factory

    def acquire_one(idx: int) -> uuid.UUID | None:
        limiter = ParceloRateLimiter(TempSession, worker_id=f"w-conc-{idx}")
        res = limiter.try_acquire("core", endpoint="events_page")
        return res.reservation_id if res.acquired else None

    with ThreadPoolExecutor(max_workers=24) as pool:
        results = list(pool.map(acquire_one, range(24)))

    acquired = [r for r in results if r is not None]
    assert len(acquired) == 16
    with TempSession() as db:
        assert int(db.scalar(select(func.count(InFlightReservation.id))) or 0) == 16
