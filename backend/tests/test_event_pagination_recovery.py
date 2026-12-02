"""Deterministic regression tests for multi-page event pagination & cursor recovery."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import uuid

from alembic import command
from alembic.config import Config
import httpx
import pytest
from sqlalchemy import create_engine, func, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.core.config import get_settings
from app.database.session import engine
from app.models import (
    EnrichmentStepStatus,
    InFlightReservation,
    Job,
    JobShipment,
    LookupStatus,
    ProcessingTask,
    Shipment,
    ShipmentEvent,
    TaskStatus,
    TaskType,
)
from types import SimpleNamespace
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import ParceloRateLimiter
from app.services.task_scheduler import reclaim_expired_leases
from app.services.worker import EnrichmentWorker


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def isolated_session_factory():
    base_url = make_url(get_settings().database_url)
    temp_db = f"evt_rec_{uuid.uuid4().hex[:8]}"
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


def _seed_events_task(
    TempSession,
    *,
    next_cursor: str | None = None,
    pages_completed: int = 0,
    last_page_fetched_at: datetime | None = None,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]:
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    with TempSession() as db:
        job = Job(filename="ev.csv", total_rows=1)
        shipment = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number="PX9000000001",
            carrier="UPS",
            status="delivered",
        )
        db.add_all([job, shipment])
        db.flush()
        js = JobShipment(
            job_id=job.id,
            shipment_id=shipment.id,
            normalized_tracking_number="PX9000000001",
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.PENDING.value,
            address_status=EnrichmentStepStatus.SKIPPED.value,
        )
        db.add(js)
        db.flush()
        task = ProcessingTask(
            job_id=job.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.QUEUED.value,
            next_cursor=next_cursor,
            pages_completed=pages_completed,
            last_page_fetched_at=last_page_fetched_at,
        )
        db.add(task)
        db.commit()
        return job.id, js.id, task.id, p_id


def _page_json(p_id: str, page_num: int, next_cursor: str | None) -> dict:
    return {
        "shipment_id": p_id,
        "events": [
            {
                "event_id": f"evt_{p_id}_p{page_num}",
                "occurred_at": f"2026-11-0{page_num}T08:00:00Z",
                "description": f"Page {page_num} scan",
                "location": "Hub",
            }
        ],
        "next_cursor": next_cursor,
    }


def test_1_2_11_12_three_page_sequential_in_one_task_persisted_each_page(
    isolated_session_factory,
) -> None:
    """Tests 1, 2, 11, 12: 3 pages processed sequentially in 1 task, persisted per page, no rescheduling."""
    TempSession = isolated_session_factory
    _, js_id, task_id, p_id = _seed_events_task(TempSession)
    seen_cursors: list[str | None] = []
    persisted_after_prev_page: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cur = request.url.params.get("cursor")
        seen_cursors.append(cur)
        # Verify previous page was already committed to PostgreSQL before this HTTP request.
        with TempSession() as db:
            persisted_after_prev_page.append(
                int(db.scalar(select(func.count(ShipmentEvent.id))) or 0)
            )
        if cur is None:
            return httpx.Response(200, json=_page_json(p_id, 1, "cur_2"))
        if cur == "cur_2":
            return httpx.Response(200, json=_page_json(p_id, 2, "cur_3"))
        return httpx.Response(200, json=_page_json(p_id, 3, None))

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-3p")
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-3p")
            # Single run_once() processes all 3 pages and completes the task!
            assert await worker.run_once() is True
            assert await worker.run_once() is False

    _run(_go())
    assert seen_cursors == [None, "cur_2", "cur_3"]
    assert persisted_after_prev_page == [0, 1, 2]

    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        js = db.get(JobShipment, js_id)
        assert t is not None and t.status == TaskStatus.COMPLETED.value
        assert t.attempt_count == 1
        assert t.pages_completed == 3
        assert t.next_cursor is None
        assert js is not None and js.events_status == EnrichmentStepStatus.COMPLETED.value
        assert db.scalar(select(func.count(ShipmentEvent.id))) == 3
        assert db.scalar(select(func.count(InFlightReservation.id))) == 0


def test_3_crash_after_page_one_resumes_from_page_two(
    isolated_session_factory,
) -> None:
    """Test 3: Crash after page 1 persists cur_2; next worker resumes from cur_2."""
    TempSession = isolated_session_factory
    _, _, task_id, p_id = _seed_events_task(TempSession)
    seen_cursors: list[str | None] = []
    t_now = datetime.now(timezone.utc)

    def handler_crash_on_p2(request: httpx.Request) -> httpx.Response:
        cur = request.url.params.get("cursor")
        seen_cursors.append(cur)
        if cur is None:
            return httpx.Response(200, json=_page_json(p_id, 1, "cur_2"))
        return httpx.Response(500, json={"error": "internal_error"})

    def handler_resume(request: httpx.Request) -> httpx.Response:
        cur = request.url.params.get("cursor")
        seen_cursors.append(cur)
        return httpx.Response(200, json=_page_json(p_id, 2, None))

    async def _go():
        nonlocal t_now
        clock = lambda: t_now
        limiter = ParceloRateLimiter(TempSession, worker_id="w-crash", clock=clock)
        async with ParceloClient(transport=httpx.MockTransport(handler_crash_on_p2)) as c1:
            w1 = EnrichmentWorker(TempSession, c1, limiter, worker_id="w-crash", clock=clock)
            assert await w1.run_once() is True

        # Advance past retry backoff (still < 50s cursor expiry).
        t_now = t_now + timedelta(seconds=10)
        async with ParceloClient(transport=httpx.MockTransport(handler_resume)) as c2:
            w2 = EnrichmentWorker(TempSession, c2, limiter, worker_id="w-resume", clock=clock)
            assert await w2.run_once() is True

    _run(_go())
    # Page 1 succeeded, page 2 failed with 500, resume started directly at cur_2!
    assert seen_cursors == [None, "cur_2", "cur_2"]
    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None and t.status == TaskStatus.COMPLETED.value
        assert db.scalar(select(func.count(ShipmentEvent.id))) == 2


def test_4_5_6_cursor_expired_restarts_cleanly_with_no_duplicate_events(
    isolated_session_factory,
) -> None:
    """Tests 4, 5, 6: HTTP 410 resets cursor & counters, replays from page 1, no duplicate events."""
    TempSession = isolated_session_factory
    _, _, task_id, p_id = _seed_events_task(TempSession)
    seen_cursors: list[str | None] = []
    expired_once = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal expired_once
        cur = request.url.params.get("cursor")
        seen_cursors.append(cur)
        if cur is None:
            return httpx.Response(200, json=_page_json(p_id, 1, "cur_2"))
        if cur == "cur_2" and not expired_once:
            expired_once = True
            return httpx.Response(410, json={"error": "cursor_expired"})
        return httpx.Response(200, json=_page_json(p_id, 2, None))

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-410")
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-410")
            assert await worker.run_once() is True

    _run(_go())
    # Page 1 -> cur_2 (410) -> reset to None (page 1 replay) -> cur_2 (200) -> done
    assert seen_cursors == [None, "cur_2", None, "cur_2"]

    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None and t.status == TaskStatus.COMPLETED.value
        # Attempt budget not consumed by cursor restart; pages_completed reflects the clean replay (2).
        assert t.attempt_count == 1
        assert t.pages_completed == 2
        assert t.next_cursor is None
        # Event from page 1 was NOT duplicated on replay!
        assert db.scalar(select(func.count(ShipmentEvent.id))) == 2


def test_7_proactive_cursor_expiry_before_http_request(
    isolated_session_factory,
) -> None:
    """Test 7: Saved cursor older than cursor_max_age_seconds resets to None before HTTP call."""
    TempSession = isolated_session_factory
    t_now = datetime.now(timezone.utc) + timedelta(seconds=5)
    _, _, task_id, p_id = _seed_events_task(
        TempSession,
        next_cursor="stale_cur_2",
        pages_completed=1,
        last_page_fetched_at=t_now - timedelta(seconds=55),
    )
    seen_cursors: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cur = request.url.params.get("cursor")
        seen_cursors.append(cur)
        return httpx.Response(200, json=_page_json(p_id, 1, None))

    async def _go():
        clock = lambda: t_now
        limiter = ParceloRateLimiter(TempSession, worker_id="w-pro", clock=clock)
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                limiter,
                worker_id="w-pro",
                cursor_max_age_seconds=50.0,
                clock=clock,
            )
            assert await worker.run_once() is True

    _run(_go())
    # Must NOT send stale_cur_2; proactively restarted from None!
    assert seen_cursors == [None]
    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None and t.status == TaskStatus.COMPLETED.value
        assert t.pages_completed == 1


def test_8_reservation_denial_between_pages_preserves_cursor_and_refunds_attempt(
    isolated_session_factory,
) -> None:
    """Test 8: Reservation denial on page 2 preserves cur_2 and refunds attempt."""
    TempSession = isolated_session_factory
    _, _, task_id, p_id = _seed_events_task(TempSession)
    real_limiter = ParceloRateLimiter(TempSession, worker_id="w-rl")
    acquire_calls = 0

    class DenySecondLimiter:
        def try_acquire(self, bucket: str, *, endpoint: str | None = None):
            nonlocal acquire_calls
            acquire_calls += 1
            if acquire_calls == 2:
                return SimpleNamespace(
                    acquired=False,
                    reservation_id=None,
                    wait_seconds=2.0,
                    reason="rate_limited",
                )
            return real_limiter.try_acquire(bucket, endpoint=endpoint)

        def release_reservation(self, reservation_id: uuid.UUID) -> bool:
            return real_limiter.release_reservation(reservation_id)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=_page_json(p_id, 1, "cur_2"))

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(
                TempSession, client, DenySecondLimiter(), worker_id="w-rl"  # type: ignore[arg-type]
            )
            assert await worker.run_once() is True

    _run(_go())
    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None
        assert t.status == TaskStatus.RETRY_WAIT.value
        assert t.next_cursor == "cur_2"
        assert t.pages_completed == 1
        assert t.attempt_count == 0
        assert db.scalar(select(func.count(InFlightReservation.id))) == 0


def test_9_lease_heartbeat_during_multi_page_pagination(
    isolated_session_factory,
) -> None:
    """Test 9: Lease heartbeat fires during multi-page pagination."""
    TempSession = isolated_session_factory
    _, _, task_id, p_id = _seed_events_task(TempSession)

    async def slow_handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.06)
        cur = request.url.params.get("cursor")
        if cur is None:
            return httpx.Response(200, json=_page_json(p_id, 1, "cur_2"))
        return httpx.Response(200, json=_page_json(p_id, 2, None))

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-hb-ev")
        async with ParceloClient(transport=httpx.MockTransport(slow_handler)) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                limiter,
                worker_id="w-hb-ev",
                lease_seconds=30.0,
                heartbeat_interval_seconds=0.04,
            )
            assert await worker.run_once() is True
            assert worker.last_timings is not None
            assert worker.last_timings.heartbeat_count >= 1

    _run(_go())
    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None and t.status == TaskStatus.COMPLETED.value


def test_10_stale_worker_prevented_from_updating_pagination_state(
    isolated_session_factory,
) -> None:
    """Test 10: Stale worker whose lease was reclaimed cannot overwrite cursor or pages_completed."""
    TempSession = isolated_session_factory
    _, _, task_id, p_id = _seed_events_task(TempSession)

    async def handler(request: httpx.Request) -> httpx.Response:
        # Simulate another worker reclaiming the task mid-HTTP-call.
        with TempSession() as db:
            db.execute(
                update(ProcessingTask)
                .where(ProcessingTask.id == task_id)
                .values(locked_by="new-owner", lease_token=uuid.uuid4())
            )
            db.commit()
        return httpx.Response(200, json=_page_json(p_id, 1, "stale_cursor"))

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-old")
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-old")
            assert await worker.run_once() is True

    _run(_go())
    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None
        assert t.locked_by == "new-owner"
        assert t.status == TaskStatus.RUNNING.value
        assert t.next_cursor is None
        assert t.pages_completed == 0


def test_durable_cursor_restart_count_survives_reschedule_and_enforces_limit(
    isolated_session_factory,
) -> None:
    """Tests 1-6, 11-13: cursor_restart_count starts at 0, increments atomically, survives
    rescheduling & worker reinit, enforces max 3 restarts across separate claims, and 4th fails."""
    TempSession = isolated_session_factory
    _, js_id, task_id, p_id = _seed_events_task(TempSession)
    t_now = datetime.now(timezone.utc) + timedelta(seconds=5)

    with TempSession() as db:
        t0 = db.get(ProcessingTask, task_id)
        assert t0 is not None and t0.cursor_restart_count == 0

    def handler_410_then_500(request: httpx.Request) -> httpx.Response:
        cur = request.url.params.get("cursor")
        if cur is None:
            return httpx.Response(200, json=_page_json(p_id, 1, "cur_2"))
        return httpx.Response(410, json={"error": "cursor_expired"})

    # Claim 1 (Worker A): hit 410 once, then simulate reservation denial on replay so task reschedules.
    real_limiter = ParceloRateLimiter(TempSession, worker_id="w-dur-1", clock=lambda: t_now)
    acquires = 0

    class DenyAfterFirstRestart:
        def try_acquire(self, bucket: str, *, endpoint: str | None = None):
            nonlocal acquires
            acquires += 1
            if acquires == 3:
                return SimpleNamespace(
                    acquired=False, reservation_id=None, wait_seconds=1.0, reason="rate_limited"
                )
            return real_limiter.try_acquire(bucket, endpoint=endpoint)

        def release_reservation(self, reservation_id: uuid.UUID) -> bool:
            return real_limiter.release_reservation(reservation_id)

    async def _claim_1():
        async with ParceloClient(transport=httpx.MockTransport(handler_410_then_500)) as c1:
            w1 = EnrichmentWorker(
                TempSession, c1, DenyAfterFirstRestart(), worker_id="w-dur-1", clock=lambda: t_now  # type: ignore[arg-type]
            )
            assert await w1.run_once() is True

    _run(_claim_1())

    with TempSession() as db:
        t1 = db.get(ProcessingTask, task_id)
        assert t1 is not None
        assert t1.status == TaskStatus.RETRY_WAIT.value
        assert t1.cursor_restart_count == 1
        assert db.scalar(select(func.count(InFlightReservation.id))) == 0

    # Claim 2 (fresh Worker B simulating backend reinit): hits 410 three more times ->
    # restarts 2 & 3 succeed, 4th attempt exceeds max (3) and fails with cursor_expired_max_restarts.
    t_now = t_now + timedelta(seconds=5)

    async def _claim_2():
        clock = lambda: t_now
        lim2 = ParceloRateLimiter(TempSession, worker_id="w-dur-2", clock=clock)
        async with ParceloClient(transport=httpx.MockTransport(handler_410_then_500)) as c2:
            w2 = EnrichmentWorker(
                TempSession, c2, lim2, worker_id="w-dur-2", cursor_max_restarts=3, clock=clock
            )
            assert await w2.run_once() is True

    _run(_claim_2())

    with TempSession() as db:
        t2 = db.get(ProcessingTask, task_id)
        js = db.get(JobShipment, js_id)
        assert t2 is not None
        assert t2.status == TaskStatus.FAILED.value
        assert t2.last_error == "cursor_expired_max_restarts"
        assert t2.cursor_restart_count == 3
        # Existing events from page 1 remain intact and canonical event_count == 1.
        assert db.scalar(select(func.count(ShipmentEvent.id))) == 1
        assert js is not None
        shipment = db.get(Shipment, js.shipment_id)
        assert shipment is not None and shipment.event_count == 1
        assert db.scalar(select(func.count(InFlightReservation.id))) == 0


def test_cursor_becoming_stale_while_waiting_for_reservation_is_reset_before_http(
    isolated_session_factory,
) -> None:
    """Tests 7, 8, 9, 10: Cursor age is checked AFTER reservation acquisition; a cursor that
    becomes stale while waiting for a reservation resets to None without incrementing cursor_restart_count."""
    TempSession = isolated_session_factory
    t_now = datetime.now(timezone.utc) + timedelta(seconds=5)
    _, _, task_id, p_id = _seed_events_task(
        TempSession,
        next_cursor="almost_stale_cur",
        pages_completed=1,
        last_page_fetched_at=t_now - timedelta(seconds=45),  # 45s old before reservation (< 50s)
    )
    seen_cursors: list[str | None] = []
    real_limiter = ParceloRateLimiter(TempSession, worker_id="w-age", clock=lambda: t_now)

    class ClockAdvancingLimiter:
        def try_acquire(self, bucket: str, *, endpoint: str | None = None):
            nonlocal t_now
            # Advance clock by 10s while acquiring reservation -> cursor is now 55s old (>= 50s)!
            t_now = t_now + timedelta(seconds=10)
            return real_limiter.try_acquire(bucket, endpoint=endpoint)

        def release_reservation(self, reservation_id: uuid.UUID) -> bool:
            return real_limiter.release_reservation(reservation_id)

    def handler(request: httpx.Request) -> httpx.Response:
        cur = request.url.params.get("cursor")
        seen_cursors.append(cur)
        if cur is None:
            return httpx.Response(200, json=_page_json(p_id, 1, "fresh_cur_2"))
        return httpx.Response(200, json=_page_json(p_id, 2, None))

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                ClockAdvancingLimiter(),  # type: ignore[arg-type]
                worker_id="w-age",
                cursor_max_age_seconds=50.0,
                clock=lambda: t_now,
            )
            assert await worker.run_once() is True

    _run(_go())
    # Must NOT send almost_stale_cur; reset to None, then page 2 uses fresh_cur_2 without reset.
    assert seen_cursors == [None, "fresh_cur_2"]
    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None and t.status == TaskStatus.COMPLETED.value
        # Proactive stale reset must NOT increment cursor_restart_count.
        assert t.cursor_restart_count == 0
        assert db.scalar(select(func.count(InFlightReservation.id))) == 0


def test_stale_worker_cannot_increment_cursor_restart_count_or_fail_reclaimed_task(
    isolated_session_factory,
) -> None:
    """Tests 14 & 15: Stale worker receiving HTTP 410 after lease loss cannot increment
    cursor_restart_count, fail the reclaimed task, or finalize the job."""
    TempSession = isolated_session_factory
    _, _, task_id, p_id = _seed_events_task(
        TempSession, next_cursor="cur_2", pages_completed=1
    )

    async def handler_410_after_steal(request: httpx.Request) -> httpx.Response:
        with TempSession() as db:
            db.execute(
                update(ProcessingTask)
                .where(ProcessingTask.id == task_id)
                .values(locked_by="new-owner", lease_token=uuid.uuid4())
            )
            db.commit()
        return httpx.Response(410, json={"error": "cursor_expired"})

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-stale-410")
        async with ParceloClient(transport=httpx.MockTransport(handler_410_after_steal)) as client:
            worker = EnrichmentWorker(
                TempSession, client, limiter, worker_id="w-stale-410", cursor_max_restarts=0
            )
            assert await worker.run_once() is True

    _run(_go())
    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None
        assert t.locked_by == "new-owner"
        assert t.status == TaskStatus.RUNNING.value
        assert t.cursor_restart_count == 0
        assert t.last_error is None
        assert db.scalar(select(func.count(InFlightReservation.id))) == 0
