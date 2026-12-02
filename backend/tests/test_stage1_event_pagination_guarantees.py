"""Focused Stage 1 tests for permanent/unexpected failure aggregate reconciliation and concurrent shipment locking."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import threading
import uuid

from alembic import command
from alembic.config import Config
import httpx
import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import get_settings
from app.database.session import engine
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
    ShipmentEvent,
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
def isolated_db():
    """Isolated migrated PostgreSQL database with zero live-worker interference."""
    base_url = make_url(get_settings().database_url)
    temp_db = f"stage1_test_{uuid.uuid4().hex[:8]}"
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
        temp_engine = create_engine(temp_url, pool_size=10, max_overflow=10, pool_pre_ping=True)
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


def _seed_events_job(
    db: Session,
    *,
    parcelo_id: str,
    tracking_number: str,
    existing_shipment_id: uuid.UUID | None = None,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID]:
    job_id = uuid.uuid4()
    db.add(
        Job(
            id=job_id,
            filename="stage1.csv",
            status=JobStatus.RUNNING.value,
            total_rows=1,
            processed_rows=0,
        )
    )
    if existing_shipment_id is None:
        shipment_id = uuid.uuid4()
        db.add(
            Shipment(
                id=shipment_id,
                parcelo_shipment_id=parcelo_id,
                normalized_tracking_number=tracking_number,
                carrier="UPS",
                status="in_transit",
                origin={"city": "Austin", "state": "TX", "zip": "78701"},
                destination={"city": "Denver", "state": "CO", "zip": "80202"},
                raw_payload={},
            )
        )
    else:
        shipment_id = existing_shipment_id
    db.flush()

    js_id = uuid.uuid4()
    db.add(
        JobShipment(
            id=js_id,
            job_id=job_id,
            shipment_id=shipment_id,
            normalized_tracking_number=tracking_number,
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.PENDING.value,
            address_status=EnrichmentStepStatus.SKIPPED.value,
            overall_status=ProcessingStatus.PROCESSING.value,
        )
    )
    db.flush()
    db.add(
        JobRow(
            id=uuid.uuid4(),
            job_id=job_id,
            job_shipment_id=js_id,
            row_index=1,
            raw_tracking_number=tracking_number,
            normalized_tracking_number=tracking_number,
            parse_status=ParseStatus.VALID.value,
            processing_status=ProcessingStatus.PROCESSING.value,
        )
    )
    task_id = uuid.uuid4()
    db.add(
        ProcessingTask(
            id=task_id,
            job_id=job_id,
            job_shipment_id=js_id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.QUEUED.value,
        )
    )
    db.commit()
    return job_id, shipment_id, js_id, task_id


def test_permanent_upstream_failure_after_partial_persistence_refreshes_aggregates(isolated_db) -> None:
    """Page 1 persists 2 events; page 2 returns permanent HTTP 400 -> aggregates refreshed and job finalized."""
    with isolated_db() as db:
        job_id, shipment_id, js_id, task_id = _seed_events_job(
            db, parcelo_id="shp_perm_001", tracking_number="1ZPERM001"
        )

    def handler(request: httpx.Request) -> httpx.Response:
        if "cursor=p2" not in str(request.url):
            return httpx.Response(
                200,
                json={
                    "shipment_id": "shp_perm_001",
                    "events": [
                        {"event_id": "evt_1", "occurred_at": "2026-11-30T10:00:00Z", "description": "Picked up", "location": "Austin, TX"},
                        {"event_id": "evt_2", "occurred_at": "2026-11-30T12:00:00Z", "description": "In transit", "location": "Dallas, TX"},
                    ],
                    "next_cursor": "p2",
                },
            )
        return httpx.Response(400, json={"error": "invalid_request"})

    t_now = datetime.now(timezone.utc) + timedelta(seconds=60)

    async def _go():
        lim = ParceloRateLimiter(isolated_db, worker_id="w-perm", clock=lambda: t_now)
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            w = EnrichmentWorker(isolated_db, client, lim, worker_id="w-perm", clock=lambda: t_now)
            assert await w.run_once() is True

    _run(_go())

    with isolated_db() as db:
        task = db.get(ProcessingTask, task_id)
        js = db.get(JobShipment, js_id)
        shipment = db.get(Shipment, shipment_id)
        job = db.get(Job, job_id)
        assert task is not None and task.status == TaskStatus.FAILED.value
        assert js is not None and js.events_status == EnrichmentStepStatus.FAILED.value
        assert js.overall_status == ProcessingStatus.FAILED.value
        assert shipment is not None and shipment.event_count == 2
        assert shipment.latest_event_location == "Dallas, TX"
        assert job is not None and job.status == JobStatus.DONE.value
        assert job.failed_rows == 1


def test_unexpected_failure_after_partial_persistence_refreshes_aggregates(isolated_db) -> None:
    """Page 1 persists 1 event; page 2 raises unexpected RuntimeError -> aggregates refreshed and job finalized."""
    with isolated_db() as db:
        job_id, shipment_id, js_id, task_id = _seed_events_job(
            db, parcelo_id="shp_unexp_001", tracking_number="1ZUNEXP001"
        )

    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                200,
                json={
                    "shipment_id": "shp_unexp_001",
                    "events": [
                        {"event_id": "evt_u1", "occurred_at": "2026-11-30T11:00:00Z", "description": "Departed", "location": "Waco, TX"},
                    ],
                    "next_cursor": "p2",
                },
            )
        raise RuntimeError("simulated unexpected client crash")

    t_now = datetime.now(timezone.utc) + timedelta(seconds=60)

    async def _go():
        lim = ParceloRateLimiter(isolated_db, worker_id="w-unexp", clock=lambda: t_now)
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            w = EnrichmentWorker(isolated_db, client, lim, worker_id="w-unexp", clock=lambda: t_now)
            assert await w.run_once() is True

    _run(_go())

    with isolated_db() as db:
        task = db.get(ProcessingTask, task_id)
        js = db.get(JobShipment, js_id)
        shipment = db.get(Shipment, shipment_id)
        job = db.get(Job, job_id)
        assert task is not None and task.status == TaskStatus.FAILED.value
        assert js is not None and js.events_status == EnrichmentStepStatus.FAILED.value
        assert js.overall_status == ProcessingStatus.FAILED.value
        assert shipment is not None and shipment.event_count == 1
        assert shipment.latest_event_location == "Waco, TX"
        assert job is not None and job.status == JobStatus.DONE.value


def test_concurrent_aggregate_updates_same_shipment_no_lost_updates(isolated_db) -> None:
    """Two jobs concurrently persisting distinct events for the same canonical Shipment produce exact final count."""
    with isolated_db() as db:
        _, shipment_id, js1_id, _ = _seed_events_job(
            db, parcelo_id="shp_shared_001", tracking_number="1ZSHARED001"
        )
        _, _, js2_id, _ = _seed_events_job(
            db,
            parcelo_id="shp_shared_001",
            tracking_number="1ZSHARED001",
            existing_shipment_id=shipment_id,
        )

    barrier = threading.Barrier(2)

    def _run_job_events(args: tuple[uuid.UUID, list[dict]]) -> None:
        js_id, evts = args

        def handler(_request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "shipment_id": "shp_shared_001",
                    "events": evts,
                    "next_cursor": None,
                },
            )

        barrier.wait()

        async def _go():
            async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
                await execute_events_page(isolated_db, client, js_id)

        _run(_go())

    evts_a = [
        {"event_id": "evt_a1", "occurred_at": "2026-11-30T09:00:00Z", "description": "A1", "location": "City A"},
        {"event_id": "evt_a2", "occurred_at": "2026-11-30T10:00:00Z", "description": "A2", "location": "City A2"},
    ]
    evts_b = [
        {"event_id": "evt_b1", "occurred_at": "2026-11-30T11:00:00Z", "description": "B1", "location": "City B"},
        {"event_id": "evt_b2", "occurred_at": "2026-11-30T12:00:00Z", "description": "B2", "location": "City B2"},
    ]

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(_run_job_events, [(js1_id, evts_a), (js2_id, evts_b)]))

    with isolated_db() as db:
        total_rows = db.scalar(
            select(func.count(ShipmentEvent.id)).where(
                ShipmentEvent.shipment_id == shipment_id
            )
        )
        shipment = db.get(Shipment, shipment_id)
        assert total_rows == 4
        assert shipment is not None
        assert shipment.event_count == 4
        assert shipment.latest_event_location == "City B2"


def test_final_page_single_session_rollback_on_callback_error_and_idempotent_replay(isolated_db) -> None:
    """Callback exception rolls back all final-page mutations; replay succeeds in one Session."""
    with isolated_db() as db:
        job_id, shipment_id, js_id, task_id = _seed_events_job(
            db, parcelo_id="shp_atom_001", tracking_number="1ZATOM001"
        )
        lease_token = uuid.uuid4()
        db.execute(
            text(
                "UPDATE processing_tasks SET status = 'running', lease_token = :lt "
                "WHERE id = :tid"
            ),
            {"lt": lease_token, "tid": task_id},
        )
        db.commit()

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": "shp_atom_001",
                "events": [
                    {"event_id": "evt_at1", "occurred_at": "2026-11-30T10:00:00Z", "description": "Scan 1", "location": "Austin, TX"},
                    {"event_id": "evt_at2", "occurred_at": "2026-11-30T12:00:00Z", "description": "Scan 2", "location": "Houston, TX"},
                ],
                "next_cursor": None,
            },
        )

    # 1. Failing callback must roll back events, aggregates, JobShipment, and ProcessingTask.
    opened_sessions: list[int] = []
    callback_session_ids: list[int] = []

    def tracking_session_factory():
        sess = isolated_db()
        opened_sessions.append(id(sess))
        return sess

    def failing_callback(db: Session) -> bool:
        callback_session_ids.append(id(db))
        raise RuntimeError("boom in finalization callback")

    async def _run_failing():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(RuntimeError, match="boom in finalization callback"):
                await execute_events_page(
                    tracking_session_factory,
                    client,
                    js_id,
                    task_id=task_id,
                    lease_token=lease_token,
                    canonical_shipment_id=shipment_id,
                    parcelo_shipment_id="shp_atom_001",
                    on_complete_callback=failing_callback,
                )

    _run(_run_failing())

    # Only ONE Session was opened for the entire final-page persistence + callback.
    assert len(opened_sessions) == 1
    assert callback_session_ids == [opened_sessions[0]]

    # All mutations were rolled back atomically.
    with isolated_db() as db:
        assert db.scalar(select(func.count(ShipmentEvent.id)).where(ShipmentEvent.shipment_id == shipment_id)) == 0
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        assert shipment is not None and shipment.event_count == 0
        assert js is not None and js.events_status == EnrichmentStepStatus.PENDING.value
        assert task is not None and task.status == TaskStatus.RUNNING.value

    # 2. Replay with succeeding callback commits everything atomically in one Session.
    from app.services.job_finalization import finalize_job_state
    from app.services.task_scheduler import complete_task

    opened_sessions.clear()
    callback_session_ids.clear()

    def succeeding_callback(db: Session) -> bool:
        callback_session_ids.append(id(db))
        if not complete_task(db, task_id, lease_token):
            return False
        finalize_job_state(db, job_id, job_shipment_ids=[js_id], check_completion=True)
        return True

    async def _run_succeeding():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            res = await execute_events_page(
                tracking_session_factory,
                client,
                js_id,
                task_id=task_id,
                lease_token=lease_token,
                canonical_shipment_id=shipment_id,
                parcelo_shipment_id="shp_atom_001",
                on_complete_callback=succeeding_callback,
            )
            assert res.is_complete and not res.lease_fenced_out

    _run(_run_succeeding())

    assert len(opened_sessions) == 1
    assert callback_session_ids == [opened_sessions[0]]

    with isolated_db() as db:
        assert db.scalar(select(func.count(ShipmentEvent.id)).where(ShipmentEvent.shipment_id == shipment_id)) == 2
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        job = db.get(Job, job_id)
        assert shipment is not None and shipment.event_count == 2
        assert js is not None and js.events_status == EnrichmentStepStatus.COMPLETED.value
        assert task is not None and task.status == TaskStatus.COMPLETED.value
        assert job is not None and job.status == JobStatus.DONE.value


def test_lease_fence_failure_prevents_callback_and_persistence(isolated_db) -> None:
    """Stale lease_token rolls back before event persistence and never invokes on_complete_callback."""
    with isolated_db() as db:
        _, shipment_id, js_id, task_id = _seed_events_job(
            db, parcelo_id="shp_fence_001", tracking_number="1ZFENCE001"
        )
        active_lease = uuid.uuid4()
        stale_lease = uuid.uuid4()
        db.execute(
            text(
                "UPDATE processing_tasks SET status = 'running', lease_token = :lt "
                "WHERE id = :tid"
            ),
            {"lt": active_lease, "tid": task_id},
        )
        db.commit()

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": "shp_fence_001",
                "events": [
                    {"event_id": "evt_f1", "occurred_at": "2026-11-30T10:00:00Z", "description": "Scan", "location": "Austin, TX"},
                ],
                "next_cursor": None,
            },
        )

    callback_called = False

    def should_not_run(_db: Session) -> bool:
        nonlocal callback_called
        callback_called = True
        return True

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            res = await execute_events_page(
                isolated_db,
                client,
                js_id,
                task_id=task_id,
                lease_token=stale_lease,
                canonical_shipment_id=shipment_id,
                parcelo_shipment_id="shp_fence_001",
                on_complete_callback=should_not_run,
            )
            assert res.lease_fenced_out is True
            assert res.events_inserted == 0

    _run(_go())

    assert callback_called is False
    with isolated_db() as db:
        assert db.scalar(select(func.count(ShipmentEvent.id)).where(ShipmentEvent.shipment_id == shipment_id)) == 0
        js = db.get(JobShipment, js_id)
        assert js is not None and js.events_status == EnrichmentStepStatus.PENDING.value
