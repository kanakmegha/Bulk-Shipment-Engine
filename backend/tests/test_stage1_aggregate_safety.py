"""Focused tests for Stage 1 aggregate reconciliation and concurrent update safety."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import threading
import time
import uuid

from alembic import command
from alembic.config import Config
import httpx
import pytest
from sqlalchemy import create_engine, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.core.config import get_settings
from app.database.session import engine
from app.models import (
    EnrichmentStepStatus,
    Job,
    JobRow,
    JobShipment,
    JobStatus,
    LookupStatus,
    ProcessingStatus,
    ProcessingTask,
    Shipment,
    ShipmentEvent,
    TaskStatus,
    TaskType,
)
from app.services.event_pagination import (
    _lock_shipment_row,
    _refresh_shipment_event_aggregates,
    execute_events_page,
    reconcile_job_shipment_event_aggregates,
)
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import ParceloRateLimiter
from app.services.worker import EnrichmentWorker


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def isolated_session_factory():
    base_url = make_url(get_settings().database_url)
    temp_db = f"stg1_agg_{uuid.uuid4().hex[:8]}"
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


def _seed_events_job(
    TempSession,
    *,
    parcelo_shipment_id: str | None = None,
    existing_shipment_id: uuid.UUID | None = None,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID, str]:
    p_id = parcelo_shipment_id or f"shp_{uuid.uuid4().hex[:10]}"
    tracking = f"PX{uuid.uuid4().hex[:10].upper()}"
    with TempSession() as db:
        job = Job(filename="stage1.csv", total_rows=1)
        db.add(job)
        db.flush()

        if existing_shipment_id is not None:
            shipment = db.get(Shipment, existing_shipment_id)
            assert shipment is not None
            p_id = shipment.parcelo_shipment_id
        else:
            shipment = Shipment(
                parcelo_shipment_id=p_id,
                normalized_tracking_number=tracking,
                carrier="UPS",
                status="in_transit",
            )
            db.add(shipment)
            db.flush()

        js = JobShipment(
            job_id=job.id,
            shipment_id=shipment.id,
            normalized_tracking_number=shipment.normalized_tracking_number,
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.PENDING.value,
            address_status=EnrichmentStepStatus.SKIPPED.value,
        )
        db.add(js)
        db.flush()

        row = JobRow(
            job_id=job.id,
            row_index=1,
            raw_tracking_number=shipment.normalized_tracking_number,
            normalized_tracking_number=shipment.normalized_tracking_number,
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


def _make_event(event_id: str, occurred_at: str, desc: str, loc: str) -> dict:
    return {
        "event_id": event_id,
        "occurred_at": occurred_at,
        "description": desc,
        "location": loc,
    }


def test_first_page_persisted_then_permanent_upstream_failure_reconciles_aggregates(
    isolated_session_factory,
) -> None:
    """1. Page 1 persisted, then permanent 404 on page 2 -> aggregates reconciled."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                200,
                json={
                    "shipment_id": p_id,
                    "events": [
                        _make_event("evt_1", "2026-12-01T10:00:00Z", "Picked up", "NYC"),
                        _make_event("evt_2", "2026-12-01T11:00:00Z", "In transit", "EWR"),
                    ],
                    "next_cursor": "cur_page_2",
                },
            )
        return httpx.Response(
            404,
            json={"error": "shipment_not_found", "message": "gone"},
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                ParceloRateLimiter(TempSession, worker_id="w-perm"),
                worker_id="w-perm",
            )
            assert await worker.run_once() is True

    _run(scenario())

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        row = db.scalars(select(JobRow).where(JobRow.job_id == job_id)).first()
        assert task is not None and task.status == TaskStatus.FAILED.value
        assert js is not None and js.events_status == EnrichmentStepStatus.SKIPPED.value
        assert js.overall_status == ProcessingStatus.NOT_FOUND.value
        assert row is not None and row.processing_status == ProcessingStatus.NOT_FOUND.value
        assert shipment is not None
        assert shipment.event_count == 2
        assert shipment.latest_event_description == "In transit"
        assert shipment.latest_event_location == "EWR"
        assert shipment.latest_event_at == datetime(2026, 12, 1, 11, 0, tzinfo=timezone.utc)


def test_first_page_persisted_then_unexpected_terminal_failure_reconciles_aggregates(
    isolated_session_factory,
) -> None:
    """2. Page 1 persisted, then unexpected RuntimeError on page 2 -> aggregates reconciled."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                200,
                json={
                    "shipment_id": p_id,
                    "events": [
                        _make_event("evt_a", "2026-12-01T08:00:00Z", "Label created", "LAX"),
                    ],
                    "next_cursor": "cur_page_2",
                },
            )
        raise RuntimeError("boom_unexpected_parser_bug")

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                ParceloRateLimiter(TempSession, worker_id="w-unexp"),
                worker_id="w-unexp",
            )
            assert await worker.run_once() is True

    _run(scenario())

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        job = db.get(Job, job_id)
        assert task is not None and task.status == TaskStatus.FAILED.value
        assert js is not None and js.events_status == EnrichmentStepStatus.FAILED.value
        assert js.overall_status == ProcessingStatus.FAILED.value
        assert job is not None and job.status == JobStatus.DONE.value
        assert shipment is not None
        assert shipment.event_count == 1
        assert shipment.latest_event_description == "Label created"
        assert shipment.latest_event_location == "LAX"


def test_retryable_error_does_not_terminalize_or_recompute_aggregates(
    isolated_session_factory,
) -> None:
    """3. Retryable 500 on page 2 reschedules task without terminalizing or recomputing aggregates."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                200,
                json={
                    "shipment_id": p_id,
                    "events": [
                        _make_event("evt_r1", "2026-12-01T09:00:00Z", "Sorted", "ORD"),
                    ],
                    "next_cursor": "cur_page_2",
                },
            )
        return httpx.Response(500, json={"error": "internal_error"})

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                ParceloRateLimiter(TempSession, worker_id="w-retry"),
                worker_id="w-retry",
                max_attempts=3,
            )
            assert await worker.run_once() is True

    _run(scenario())

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        assert task is not None and task.status == TaskStatus.RETRY_WAIT.value
        assert js is not None and js.events_status == EnrichmentStepStatus.PENDING.value
        # Intermediate page did not trigger unnecessary aggregate recomputation
        assert shipment is not None and shipment.event_count == 0


def test_job_cancellation_after_partial_event_persistence_reconciles_aggregates(
    isolated_session_factory,
) -> None:
    """4. Partial page persisted, then job cancelled -> reconcile_job_shipment_event_aggregates updates Shipment."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_c1", "2026-12-01T12:00:00Z", "Arrived", "DFW"),
                    _make_event("evt_c2", "2026-12-01T13:30:00Z", "Departed", "DFW"),
                ],
                "next_cursor": "cur_page_2",
            },
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            await execute_events_page(TempSession, client, js_id, task_id=task_id)

    _run(scenario())

    with TempSession() as db:
        # Before cancellation reconciliation, intermediate page left event_count == 0
        shipment = db.get(Shipment, shipment_id)
        assert shipment is not None and shipment.event_count == 0

        # Simulate job cancellation
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(
                status=JobStatus.CANCELLED.value,
                cancel_requested_at=datetime.now(timezone.utc),
            )
        )
        reconciled = reconcile_job_shipment_event_aggregates(db, job_id)
        db.commit()
        assert reconciled == 1

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        assert shipment is not None
        assert shipment.event_count == 2
        assert shipment.latest_event_description == "Departed"
        assert shipment.latest_event_at == datetime(2026, 12, 1, 13, 30, tzinfo=timezone.utc)


def test_concurrent_updates_same_canonical_shipment_no_lost_update(
    isolated_session_factory,
) -> None:
    """5. Two concurrent operations on the same canonical Shipment serialize via row lock without lost updates."""
    TempSession = isolated_session_factory
    _, js_id_1, shipment_id, task_id_1, p_id = _seed_events_job(TempSession)
    _, js_id_2, _, task_id_2, _ = _seed_events_job(
        TempSession, existing_shipment_id=shipment_id
    )

    def handler_1(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_s1", "2026-12-01T10:00:00Z", "Scan 1", "A"),
                    _make_event("evt_s2", "2026-12-01T11:00:00Z", "Scan 2", "B"),
                ],
                "next_cursor": None,
            },
        )

    def handler_2(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_s2", "2026-12-01T11:00:00Z", "Scan 2", "B"),
                    _make_event("evt_s3", "2026-12-01T14:00:00Z", "Delivered", "C"),
                ],
                "next_cursor": None,
            },
        )

    async def scenario() -> None:
        async with (
            ParceloClient(
                base_url="http://parcelo.test",
                api_key="test",
                transport=httpx.MockTransport(handler_1),
            ) as c1,
            ParceloClient(
                base_url="http://parcelo.test",
                api_key="test",
                transport=httpx.MockTransport(handler_2),
            ) as c2,
        ):
            await asyncio.gather(
                execute_events_page(TempSession, c1, js_id_1, task_id=task_id_1),
                execute_events_page(TempSession, c2, js_id_2, task_id=task_id_2),
            )

    _run(scenario())

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        assert shipment is not None
        assert shipment.event_count == 3
        assert shipment.latest_event_description == "Delivered"
        assert shipment.latest_event_location == "C"


def test_different_shipments_process_concurrently_without_blocking(
    isolated_session_factory,
) -> None:
    """6. Holding a Shipment row lock on shipment A does not block shipment B."""
    TempSession = isolated_session_factory
    _, _, shipment_a, _, _ = _seed_events_job(TempSession)
    _, js_b, shipment_b, task_b, p_b = _seed_events_job(TempSession)

    lock_acquired = threading.Event()
    release_lock = threading.Event()

    def hold_lock_on_a() -> None:
        with TempSession() as db:
            _lock_shipment_row(db, shipment_a)
            lock_acquired.set()
            release_lock.wait(timeout=5.0)
            db.rollback()

    t = threading.Thread(target=hold_lock_on_a)
    t.start()
    assert lock_acquired.wait(timeout=3.0)

    try:
        def handler_b(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "shipment_id": p_b,
                    "events": [
                        _make_event("evt_b1", "2026-12-01T15:00:00Z", "Out for delivery", "SEA"),
                    ],
                    "next_cursor": None,
                },
            )

        t0 = time.perf_counter()

        async def run_b() -> None:
            async with ParceloClient(
                base_url="http://parcelo.test",
                api_key="test",
                transport=httpx.MockTransport(handler_b),
            ) as client:
                await execute_events_page(TempSession, client, js_b, task_id=task_b)

        _run(run_b())
        elapsed = time.perf_counter() - t0
        assert elapsed < 2.0
    finally:
        release_lock.set()
        t.join(timeout=5.0)

    with TempSession() as db:
        sb = db.get(Shipment, shipment_b)
        assert sb is not None
        assert sb.event_count == 1
        assert sb.latest_event_description == "Out for delivery"


def test_repeated_aggregate_reconciliation_is_idempotent(
    isolated_session_factory,
) -> None:
    """7. Calling _refresh_shipment_event_aggregates repeatedly produces identical state."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)

    with TempSession() as db:
        db.add_all(
            [
                ShipmentEvent(
                    shipment_id=shipment_id,
                    upstream_event_id="evt_i1",
                    occurred_at=datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc),
                    description="First",
                    location="BOS",
                    raw_payload={},
                ),
                ShipmentEvent(
                    shipment_id=shipment_id,
                    upstream_event_id="evt_i2",
                    occurred_at=datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc),
                    description="Second",
                    location="JFK",
                    raw_payload={},
                ),
            ]
        )
        db.commit()

    for _ in range(3):
        with TempSession() as db:
            _refresh_shipment_event_aggregates(db, shipment_id)
            db.commit()

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        assert shipment is not None
        assert shipment.event_count == 2
        assert shipment.latest_event_description == "Second"
        assert shipment.latest_event_location == "JFK"
        assert shipment.latest_event_at == datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def test_final_page_and_completion_callback_share_single_transaction(
    isolated_session_factory,
) -> None:
    """8. Final-page persistence and on_complete_callback share one Session/transaction."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)
    lease_token = uuid.uuid4()

    with TempSession() as db:
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.id == task_id)
            .values(status=TaskStatus.RUNNING.value, lease_token=lease_token)
        )
        db.commit()

    observed_in_callback: dict[str, object] = {}

    def on_complete(db) -> bool:
        # Must see uncommitted final-page writes in the SAME session/transaction
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        observed_in_callback["event_count"] = shipment.event_count if shipment else None
        observed_in_callback["events_status"] = js.events_status if js else None
        # Outside session must NOT see uncommitted writes yet
        with TempSession() as other_db:
            other_shipment = other_db.get(Shipment, shipment_id)
            observed_in_callback["outside_event_count"] = (
                other_shipment.event_count if other_shipment else None
            )
        return True

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_tx1", "2026-12-01T16:00:00Z", "Delivered", "SFO"),
                ],
                "next_cursor": None,
            },
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            res = await execute_events_page(
                TempSession,
                client,
                js_id,
                task_id=task_id,
                lease_token=lease_token,
                on_complete_callback=on_complete,
            )
            assert res.is_complete is True
            assert res.lease_fenced_out is False

    _run(scenario())

    assert observed_in_callback["event_count"] == 1
    assert observed_in_callback["events_status"] == EnrichmentStepStatus.COMPLETED.value
    assert observed_in_callback["outside_event_count"] == 0


def test_completion_callback_exception_rolls_back_all_final_page_writes(
    isolated_session_factory,
) -> None:
    """9. Exception inside on_complete_callback rolls back events, aggregates, JobShipment, and task."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)
    lease_token = uuid.uuid4()

    with TempSession() as db:
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.id == task_id)
            .values(status=TaskStatus.RUNNING.value, lease_token=lease_token)
        )
        db.commit()

    def failing_callback(db) -> bool:
        raise RuntimeError("simulated_completion_callback_failure")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_rb1", "2026-12-01T17:00:00Z", "Delivered", "MIA"),
                ],
                "next_cursor": None,
            },
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            with pytest.raises(RuntimeError, match="simulated_completion_callback_failure"):
                await execute_events_page(
                    TempSession,
                    client,
                    js_id,
                    task_id=task_id,
                    lease_token=lease_token,
                    on_complete_callback=failing_callback,
                )

    _run(scenario())

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        events = db.scalars(
            select(ShipmentEvent).where(ShipmentEvent.shipment_id == shipment_id)
        ).all()
        assert len(events) == 0
        assert shipment is not None and shipment.event_count == 0
        assert js is not None and js.events_status == EnrichmentStepStatus.PENDING.value
        assert task is not None and task.status == TaskStatus.RUNNING.value
        assert task.pages_completed == 0


def test_lease_fencing_failure_prevents_callback_and_all_persistence(
    isolated_session_factory,
) -> None:
    """10. Stale lease_token prevents callback execution and persists nothing."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)
    active_lease = uuid.uuid4()
    stale_lease = uuid.uuid4()

    with TempSession() as db:
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.id == task_id)
            .values(status=TaskStatus.RUNNING.value, lease_token=active_lease)
        )
        db.commit()

    callback_called = False

    def on_complete(db) -> bool:
        nonlocal callback_called
        callback_called = True
        return True

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_lf1", "2026-12-01T18:00:00Z", "Delivered", "ATL"),
                ],
                "next_cursor": None,
            },
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            res = await execute_events_page(
                TempSession,
                client,
                js_id,
                task_id=task_id,
                lease_token=stale_lease,
                on_complete_callback=on_complete,
            )
            assert res.lease_fenced_out is True
            assert res.events_inserted == 0

    _run(scenario())

    assert callback_called is False
    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        assert shipment is not None and shipment.event_count == 0
        assert js is not None and js.events_status == EnrichmentStepStatus.PENDING.value
        assert task is not None and task.status == TaskStatus.RUNNING.value


def test_successful_final_page_completes_task_and_finalizes_job_atomically(
    isolated_session_factory,
) -> None:
    """11. End-to-end worker final page leaves task completed, aggregates updated, and job done."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                200,
                json={
                    "shipment_id": p_id,
                    "events": [
                        _make_event("evt_e2e1", "2026-12-01T10:00:00Z", "In transit", "DEN"),
                    ],
                    "next_cursor": "cur_2",
                },
            )
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_e2e2", "2026-12-01T19:00:00Z", "Delivered", "PHX"),
                ],
                "next_cursor": None,
            },
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                ParceloRateLimiter(TempSession, worker_id="w-atomic"),
                worker_id="w-atomic",
            )
            assert await worker.run_once() is True

    _run(scenario())

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        js = db.get(JobShipment, js_id)
        task = db.get(ProcessingTask, task_id)
        job = db.get(Job, job_id)
        assert task is not None and task.status == TaskStatus.COMPLETED.value
        assert task.pages_completed == 2
        assert js is not None and js.events_status == EnrichmentStepStatus.COMPLETED.value
        assert js.overall_status == ProcessingStatus.OK.value
        assert job is not None and job.status == JobStatus.DONE.value
        assert job.successful_rows == 1
        assert shipment is not None and shipment.event_count == 2
        assert shipment.latest_event_description == "Delivered"


def test_repeated_recovered_final_page_execution_is_idempotent(
    isolated_session_factory,
) -> None:
    """12. Re-executing the final page does not duplicate events or corrupt aggregates."""
    TempSession = isolated_session_factory
    job_id, js_id, shipment_id, task_id, p_id = _seed_events_job(TempSession)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    _make_event("evt_dup1", "2026-12-01T20:00:00Z", "Delivered", "PDX"),
                ],
                "next_cursor": None,
            },
        )

    async def scenario() -> None:
        async with ParceloClient(
            base_url="http://parcelo.test",
            api_key="test",
            transport=httpx.MockTransport(handler),
        ) as client:
            r1 = await execute_events_page(TempSession, client, js_id, task_id=task_id)
            r2 = await execute_events_page(TempSession, client, js_id, task_id=task_id)
            assert r1.events_inserted == 1
            assert r2.events_inserted == 0

    _run(scenario())

    with TempSession() as db:
        shipment = db.get(Shipment, shipment_id)
        assert shipment is not None
        assert shipment.event_count == 1
        assert shipment.latest_event_description == "Delivered"
