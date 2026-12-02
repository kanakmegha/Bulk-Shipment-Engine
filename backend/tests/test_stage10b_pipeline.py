"""Focused tests for Change 10B: separate HTTP and bounded persistence stages."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import delete

from app.database.session import SessionLocal
from app.models import (
    EnrichmentStepStatus,
    Job,
    JobShipment,
    JobStatus,
    LookupStatus,
    ProcessingTask,
    Shipment,
    TaskStatus,
    TaskType,
)
from app.services.event_pagination import fetch_events_page, persist_events_page
from app.services.parcelo_client import ParceloClient


@pytest.fixture()
def cleanup_state():
    job_ids: list[uuid.UUID] = []
    shipment_ids: list[uuid.UUID] = []
    yield job_ids, shipment_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
        if shipment_ids:
            db.execute(delete(Shipment).where(Shipment.id.in_(shipment_ids)))
        db.commit()


def test_stale_lease_cannot_persist_fetched_page(cleanup_state) -> None:
    """If lease_token is replaced while waiting in persistence queue, persist_events_page must fence out."""
    job_ids, shipment_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    tn = f"PX{uuid.uuid4().hex[:10].upper()}"
    old_token = uuid.uuid4()
    new_token = uuid.uuid4()

    with SessionLocal() as db:
        s = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number=tn,
            carrier="UPS",
            status="in_transit",
        )
        j = Job(filename="10b_stale.csv", total_rows=1, status=JobStatus.RUNNING.value)
        db.add_all([s, j])
        db.flush()
        job_ids.append(j.id)
        shipment_ids.append(s.id)
        js = JobShipment(
            job_id=j.id,
            normalized_tracking_number=tn,
            shipment_id=s.id,
            lookup_status=LookupStatus.COMPLETED.value,
        )
        db.add(js)
        db.flush()
        task = ProcessingTask(
            job_id=j.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.RUNNING.value,
            lease_token=new_token,
            lease_until=datetime.now(timezone.utc) + timedelta(seconds=60),
        )
        db.add(task)
        db.commit()
        js_id, s_id, task_id = js.id, s.id, task.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    {
                        "event_id": "evt_1",
                        "occurred_at": "2026-11-01T08:00:00Z",
                        "description": "Scanned",
                        "location": "Hub",
                    }
                ],
                "next_cursor": None,
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            fetched = await fetch_events_page(
                SessionLocal,
                client,
                js_id,
                task_id=task_id,
                canonical_shipment_id=s_id,
                parcelo_shipment_id=p_id,
            )
            return await persist_events_page(
                SessionLocal,
                fetched,
                task_id=task_id,
                lease_token=old_token,
            )

    res = asyncio.run(_go())
    assert res.lease_fenced_out is True
    assert res.events_inserted == 0
    with SessionLocal() as db:
        reloaded = db.get(Shipment, s_id)
        assert reloaded is not None
        assert reloaded.event_count == 0


def test_fetch_and_persist_sequential_pages_and_slot_release(cleanup_state) -> None:
    """HTTP slot is released before DB persistence, and page 2 only runs after page 1 commits."""
    job_ids, shipment_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    tn = f"PX{uuid.uuid4().hex[:10].upper()}"
    token = uuid.uuid4()

    with SessionLocal() as db:
        s = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number=tn,
            carrier="UPS",
            status="delivered",
        )
        j = Job(filename="10b_seq.csv", total_rows=1, status=JobStatus.RUNNING.value)
        db.add_all([s, j])
        db.flush()
        job_ids.append(j.id)
        shipment_ids.append(s.id)
        js = JobShipment(
            job_id=j.id,
            normalized_tracking_number=tn,
            shipment_id=s.id,
            lookup_status=LookupStatus.COMPLETED.value,
        )
        db.add(js)
        db.flush()
        task = ProcessingTask(
            job_id=j.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.RUNNING.value,
            lease_token=token,
            lease_until=datetime.now(timezone.utc) + timedelta(seconds=60),
        )
        db.add(task)
        db.commit()
        js_id, s_id, task_id = js.id, s.id, task.id

    events_order: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cur = request.url.params.get("cursor")
        if cur is None:
            events_order.append("http_p1")
            return httpx.Response(
                200,
                json={
                    "shipment_id": p_id,
                    "events": [
                        {
                            "event_id": "evt_1",
                            "occurred_at": "2026-11-01T08:00:00Z",
                            "description": "Picked up",
                            "location": "Origin",
                        }
                    ],
                    "next_cursor": "cur_2",
                },
            )
        events_order.append("http_p2")
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    {
                        "event_id": "evt_2",
                        "occurred_at": "2026-11-02T08:00:00Z",
                        "description": "Delivered",
                        "location": "Dest",
                    }
                ],
                "next_cursor": None,
            },
        )

    async def _go():
        async def _on_http_done():
            events_order.append("slot_released")

        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            f1 = await fetch_events_page(
                SessionLocal,
                client,
                js_id,
                task_id=task_id,
                canonical_shipment_id=s_id,
                parcelo_shipment_id=p_id,
                on_http_complete=_on_http_done,
            )
            r1 = await persist_events_page(
                SessionLocal, f1, task_id=task_id, lease_token=token
            )
            events_order.append("persist_p1_done")
            assert r1.next_cursor == "cur_2"
            assert r1.is_complete is False

            f2 = await fetch_events_page(
                SessionLocal,
                client,
                js_id,
                cursor=r1.next_cursor,
                task_id=task_id,
                canonical_shipment_id=s_id,
                parcelo_shipment_id=p_id,
                on_http_complete=_on_http_done,
            )
            r2 = await persist_events_page(
                SessionLocal, f2, task_id=task_id, lease_token=token
            )
            events_order.append("persist_p2_done")
            assert r2.is_complete is True
            assert r2.events_inserted == 1

    asyncio.run(_go())
    assert events_order == [
        "http_p1",
        "slot_released",
        "persist_p1_done",
        "http_p2",
        "slot_released",
        "persist_p2_done",
    ]
    with SessionLocal() as db:
        reloaded = db.get(Shipment, s_id)
        assert reloaded is not None
        assert reloaded.event_count == 2
        assert reloaded.latest_event_description == "Delivered"
        js_reloaded = db.get(JobShipment, js_id)
        assert js_reloaded is not None
        assert js_reloaded.events_status == EnrichmentStepStatus.COMPLETED.value


def test_worker_pool_http_stage_and_persist_stage_e2e(cleanup_state) -> None:
    """End-to-end test of WorkerPool._run_events_http_stage -> persist_queue -> _persist_worker_loop."""
    import time
    from app.services.rate_limiter import LocalParceloRateLimiter
    from app.services.worker import DispatchedTask, EnrichmentWorker, WorkerPool

    job_ids, shipment_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    tn = f"PX{uuid.uuid4().hex[:10].upper()}"
    token = uuid.uuid4()

    with SessionLocal() as db:
        s = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number=tn,
            carrier="UPS",
            status="delivered",
        )
        j = Job(filename="10b_pool_e2e.csv", total_rows=1, status=JobStatus.RUNNING.value)
        db.add_all([s, j])
        db.flush()
        job_ids.append(j.id)
        shipment_ids.append(s.id)
        js = JobShipment(
            job_id=j.id,
            normalized_tracking_number=tn,
            shipment_id=s.id,
            lookup_status=LookupStatus.COMPLETED.value,
        )
        db.add(js)
        db.flush()
        task = ProcessingTask(
            job_id=j.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.RUNNING.value,
            lease_token=token,
            lease_until=datetime.now(timezone.utc) + timedelta(seconds=60),
            attempt_count=1,
        )
        db.add(task)
        db.commit()
        j_id, js_id, s_id, task_id = j.id, js.id, s.id, task.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    {
                        "event_id": "evt_pool_1",
                        "occurred_at": "2026-11-01T10:00:00Z",
                        "description": "Delivered",
                        "location": "Austin",
                    }
                ],
                "next_cursor": None,
            },
        )

    async def _go():
        pool = WorkerPool(SessionLocal)
        limiter = LocalParceloRateLimiter(SessionLocal)
        limiter.sync_from_db()
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(SessionLocal, client, limiter, worker_id="test-10b-w1")
            dispatched = DispatchedTask(
                task_id=task_id,
                job_id=j_id,
                task_type=TaskType.EVENTS_PAGE.value,
                lease_token=token,
                attempt=1,
                job_shipment_id=js_id,
                next_cursor=None,
                last_page_fetched_at=None,
                preloaded_shipment_id=s_id,
                preloaded_parcelo_id=p_id,
                lease_until=datetime.now(timezone.utc) + timedelta(seconds=60),
                enqueued_at=time.perf_counter(),
            )
            await pool._run_events_http_stage(worker, dispatched)
            # Global slot must be released immediately after HTTP!
            assert len(limiter._in_flight) == 0
            assert pool._persist_queue.qsize() == 1

            # Run persist worker to drain the single item.
            ptask = asyncio.create_task(pool._persist_worker_loop(1))
            await asyncio.wait_for(pool._persist_queue.join(), timeout=10.0)
            ptask.cancel()
            await asyncio.gather(ptask, return_exceptions=True)

    asyncio.run(_go())
    with SessionLocal() as db:
        t_reloaded = db.get(ProcessingTask, task_id)
        assert t_reloaded is not None
        assert t_reloaded.status == TaskStatus.COMPLETED.value
        s_reloaded = db.get(Shipment, s_id)
        assert s_reloaded is not None
        assert s_reloaded.event_count == 1


def test_worker_pool_http_stage_unexpected_exception_reschedules(cleanup_state) -> None:
    """An unexpected exception in _run_events_http_stage must reschedule the task, not leave it running."""
    import time
    from app.services.rate_limiter import LocalParceloRateLimiter
    from app.services.worker import DispatchedTask, EnrichmentWorker, WorkerPool

    job_ids, shipment_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    tn = f"PX{uuid.uuid4().hex[:10].upper()}"
    token = uuid.uuid4()

    with SessionLocal() as db:
        s = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number=tn,
            carrier="UPS",
            status="in_transit",
        )
        j = Job(filename="10b_exc.csv", total_rows=1, status=JobStatus.RUNNING.value)
        db.add_all([s, j])
        db.flush()
        job_ids.append(j.id)
        shipment_ids.append(s.id)
        js = JobShipment(
            job_id=j.id,
            normalized_tracking_number=tn,
            shipment_id=s.id,
            lookup_status=LookupStatus.COMPLETED.value,
        )
        db.add(js)
        db.flush()
        task = ProcessingTask(
            job_id=j.id,
            job_shipment_id=js.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.RUNNING.value,
            lease_token=token,
            lease_until=datetime.now(timezone.utc) + timedelta(seconds=60),
            attempt_count=1,
        )
        db.add(task)
        db.commit()
        j_id, js_id, s_id, task_id = j.id, js.id, s.id, task.id

    def boom_handler(request: httpx.Request) -> httpx.Response:
        raise RuntimeError("simulated_unexpected_crash")

    async def _go():
        pool = WorkerPool(SessionLocal)
        limiter = LocalParceloRateLimiter(SessionLocal)
        limiter.sync_from_db()
        async with ParceloClient(transport=httpx.MockTransport(boom_handler)) as client:
            worker = EnrichmentWorker(SessionLocal, client, limiter, worker_id="test-10b-w2")
            dispatched = DispatchedTask(
                task_id=task_id,
                job_id=j_id,
                task_type=TaskType.EVENTS_PAGE.value,
                lease_token=token,
                attempt=1,
                job_shipment_id=js_id,
                next_cursor=None,
                last_page_fetched_at=None,
                preloaded_shipment_id=s_id,
                preloaded_parcelo_id=p_id,
                lease_until=datetime.now(timezone.utc) + timedelta(seconds=60),
                enqueued_at=time.perf_counter(),
            )
            await pool._run_events_http_stage(worker, dispatched)
            assert len(limiter._in_flight) == 0

    asyncio.run(_go())
    with SessionLocal() as db:
        t_reloaded = db.get(ProcessingTask, task_id)
        assert t_reloaded is not None
        assert t_reloaded.status == TaskStatus.RETRY_WAIT.value
        assert t_reloaded.last_error == "unexpected:RuntimeError"
