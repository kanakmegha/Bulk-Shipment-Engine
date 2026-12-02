import asyncio
import uuid

import httpx
import pytest
from sqlalchemy import delete, select

from app.database.session import SessionLocal
from app.models import (
    ApiRequestLog,
    EnrichmentStepStatus,
    Job,
    JobShipment,
    ProcessingTask,
    Shipment,
    ShipmentEvent,
    TaskStatus,
    TaskType,
)
from app.services.event_pagination import (
    execute_events_page,
    fetch_all_shipment_events,
)
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import ParceloCursorExpiredError


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def cleanup_state():
    job_ids: list[uuid.UUID] = []
    parcelo_ids: list[str] = []
    yield job_ids, parcelo_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
        if parcelo_ids:
            db.execute(delete(Shipment).where(Shipment.parcelo_shipment_id.in_(parcelo_ids)))
        db.commit()


def _create_linked_shipment(
    job_ids: list[uuid.UUID], parcelo_ids: list[str], tn: str
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]:
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.append(p_id)
    with SessionLocal() as db:
        shipment = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number=tn,
            carrier="UPS",
            status="in_transit",
        )
        job = Job(filename="events_5c.csv", total_rows=1)
        db.add_all([shipment, job])
        db.flush()
        job_ids.append(job.id)

        js = JobShipment(
            job_id=job.id,
            normalized_tracking_number=tn,
            shipment_id=shipment.id,
        )
        db.add(js)
        db.commit()
        return job.id, js.id, shipment.id, p_id


def test_multi_page_pagination_persists_events_aggregates_and_task_checkpoint(
    cleanup_state,
) -> None:
    job_ids, parcelo_ids = cleanup_state
    job_id, js_id, shipment_id, p_id = _create_linked_shipment(
        job_ids, parcelo_ids, "PX9000000001"
    )

    with SessionLocal() as db:
        task = ProcessingTask(
            job_id=job_id,
            job_shipment_id=js_id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.RUNNING.value,
            locked_by="test-event-pagination-isolated",
        )
        db.add(task)
        db.commit()
        task_id = task.id

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("cursor")
        if cursor is None:
            return httpx.Response(
                200,
                json={
                    "shipment_id": p_id,
                    "events": [
                        {
                            "event_id": "evt_1",
                            "occurred_at": "2026-11-01T08:00:00Z",
                            "description": "Label created",
                            "location": "Austin, TX",
                        },
                        {
                            "event_id": "evt_2",
                            "occurred_at": "2026-11-02T10:00:00Z",
                            "description": "Arrived at hub",
                            "location": "Dallas, TX",
                        },
                    ],
                    "next_cursor": "cur_page_2",
                },
            )
        assert cursor == "cur_page_2"
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    {
                        "event_id": "evt_3",
                        "occurred_at": "2026-11-03T14:30:00Z",
                        "description": "Delivered",
                        "location": "Denver, CO",
                    }
                ],
                "next_cursor": None,
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            return await fetch_all_shipment_events(
                SessionLocal, client, js_id, task_id=task_id
            )

    summary = _run(_go())
    assert summary.pages_fetched == 2
    assert summary.total_events_received == 3
    assert summary.total_events_inserted == 3
    assert summary.is_complete is True

    with SessionLocal() as db:
        shipment = db.get(Shipment, shipment_id)
        assert shipment is not None
        assert shipment.event_count == 3
        assert shipment.latest_event_description == "Delivered"
        assert shipment.latest_event_location == "Denver, CO"

        js = db.get(JobShipment, js_id)
        assert js is not None
        assert js.events_status == EnrichmentStepStatus.COMPLETED.value

        task = db.get(ProcessingTask, task_id)
        assert task is not None
        assert task.next_cursor is None
        assert task.pages_completed == 2
        assert task.records_fetched == 3


def test_duplicate_event_replay_is_idempotent(cleanup_state) -> None:
    """Replaying page 1 (e.g. after 410 cursor_expired) must not duplicate events or inflate event_count."""
    job_ids, parcelo_ids = cleanup_state
    _, js_id, shipment_id, p_id = _create_linked_shipment(
        job_ids, parcelo_ids, "PX9000000002"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "shipment_id": p_id,
                "events": [
                    {
                        "event_id": "evt_dup_1",
                        "occurred_at": "2026-11-01T08:00:00Z",
                        "description": "Picked up",
                        "location": "Austin, TX",
                    }
                ],
                "next_cursor": None,
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            r1 = await execute_events_page(SessionLocal, client, js_id)
            r2 = await execute_events_page(SessionLocal, client, js_id)
            return r1, r2

    r1, r2 = _run(_go())
    assert r1.events_inserted == 1
    assert r2.events_inserted == 0

    with SessionLocal() as db:
        events = db.scalars(
            select(ShipmentEvent).where(ShipmentEvent.shipment_id == shipment_id)
        ).all()
        assert len(events) == 1
        shipment = db.get(Shipment, shipment_id)
        assert shipment is not None
        assert shipment.event_count == 1


def test_cursor_expired_410_propagates_without_retry_and_logs_request(
    cleanup_state,
) -> None:
    job_ids, parcelo_ids = cleanup_state
    _, js_id, _, p_id = _create_linked_shipment(job_ids, parcelo_ids, "PX9000000003")
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(410, json={"error": "cursor_expired"})

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(ParceloCursorExpiredError):
                await execute_events_page(
                    SessionLocal, client, js_id, cursor="expired_cursor"
                )

    _run(_go())
    assert calls == 1

    with SessionLocal() as db:
        log = db.scalars(
            select(ApiRequestLog)
            .where(ApiRequestLog.endpoint == f"/v1/shipments/{p_id}/events")
            .order_by(ApiRequestLog.created_at.desc())
            .limit(1)
        ).first()
        assert log is not None
        assert log.http_status == 410
        assert log.error_type == "cursor_expired"


def test_events_page_rejects_unlinked_job_shipment(cleanup_state) -> None:
    job_ids, _ = cleanup_state
    with SessionLocal() as db:
        job = Job(filename="unlinked.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(job_id=job.id, normalized_tracking_number="PX9000000004")
        db.add(js)
        db.commit()
        js_id = js.id

    async def _go():
        async with ParceloClient(
            transport=httpx.MockTransport(lambda req: httpx.Response(200))
        ) as client:
            with pytest.raises(ValueError, match="no linked canonical Shipment"):
                await execute_events_page(SessionLocal, client, js_id)

    _run(_go())
