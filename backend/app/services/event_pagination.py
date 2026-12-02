"""Parcelo tracking history retrieval and cursor-based event pagination (Phase 5C).

Fetches pages from ``GET /v1/shipments/{id}/events`` outside any database
transaction, persists ``ShipmentEvent`` rows idempotently via PostgreSQL
``ON CONFLICT DO NOTHING``, recomputes canonical ``Shipment`` event aggregates,
and updates ``JobShipment.events_status`` (and optional ``ProcessingTask``
checkpoint) atomically. Performs no automatic retries.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import desc, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models import (
    ApiRequestLog,
    EnrichmentStepStatus,
    JobShipment,
    ProcessingTask,
    Shipment,
    ShipmentEvent,
)
from app.schemas.parcelo import RateLimitHeaders, RequestLogRecord
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import ParceloError


@dataclass(frozen=True, slots=True)
class EventsPageExecutionResult:
    """Outcome of fetching and persisting a single tracking-events page."""

    job_shipment_id: uuid.UUID
    shipment_id: uuid.UUID
    parcelo_shipment_id: str
    events_received: int
    events_inserted: int
    next_cursor: str | None
    is_complete: bool
    log_record: RequestLogRecord
    rate_limit: RateLimitHeaders


@dataclass(frozen=True, slots=True)
class AllEventsExecutionResult:
    """Aggregate outcome of paginating through all event pages for a shipment."""

    job_shipment_id: uuid.UUID
    shipment_id: uuid.UUID
    parcelo_shipment_id: str
    pages_fetched: int
    total_events_received: int
    total_events_inserted: int
    is_complete: bool


def _persist_request_log(db: Session, record: RequestLogRecord) -> None:
    db.add(
        ApiRequestLog(
            task_id=record.task_id,
            endpoint=record.endpoint,
            attempt_number=record.attempt_number,
            http_status=record.http_status,
            duration_ms=record.duration_ms,
            request_timestamp=record.request_timestamp,
            error_type=record.error_type,
            error_message=record.error_message,
        )
    )


def _lock_shipment_row(db: Session, shipment_id: uuid.UUID) -> None:
    """Acquire a row-level FOR UPDATE lock on the canonical Shipment row.

    Serializes event inserts and aggregate refreshes for the same canonical
    shipment without blocking concurrent processing of different shipments.
    """
    db.execute(
        select(Shipment.id).where(Shipment.id == shipment_id).with_for_update()
    ).first()


def _refresh_shipment_event_aggregates(
    db: Session,
    shipment_id: uuid.UUID,
    *,
    already_locked: bool = False,
) -> None:
    """Recompute canonical Shipment event_count and latest_event_* from persisted events.

    Acquires a row-level FOR UPDATE lock on the canonical Shipment row (unless
    ``already_locked=True``) before updating aggregates in a single atomic CTE.
    """
    if not already_locked:
        _lock_shipment_row(db, shipment_id)
    db.execute(
        text(
            """
            WITH agg AS (
                SELECT
                    COUNT(id) OVER() AS total_events,
                    occurred_at,
                    description,
                    location
                FROM shipment_events
                WHERE shipment_id = :sid
                ORDER BY occurred_at DESC, upstream_event_id DESC
                LIMIT 1
            )
            UPDATE shipments
            SET
                event_count = COALESCE((SELECT total_events FROM agg), 0),
                latest_event_at = (SELECT occurred_at FROM agg),
                latest_event_description = (SELECT description FROM agg),
                latest_event_location = (SELECT location FROM agg),
                updated_at = :now
            WHERE id = :sid
            """
        ),
        {"sid": shipment_id, "now": datetime.now(timezone.utc)},
    )
    latest = db.scalars(
        select(ShipmentEvent)
        .where(ShipmentEvent.shipment_id == shipment_id)
        .order_by(
            desc(ShipmentEvent.occurred_at), desc(ShipmentEvent.upstream_event_id)
        )
        .limit(1)
    ).first()

    db.execute(
        update(Shipment)
        .where(Shipment.id == shipment_id)
        .values(
            event_count=total_events,
            latest_event_at=latest.occurred_at if latest else None,
            latest_event_description=latest.description if latest else None,
            latest_event_location=latest.location if latest else None,
            updated_at=datetime.now(timezone.utc),
        )
    )


async def execute_events_page(
    session_factory: Callable[[], Session],
    client: ParceloClient,
    job_shipment_id: uuid.UUID,
    *,
    cursor: str | None = None,
    task_id: uuid.UUID | None = None,
    attempt_number: int = 1,
) -> EventsPageExecutionResult:
    """Fetch one page of tracking events and persist events + aggregates atomically.

    Never holds a database transaction open while awaiting the HTTP request.
    """
    # 1. Short read: resolve canonical Shipment and parcelo_shipment_id.
    with session_factory() as db:
        js = db.get(JobShipment, job_shipment_id)
        if js is None:
            raise ValueError(f"JobShipment {job_shipment_id} not found")
        if js.shipment_id is None:
            raise ValueError(
                f"JobShipment {job_shipment_id} has no linked canonical Shipment"
            )
        shipment = db.get(Shipment, js.shipment_id)
        if shipment is None:
            raise ValueError(f"Canonical Shipment {js.shipment_id} not found")
        canonical_shipment_id = shipment.id
        parcelo_shipment_id = shipment.parcelo_shipment_id

    # 2. HTTP call strictly outside any DB transaction.
    try:
        response = await client.get_shipment_events(
            parcelo_shipment_id,
            cursor=cursor,
            task_id=task_id,
            attempt_number=attempt_number,
        )
    except ParceloError as exc:
        if exc.log_record is not None:
            with session_factory() as db:
                _persist_request_log(db, exc.log_record)
                db.commit()
        raise

    events = response.data.events
    next_cursor = response.data.next_cursor
    is_complete = next_cursor is None
    now = datetime.now(timezone.utc)

    # 3. Short atomic write transaction: log, upsert events, refresh aggregates, update status/cursor.
    with session_factory() as db:
        _persist_request_log(db, response.log_record)

        events_inserted = 0
        if events:
            values = [
                {
                    "id": uuid.uuid4(),
                    "shipment_id": canonical_shipment_id,
                    "upstream_event_id": evt.event_id,
                    "occurred_at": evt.occurred_at,
                    "description": evt.description,
                    "location": evt.location,
                    "raw_payload": evt.model_dump(mode="json"),
                }
                for evt in events
            ]
            stmt = (
                pg_insert(ShipmentEvent)
                .values(values)
                .on_conflict_do_nothing(
                    index_elements=["shipment_id", "upstream_event_id"]
                )
                .returning(ShipmentEvent.id)
            )
            events_inserted = len(db.execute(stmt).scalars().all())

        _refresh_shipment_event_aggregates(db, canonical_shipment_id)

        if is_complete:
            db.execute(
                update(JobShipment)
                .where(JobShipment.id == job_shipment_id)
                .values(
                    events_status=EnrichmentStepStatus.COMPLETED.value,
                    updated_at=now,
                )
            )

        if task_id is not None:
            db.execute(
                update(ProcessingTask)
                .where(ProcessingTask.id == task_id)
                .values(
                    next_cursor=next_cursor,
                    pages_completed=ProcessingTask.pages_completed + 1,
                    records_fetched=ProcessingTask.records_fetched + len(events),
                    last_page_fetched_at=now,
                    updated_at=now,
                )
            )

        db.commit()

    return EventsPageExecutionResult(
        job_shipment_id=job_shipment_id,
        shipment_id=canonical_shipment_id,
        parcelo_shipment_id=parcelo_shipment_id,
        events_received=len(events),
        events_inserted=events_inserted,
        next_cursor=next_cursor,
        is_complete=is_complete,
        log_record=response.log_record,
        rate_limit=response.rate_limit,
    )


async def fetch_all_shipment_events(
    session_factory: Callable[[], Session],
    client: ParceloClient,
    job_shipment_id: uuid.UUID,
    *,
    max_pages: int = 100,
    task_id: uuid.UUID | None = None,
) -> AllEventsExecutionResult:
    """Paginate through all event pages for a shipment until ``next_cursor`` is ``None``.

    Performs no automatic retries; any ``ParceloError`` (including ``410 cursor_expired``)
    is propagated immediately to the caller.
    """
    cursor: str | None = None
    pages_fetched = 0
    total_received = 0
    total_inserted = 0
    last_result: EventsPageExecutionResult | None = None

    while pages_fetched < max_pages:
        result = await execute_events_page(
            session_factory,
            client,
            job_shipment_id,
            cursor=cursor,
            task_id=task_id,
        )
        last_result = result
        pages_fetched += 1
        total_received += result.events_received
        total_inserted += result.events_inserted
        if result.is_complete:
            break
        cursor = result.next_cursor

    assert last_result is not None
    return AllEventsExecutionResult(
        job_shipment_id=last_result.job_shipment_id,
        shipment_id=last_result.shipment_id,
        parcelo_shipment_id=last_result.parcelo_shipment_id,
        pages_fetched=pages_fetched,
        total_events_received=total_received,
        total_events_inserted=total_inserted,
        is_complete=last_result.is_complete,
    )
