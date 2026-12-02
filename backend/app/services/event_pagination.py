"""Parcelo tracking history retrieval and cursor-based event pagination (Phase 5C).

Fetches pages from ``GET /v1/shipments/{id}/events`` outside any database
transaction, persists ``ShipmentEvent`` rows idempotently via PostgreSQL
``ON CONFLICT DO NOTHING``, recomputes canonical ``Shipment`` event aggregates,
and updates ``JobShipment.events_status`` (and optional ``ProcessingTask``
checkpoint) atomically. Performs no automatic retries.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid

logger = logging.getLogger(__name__)
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import desc, func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models import (
    ApiRequestLog,
    EnrichmentStepStatus,
    JobShipment,
    ProcessingTask,
    Shipment,
    ShipmentEvent,
    TaskStatus,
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
    lease_fenced_out: bool = False
    http_ms: float = 0.0
    db_persist_ms: float = 0.0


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


def reconcile_job_shipment_event_aggregates(
    db: Session, job_id: uuid.UUID
) -> int:
    """Reconcile canonical Shipment event aggregates for incomplete job shipments.

    Intended for job cancellation or recovery paths after partial event
    persistence. Locks canonical shipments in deterministic ID order to avoid
    deadlocks. Safe and idempotent.
    """
    shipment_ids = list(
        db.scalars(
            select(JobShipment.shipment_id)
            .where(
                JobShipment.job_id == job_id,
                JobShipment.shipment_id.is_not(None),
                JobShipment.events_status != EnrichmentStepStatus.COMPLETED.value,
            )
            .distinct()
            .order_by(JobShipment.shipment_id.asc())
        ).all()
    )
    for sid in shipment_ids:
        if sid is not None:
            _refresh_shipment_event_aggregates(db, sid)
    return len(shipment_ids)


@dataclass(frozen=True, slots=True)
class FetchedEventsPage:
    """Result of fetching one tracking-events page over HTTP (before DB persistence)."""

    job_shipment_id: uuid.UUID
    shipment_id: uuid.UUID
    parcelo_shipment_id: str
    response: Any
    http_ms: float


async def fetch_events_page(
    session_factory: Callable[[], Session],
    client: ParceloClient,
    job_shipment_id: uuid.UUID,
    *,
    cursor: str | None = None,
    task_id: uuid.UUID | None = None,
    attempt_number: int = 1,
    canonical_shipment_id: uuid.UUID | None = None,
    parcelo_shipment_id: str | None = None,
    on_http_complete: Callable[[], Awaitable[None]] | None = None,
) -> FetchedEventsPage:
    """Fetch one page of tracking events over HTTP strictly outside any DB transaction.

    Releases the HTTP concurrency slot via ``on_http_complete`` immediately after
    receiving the response (before any persistence work).
    """
    if canonical_shipment_id is None or parcelo_shipment_id is None:

        def _load_target() -> tuple[uuid.UUID, str]:
            with session_factory() as db:
                row = db.execute(
                    select(
                        JobShipment.shipment_id,
                        Shipment.id,
                        Shipment.parcelo_shipment_id,
                    )
                    .outerjoin(Shipment, Shipment.id == JobShipment.shipment_id)
                    .where(JobShipment.id == job_shipment_id)
                ).first()
                if row is None:
                    raise ValueError(f"JobShipment {job_shipment_id} not found")
                if row.shipment_id is None:
                    raise ValueError(
                        f"JobShipment {job_shipment_id} has no linked canonical Shipment"
                    )
                if row.id is None:
                    raise ValueError(
                        f"Canonical Shipment {row.shipment_id} not found"
                    )
                return row.id, row.parcelo_shipment_id

        canonical_shipment_id, parcelo_shipment_id = await asyncio.to_thread(
            _load_target
        )

    t_http = time.perf_counter()
    try:
        try:
            response = await client.get_shipment_events(
                parcelo_shipment_id,
                cursor=cursor,
                task_id=task_id,
                attempt_number=attempt_number,
            )
        finally:
            if on_http_complete is not None:
                await on_http_complete()
    except ParceloError as exc:
        if exc.log_record is not None:
            log_rec = exc.log_record

            def _log_err() -> None:
                with session_factory() as db:
                    _persist_request_log(db, log_rec)
                    db.commit()

            await asyncio.to_thread(_log_err)
        raise
    http_ms = (time.perf_counter() - t_http) * 1000.0
    return FetchedEventsPage(
        job_shipment_id=job_shipment_id,
        shipment_id=canonical_shipment_id,
        parcelo_shipment_id=parcelo_shipment_id,
        response=response,
        http_ms=http_ms,
    )


async def persist_events_page(
    session_factory: Callable[[], Session],
    fetched: FetchedEventsPage,
    *,
    task_id: uuid.UUID | None = None,
    lease_token: uuid.UUID | None = None,
    now: datetime | None = None,
    on_complete_callback: Callable[[Session], bool] | None = None,
) -> EventsPageExecutionResult:
    """Persist a previously fetched events page atomically with lease fencing."""
    response = fetched.response
    events = response.data.events
    next_cursor = response.data.next_cursor
    is_complete = next_cursor is None
    current_now = now or datetime.now(timezone.utc)
    canonical_shipment_id = fetched.shipment_id
    job_shipment_id = fetched.job_shipment_id
    parcelo_shipment_id = fetched.parcelo_shipment_id
    http_ms = fetched.http_ms

    # Prepare DB-ready column arrays strictly outside the DB transaction.
    t_prep = time.perf_counter()
    if events:
        event_ids: list[uuid.UUID] = []
        upstream_event_ids: list[str] = []
        occurred_ats: list[datetime] = []
        descriptions: list[str | None] = []
        locations: list[str | None] = []
        raw_payloads: list[str] = []
        for evt in events:
            event_ids.append(uuid.uuid4())
            upstream_event_ids.append(evt.event_id)
            occurred_ats.append(evt.occurred_at)
            descriptions.append(evt.description)
            locations.append(evt.location)
            raw_payloads.append(
                json.dumps(
                    {
                        "event_id": evt.event_id,
                        "occurred_at": evt.occurred_at.isoformat(),
                        "description": evt.description,
                        "location": evt.location,
                    }
                )
            )
        unnest_params: dict[str, object] | None = {
            "shipment_id": canonical_shipment_id,
            "ids": event_ids,
            "upstream_event_ids": upstream_event_ids,
            "occurred_ats": occurred_ats,
            "descriptions": descriptions,
            "locations": locations,
            "raw_payloads": raw_payloads,
        }
    else:
        unnest_params = None
    prep_ms = (time.perf_counter() - t_prep) * 1000.0

    def _persist_page() -> tuple[bool, int]:
        t0 = time.perf_counter()
        with session_factory() as db:
            t_checkout = time.perf_counter()
            if task_id is not None and lease_token is not None:
                task_res = db.execute(
                    update(ProcessingTask)
                    .where(
                        ProcessingTask.id == task_id,
                        ProcessingTask.lease_token == lease_token,
                        ProcessingTask.status == TaskStatus.RUNNING.value,
                    )
                    .values(
                        next_cursor=next_cursor,
                        pages_completed=ProcessingTask.pages_completed + 1,
                        records_fetched=ProcessingTask.records_fetched + len(events),
                        last_page_fetched_at=current_now,
                        updated_at=current_now,
                    )
                )
                if int(task_res.rowcount or 0) == 0:
                    db.rollback()
                    return True, 0
            elif task_id is not None:
                db.execute(
                    update(ProcessingTask)
                    .where(ProcessingTask.id == task_id)
                    .values(
                        next_cursor=next_cursor,
                        pages_completed=ProcessingTask.pages_completed + 1,
                        records_fetched=ProcessingTask.records_fetched + len(events),
                        last_page_fetched_at=current_now,
                        updated_at=current_now,
                    )
                )
            t_lease = time.perf_counter()

            _persist_request_log(db, response.log_record)

            inserted = 0
            if events or is_complete:
                _lock_shipment_row(db, canonical_shipment_id)
            t_lock = time.perf_counter()

            if unnest_params is not None:
                stmt = text(
                    """
                    INSERT INTO shipment_events (
                        id,
                        shipment_id,
                        upstream_event_id,
                        occurred_at,
                        description,
                        location,
                        raw_payload
                    )
                    SELECT
                        u.id,
                        :shipment_id,
                        u.upstream_event_id,
                        u.occurred_at,
                        u.description,
                        u.location,
                        u.raw_payload::jsonb
                    FROM UNNEST(
                        CAST(:ids AS uuid[]),
                        CAST(:upstream_event_ids AS text[]),
                        CAST(:occurred_ats AS timestamptz[]),
                        CAST(:descriptions AS text[]),
                        CAST(:locations AS text[]),
                        CAST(:raw_payloads AS text[])
                    ) AS u(
                        id,
                        upstream_event_id,
                        occurred_at,
                        description,
                        location,
                        raw_payload
                    )
                    ON CONFLICT (shipment_id, upstream_event_id) DO NOTHING
                    RETURNING id
                    """
                )
                inserted = len(db.execute(stmt, unnest_params).scalars().all())
            t_insert = time.perf_counter()

            t_agg = t_insert
            t_complete = t_insert
            if is_complete:
                _refresh_shipment_event_aggregates(
                    db, canonical_shipment_id, already_locked=True
                )
                t_agg = time.perf_counter()
                db.execute(
                    update(JobShipment)
                    .where(JobShipment.id == job_shipment_id)
                    .values(
                        events_status=EnrichmentStepStatus.COMPLETED.value,
                        updated_at=current_now,
                    )
                )
                if on_complete_callback is not None:
                    if not on_complete_callback(db):
                        db.rollback()
                        return True, 0
                t_complete = time.perf_counter()

            db.commit()
            t_commit = time.perf_counter()
            logger.info(
                "PersistPage complete=%s prep_ms=%.2f checkout_ms=%.2f lease_ms=%.2f lock_ms=%.2f "
                "insert_ms=%.2f agg_ms=%.2f finalize_ms=%.2f commit_ms=%.2f total_ms=%.2f",
                is_complete,
                prep_ms,
                (t_checkout - t0) * 1000.0,
                (t_lease - t_checkout) * 1000.0,
                (t_lock - t_lease) * 1000.0,
                (t_insert - t_lock) * 1000.0,
                (t_agg - t_insert) * 1000.0,
                (t_complete - t_agg) * 1000.0,
                (t_commit - t_complete) * 1000.0,
                (t_commit - t0) * 1000.0,
            )
            return False, inserted

    t_persist = time.perf_counter()
    lease_fenced_out, events_inserted = await asyncio.to_thread(_persist_page)
    db_persist_ms = (time.perf_counter() - t_persist) * 1000.0
    if lease_fenced_out:
        return EventsPageExecutionResult(
            job_shipment_id=job_shipment_id,
            shipment_id=canonical_shipment_id,
            parcelo_shipment_id=parcelo_shipment_id,
            events_received=len(events),
            events_inserted=0,
            next_cursor=next_cursor,
            is_complete=False,
            log_record=response.log_record,
            rate_limit=response.rate_limit,
            lease_fenced_out=True,
            http_ms=http_ms,
            db_persist_ms=db_persist_ms,
        )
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
        lease_fenced_out=False,
        http_ms=http_ms,
        db_persist_ms=db_persist_ms,
    )


async def execute_events_page(
    session_factory: Callable[[], Session],
    client: ParceloClient,
    job_shipment_id: uuid.UUID,
    *,
    cursor: str | None = None,
    task_id: uuid.UUID | None = None,
    lease_token: uuid.UUID | None = None,
    attempt_number: int = 1,
    now: datetime | None = None,
    canonical_shipment_id: uuid.UUID | None = None,
    parcelo_shipment_id: str | None = None,
    on_complete_callback: Callable[[Session], bool] | None = None,
    on_http_complete: Callable[[], Awaitable[None]] | None = None,
) -> EventsPageExecutionResult:
    """Fetch one page of tracking events and persist events atomically.

    Never holds a database transaction open while awaiting the HTTP request.
    When ``canonical_shipment_id`` and ``parcelo_shipment_id`` are supplied
    (e.g. reused from page 1 of the same shipment), skips the redundant
    ``JobShipment`` / ``Shipment`` lookup session entirely.
    Shipment aggregates (``event_count``, ``latest_event_*``) are recomputed
    once when pagination completes (``next_cursor is None``).
    """
    # 1. Short read (offloaded to threadpool) only when identifiers are not yet resolved.
    if canonical_shipment_id is None or parcelo_shipment_id is None:

        def _load_target() -> tuple[uuid.UUID, str]:
            with session_factory() as db:
                row = db.execute(
                    select(
                        JobShipment.shipment_id,
                        Shipment.id,
                        Shipment.parcelo_shipment_id,
                    )
                    .outerjoin(Shipment, Shipment.id == JobShipment.shipment_id)
                    .where(JobShipment.id == job_shipment_id)
                ).first()
                if row is None:
                    raise ValueError(f"JobShipment {job_shipment_id} not found")
                if row.shipment_id is None:
                    raise ValueError(
                        f"JobShipment {job_shipment_id} has no linked canonical Shipment"
                    )
                if row.id is None:
                    raise ValueError(
                        f"Canonical Shipment {row.shipment_id} not found"
                    )
                return row.id, row.parcelo_shipment_id

        canonical_shipment_id, parcelo_shipment_id = await asyncio.to_thread(
            _load_target
        )

    # 2. HTTP call strictly outside any DB transaction.
    #    Release global in-flight slot immediately after HTTP finishes (before DB persistence).
    t_http = time.perf_counter()
    try:
        try:
            response = await client.get_shipment_events(
                parcelo_shipment_id,
                cursor=cursor,
                task_id=task_id,
                attempt_number=attempt_number,
            )
        finally:
            if on_http_complete is not None:
                await on_http_complete()
    except ParceloError as exc:
        if exc.log_record is not None:
            log_rec = exc.log_record

            def _log_err() -> None:
                with session_factory() as db:
                    _persist_request_log(db, log_rec)
                    db.commit()

            await asyncio.to_thread(_log_err)
        raise
    http_ms = (time.perf_counter() - t_http) * 1000.0

    events = response.data.events
    next_cursor = response.data.next_cursor
    is_complete = next_cursor is None
    current_now = now or datetime.now(timezone.utc)

    # Prepare DB-ready column arrays strictly outside the DB transaction.
    t_prep = time.perf_counter()
    if events:
        event_ids: list[uuid.UUID] = []
        upstream_event_ids: list[str] = []
        occurred_ats: list[datetime] = []
        descriptions: list[str | None] = []
        locations: list[str | None] = []
        raw_payloads: list[str] = []
        for evt in events:
            event_ids.append(uuid.uuid4())
            upstream_event_ids.append(evt.event_id)
            occurred_ats.append(evt.occurred_at)
            descriptions.append(evt.description)
            locations.append(evt.location)
            raw_payloads.append(
                json.dumps(
                    {
                        "event_id": evt.event_id,
                        "occurred_at": evt.occurred_at.isoformat(),
                        "description": evt.description,
                        "location": evt.location,
                    }
                )
            )
        unnest_params: dict[str, object] | None = {
            "shipment_id": canonical_shipment_id,
            "ids": event_ids,
            "upstream_event_ids": upstream_event_ids,
            "occurred_ats": occurred_ats,
            "descriptions": descriptions,
            "locations": locations,
            "raw_payloads": raw_payloads,
        }
    else:
        unnest_params = None
    prep_ms = (time.perf_counter() - t_prep) * 1000.0

    # 3. Short atomic write transaction (offloaded to threadpool): verify lease, log, upsert events, refresh aggregates, update status/cursor.
    def _persist_page() -> tuple[bool, int]:
        t0 = time.perf_counter()
        with session_factory() as db:
            t_checkout = time.perf_counter()
            if task_id is not None and lease_token is not None:
                task_res = db.execute(
                    update(ProcessingTask)
                    .where(
                        ProcessingTask.id == task_id,
                        ProcessingTask.lease_token == lease_token,
                        ProcessingTask.status == TaskStatus.RUNNING.value,
                    )
                    .values(
                        next_cursor=next_cursor,
                        pages_completed=ProcessingTask.pages_completed + 1,
                        records_fetched=ProcessingTask.records_fetched + len(events),
                        last_page_fetched_at=current_now,
                        updated_at=current_now,
                    )
                )
                if int(task_res.rowcount or 0) == 0:
                    db.rollback()
                    return True, 0
            elif task_id is not None:
                db.execute(
                    update(ProcessingTask)
                    .where(ProcessingTask.id == task_id)
                    .values(
                        next_cursor=next_cursor,
                        pages_completed=ProcessingTask.pages_completed + 1,
                        records_fetched=ProcessingTask.records_fetched + len(events),
                        last_page_fetched_at=current_now,
                        updated_at=current_now,
                    )
                )
            t_lease = time.perf_counter()

            _persist_request_log(db, response.log_record)

            inserted = 0
            if events or is_complete:
                _lock_shipment_row(db, canonical_shipment_id)
            t_lock = time.perf_counter()

            if unnest_params is not None:
                stmt = text(
                    """
                    INSERT INTO shipment_events (
                        id,
                        shipment_id,
                        upstream_event_id,
                        occurred_at,
                        description,
                        location,
                        raw_payload
                    )
                    SELECT
                        u.id,
                        :shipment_id,
                        u.upstream_event_id,
                        u.occurred_at,
                        u.description,
                        u.location,
                        u.raw_payload::jsonb
                    FROM UNNEST(
                        CAST(:ids AS uuid[]),
                        CAST(:upstream_event_ids AS text[]),
                        CAST(:occurred_ats AS timestamptz[]),
                        CAST(:descriptions AS text[]),
                        CAST(:locations AS text[]),
                        CAST(:raw_payloads AS text[])
                    ) AS u(
                        id,
                        upstream_event_id,
                        occurred_at,
                        description,
                        location,
                        raw_payload
                    )
                    ON CONFLICT (shipment_id, upstream_event_id) DO NOTHING
                    RETURNING id
                    """
                )
                inserted = len(db.execute(stmt, unnest_params).scalars().all())
            t_insert = time.perf_counter()

            t_agg = t_insert
            t_complete = t_insert
            if is_complete:
                _refresh_shipment_event_aggregates(
                    db, canonical_shipment_id, already_locked=True
                )
                t_agg = time.perf_counter()
                db.execute(
                    update(JobShipment)
                    .where(JobShipment.id == job_shipment_id)
                    .values(
                        events_status=EnrichmentStepStatus.COMPLETED.value,
                        updated_at=current_now,
                    )
                )
                if on_complete_callback is not None:
                    if not on_complete_callback(db):
                        db.rollback()
                        return True, 0
                t_complete = time.perf_counter()

            db.commit()
            t_commit = time.perf_counter()
            logger.info(
                "PersistPage complete=%s prep_ms=%.2f checkout_ms=%.2f lease_ms=%.2f lock_ms=%.2f "
                "insert_ms=%.2f agg_ms=%.2f finalize_ms=%.2f commit_ms=%.2f total_ms=%.2f",
                is_complete,
                prep_ms,
                (t_checkout - t0) * 1000.0,
                (t_lease - t_checkout) * 1000.0,
                (t_lock - t_lease) * 1000.0,
                (t_insert - t_lock) * 1000.0,
                (t_agg - t_insert) * 1000.0,
                (t_complete - t_agg) * 1000.0,
                (t_commit - t_complete) * 1000.0,
                (t_commit - t0) * 1000.0,
            )
            return False, inserted

    t_persist = time.perf_counter()
    lease_fenced_out, events_inserted = await asyncio.to_thread(_persist_page)
    db_persist_ms = (time.perf_counter() - t_persist) * 1000.0
    if lease_fenced_out:
        return EventsPageExecutionResult(
            job_shipment_id=job_shipment_id,
            shipment_id=canonical_shipment_id,
            parcelo_shipment_id=parcelo_shipment_id,
            events_received=len(events),
            events_inserted=0,
            next_cursor=next_cursor,
            is_complete=is_complete,
            log_record=response.log_record,
            rate_limit=response.rate_limit,
            lease_fenced_out=True,
            http_ms=http_ms,
            db_persist_ms=db_persist_ms,
        )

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
        http_ms=http_ms,
        db_persist_ms=db_persist_ms,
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
    resolved_shipment_id: uuid.UUID | None = None
    resolved_parcelo_id: str | None = None

    while pages_fetched < max_pages:
        result = await execute_events_page(
            session_factory,
            client,
            job_shipment_id,
            cursor=cursor,
            task_id=task_id,
            canonical_shipment_id=resolved_shipment_id,
            parcelo_shipment_id=resolved_parcelo_id,
        )
        resolved_shipment_id = result.shipment_id
        resolved_parcelo_id = result.parcelo_shipment_id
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
