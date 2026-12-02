"""Parcelo batch shipment lookup service (Phase 5B).

Constructs batches of at most 25 unique tracking numbers, invokes the Phase 5A
``ParceloClient.batch_lookup()`` outside any database transaction, maps results
safely, and persists canonical ``Shipment`` records and ``JobShipment``/``JobRow``
status updates atomically. Performs no automatic retries.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum

from sqlalchemy import case, column, func, select, tuple_, update, values
from sqlalchemy.dialects.postgresql import UUID as PgUUID, insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import (
    ApiRequestLog,
    EnrichmentStepStatus,
    Job,
    JobRow,
    JobShipment,
    LookupStatus,
    ProcessingStatus,
    Shipment,
)
from app.schemas.parcelo import (
    BatchLookupItem,
    ParceloShipment,
    RateLimitHeaders,
    RequestLogRecord,
)
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import ParceloError

MAX_LOOKUP_BATCH_SIZE = 25


class ShipmentIdentityConflictError(ValueError):
    """Raised when an upstream shipment conflicts on (tracking_number, carrier) with a different parcelo_shipment_id."""


class LookupItemOutcome(str, Enum):
    """Per-item outcome classification exposed to Phase 6 scheduling."""

    FOUND = "found"
    NOT_FOUND = "not_found"
    RETRYABLE = "retryable"
    INVALID = "invalid"


@dataclass(frozen=True, slots=True)
class BatchLookupItemResult:
    """Outcome for a single requested ``JobShipment`` in a lookup batch."""

    job_shipment_id: uuid.UUID
    tracking_number: str
    outcome: LookupItemOutcome
    shipment_id: uuid.UUID | None = None
    parcelo_shipment_id: str | None = None
    shipment: ParceloShipment | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class BatchLookupExecutionResult:
    """Aggregate outcome of one ``POST /v1/shipments:batchLookup`` execution."""

    requested_count: int
    found_count: int
    not_found_count: int
    retryable_count: int
    invalid_count: int
    unexpected_tracking_numbers: list[str]
    items: list[BatchLookupItemResult]
    log_record: RequestLogRecord
    rate_limit: RateLimitHeaders
    terminal_rows_transitioned: int = 0


def build_lookup_batches(
    job_shipments: Sequence[JobShipment],
    *,
    batch_size: int = MAX_LOOKUP_BATCH_SIZE,
) -> list[list[JobShipment]]:
    """Group unique valid ``JobShipment`` records into batches of at most 25."""
    if batch_size < 1 or batch_size > MAX_LOOKUP_BATCH_SIZE:
        raise ValueError(
            f"batch_size must be between 1 and {MAX_LOOKUP_BATCH_SIZE}, got {batch_size}"
        )

    seen_tracking: set[str] = set()
    unique_shipments: list[JobShipment] = []
    for js in job_shipments:
        tn = js.normalized_tracking_number.strip()
        if not tn or tn in seen_tracking:
            continue
        seen_tracking.add(tn)
        unique_shipments.append(js)

    return [
        unique_shipments[i : i + batch_size]
        for i in range(0, len(unique_shipments), batch_size)
    ]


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


def _reconcile_job_counters(
    db: Session,
    not_found_deltas: dict[uuid.UUID, int],
    failed_deltas: dict[uuid.UUID, int],
) -> None:
    """Atomically increment Job counters for rows transitioned during batch lookup."""
    job_ids = set(not_found_deltas) | set(failed_deltas)
    for job_id in job_ids:
        nf_delta = not_found_deltas.get(job_id, 0)
        f_delta = failed_deltas.get(job_id, 0)
        total_delta = nf_delta + f_delta
        if total_delta <= 0:
            continue
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(
                not_found_rows=Job.not_found_rows + nf_delta,
                failed_rows=Job.failed_rows + f_delta,
                processed_rows=Job.processed_rows + total_delta,
            )
        )


def _upsert_canonical_shipment(db: Session, payload: ParceloShipment) -> uuid.UUID:
    """Idempotently upsert a canonical ``Shipment`` keyed by ``parcelo_shipment_id``.

    Raises ``ShipmentIdentityConflictError`` if another canonical shipment already
    owns ``(normalized_tracking_number, carrier)`` with a different ``parcelo_shipment_id``.
    """
    existing_by_carrier = db.scalars(
        select(Shipment).where(
            Shipment.normalized_tracking_number == payload.tracking_number,
            Shipment.carrier == payload.carrier,
        )
    ).first()
    if (
        existing_by_carrier is not None
        and existing_by_carrier.parcelo_shipment_id != payload.id
    ):
        raise ShipmentIdentityConflictError(
            f"Canonical shipment conflict for ({payload.tracking_number}, {payload.carrier}): "
            f"existing parcelo_shipment_id={existing_by_carrier.parcelo_shipment_id} "
            f"!= incoming {payload.id}"
        )

    now = datetime.now(timezone.utc)
    stmt = (
        pg_insert(Shipment)
        .values(
            id=uuid.uuid4(),
            parcelo_shipment_id=payload.id,
            normalized_tracking_number=payload.tracking_number,
            carrier=payload.carrier,
            status=payload.status,
            origin=payload.origin.model_dump(),
            destination=payload.destination.model_dump(),
            raw_payload=payload.model_dump(),
            fetched_at=now,
        )
        .on_conflict_do_update(
            index_elements=["parcelo_shipment_id"],
            set_={
                "normalized_tracking_number": payload.tracking_number,
                "carrier": payload.carrier,
                "status": payload.status,
                "origin": payload.origin.model_dump(),
                "destination": payload.destination.model_dump(),
                "raw_payload": payload.model_dump(),
                "fetched_at": now,
                "updated_at": now,
            },
        )
        .returning(Shipment.id)
    )
    try:
        return db.execute(stmt).scalar_one()
    except IntegrityError as exc:
        raise ShipmentIdentityConflictError(
            f"Canonical shipment uniqueness conflict for {payload.id}"
        ) from exc


def _bulk_upsert_canonical_shipments(
    db: Session, payloads: Sequence[ParceloShipment]
) -> dict[str, uuid.UUID]:
    """Idempotently bulk-upsert canonical ``Shipment`` rows in 2 SQL statements.

    Preserves ``ShipmentIdentityConflictError`` detection for conflicting
    ``(normalized_tracking_number, carrier)`` ownership.
    """
    if not payloads:
        return {}

    unique_by_pid: dict[str, ParceloShipment] = {}
    for p in payloads:
        unique_by_pid[p.id] = p
    unique_payloads = list(unique_by_pid.values())

    # 1. Single conflict check across all (tracking_number, carrier) pairs in the batch.
    pairs = [(p.tracking_number, p.carrier) for p in unique_payloads]
    existing_rows = db.execute(
        select(
            Shipment.normalized_tracking_number,
            Shipment.carrier,
            Shipment.parcelo_shipment_id,
        ).where(
            tuple_(Shipment.normalized_tracking_number, Shipment.carrier).in_(pairs)
        )
    ).all()
    existing_map = {(r[0], r[1]): r[2] for r in existing_rows}
    for p in unique_payloads:
        existing_pid = existing_map.get((p.tracking_number, p.carrier))
        if existing_pid is not None and existing_pid != p.id:
            raise ShipmentIdentityConflictError(
                f"Canonical shipment conflict for ({p.tracking_number}, {p.carrier}): "
                f"existing parcelo_shipment_id={existing_pid} != incoming {p.id}"
            )

    # 2. Single bulk INSERT ... ON CONFLICT (parcelo_shipment_id) DO UPDATE RETURNING.
    now = datetime.now(timezone.utc)
    rows_to_upsert = [
        {
            "id": uuid.uuid4(),
            "parcelo_shipment_id": p.id,
            "normalized_tracking_number": p.tracking_number,
            "carrier": p.carrier,
            "status": p.status,
            "origin": p.origin.model_dump(),
            "destination": p.destination.model_dump(),
            "raw_payload": p.model_dump(),
            "fetched_at": now,
        }
        for p in unique_payloads
    ]
    insert_stmt = pg_insert(Shipment).values(rows_to_upsert)
    stmt = insert_stmt.on_conflict_do_update(
        index_elements=["parcelo_shipment_id"],
        set_={
            "normalized_tracking_number": insert_stmt.excluded.normalized_tracking_number,
            "carrier": insert_stmt.excluded.carrier,
            "status": insert_stmt.excluded.status,
            "origin": insert_stmt.excluded.origin,
            "destination": insert_stmt.excluded.destination,
            "raw_payload": insert_stmt.excluded.raw_payload,
            "fetched_at": insert_stmt.excluded.fetched_at,
            "updated_at": now,
        },
    ).returning(Shipment.parcelo_shipment_id, Shipment.id)
    try:
        returned = db.execute(stmt).all()
    except IntegrityError as exc:
        raise ShipmentIdentityConflictError(
            "Canonical shipment uniqueness conflict during bulk upsert"
        ) from exc
    return {str(r[0]): r[1] for r in returned}


async def execute_batch_lookup(
    session_factory: Callable[[], Session],
    client: ParceloClient,
    job_shipment_ids: Sequence[uuid.UUID],
    *,
    task_id: uuid.UUID | None = None,
    attempt_number: int = 1,
) -> BatchLookupExecutionResult:
    """Execute one Parcelo batch lookup and persist outcomes atomically.

    Never holds a database transaction open while awaiting the HTTP request.
    """
    if not job_shipment_ids:
        raise ValueError("job_shipment_ids must not be empty")
    if len(job_shipment_ids) > MAX_LOOKUP_BATCH_SIZE:
        raise ValueError(
            f"At most {MAX_LOOKUP_BATCH_SIZE} job_shipment_ids per batch lookup"
        )

    # 1. Short read transaction (offloaded to threadpool): load targets and deduplicate tracking numbers.
    def _load_targets() -> tuple[list[tuple[uuid.UUID, uuid.UUID, str]], set[str]]:
        targets: list[tuple[uuid.UUID, uuid.UUID, str]] = []
        seen: set[str] = set()
        with session_factory() as db:
            rows = db.scalars(
                select(JobShipment).where(JobShipment.id.in_(job_shipment_ids))
            ).all()
            by_id = {js.id: js for js in rows}
            for js_id in job_shipment_ids:
                js = by_id.get(js_id)
                if js is None:
                    continue
                tn = js.normalized_tracking_number
                if tn in seen:
                    continue
                seen.add(tn)
                targets.append((js.id, js.job_id, tn))
        return targets, seen

    requested_targets, seen_tn = await asyncio.to_thread(_load_targets)

    if not requested_targets:
        raise ValueError("No matching JobShipment records found for job_shipment_ids")

    tracking_numbers = [tn for _, _, tn in requested_targets]

    # 2. HTTP call strictly outside any DB transaction.
    try:
        response = await client.batch_lookup(
            tracking_numbers,
            task_id=task_id,
            attempt_number=attempt_number,
        )
    except ParceloError as exc:
        if exc.log_record is not None:
            log_rec = exc.log_record

            def _log_err() -> None:
                with session_factory() as db:
                    _persist_request_log(db, log_rec)
                    db.commit()

            await asyncio.to_thread(_log_err)
        raise

    # 3. Map response items by tracking_number and detect unexpected entries.
    response_by_tn: dict[str, BatchLookupItem] = {}
    unexpected: list[str] = []
    for item in response.data.results:
        if item.tracking_number not in seen_tn:
            unexpected.append(item.tracking_number)
            continue
        if item.tracking_number not in response_by_tn:
            response_by_tn[item.tracking_number] = item

    # 4. Short write transaction (offloaded to threadpool): persist ApiRequestLog, Shipment, JobShipment, JobRow.
    def _persist_lookup_results() -> BatchLookupExecutionResult:
        item_results: list[BatchLookupItemResult] = []
        found_count = 0
        not_found_count = 0
        retryable_count = 0
        invalid_count = 0
        not_found_deltas: dict[uuid.UUID, int] = {}
        failed_deltas: dict[uuid.UUID, int] = {}
        found_pending: list[tuple[uuid.UUID, str, ParceloShipment]] = []

        with session_factory() as db:
            _persist_request_log(db, response.log_record)

            for js_id, job_id, tn in requested_targets:
                matched = response_by_tn.get(tn)

                if matched is None:
                    retryable_count += 1
                    item_results.append(
                        BatchLookupItemResult(
                            job_shipment_id=js_id,
                            tracking_number=tn,
                            outcome=LookupItemOutcome.RETRYABLE,
                            error="missing_from_response",
                        )
                    )
                    continue

                if matched.error == "temporarily_unavailable":
                    retryable_count += 1
                    item_results.append(
                        BatchLookupItemResult(
                            job_shipment_id=js_id,
                            tracking_number=tn,
                            outcome=LookupItemOutcome.RETRYABLE,
                            error=matched.error,
                        )
                    )
                    continue

                if matched.error == "invalid_tracking_number":
                    invalid_count += 1
                    db.execute(
                        update(JobShipment)
                        .where(JobShipment.id == js_id)
                        .values(
                            lookup_status=LookupStatus.FAILED.value,
                            events_status=EnrichmentStepStatus.SKIPPED.value,
                            address_status=EnrichmentStepStatus.SKIPPED.value,
                            overall_status=ProcessingStatus.FAILED.value,
                        )
                    )
                    row_res = db.execute(
                        update(JobRow)
                        .where(
                            JobRow.job_id == job_id,
                            JobRow.job_shipment_id == js_id,
                            JobRow.processing_status.in_(
                                [
                                    ProcessingStatus.PENDING.value,
                                    ProcessingStatus.PROCESSING.value,
                                ]
                            ),
                        )
                        .values(
                            processing_status=ProcessingStatus.FAILED.value,
                            error="invalid_tracking_number",
                        )
                    )
                    failed_deltas[job_id] = failed_deltas.get(job_id, 0) + int(
                        row_res.rowcount or 0
                    )
                    item_results.append(
                        BatchLookupItemResult(
                            job_shipment_id=js_id,
                            tracking_number=tn,
                            outcome=LookupItemOutcome.INVALID,
                            error=matched.error,
                        )
                    )
                    continue

                if matched.found is False:
                    not_found_count += 1
                    db.execute(
                        update(JobShipment)
                        .where(JobShipment.id == js_id)
                        .values(
                            lookup_status=LookupStatus.COMPLETED.value,
                            events_status=EnrichmentStepStatus.SKIPPED.value,
                            address_status=EnrichmentStepStatus.SKIPPED.value,
                            overall_status=ProcessingStatus.NOT_FOUND.value,
                        )
                    )
                    row_res = db.execute(
                        update(JobRow)
                        .where(
                            JobRow.job_id == job_id,
                            JobRow.job_shipment_id == js_id,
                            JobRow.processing_status.in_(
                                [
                                    ProcessingStatus.PENDING.value,
                                    ProcessingStatus.PROCESSING.value,
                                ]
                            ),
                        )
                        .values(processing_status=ProcessingStatus.NOT_FOUND.value)
                    )
                    not_found_deltas[job_id] = not_found_deltas.get(job_id, 0) + int(
                        row_res.rowcount or 0
                    )
                    item_results.append(
                        BatchLookupItemResult(
                            job_shipment_id=js_id,
                            tracking_number=tn,
                            outcome=LookupItemOutcome.NOT_FOUND,
                        )
                    )
                    continue

                if matched.found is True and matched.shipment is not None:
                    found_count += 1
                    found_pending.append((js_id, tn, matched.shipment))
                    continue

                # Unexpected/incomplete item payload -> treat as retryable without failing batch.
                retryable_count += 1
                item_results.append(
                    BatchLookupItemResult(
                        job_shipment_id=js_id,
                        tracking_number=tn,
                        outcome=LookupItemOutcome.RETRYABLE,
                        error="incomplete_response_item",
                    )
                )

            if found_pending:
                canonical_by_pid = _bulk_upsert_canonical_shipments(
                    db, [sh for _, _, sh in found_pending]
                )
                js_update_rows = [
                    (js_id, canonical_by_pid[sh.id])
                    for js_id, _, sh in found_pending
                ]
                v = values(
                    column("js_id", PgUUID(as_uuid=True)),
                    column("canonical_id", PgUUID(as_uuid=True)),
                    name="js_found_updates",
                ).data(js_update_rows)
                db.execute(
                    update(JobShipment)
                    .where(JobShipment.id == v.c.js_id)
                    .values(
                        shipment_id=v.c.canonical_id,
                        lookup_status=LookupStatus.COMPLETED.value,
                        overall_status=case(
                            (
                                JobShipment.overall_status
                                == ProcessingStatus.PENDING.value,
                                ProcessingStatus.PROCESSING.value,
                            ),
                            else_=JobShipment.overall_status,
                        ),
                    )
                )
                for js_id, tn, sh in found_pending:
                    item_results.append(
                        BatchLookupItemResult(
                            job_shipment_id=js_id,
                            tracking_number=tn,
                            outcome=LookupItemOutcome.FOUND,
                            shipment_id=canonical_by_pid[sh.id],
                            parcelo_shipment_id=sh.id,
                            shipment=sh,
                        )
                    )

            _reconcile_job_counters(db, not_found_deltas, failed_deltas)
            db.commit()

        terminal_rows_transitioned = sum(not_found_deltas.values()) + sum(
            failed_deltas.values()
        )

        return BatchLookupExecutionResult(
            requested_count=len(requested_targets),
            found_count=found_count,
            not_found_count=not_found_count,
            retryable_count=retryable_count,
            invalid_count=invalid_count,
            unexpected_tracking_numbers=unexpected,
            items=item_results,
            log_record=response.log_record,
            rate_limit=response.rate_limit,
            terminal_rows_transitioned=terminal_rows_transitioned,
        )

    return await asyncio.to_thread(_persist_lookup_results)
