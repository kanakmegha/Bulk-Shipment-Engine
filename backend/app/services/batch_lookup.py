"""Parcelo batch shipment lookup service (Phase 5B).

Constructs batches of at most 25 unique tracking numbers, invokes the Phase 5A
``ParceloClient.batch_lookup()`` outside any database transaction, maps results
safely, and persists canonical ``Shipment`` records and ``JobShipment``/``JobRow``
status updates atomically. Performs no automatic retries.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum

from sqlalchemy import case, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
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


def _reconcile_job_counters(db: Session, job_ids: set[uuid.UUID]) -> None:
    """Recompute Job counters from persisted JobRow statuses inside the write transaction.

    Counts input JobRows (including duplicates) rather than unique JobShipments,
    only counting terminal statuses (ok, not_found, failed) as processed_rows.
    """
    for job_id in job_ids:
        rows = db.execute(
            select(JobRow.processing_status, func.count(JobRow.id))
            .where(JobRow.job_id == job_id)
            .group_by(JobRow.processing_status)
        ).all()
        counts = {status_val: int(cnt) for status_val, cnt in rows}
        successful_rows = counts.get(ProcessingStatus.OK.value, 0)
        not_found_rows = counts.get(ProcessingStatus.NOT_FOUND.value, 0)
        failed_rows = counts.get(ProcessingStatus.FAILED.value, 0)
        processed_rows = successful_rows + not_found_rows + failed_rows

        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(
                processed_rows=processed_rows,
                successful_rows=successful_rows,
                not_found_rows=not_found_rows,
                failed_rows=failed_rows,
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

    # 1. Short read transaction: load targets and deduplicate tracking numbers.
    requested_targets: list[tuple[uuid.UUID, uuid.UUID, str]] = []
    seen_tn: set[str] = set()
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
            if tn in seen_tn:
                continue
            seen_tn.add(tn)
            requested_targets.append((js.id, js.job_id, tn))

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
            with session_factory() as db:
                _persist_request_log(db, exc.log_record)
                db.commit()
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

    # 4. Short write transaction: persist ApiRequestLog, Shipment, JobShipment, JobRow.
    item_results: list[BatchLookupItemResult] = []
    found_count = 0
    not_found_count = 0
    retryable_count = 0
    invalid_count = 0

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
                db.execute(
                    update(JobRow)
                    .where(
                        JobRow.job_id == job_id,
                        JobRow.job_shipment_id == js_id,
                    )
                    .values(
                        processing_status=ProcessingStatus.FAILED.value,
                        error="invalid_tracking_number",
                    )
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
                db.execute(
                    update(JobRow)
                    .where(
                        JobRow.job_id == job_id,
                        JobRow.job_shipment_id == js_id,
                    )
                    .values(processing_status=ProcessingStatus.NOT_FOUND.value)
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
                canonical_id = _upsert_canonical_shipment(db, matched.shipment)
                db.execute(
                    update(JobShipment)
                    .where(JobShipment.id == js_id)
                    .values(
                        shipment_id=canonical_id,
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
                item_results.append(
                    BatchLookupItemResult(
                        job_shipment_id=js_id,
                        tracking_number=tn,
                        outcome=LookupItemOutcome.FOUND,
                        shipment_id=canonical_id,
                        parcelo_shipment_id=matched.shipment.id,
                        shipment=matched.shipment,
                    )
                )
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

        affected_job_ids = {job_id for _, job_id, _ in requested_targets}
        _reconcile_job_counters(db, affected_job_ids)
        db.commit()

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
    )
