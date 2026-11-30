"""Per-job address deduplication, batching, and Parcelo address validation (Phase 5D).

Calls ``POST /v1/addresses:validate`` (billable, max 10 addresses per request)
outside any database transaction and persists results atomically. Performs no
automatic retries and preserves ``outcome_unknown`` ambiguity on timeouts and
malformed responses for Phase 6.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models import (
    AddressValidation,
    AddressValidationStatus,
    ApiRequestLog,
    EnrichmentStepStatus,
    JobShipment,
    Shipment,
)
from app.schemas.parcelo import (
    AddressValidationResultItem,
    ParceloAddress,
    RateLimitHeaders,
    RequestLogRecord,
)
from app.services.address_normalization import (
    ADDRESS_NORMALIZATION_VERSION,
    compute_address_fingerprint,
    normalize_address,
)
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import ParceloError

MAX_ADDRESS_VALIDATE_BATCH_SIZE = 10


class AddressItemOutcome(str, Enum):
    """Per-item outcome classification for a Parcelo address validation batch."""

    VALID = "valid"
    CORRECTED = "corrected"
    INVALID = "invalid"
    MISSING = "missing"


@dataclass(frozen=True, slots=True)
class AddressPreparationResult:
    """Summary of preparing per-job deduplicated ``AddressValidation`` records."""

    job_id: uuid.UUID
    linked_count: int
    skipped_delivered_count: int
    skipped_missing_address_count: int
    pending_validation_ids: list[uuid.UUID]


@dataclass(frozen=True, slots=True)
class AddressValidationItemOutcome:
    """Outcome for a single ``AddressValidation`` record in a batch."""

    address_validation_id: uuid.UUID
    address_fingerprint: str
    outcome: AddressItemOutcome


@dataclass(frozen=True, slots=True)
class AddressBatchExecutionResult:
    """Aggregate outcome of one ``POST /v1/addresses:validate`` execution."""

    requested_count: int
    valid_count: int
    corrected_count: int
    invalid_count: int
    missing_count: int
    items: list[AddressValidationItemOutcome]
    log_record: RequestLogRecord
    rate_limit: RateLimitHeaders


def build_address_validation_batches(
    validation_ids: Sequence[uuid.UUID],
    *,
    batch_size: int = MAX_ADDRESS_VALIDATE_BATCH_SIZE,
) -> list[list[uuid.UUID]]:
    """Group unique ``AddressValidation`` IDs into batches of at most 10."""
    if batch_size < 1 or batch_size > MAX_ADDRESS_VALIDATE_BATCH_SIZE:
        raise ValueError(
            f"batch_size must be between 1 and {MAX_ADDRESS_VALIDATE_BATCH_SIZE}, got {batch_size}"
        )
    seen: set[uuid.UUID] = set()
    unique: list[uuid.UUID] = []
    for vid in validation_ids:
        if vid not in seen:
            seen.add(vid)
            unique.append(vid)
    return [unique[i : i + batch_size] for i in range(0, len(unique), batch_size)]


def prepare_job_address_validations(
    db: Session,
    job_id: uuid.UUID,
) -> AddressPreparationResult:
    """Deduplicate eligible destination addresses within a job and link ``JobShipment``s.

    - Delivered shipments (``Shipment.status == 'delivered'``) are skipped
      (``address_status = 'skipped'``).
    - Shipments missing a usable destination address are skipped
      (``address_status = 'skipped'``).
    - All eligible ``JobShipment``s sharing the same normalized address within
      ``job_id`` are linked to the same ``AddressValidation`` record.
    """
    rows = db.execute(
        select(JobShipment, Shipment)
        .join(Shipment, JobShipment.shipment_id == Shipment.id)
        .where(JobShipment.job_id == job_id)
    ).all()

    linked_count = 0
    skipped_delivered = 0
    skipped_missing = 0
    now = datetime.now(timezone.utc)

    for js, shipment in rows:
        if shipment.status == "delivered":
            if js.address_status != EnrichmentStepStatus.SKIPPED.value:
                js.address_status = EnrichmentStepStatus.SKIPPED.value
                js.updated_at = now
            skipped_delivered += 1
            continue

        norm = normalize_address(shipment.destination)
        if norm is None:
            if js.address_status != EnrichmentStepStatus.SKIPPED.value:
                js.address_status = EnrichmentStepStatus.SKIPPED.value
                js.updated_at = now
            skipped_missing += 1
            continue

        fingerprint = compute_address_fingerprint(norm)
        insert_stmt = (
            pg_insert(AddressValidation)
            .values(
                id=uuid.uuid4(),
                job_id=job_id,
                address_fingerprint=fingerprint,
                normalization_version=ADDRESS_NORMALIZATION_VERSION,
                normalized_address=norm,
                validation_status=AddressValidationStatus.PENDING.value,
            )
            .on_conflict_do_nothing(index_elements=["job_id", "address_fingerprint"])
        )
        db.execute(insert_stmt)

        av_id = db.scalar(
            select(AddressValidation.id).where(
                AddressValidation.job_id == job_id,
                AddressValidation.address_fingerprint == fingerprint,
            )
        )
        assert av_id is not None
        js.address_validation_id = av_id
        linked_count += 1

    db.flush()

    pending_ids = list(
        db.scalars(
            select(AddressValidation.id)
            .where(
                AddressValidation.job_id == job_id,
                AddressValidation.validation_status
                == AddressValidationStatus.PENDING.value,
            )
            .order_by(AddressValidation.created_at.asc())
        ).all()
    )

    return AddressPreparationResult(
        job_id=job_id,
        linked_count=linked_count,
        skipped_delivered_count=skipped_delivered,
        skipped_missing_address_count=skipped_missing,
        pending_validation_ids=pending_ids,
    )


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


async def execute_address_validation_batch(
    session_factory: Callable[[], Session],
    client: ParceloClient,
    address_validation_ids: Sequence[uuid.UUID],
    *,
    task_id: uuid.UUID | None = None,
    attempt_number: int = 1,
) -> AddressBatchExecutionResult:
    """Validate up to 10 ``AddressValidation`` records via Parcelo and persist atomically.

    Never holds a database transaction open while awaiting the HTTP request.
    Performs no automatic retries; propagates ``ParceloError`` (preserving
    ``outcome_unknown`` for billable-call safety in Phase 6).
    """
    if not address_validation_ids:
        raise ValueError("address_validation_ids must not be empty")
    if len(address_validation_ids) > MAX_ADDRESS_VALIDATE_BATCH_SIZE:
        raise ValueError(
            f"At most {MAX_ADDRESS_VALIDATE_BATCH_SIZE} addresses per validation batch"
        )

    # 1. Short read: load AddressValidation records in stable request order.
    ordered_targets: list[tuple[uuid.UUID, uuid.UUID, str, ParceloAddress]] = []
    seen_ids: set[uuid.UUID] = set()
    with session_factory() as db:
        records = db.scalars(
            select(AddressValidation).where(
                AddressValidation.id.in_(address_validation_ids)
            )
        ).all()
        by_id = {r.id: r for r in records}
        for vid in address_validation_ids:
            if vid in seen_ids:
                continue
            rec = by_id.get(vid)
            if rec is None:
                continue
            seen_ids.add(vid)
            addr = ParceloAddress.model_validate(rec.normalized_address)
            ordered_targets.append((rec.id, rec.job_id, rec.address_fingerprint, addr))

    if not ordered_targets:
        raise ValueError("No matching AddressValidation records found")

    request_addresses = [addr for _, _, _, addr in ordered_targets]

    # 2. HTTP call strictly outside any DB transaction (billable endpoint).
    try:
        response = await client.validate_addresses(
            request_addresses,
            task_id=task_id,
            attempt_number=attempt_number,
        )
    except ParceloError as exc:
        if exc.log_record is not None:
            with session_factory() as db:
                _persist_request_log(db, exc.log_record)
                db.commit()
        raise

    # 3. Map results strictly by request index; ignore out-of-range indices.
    results_by_index: dict[int, AddressValidationResultItem] = {}
    for item in response.data.results:
        if 0 <= item.index < len(ordered_targets) and item.index not in results_by_index:
            results_by_index[item.index] = item

    now = datetime.now(timezone.utc)
    outcomes: list[AddressValidationItemOutcome] = []
    valid_count = 0
    corrected_count = 0
    invalid_count = 0
    missing_count = 0

    # 4. Short atomic write transaction: persist log, AddressValidation, and JobShipment statuses.
    with session_factory() as db:
        _persist_request_log(db, response.log_record)

        for idx, (vid, job_id, fp, _) in enumerate(ordered_targets):
            matched = results_by_index.get(idx)
            if matched is None:
                missing_count += 1
                outcomes.append(
                    AddressValidationItemOutcome(
                        address_validation_id=vid,
                        address_fingerprint=fp,
                        outcome=AddressItemOutcome.MISSING,
                    )
                )
                continue

            if matched.status == "valid":
                valid_count += 1
                outcome_enum = AddressItemOutcome.VALID
            elif matched.status == "corrected":
                corrected_count += 1
                outcome_enum = AddressItemOutcome.CORRECTED
            else:
                invalid_count += 1
                outcome_enum = AddressItemOutcome.INVALID

            db.execute(
                update(AddressValidation)
                .where(AddressValidation.id == vid)
                .values(
                    validation_status=matched.status,
                    validation_result=matched.model_dump(mode="json"),
                    fetched_at=now,
                    updated_at=now,
                )
            )
            db.execute(
                update(JobShipment)
                .where(
                    JobShipment.job_id == job_id,
                    JobShipment.address_validation_id == vid,
                )
                .values(
                    address_status=EnrichmentStepStatus.COMPLETED.value,
                    updated_at=now,
                )
            )
            outcomes.append(
                AddressValidationItemOutcome(
                    address_validation_id=vid,
                    address_fingerprint=fp,
                    outcome=outcome_enum,
                )
            )

        db.commit()

    return AddressBatchExecutionResult(
        requested_count=len(ordered_targets),
        valid_count=valid_count,
        corrected_count=corrected_count,
        invalid_count=invalid_count,
        missing_count=missing_count,
        items=outcomes,
        log_record=response.log_record,
        rate_limit=response.rate_limit,
    )
