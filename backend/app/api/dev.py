"""Development-only manual trigger endpoints for Phase 5B testing.

Only registered when ``Settings.environment == 'development'``.
"""

from __future__ import annotations

import asyncio
import uuid

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import select

from app.database.session import SessionLocal
from app.models import Job, JobShipment, LookupStatus
from app.schemas.parcelo import ParceloAddress, ParceloOrigin
from app.services.batch_lookup import build_lookup_batches, execute_batch_lookup
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import ParceloError

router = APIRouter(prefix="/api/v1/dev", tags=["dev"])

_active_job_locks: dict[uuid.UUID, asyncio.Lock] = {}


def _get_job_lock(job_id: uuid.UUID) -> asyncio.Lock:
    lock = _active_job_locks.get(job_id)
    if lock is None:
        lock = asyncio.Lock()
        _active_job_locks[job_id] = lock
    return lock


class DevBatchLookupItem(BaseModel):
    """Individual shipment lookup result returned by the dev trigger."""

    tracking_number: str
    lookup_status: str
    parcelo_shipment_id: str | None = None
    carrier: str | None = None
    shipment_status: str | None = None
    origin: ParceloOrigin | None = None
    destination: ParceloAddress | None = None
    error: str | None = None


class DevBatchLookupResponse(BaseModel):
    """Summary and per-shipment results returned by the dev-only batch lookup trigger."""

    job_id: uuid.UUID
    batches_executed: int
    requested_count: int
    found_count: int
    not_found_count: int
    retryable_count: int
    invalid_count: int
    results: list[DevBatchLookupItem] = []


@router.post(
    "/jobs/{job_id}/batch-lookup",
    response_model=DevBatchLookupResponse,
    status_code=status.HTTP_200_OK,
)
async def trigger_dev_batch_lookup(job_id: uuid.UUID) -> DevBatchLookupResponse:
    """Manually trigger Phase 5B batch lookup for pending shipments of a job (dev only)."""
    lock = _get_job_lock(job_id)
    if lock.locked():
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Batch lookup is already running for this job",
        )

    async with lock:
        with SessionLocal() as db:
            job = db.get(Job, job_id)
            if job is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Job not found",
                )
            pending_shipments = db.scalars(
                select(JobShipment)
                .where(
                    JobShipment.job_id == job_id,
                    JobShipment.lookup_status == LookupStatus.PENDING.value,
                )
                .order_by(JobShipment.created_at.asc())
            ).all()
            batches = build_lookup_batches(pending_shipments)
            batch_id_lists = [[js.id for js in batch] for batch in batches]

        if not batch_id_lists:
            return DevBatchLookupResponse(
                job_id=job_id,
                batches_executed=0,
                requested_count=0,
                found_count=0,
                not_found_count=0,
                retryable_count=0,
                invalid_count=0,
            )

        requested_total = 0
        found_total = 0
        not_found_total = 0
        retryable_total = 0
        invalid_total = 0
        batches_executed = 0
        results: list[DevBatchLookupItem] = []

        async with ParceloClient() as client:
            for batch_ids in batch_id_lists:
                try:
                    result = await execute_batch_lookup(
                        SessionLocal, client, batch_ids
                    )
                except ParceloError as exc:
                    raise HTTPException(
                        status_code=status.HTTP_502_BAD_GATEWAY,
                        detail=f"Parcelo batch lookup failed ({exc.error_type}): {exc.message}",
                    ) from exc

                batches_executed += 1
                requested_total += result.requested_count
                found_total += result.found_count
                not_found_total += result.not_found_count
                retryable_total += result.retryable_count
                invalid_total += result.invalid_count

                for item in result.items:
                    s = item.shipment
                    results.append(
                        DevBatchLookupItem(
                            tracking_number=item.tracking_number,
                            lookup_status=item.outcome.value,
                            parcelo_shipment_id=item.parcelo_shipment_id,
                            carrier=s.carrier if s else None,
                            shipment_status=s.status if s else None,
                            origin=s.origin if s else None,
                            destination=s.destination if s else None,
                            error=item.error,
                        )
                    )

        return DevBatchLookupResponse(
            job_id=job_id,
            batches_executed=batches_executed,
            requested_count=requested_total,
            found_count=found_total,
            not_found_count=not_found_total,
            retryable_count=retryable_total,
            invalid_count=invalid_total,
            results=results,
        )
