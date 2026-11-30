import asyncio
import uuid
from unittest.mock import patch

import httpx
import pytest
from sqlalchemy import delete, select
from sqlalchemy.exc import OperationalError

from app.database.session import SessionLocal
from app.models import (
    ApiRequestLog,
    EnrichmentStepStatus,
    Job,
    JobRow,
    JobShipment,
    LookupStatus,
    ParseStatus,
    ProcessingStatus,
    Shipment,
)
from app.services.batch_lookup import (
    MAX_LOOKUP_BATCH_SIZE,
    LookupItemOutcome,
    ShipmentIdentityConflictError,
    build_lookup_batches,
    execute_batch_lookup,
)
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import ParceloServerError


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


def test_build_lookup_batches_enforces_25_limit_and_deduplicates() -> None:
    job_id = uuid.uuid4()
    shipments = [
        JobShipment(id=uuid.uuid4(), job_id=job_id, normalized_tracking_number=f"PX{i:010d}")
        for i in range(52)
    ]
    # Add duplicate tracking number that should be deduplicated out of the batch.
    shipments.append(
        JobShipment(id=uuid.uuid4(), job_id=job_id, normalized_tracking_number="PX0000000000")
    )

    batches = build_lookup_batches(shipments)
    assert [len(b) for b in batches] == [25, 25, 2]

    with pytest.raises(ValueError):
        build_lookup_batches(shipments, batch_size=26)
    with pytest.raises(ValueError):
        build_lookup_batches(shipments, batch_size=0)


def test_partial_batch_outcomes_missing_and_unexpected_results(cleanup_state) -> None:
    job_ids, parcelo_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.append(p_id)

    with SessionLocal() as db:
        job = Job(filename="batch_5b.csv", total_rows=5)
        db.add(job)
        db.flush()
        job_ids.append(job.id)

        js_found = JobShipment(job_id=job.id, normalized_tracking_number="PX1000000001")
        js_not_found = JobShipment(job_id=job.id, normalized_tracking_number="PX1000000002")
        js_temp = JobShipment(job_id=job.id, normalized_tracking_number="PX1000000003")
        js_invalid = JobShipment(job_id=job.id, normalized_tracking_number="PX1000000004")
        js_missing = JobShipment(job_id=job.id, normalized_tracking_number="PX1000000005")
        db.add_all([js_found, js_not_found, js_temp, js_invalid, js_missing])
        db.flush()

        db.add_all(
            [
                JobRow(
                    job_id=job.id,
                    row_index=1,
                    raw_tracking_number="PX1000000001",
                    normalized_tracking_number="PX1000000001",
                    parse_status=ParseStatus.VALID.value,
                    job_shipment_id=js_found.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=2,
                    raw_tracking_number="PX1000000002",
                    normalized_tracking_number="PX1000000002",
                    parse_status=ParseStatus.VALID.value,
                    job_shipment_id=js_not_found.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=3,
                    raw_tracking_number="PX1000000004",
                    normalized_tracking_number="PX1000000004",
                    parse_status=ParseStatus.VALID.value,
                    job_shipment_id=js_invalid.id,
                ),
            ]
        )
        db.commit()
        ids = [js_found.id, js_not_found.id, js_temp.id, js_invalid.id, js_missing.id]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX1000000001",
                        "found": True,
                        "shipment": {
                            "id": p_id,
                            "tracking_number": "PX1000000001",
                            "carrier": "UPS",
                            "status": "in_transit",
                            "origin": {"city": "Austin", "state": "TX", "country": "US"},
                            "destination": {
                                "line1": "100 Main St",
                                "city": "Denver",
                                "postal_code": "80202",
                                "country": "US",
                            },
                        },
                    },
                    {"tracking_number": "PX1000000002", "found": False},
                    {"tracking_number": "PX1000000003", "error": "temporarily_unavailable"},
                    {"tracking_number": "PX1000000004", "error": "invalid_tracking_number"},
                    # PX1000000005 intentionally omitted (missing result)
                    {"tracking_number": "PX9999999999", "found": False},  # unexpected
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            return await execute_batch_lookup(SessionLocal, client, ids)

    result = _run(_go())
    assert result.requested_count == 5
    assert result.found_count == 1
    assert result.not_found_count == 1
    assert result.retryable_count == 2  # temporarily_unavailable + missing
    assert result.invalid_count == 1
    assert result.unexpected_tracking_numbers == ["PX9999999999"]

    by_tn = {item.tracking_number: item for item in result.items}
    assert by_tn["PX1000000001"].outcome == LookupItemOutcome.FOUND
    assert by_tn["PX1000000002"].outcome == LookupItemOutcome.NOT_FOUND
    assert by_tn["PX1000000003"].outcome == LookupItemOutcome.RETRYABLE
    assert by_tn["PX1000000004"].outcome == LookupItemOutcome.INVALID
    assert by_tn["PX1000000005"].outcome == LookupItemOutcome.RETRYABLE

    with SessionLocal() as db:
        s_found = db.get(JobShipment, ids[0])
        s_not_found = db.get(JobShipment, ids[1])
        s_temp = db.get(JobShipment, ids[2])
        s_invalid = db.get(JobShipment, ids[3])
        assert s_found is not None and s_found.shipment_id is not None
        assert s_found.lookup_status == LookupStatus.COMPLETED.value
        assert s_found.overall_status == ProcessingStatus.PROCESSING.value

        assert s_not_found is not None
        assert s_not_found.overall_status == ProcessingStatus.NOT_FOUND.value
        assert s_not_found.events_status == EnrichmentStepStatus.SKIPPED.value

        # Retryable item stays pending; successful item was not rolled back.
        assert s_temp is not None and s_temp.lookup_status == LookupStatus.PENDING.value

        assert s_invalid is not None and s_invalid.overall_status == ProcessingStatus.FAILED.value

        # JobRows updated for not_found and invalid.
        not_found_row = db.scalars(
            select(JobRow).where(JobRow.job_shipment_id == ids[1])
        ).one()
        assert not_found_row.processing_status == ProcessingStatus.NOT_FOUND.value

        invalid_row = db.scalars(
            select(JobRow).where(JobRow.job_shipment_id == ids[3])
        ).one()
        assert invalid_row.processing_status == ProcessingStatus.FAILED.value
        assert invalid_row.error == "invalid_tracking_number"


def test_canonical_shipment_upsert_is_idempotent(cleanup_state) -> None:
    job_ids, parcelo_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.append(p_id)

    with SessionLocal() as db:
        job = Job(filename="idempotent.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(job_id=job.id, normalized_tracking_number="PX2000000001")
        db.add(js)
        db.commit()
        js_id = js.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX2000000001",
                        "found": True,
                        "shipment": {
                            "id": p_id,
                            "tracking_number": "PX2000000001",
                            "carrier": "FedEx",
                            "status": "delivered",
                            "origin": {"city": "Chicago", "state": "IL", "country": "US"},
                            "destination": {
                                "line1": "200 Oak Ave",
                                "city": "Miami",
                                "postal_code": "33101",
                                "country": "US",
                            },
                        },
                    }
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            r1 = await execute_batch_lookup(SessionLocal, client, [js_id])
            r2 = await execute_batch_lookup(SessionLocal, client, [js_id])
            return r1, r2

    r1, r2 = _run(_go())
    assert r1.items[0].shipment_id == r2.items[0].shipment_id

    with SessionLocal() as db:
        shipments = db.scalars(
            select(Shipment).where(Shipment.parcelo_shipment_id == p_id)
        ).all()
        assert len(shipments) == 1


def test_http_error_propagates_without_retry_and_logs_request(cleanup_state) -> None:
    job_ids, _ = cleanup_state
    calls = 0

    with SessionLocal() as db:
        job = Job(filename="err_5b.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(job_id=job.id, normalized_tracking_number="PX3000000001")
        db.add(js)
        db.commit()
        js_id = js.id

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500, json={"error": "internal_error"})

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(ParceloServerError):
                await execute_batch_lookup(SessionLocal, client, [js_id])

    _run(_go())
    assert calls == 1

    with SessionLocal() as db:
        log = db.scalars(
            select(ApiRequestLog)
            .where(ApiRequestLog.endpoint == "/v1/shipments:batchLookup")
            .order_by(ApiRequestLog.created_at.desc())
            .limit(1)
        ).first()
        assert log is not None
        assert log.http_status == 500
        assert log.error_type == "internal_error"


def test_batch_size_over_25_rejected_before_http_call() -> None:
    ids = [uuid.uuid4() for _ in range(MAX_LOOKUP_BATCH_SIZE + 1)]

    async def _go():
        async with ParceloClient(
            transport=httpx.MockTransport(lambda req: httpx.Response(200))
        ) as client:
            with pytest.raises(ValueError, match="25"):
                await execute_batch_lookup(SessionLocal, client, ids)

    _run(_go())


def test_job_counters_reconcile_with_duplicate_job_rows_and_are_idempotent(
    cleanup_state,
) -> None:
    """3 duplicate JobRows sharing 1 not_found JobShipment must count as 3 not_found_rows."""
    job_ids, _ = cleanup_state
    with SessionLocal() as db:
        job = Job(filename="dup_counters.csv", total_rows=4, processed_rows=1, failed_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)

        js = JobShipment(job_id=job.id, normalized_tracking_number="PX4000000001")
        db.add(js)
        db.flush()

        # 3 rows sharing js + 1 already-invalid row
        db.add_all(
            [
                JobRow(
                    job_id=job.id,
                    row_index=1,
                    raw_tracking_number="PX4000000001",
                    normalized_tracking_number="PX4000000001",
                    parse_status=ParseStatus.VALID.value,
                    job_shipment_id=js.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=2,
                    raw_tracking_number="px-4000000001",
                    normalized_tracking_number="PX4000000001",
                    parse_status=ParseStatus.DUPLICATE.value,
                    job_shipment_id=js.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=3,
                    raw_tracking_number=" PX 4000000001 ",
                    normalized_tracking_number="PX4000000001",
                    parse_status=ParseStatus.DUPLICATE.value,
                    job_shipment_id=js.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=4,
                    raw_tracking_number="BAD",
                    normalized_tracking_number="BAD",
                    parse_status=ParseStatus.INVALID.value,
                    processing_status=ProcessingStatus.FAILED.value,
                    error="invalid_format",
                    job_shipment_id=None,
                ),
            ]
        )
        db.commit()
        job_id, js_id = job.id, js.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"results": [{"tracking_number": "PX4000000001", "found": False}]}
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            await execute_batch_lookup(SessionLocal, client, [js_id])
            # Re-execute to verify counters are never double-counted.
            await execute_batch_lookup(SessionLocal, client, [js_id])

    _run(_go())

    with SessionLocal() as db:
        reloaded = db.get(Job, job_id)
        assert reloaded is not None
        assert reloaded.not_found_rows == 3
        assert reloaded.failed_rows == 1
        assert reloaded.processed_rows == 4
        assert reloaded.successful_rows == 0


def test_out_of_order_parcelo_response_mapping(cleanup_state) -> None:
    job_ids, parcelo_ids = cleanup_state
    p1 = f"shp_{uuid.uuid4().hex[:10]}"
    p2 = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.extend([p1, p2])

    with SessionLocal() as db:
        job = Job(filename="order.csv", total_rows=2)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js1 = JobShipment(job_id=job.id, normalized_tracking_number="PX5000000001")
        js2 = JobShipment(job_id=job.id, normalized_tracking_number="PX5000000002")
        db.add_all([js1, js2])
        db.commit()
        ids = [js1.id, js2.id]

    def handler(request: httpx.Request) -> httpx.Response:
        # Return results in reverse order relative to request.
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX5000000002",
                        "found": True,
                        "shipment": {
                            "id": p2,
                            "tracking_number": "PX5000000002",
                            "carrier": "UPS",
                            "status": "in_transit",
                            "origin": {"city": "A", "state": "TX", "country": "US"},
                            "destination": {"line1": "2 St", "city": "B", "postal_code": "10002", "country": "US"},
                        },
                    },
                    {
                        "tracking_number": "PX5000000001",
                        "found": True,
                        "shipment": {
                            "id": p1,
                            "tracking_number": "PX5000000001",
                            "carrier": "FedEx",
                            "status": "delivered",
                            "origin": {"city": "C", "state": "CA", "country": "US"},
                            "destination": {"line1": "1 St", "city": "D", "postal_code": "10001", "country": "US"},
                        },
                    },
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            return await execute_batch_lookup(SessionLocal, client, ids)

    result = _run(_go())
    by_js = {item.job_shipment_id: item.parcelo_shipment_id for item in result.items}
    assert by_js[ids[0]] == p1
    assert by_js[ids[1]] == p2


def test_reexecuting_already_ok_shipment_does_not_regress_status(cleanup_state) -> None:
    job_ids, parcelo_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.append(p_id)

    with SessionLocal() as db:
        job = Job(filename="no_regress.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PX6000000001",
            lookup_status=LookupStatus.COMPLETED.value,
            overall_status=ProcessingStatus.OK.value,
        )
        db.add(js)
        db.commit()
        js_id = js.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX6000000001",
                        "found": True,
                        "shipment": {
                            "id": p_id,
                            "tracking_number": "PX6000000001",
                            "carrier": "UPS",
                            "status": "delivered",
                            "origin": {"city": "A", "state": "TX", "country": "US"},
                            "destination": {"line1": "1 St", "city": "B", "postal_code": "10001", "country": "US"},
                        },
                    }
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            await execute_batch_lookup(SessionLocal, client, [js_id])

    _run(_go())

    with SessionLocal() as db:
        reloaded = db.get(JobShipment, js_id)
        assert reloaded is not None
        assert reloaded.overall_status == ProcessingStatus.OK.value


def test_write_transaction_rolls_back_on_mid_batch_db_error(cleanup_state) -> None:
    job_ids, _ = cleanup_state
    with SessionLocal() as db:
        job = Job(filename="rollback_5b.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(job_id=job.id, normalized_tracking_number="PX7000000001")
        db.add(js)
        db.commit()
        js_id = js.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"results": [{"tracking_number": "PX7000000001", "found": False}]}
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with patch(
                "app.services.batch_lookup._reconcile_job_counters",
                side_effect=OperationalError("UPDATE", {}, Exception("db crash")),
            ):
                with pytest.raises(OperationalError):
                    await execute_batch_lookup(SessionLocal, client, [js_id])

    _run(_go())

    with SessionLocal() as db:
        reloaded = db.get(JobShipment, js_id)
        assert reloaded is not None
        assert reloaded.lookup_status == LookupStatus.PENDING.value
        assert reloaded.overall_status == ProcessingStatus.PENDING.value


def test_canonical_shipment_identity_conflict_raises_explicit_error(
    cleanup_state,
) -> None:
    job_ids, parcelo_ids = cleanup_state
    existing_pid = f"shp_{uuid.uuid4().hex[:10]}"
    conflicting_pid = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.extend([existing_pid, conflicting_pid])

    with SessionLocal() as db:
        db.add(
            Shipment(
                parcelo_shipment_id=existing_pid,
                normalized_tracking_number="PX8000000001",
                carrier="UPS",
                status="in_transit",
            )
        )
        job = Job(filename="conflict.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(job_id=job.id, normalized_tracking_number="PX8000000001")
        db.add(js)
        db.commit()
        js_id = js.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX8000000001",
                        "found": True,
                        "shipment": {
                            "id": conflicting_pid,
                            "tracking_number": "PX8000000001",
                            "carrier": "UPS",
                            "status": "in_transit",
                            "origin": {"city": "A", "state": "TX", "country": "US"},
                            "destination": {"line1": "1 St", "city": "B", "postal_code": "10001", "country": "US"},
                        },
                    }
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(ShipmentIdentityConflictError):
                await execute_batch_lookup(SessionLocal, client, [js_id])

    _run(_go())

    with SessionLocal() as db:
        reloaded = db.get(JobShipment, js_id)
        assert reloaded is not None
        assert reloaded.shipment_id is None
        assert reloaded.lookup_status == LookupStatus.PENDING.value
