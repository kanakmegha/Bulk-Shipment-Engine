import asyncio
import uuid
from unittest.mock import patch

import httpx
import pytest
from sqlalchemy import delete, select
from sqlalchemy.exc import OperationalError

from app.database.session import SessionLocal
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    EnrichmentStepStatus,
    Job,
    JobShipment,
    Shipment,
)
from app.services.address_normalization import (
    compute_address_fingerprint,
    normalize_address,
)
from app.services.address_validation import (
    AddressItemOutcome,
    MAX_ADDRESS_VALIDATE_BATCH_SIZE,
    build_address_validation_batches,
    execute_address_validation_batch,
    prepare_job_address_validations,
)
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import (
    ParceloMalformedResponseError,
    ParceloTimeoutError,
)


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
            db.execute(
                delete(Shipment).where(Shipment.parcelo_shipment_id.in_(parcelo_ids))
            )
        db.commit()


def test_address_normalization_and_deterministic_fingerprint() -> None:
    a1 = normalize_address(
        {
            "line1": "  100   Main  St ",
            "city": "DENVER",
            "postal_code": " 80202 ",
            "country": "us",
        }
    )
    a2 = normalize_address(
        {
            "line1": "100 main st",
            "city": "denver",
            "postal_code": "80202",
            "country": "US",
        }
    )
    assert a1 is not None and a2 is not None
    assert a1 == a2
    assert compute_address_fingerprint(a1) == compute_address_fingerprint(a2)
    assert len(compute_address_fingerprint(a1)) == 64
    assert normalize_address({"line1": "", "city": "Denver", "postal_code": "80202", "country": "US"}) is None


def test_per_job_deduplication_cross_job_isolation_and_delivered_skipped(
    cleanup_state,
) -> None:
    job_ids, parcelo_ids = cleanup_state
    p1, p2, p3, p4 = [f"shp_{uuid.uuid4().hex[:10]}" for _ in range(4)]
    parcelo_ids.extend([p1, p2, p3, p4])

    with SessionLocal() as db:
        s1 = Shipment(
            parcelo_shipment_id=p1,
            normalized_tracking_number="PX1000000011",
            carrier="UPS",
            status="in_transit",
            destination={"line1": "100 Main St", "city": "Denver", "postal_code": "80202", "country": "US"},
        )
        s2 = Shipment(
            parcelo_shipment_id=p2,
            normalized_tracking_number="PX1000000012",
            carrier="FedEx",
            status="in_transit",
            destination={"line1": "  100   MAIN st ", "city": "denver", "postal_code": "80202", "country": "us"},
        )
        s3 = Shipment(
            parcelo_shipment_id=p3,
            normalized_tracking_number="PX1000000013",
            carrier="UPS",
            status="delivered",
            destination={"line1": "100 Main St", "city": "Denver", "postal_code": "80202", "country": "US"},
        )
        s4 = Shipment(
            parcelo_shipment_id=p4,
            normalized_tracking_number="PX1000000014",
            carrier="UPS",
            status="in_transit",
            destination={"line1": "100 Main St", "city": "Denver", "postal_code": "80202", "country": "US"},
        )
        job_a = Job(filename="job_a.csv", total_rows=3)
        job_b = Job(filename="job_b.csv", total_rows=1)
        db.add_all([s1, s2, s3, s4, job_a, job_b])
        db.flush()
        job_ids.extend([job_a.id, job_b.id])

        js_a1 = JobShipment(job_id=job_a.id, normalized_tracking_number="PX1000000011", shipment_id=s1.id)
        js_a2 = JobShipment(job_id=job_a.id, normalized_tracking_number="PX1000000012", shipment_id=s2.id)
        js_a3 = JobShipment(job_id=job_a.id, normalized_tracking_number="PX1000000013", shipment_id=s3.id)
        js_b1 = JobShipment(job_id=job_b.id, normalized_tracking_number="PX1000000014", shipment_id=s4.id)
        db.add_all([js_a1, js_a2, js_a3, js_b1])
        db.flush()

        prep_a = prepare_job_address_validations(db, job_a.id)
        prep_b = prepare_job_address_validations(db, job_b.id)
        db.commit()

        assert prep_a.linked_count == 2
        assert prep_a.skipped_delivered_count == 1
        assert len(prep_a.pending_validation_ids) == 1
        assert len(prep_b.pending_validation_ids) == 1
        # Same address in Job A and Job B must produce separate job-scoped records.
        assert prep_a.pending_validation_ids[0] != prep_b.pending_validation_ids[0]

        db.refresh(js_a1)
        db.refresh(js_a2)
        db.refresh(js_a3)
        assert js_a1.address_validation_id == js_a2.address_validation_id
        assert js_a3.address_validation_id is None
        assert js_a3.address_status == EnrichmentStepStatus.SKIPPED.value


def test_batch_size_limit_of_10() -> None:
    ids = [uuid.uuid4() for _ in range(23)]
    batches = build_address_validation_batches(ids)
    assert [len(b) for b in batches] == [10, 10, 3]

    with pytest.raises(ValueError):
        build_address_validation_batches(ids, batch_size=11)

    async def _go():
        async with ParceloClient(
            transport=httpx.MockTransport(lambda req: httpx.Response(200))
        ) as client:
            with pytest.raises(ValueError, match="10"):
                await execute_address_validation_batch(
                    SessionLocal,
                    client,
                    ids[: MAX_ADDRESS_VALIDATE_BATCH_SIZE + 1],
                )

    _run(_go())


def test_valid_corrected_invalid_and_missing_results_and_idempotency(
    cleanup_state,
) -> None:
    job_ids, _ = cleanup_state
    with SessionLocal() as db:
        job = Job(filename="addr_outcomes.csv", total_rows=4)
        db.add(job)
        db.flush()
        job_ids.append(job.id)

        avs = []
        for i in range(4):
            norm = {"line1": f"{i + 1} main st", "city": "denver", "postal_code": f"8020{i}", "country": "us"}
            av = AddressValidation(
                job_id=job.id,
                address_fingerprint=compute_address_fingerprint(norm),
                normalized_address=norm,
            )
            avs.append(av)
        db.add_all(avs)
        db.flush()

        js0 = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PX2000000010",
            address_validation_id=avs[0].id,
        )
        db.add(js0)
        db.commit()
        av_ids = [av.id for av in avs]
        js0_id = js0.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "index": 0,
                        "status": "valid",
                        "normalized": {"line1": "1 Main St", "city": "Denver", "postal_code": "80200", "country": "US"},
                    },
                    {
                        "index": 1,
                        "status": "corrected",
                        "normalized": {"line1": "2 Main St", "city": "Denver", "postal_code": "80201", "country": "US"},
                    },
                    {"index": 2, "status": "invalid", "normalized": None},
                    # index 3 intentionally omitted (missing)
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            r1 = await execute_address_validation_batch(SessionLocal, client, av_ids)
            r2 = await execute_address_validation_batch(SessionLocal, client, av_ids)
            return r1, r2

    r1, r2 = _run(_go())
    assert r1.valid_count == 1
    assert r1.corrected_count == 1
    assert r1.invalid_count == 1
    assert r1.missing_count == 1
    assert [i.outcome for i in r1.items] == [
        AddressItemOutcome.VALID,
        AddressItemOutcome.CORRECTED,
        AddressItemOutcome.INVALID,
        AddressItemOutcome.MISSING,
    ]
    assert r2.valid_count == 1

    with SessionLocal() as db:
        assert db.get(AddressValidation, av_ids[0]).validation_status == "valid"  # type: ignore[union-attr]
        assert db.get(AddressValidation, av_ids[1]).validation_status == "corrected"  # type: ignore[union-attr]
        assert db.get(AddressValidation, av_ids[2]).validation_status == "invalid"  # type: ignore[union-attr]
        assert db.get(AddressValidation, av_ids[3]).validation_status == AddressValidationStatus.PENDING.value  # type: ignore[union-attr]
        assert db.get(JobShipment, js0_id).address_status == EnrichmentStepStatus.COMPLETED.value  # type: ignore[union-attr]


def test_timeout_and_corrupt_json_preserve_outcome_unknown_without_retry(
    cleanup_state,
) -> None:
    job_ids, _ = cleanup_state
    with SessionLocal() as db:
        job = Job(filename="billable_ambig.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        norm = {"line1": "9 oak st", "city": "austin", "postal_code": "78701", "country": "us"}
        av = AddressValidation(
            job_id=job.id,
            address_fingerprint=compute_address_fingerprint(norm),
            normalized_address=norm,
        )
        db.add(av)
        db.commit()
        av_id = av.id

    timeout_calls = 0

    def timeout_handler(req: httpx.Request) -> httpx.Response:
        nonlocal timeout_calls
        timeout_calls += 1
        raise httpx.ReadTimeout("timeout", request=req)

    corrupt_calls = 0

    def corrupt_handler(req: httpx.Request) -> httpx.Response:
        nonlocal corrupt_calls
        corrupt_calls += 1
        return httpx.Response(200, content=b'{"results":[{"index":0')

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(timeout_handler)) as client:
            with pytest.raises(ParceloTimeoutError) as exc_info:
                await execute_address_validation_batch(SessionLocal, client, [av_id])
            assert exc_info.value.operation == "validate_addresses"
            assert exc_info.value.outcome_unknown is True

        async with ParceloClient(transport=httpx.MockTransport(corrupt_handler)) as client:
            with pytest.raises(ParceloMalformedResponseError) as exc_info:
                await execute_address_validation_batch(SessionLocal, client, [av_id])
            assert exc_info.value.operation == "validate_addresses"
            assert exc_info.value.outcome_unknown is True

    _run(_go())
    assert timeout_calls == 1
    assert corrupt_calls == 1


def test_db_error_during_persistence_rolls_back_cleanly(cleanup_state) -> None:
    job_ids, _ = cleanup_state
    with SessionLocal() as db:
        job = Job(filename="addr_rb.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        norm = {"line1": "10 elm st", "city": "austin", "postal_code": "78701", "country": "us"}
        av = AddressValidation(
            job_id=job.id,
            address_fingerprint=compute_address_fingerprint(norm),
            normalized_address=norm,
        )
        db.add(av)
        db.commit()
        av_id = av.id

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"results": [{"index": 0, "status": "valid", "normalized": None}]})

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with patch(
                "app.services.address_validation._persist_request_log",
                side_effect=OperationalError("INSERT", {}, Exception("db down")),
            ):
                with pytest.raises(OperationalError):
                    await execute_address_validation_batch(SessionLocal, client, [av_id])

    _run(_go())

    with SessionLocal() as db:
        reloaded = db.get(AddressValidation, av_id)
        assert reloaded is not None
        assert reloaded.validation_status == AddressValidationStatus.PENDING.value
