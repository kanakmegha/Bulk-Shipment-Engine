"""Tests for GET /jobs/{job_id}/results streaming Result CSV endpoint."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
from decimal import Decimal
import io
import uuid

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import delete

from app.database.session import SessionLocal
from app.main import create_app
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    EnrichmentStepStatus,
    Job,
    JobRow,
    JobShipment,
    JobStatus,
    LookupStatus,
    ParseStatus,
    ProcessingStatus,
    Shipment,
    ShipmentEvent,
)


@pytest.fixture()
def client():
    return TestClient(create_app())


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


def test_results_csv_missing_job_returns_404(client: TestClient) -> None:
    resp = client.get(f"/jobs/{uuid.uuid4()}/results")
    assert resp.status_code == 404


def test_results_csv_preserves_order_duplicates_outcomes_and_partial_state(
    client: TestClient, cleanup_state
) -> None:
    job_ids, shipment_ids = cleanup_state
    t1 = datetime(2026, 11, 1, 8, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 2, 12, 30, 0, tzinfo=timezone.utc)

    with SessionLocal() as db:
        job = Job(
            filename="results_test.csv",
            status=JobStatus.RUNNING.value,  # Partial download while running!
            total_rows=5,
            processed_rows=4,
            successful_rows=2,
            not_found_rows=1,
            failed_rows=1,
        )
        shipment = Shipment(
            parcelo_shipment_id=f"shp_{uuid.uuid4().hex[:10]}",
            normalized_tracking_number="PX1000000901",
            carrier="UPS",
            status="in_transit",
            origin={"city": "Austin", "state": "TX", "country": "US"},
            destination={"line1": "100 Main St", "city": "Denver", "postal_code": "80202", "country": "US"},
            event_count=2,
            latest_event_at=t2,
            latest_event_location="Denver Hub",
        )
        db.add_all([job, shipment])
        db.flush()
        job_ids.append(job.id)
        shipment_ids.append(shipment.id)

        db.add_all(
            [
                ShipmentEvent(
                    shipment_id=shipment.id,
                    upstream_event_id="evt_1",
                    occurred_at=t1,
                    description="Picked up",
                    location="Austin",
                ),
                ShipmentEvent(
                    shipment_id=shipment.id,
                    upstream_event_id="evt_2",
                    occurred_at=t2,
                    description="Arrived",
                    location="Denver Hub",
                ),
            ]
        )
        av = AddressValidation(
            job_id=job.id,
            address_fingerprint="fp_csv_1",
            normalized_address={"line1": "100 main st", "city": "denver", "postal_code": "80202", "country": "us"},
            validation_status=AddressValidationStatus.VALID.value,
        )
        db.add(av)
        db.flush()

        js_ok = JobShipment(
            job_id=job.id,
            shipment_id=shipment.id,
            address_validation_id=av.id,
            normalized_tracking_number="PX1000000901",
            lookup_status=LookupStatus.COMPLETED.value,
            events_status=EnrichmentStepStatus.COMPLETED.value,
            address_status=EnrichmentStepStatus.COMPLETED.value,
            overall_status=ProcessingStatus.OK.value,
        )
        js_nf = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PX1000000902",
            lookup_status=LookupStatus.COMPLETED.value,
            overall_status=ProcessingStatus.NOT_FOUND.value,
        )
        js_pending = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PX1000000903",
            lookup_status=LookupStatus.PENDING.value,
            overall_status=ProcessingStatus.PENDING.value,
        )
        db.add_all([js_ok, js_nf, js_pending])
        db.flush()

        db.add_all(
            [
                JobRow(
                    job_id=job.id,
                    row_index=1,
                    raw_tracking_number="PX1000000901",
                    normalized_tracking_number="PX1000000901",
                    order_id="ORD-1",
                    parse_status=ParseStatus.VALID.value,
                    processing_status=ProcessingStatus.OK.value,
                    job_shipment_id=js_ok.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=2,
                    raw_tracking_number="px-1000000901",  # Duplicate of row 1
                    normalized_tracking_number="PX1000000901",
                    order_id="ORD-2",
                    parse_status=ParseStatus.DUPLICATE.value,
                    processing_status=ProcessingStatus.OK.value,
                    job_shipment_id=js_ok.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=3,
                    raw_tracking_number="PX1000000902",
                    normalized_tracking_number="PX1000000902",
                    order_id="ORD-3",
                    parse_status=ParseStatus.VALID.value,
                    processing_status=ProcessingStatus.NOT_FOUND.value,
                    error="not_found",
                    job_shipment_id=js_nf.id,
                ),
                JobRow(
                    job_id=job.id,
                    row_index=4,
                    raw_tracking_number="BAD!",
                    normalized_tracking_number=None,
                    order_id="ORD-4",
                    parse_status=ParseStatus.INVALID.value,
                    processing_status=ProcessingStatus.FAILED.value,
                    error="invalid_tracking_number_format",
                ),
                JobRow(
                    job_id=job.id,
                    row_index=5,
                    raw_tracking_number="PX1000000903",
                    normalized_tracking_number="PX1000000903",
                    order_id="ORD-5",
                    parse_status=ParseStatus.VALID.value,
                    processing_status=ProcessingStatus.PENDING.value,
                    job_shipment_id=js_pending.id,
                ),
            ]
        )
        db.commit()
        job_id = job.id

    resp = client.get(f"/jobs/{job_id}/results")
    assert resp.status_code == 200
    assert "text/csv" in resp.headers["content-type"]

    parsed = list(csv.DictReader(io.StringIO(resp.text)))
    assert len(parsed) == 5

    # Row 0 & Row 1 (duplicate) preserve ordering, order_id, and enriched data
    assert [r["row_index"] for r in parsed] == ["1", "2", "3", "4", "5"]
    assert [r["order_id"] for r in parsed] == ["ORD-1", "ORD-2", "ORD-3", "ORD-4", "ORD-5"]
    for idx in (0, 1):
        assert parsed[idx]["status"] == "ok"
        assert parsed[idx]["carrier"] == "UPS"
        assert parsed[idx]["shipment_status"] == "in_transit"
        assert parsed[idx]["event_count"] == "2"
        assert parsed[idx]["first_scan_at"] == t1.isoformat()
        assert parsed[idx]["last_event_at"] == t2.isoformat()
        assert parsed[idx]["last_event_location"] == "Denver Hub"
        assert parsed[idx]["address_validation_status"] == "valid"

    # Row 2: not_found
    assert parsed[2]["status"] == "not_found"
    assert parsed[2]["error"] == "not_found"

    # Row 3: invalid / failed
    assert parsed[3]["status"] == "failed"
    assert parsed[3]["error"] == "invalid_tracking_number_format"

    # Row 4: partial / still pending while running
    assert parsed[4]["status"] == "pending"
