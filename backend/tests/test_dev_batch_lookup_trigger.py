import uuid
from unittest.mock import patch

from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import delete

from app.core.config import Settings
from app.database.session import SessionLocal
from app.main import app, create_app
from app.models import Job, JobShipment, LookupStatus, Shipment
from app.services.parcelo_client import ParceloClient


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


def test_dev_batch_lookup_trigger_and_repeated_idempotency(cleanup_state) -> None:
    job_ids, parcelo_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.append(p_id)

    with SessionLocal() as db:
        job = Job(filename="dev_trigger.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(job_id=job.id, normalized_tracking_number="PX1111111119")
        db.add(js)
        db.commit()
        job_id, js_id = job.id, js.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX1111111119",
                        "found": True,
                        "shipment": {
                            "id": p_id,
                            "tracking_number": "PX1111111119",
                            "carrier": "UPS",
                            "status": "in_transit",
                            "origin": {"city": "Austin", "state": "TX", "country": "US"},
                            "destination": {
                                "line1": "1 Main St",
                                "city": "Denver",
                                "postal_code": "80202",
                                "country": "US",
                            },
                        },
                    }
                ]
            },
        )

    client = TestClient(app)
    with patch(
        "app.api.dev.ParceloClient",
        return_value=ParceloClient(transport=httpx.MockTransport(handler)),
    ):
        resp1 = client.post(f"/api/v1/dev/jobs/{job_id}/batch-lookup")

    assert resp1.status_code == 200
    body1 = resp1.json()
    assert body1["batches_executed"] == 1
    assert body1["requested_count"] == 1
    assert body1["found_count"] == 1
    assert len(body1["results"]) == 1
    assert body1["results"][0]["tracking_number"] == "PX1111111119"
    assert body1["results"][0]["lookup_status"] == "found"
    assert body1["results"][0]["parcelo_shipment_id"] == p_id
    assert body1["results"][0]["carrier"] == "UPS"
    assert body1["results"][0]["shipment_status"] == "in_transit"
    assert body1["results"][0]["origin"]["city"] == "Austin"
    assert body1["results"][0]["destination"]["city"] == "Denver"

    # Second call: no pending shipments left -> 0 batches executed, empty results.
    resp2 = client.post(f"/api/v1/dev/jobs/{job_id}/batch-lookup")
    assert resp2.status_code == 200
    body2 = resp2.json()
    assert body2["batches_executed"] == 0
    assert body2["requested_count"] == 0
    assert body2["results"] == []


def test_dev_batch_lookup_partial_batch_returns_all_item_statuses(
    cleanup_state,
) -> None:
    job_ids, parcelo_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.append(p_id)

    with SessionLocal() as db:
        job = Job(filename="dev_partial.csv", total_rows=4)
        db.add(job)
        db.flush()
        job_ids.append(job.id)
        db.add_all(
            [
                JobShipment(job_id=job.id, normalized_tracking_number="PX2222222201"),
                JobShipment(job_id=job.id, normalized_tracking_number="PX2222222202"),
                JobShipment(job_id=job.id, normalized_tracking_number="PX2222222203"),
                JobShipment(job_id=job.id, normalized_tracking_number="PX2222222204"),
            ]
        )
        db.commit()
        job_id = job.id

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX2222222201",
                        "found": True,
                        "shipment": {
                            "id": p_id,
                            "tracking_number": "PX2222222201",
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
                    },
                    {"tracking_number": "PX2222222202", "found": False},
                    {"tracking_number": "PX2222222203", "error": "temporarily_unavailable"},
                    {"tracking_number": "PX2222222204", "error": "invalid_tracking_number"},
                ]
            },
        )

    client = TestClient(app)
    with patch(
        "app.api.dev.ParceloClient",
        return_value=ParceloClient(transport=httpx.MockTransport(handler)),
    ):
        resp = client.post(f"/api/v1/dev/jobs/{job_id}/batch-lookup")

    assert resp.status_code == 200
    body = resp.json()
    assert body["found_count"] == 1
    assert body["not_found_count"] == 1
    assert body["retryable_count"] == 1
    assert body["invalid_count"] == 1

    by_tn = {item["tracking_number"]: item for item in body["results"]}
    assert by_tn["PX2222222201"]["lookup_status"] == "found"
    assert by_tn["PX2222222201"]["carrier"] == "FedEx"
    assert by_tn["PX2222222202"]["lookup_status"] == "not_found"
    assert by_tn["PX2222222202"]["error"] is None
    assert by_tn["PX2222222203"]["lookup_status"] == "retryable"
    assert by_tn["PX2222222203"]["error"] == "temporarily_unavailable"
    assert by_tn["PX2222222204"]["lookup_status"] == "invalid"
    assert by_tn["PX2222222204"]["error"] == "invalid_tracking_number"


def test_dev_batch_lookup_unknown_job_returns_404() -> None:
    client = TestClient(app)
    resp = client.post(f"/api/v1/dev/jobs/{uuid.uuid4()}/batch-lookup")
    assert resp.status_code == 404


def test_dev_endpoint_not_mounted_in_production() -> None:
    prod_settings = Settings(environment="production")
    with patch("app.main.get_settings", return_value=prod_settings):
        prod_app = create_app()
    client = TestClient(prod_app)
    resp = client.post(f"/api/v1/dev/jobs/{uuid.uuid4()}/batch-lookup")
    assert resp.status_code == 404
