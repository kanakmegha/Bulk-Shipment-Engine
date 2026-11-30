from concurrent.futures import ThreadPoolExecutor
import io
import resource
import time
import tracemalloc
import uuid
from unittest.mock import patch

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.exc import OperationalError

from app.core.config import get_settings
from app.database.session import SessionLocal
from app.main import app
from app.models import Job, JobRow, JobShipment, JobStatus, ParseStatus, ProcessingStatus
from app.services.csv_parser import CSVParseError
from app.services.job_ingestion import UploadTooLargeError, ingest_csv_job


def _cleanup_jobs(job_ids: list[uuid.UUID]) -> None:
    if not job_ids:
        return
    with SessionLocal() as db:
        db.execute(delete(Job).where(Job.id.in_(job_ids)))
        db.commit()


@pytest.fixture()
def created_job_ids() -> list[uuid.UUID]:
    ids: list[uuid.UUID] = []
    yield ids
    _cleanup_jobs(ids)


def test_worked_example_ingestion_and_evaluator_contract(
    created_job_ids: list[uuid.UUID],
) -> None:
    csv_bytes = (
        b"\xef\xbb\xbftracking_number,order_id\r\n"
        b"PX1234567890,ORD001\r\n"
        b"PX-1234567890,ORD002\r\n"
        b"px1234567890,ORD003\r\n"
        b"PX9876543210,ORD004\r\n"
        b"INVALID,ORD005\r\n"
        b",ORD006\r\n"
    )
    client = TestClient(app)

    # Evaluator path: POST /jobs
    resp = client.post(
        "/jobs",
        files={"file": ("worked.csv", csv_bytes, "text/csv")},
    )
    assert resp.status_code == 201
    body = resp.json()
    job_id = uuid.UUID(body["id"])
    created_job_ids.append(job_id)

    assert body["filename"] == "worked.csv"
    assert body["state"] == JobStatus.QUEUED.value
    assert body["status"] == JobStatus.QUEUED.value
    assert body["total_rows"] == 6
    assert body["unique_shipments"] == 2
    assert body["processed_rows"] == 2
    assert body["successful_rows"] == 0
    assert body["not_found_rows"] == 0
    assert body["failed_rows"] == 2

    # Evaluator path: GET /jobs/{id} and GET /jobs
    get_resp = client.get(f"/jobs/{job_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["state"] == JobStatus.QUEUED.value
    assert client.get("/jobs").status_code == 200

    # Versioned path: GET /api/v1/jobs/{id}/rows
    rows_resp = client.get(f"/api/v1/jobs/{job_id}/rows?limit=10&offset=0")
    assert rows_resp.status_code == 200
    rows_body = rows_resp.json()
    assert rows_body["total"] == 6
    items = rows_body["items"]
    assert len(items) == 6

    # Rows 1, 2, 3 must reference the exact same job_shipment_id
    assert items[0]["parse_status"] == ParseStatus.VALID.value
    assert items[1]["parse_status"] == ParseStatus.DUPLICATE.value
    assert items[2]["parse_status"] == ParseStatus.DUPLICATE.value
    assert items[0]["job_shipment_id"] is not None
    assert items[0]["job_shipment_id"] == items[1]["job_shipment_id"]
    assert items[0]["job_shipment_id"] == items[2]["job_shipment_id"]
    assert items[3]["job_shipment_id"] != items[0]["job_shipment_id"]

    # Rows 5 & 6 are invalid -> processing_status='failed', job_shipment_id=None
    assert items[4]["parse_status"] == ParseStatus.INVALID.value
    assert items[4]["processing_status"] == ProcessingStatus.FAILED.value
    assert items[4]["error"] == "invalid_format"
    assert items[4]["job_shipment_id"] is None

    assert items[5]["parse_status"] == ParseStatus.INVALID.value
    assert items[5]["processing_status"] == ProcessingStatus.FAILED.value
    assert items[5]["error"] == "empty_tracking_number"
    assert items[5]["job_shipment_id"] is None

    # Filtering by parse_status
    invalid_only = client.get(f"/api/v1/jobs/{job_id}/rows?parse_status=invalid").json()
    assert invalid_only["total"] == 2


def test_duplicates_spanning_different_insertion_chunks(
    created_job_ids: list[uuid.UUID],
) -> None:
    """With batch_size=2, row 1 (chunk 1) and row 5 (chunk 3) must share one JobShipment."""
    csv_bytes = (
        b"tracking_number,order_id\n"
        b"PX1000000001,ORD-1\n"
        b"PX1000000002,ORD-2\n"
        b"PX1000000003,ORD-3\n"
        b"PX1000000004,ORD-4\n"
        b"px-1000000001,ORD-5\n"
    )
    with SessionLocal() as db:
        job, unique_count = ingest_csv_job(
            db, "chunks.csv", io.BytesIO(csv_bytes), batch_size=2
        )
        created_job_ids.append(job.id)
        assert unique_count == 4
        rows = db.scalars(
            select(JobRow).where(JobRow.job_id == job.id).order_by(JobRow.row_index)
        ).all()
        assert len(rows) == 5
        assert rows[0].job_shipment_id == rows[4].job_shipment_id
        assert rows[4].parse_status == ParseStatus.DUPLICATE.value


def test_all_invalid_csv_marks_job_done(created_job_ids: list[uuid.UUID]) -> None:
    csv_bytes = b"tracking_number,order_id\nBAD1,O1\n,O2\n"
    client = TestClient(app)
    resp = client.post(
        "/api/v1/jobs", files={"file": ("all_bad.csv", csv_bytes, "text/csv")}
    )
    assert resp.status_code == 201
    body = resp.json()
    created_job_ids.append(uuid.UUID(body["id"]))
    assert body["state"] == JobStatus.DONE.value
    assert body["total_rows"] == 2
    assert body["processed_rows"] == 2
    assert body["failed_rows"] == 2
    assert body["unique_shipments"] == 0
    assert body["completed_at"] is not None


@pytest.mark.parametrize(
    "payload",
    [
        b"",  # empty CSV
        b"tracking_number,order_id\n",  # header-only CSV
        b"order_id,other\nORD-1,x\n",  # missing tracking_number header
        b"tracking_number,Tracking_Number\nPX1234567890,PX1234567890\n",  # duplicate header
    ],
)
def test_invalid_csv_uploads_return_400_and_leave_no_records(payload: bytes) -> None:
    client = TestClient(app)
    with SessionLocal() as db:
        before_count = int(db.scalar(select(func.count(Job.id))) or 0)

    resp = client.post("/api/v1/jobs", files={"file": ("bad.csv", payload, "text/csv")})
    assert resp.status_code == 400

    with SessionLocal() as db:
        after_count = int(db.scalar(select(func.count(Job.id))) or 0)
    assert after_count == before_count


def test_oversized_upload_returns_413() -> None:
    client = TestClient(app)
    settings = get_settings()
    oversized = b"tracking_number\n" + (b"PX1234567890\n" * 50)
    with patch.object(settings, "max_upload_bytes", 100):
        resp = client.post(
            "/api/v1/jobs", files={"file": ("big.csv", oversized, "text/csv")}
        )
    assert resp.status_code == 413


def test_mid_file_parse_error_rolls_back_entire_transaction() -> None:
    # First 3 rows flush in chunk 1 (batch_size=2), row 4 has malformed CSV syntax.
    csv_bytes = (
        b"tracking_number,order_id\n"
        b"PX1000000001,ORD-1\n"
        b"PX1000000002,ORD-2\n"
        b"PX1000000003,ORD-3\n"
        b'"PX1000000004"broken,ORD-4\n'
    )
    with SessionLocal() as db:
        before_jobs = int(db.scalar(select(func.count(Job.id))) or 0)
        with pytest.raises(CSVParseError):
            ingest_csv_job(db, "mid_fail.csv", io.BytesIO(csv_bytes), batch_size=2)
        after_jobs = int(db.scalar(select(func.count(Job.id))) or 0)
    assert after_jobs == before_jobs


def test_database_failure_rolls_back_cleanly() -> None:
    csv_bytes = b"tracking_number\nPX1000000001\nPX1000000002\n"
    with SessionLocal() as db:
        before_jobs = int(db.scalar(select(func.count(Job.id))) or 0)
        with patch(
            "app.services.job_ingestion._flush_chunk",
            side_effect=OperationalError("INSERT", {}, Exception("db down")),
        ):
            with pytest.raises(OperationalError):
                ingest_csv_job(db, "db_fail.csv", io.BytesIO(csv_bytes), batch_size=1)
        after_jobs = int(db.scalar(select(func.count(Job.id))) or 0)
    assert after_jobs == before_jobs


def test_repeated_and_concurrent_uploads_create_independent_jobs(
    created_job_ids: list[uuid.UUID],
) -> None:
    csv_bytes = b"tracking_number,order_id\nPX1234567890,ORD-1\nPX9876543210,ORD-2\n"

    def _upload(name: str) -> uuid.UUID:
        with SessionLocal() as db:
            job, unique_count = ingest_csv_job(db, name, io.BytesIO(csv_bytes))
            assert unique_count == 2
            return job.id

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_upload, "repeat_1.csv")
        f2 = pool.submit(_upload, "repeat_2.csv")
        id1, id2 = f1.result(), f2.result()

    created_job_ids.extend([id1, id2])
    assert id1 != id2


def test_get_unknown_job_returns_404() -> None:
    client = TestClient(app)
    unknown = uuid.uuid4()
    assert client.get(f"/api/v1/jobs/{unknown}").status_code == 404
    assert client.get(f"/api/v1/jobs/{unknown}/rows").status_code == 404


@pytest.mark.parametrize("row_count", [200, 1000, 10000])
def test_ingestion_performance_and_counts(
    row_count: int, created_job_ids: list[uuid.UUID]
) -> None:
    lines = ["tracking_number,order_id\n"]
    for i in range(row_count):
        # Introduce ~10% duplicates and ~1% invalid rows
        if i % 100 == 99:
            lines.append(f"BAD-{i},ORD-{i}\n")
        elif i % 10 == 9:
            lines.append(f"px-{i - 1:010d},ORD-{i}\n")
        else:
            lines.append(f"PX{i:010d},ORD-{i}\n")
    payload = "".join(lines).encode("ascii")

    t0 = time.perf_counter()
    with SessionLocal() as db:
        job, unique_count = ingest_csv_job(db, f"perf_{row_count}.csv", io.BytesIO(payload))
        created_job_ids.append(job.id)
    elapsed = time.perf_counter() - t0

    assert job.total_rows == row_count
    assert unique_count > 0
    assert elapsed < 15.0


def test_50k_row_ingestion_bounded_memory(created_job_ids: list[uuid.UUID]) -> None:
    """Stream 50,000 rows through ingest_csv_job and verify memory stays bounded (<256 MB RSS)."""

    class _SyntheticStream(io.RawIOBase):
        def __init__(self, n: int) -> None:
            self._gen = self._make(n)
            self._buf = b""

        @staticmethod
        def _make(n: int):
            yield b"tracking_number,order_id\n"
            for i in range(n):
                yield f"PX{i:010d},ORD-{i}\n".encode("ascii")

        def readable(self) -> bool:
            return True

        def read(self, size: int = -1) -> bytes:
            if not self._buf:
                try:
                    self._buf = next(self._gen)
                except StopIteration:
                    return b""
            if size is None or size < 0:
                out, self._buf = self._buf, b""
                return out
            out, self._buf = self._buf[:size], self._buf[size:]
            return out

    tracemalloc.start()
    try:
        with SessionLocal() as db:
            job, unique_count = ingest_csv_job(
                db,
                "stress_50k.csv",
                _SyntheticStream(50_000),  # type: ignore[arg-type]
                max_upload_bytes=50 * 1024 * 1024,
                batch_size=1000,
            )
            created_job_ids.append(job.id)
        _, peak_traced_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert job.total_rows == 50_000
    assert unique_count == 50_000
    peak_traced_mb = peak_traced_bytes / (1024 * 1024)
    # On Linux (Docker container), ru_maxrss is in kilobytes.
    rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    assert peak_traced_mb < 60.0, f"Peak traced memory too high: {peak_traced_mb:.2f} MB"
    assert rss_mb < 256.0, f"Process RSS exceeded 256 MB target: {rss_mb:.2f} MB"
