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


# ---------------------------------------------------------------------------
# Phase 4: Stage-level performance instrumentation (diagnostic only)
# ---------------------------------------------------------------------------

def _run_instrumented_50k_ingestion(*, enable_tracemalloc: bool) -> dict[str, object]:
    """Run 50,000-row ingestion with non-overlapping stage-level timing."""
    from collections import Counter
    import json
    from sqlalchemy import event, insert as sa_insert
    from app.database.session import engine
    import app.services.job_ingestion as job_ingestion_mod

    metrics: dict[str, float] = {
        "csv_read_s": 0.0,
        "parse_norm_s": 0.0,
        "dedup_chunk_prep_s": 0.0,
        "job_shipment_insert_s": 0.0,
        "job_row_insert_s": 0.0,
        "commit_s": 0.0,
        "total_ingestion_s": 0.0,
        "cleanup_s": 0.0,
        "mem_measure_s": 0.0,
    }
    sql_counts: Counter[str] = Counter()
    sql_executemany_counts: Counter[str] = Counter()
    shipment_batch_sizes: list[int] = []
    row_batch_sizes: list[int] = []

    class _InstrumentedSyntheticStream(io.RawIOBase):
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
            t0 = time.perf_counter()
            if not self._buf:
                try:
                    self._buf = next(self._gen)
                except StopIteration:
                    metrics["csv_read_s"] += time.perf_counter() - t0
                    return b""
            if size is None or size < 0:
                out, self._buf = self._buf, b""
            else:
                out, self._buf = self._buf[:size], self._buf[size:]
            metrics["csv_read_s"] += time.perf_counter() - t0
            return out

    flush_time_in_interval = 0.0

    def _instrumented_flush_chunk(db, pending_shipments, pending_rows):
        nonlocal flush_time_in_interval
        if pending_shipments:
            shipment_batch_sizes.append(len(pending_shipments))
            t0 = time.perf_counter()
            db.execute(sa_insert(JobShipment), pending_shipments)
            pending_shipments.clear()
            dt = time.perf_counter() - t0
            metrics["job_shipment_insert_s"] += dt
            flush_time_in_interval += dt
        if pending_rows:
            row_batch_sizes.append(len(pending_rows))
            t0 = time.perf_counter()
            db.execute(sa_insert(JobRow), pending_rows)
            pending_rows.clear()
            dt = time.perf_counter() - t0
            metrics["job_row_insert_s"] += dt
            flush_time_in_interval += dt

    orig_iter_parsed = job_ingestion_mod.iter_parsed_csv_rows

    def _instrumented_iter_parsed(source):
        nonlocal flush_time_in_interval
        it = orig_iter_parsed(source)
        last_yield_end: float | None = None
        while True:
            t_loop_resume = time.perf_counter()
            if last_yield_end is not None:
                # Time spent in caller loop body (dedup + chunk prep) minus any _flush_chunk time
                body_dt = (t_loop_resume - last_yield_end) - flush_time_in_interval
                if body_dt > 0:
                    metrics["dedup_chunk_prep_s"] += body_dt
                flush_time_in_interval = 0.0

            csv_read_before = metrics["csv_read_s"]
            t_next_start = time.perf_counter()
            try:
                row = next(it)
            except StopIteration:
                parse_dt = (time.perf_counter() - t_next_start) - (
                    metrics["csv_read_s"] - csv_read_before
                )
                if parse_dt > 0:
                    metrics["parse_norm_s"] += parse_dt
                break
            parse_dt = (time.perf_counter() - t_next_start) - (
                metrics["csv_read_s"] - csv_read_before
            )
            if parse_dt > 0:
                metrics["parse_norm_s"] += parse_dt

            last_yield_end = time.perf_counter()
            yield row

    def _before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
        stmt = " ".join(statement.strip().split())
        prefix = " ".join(stmt.split()[:3]).upper()
        sql_counts[prefix] += 1
        if executemany:
            sql_executemany_counts[prefix] += 1

    event.listen(engine, "before_cursor_execute", _before_cursor_execute)

    current_traced_bytes = 0
    peak_traced_bytes = 0
    job_id: uuid.UUID | None = None

    try:
        if enable_tracemalloc:
            tm0 = time.perf_counter()
            tracemalloc.start()
            metrics["mem_measure_s"] += time.perf_counter() - tm0

        with SessionLocal() as db:
            orig_commit = db.commit

            def _instrumented_commit():
                t0 = time.perf_counter()
                orig_commit()
                metrics["commit_s"] += time.perf_counter() - t0

            with (
                patch.object(job_ingestion_mod, "_flush_chunk", _instrumented_flush_chunk),
                patch.object(job_ingestion_mod, "iter_parsed_csv_rows", _instrumented_iter_parsed),
                patch.object(db, "commit", _instrumented_commit),
            ):
                t_total = time.perf_counter()
                job, unique_count = ingest_csv_job(
                    db,
                    "stress_50k_diag.csv",
                    _InstrumentedSyntheticStream(50_000),  # type: ignore[arg-type]
                    max_upload_bytes=50 * 1024 * 1024,
                    batch_size=1000,
                )
                metrics["total_ingestion_s"] = time.perf_counter() - t_total
                job_id = job.id

        if enable_tracemalloc:
            tm1 = time.perf_counter()
            current_traced_bytes, peak_traced_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            metrics["mem_measure_s"] += time.perf_counter() - tm1
    finally:
        event.remove(engine, "before_cursor_execute", _before_cursor_execute)
        if enable_tracemalloc and tracemalloc.is_tracing():
            tracemalloc.stop()

    assert job.total_rows == 50_000
    assert unique_count == 50_000

    rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    if enable_tracemalloc:
        peak_traced_mb = peak_traced_bytes / (1024 * 1024)
        assert peak_traced_mb < 60.0, f"Peak traced memory too high: {peak_traced_mb:.2f} MB"
        assert rss_mb < 256.0, f"Process RSS exceeded 256 MB target: {rss_mb:.2f} MB"

    t_clean = time.perf_counter()
    if job_id is not None:
        _cleanup_jobs([job_id])
    metrics["cleanup_s"] = time.perf_counter() - t_clean

    result = {
        "metrics": {k: round(v, 4) for k, v in metrics.items()},
        "sql_counts": dict(sql_counts),
        "sql_executemany_counts": dict(sql_executemany_counts),
        "shipment_batches": len(shipment_batch_sizes),
        "shipment_rows_per_batch": sorted(set(shipment_batch_sizes)),
        "row_batches": len(row_batch_sizes),
        "row_rows_per_batch": sorted(set(row_batch_sizes)),
        "tracemalloc_current_mb": round(current_traced_bytes / (1024 * 1024), 4)
        if enable_tracemalloc
        else None,
        "tracemalloc_peak_mb": round(peak_traced_bytes / (1024 * 1024), 4)
        if enable_tracemalloc
        else None,
        "rss_mb": round(rss_mb, 4),
    }
    print("\nDIAG_RESULT_JSON=" + json.dumps(result, sort_keys=True))
    return result


def test_50k_ingestion_diag_experiment_a() -> None:
    """Experiment A: 50K unique synthetic rows, tracemalloc disabled."""
    _run_instrumented_50k_ingestion(enable_tracemalloc=False)


def test_50k_ingestion_diag_experiment_b() -> None:
    """Experiment B: 50K unique synthetic rows, tracemalloc enabled + memory assertions."""
    _run_instrumented_50k_ingestion(enable_tracemalloc=True)


def test_50k_ingestion_diag_experiment_c() -> None:
    """Experiment C: Isolated cleanup timing on a dedicated 50K diagnostic job."""
    import json

    class _SyntheticStreamC(io.RawIOBase):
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

    t_setup = time.perf_counter()
    with SessionLocal() as db:
        job, unique_count = ingest_csv_job(
            db,
            "stress_50k_diag_c.csv",
            _SyntheticStreamC(50_000),  # type: ignore[arg-type]
            max_upload_bytes=50 * 1024 * 1024,
            batch_size=1000,
        )
        job_id = job.id
    setup_s = time.perf_counter() - t_setup
    assert job.total_rows == 50_000
    assert unique_count == 50_000

    t_clean = time.perf_counter()
    _cleanup_jobs([job_id])
    cleanup_s = time.perf_counter() - t_clean

    result = {
        "setup_ingestion_s": round(setup_s, 4),
        "cleanup_s": round(cleanup_s, 4),
    }
    print("\nDIAG_RESULT_C_JSON=" + json.dumps(result, sort_keys=True))
