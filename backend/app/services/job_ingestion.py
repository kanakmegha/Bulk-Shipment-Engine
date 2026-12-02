"""Transactional, chunked CSV ingestion service for job creation."""

from __future__ import annotations

import io
import uuid
from datetime import datetime, timezone
from typing import BinaryIO

from sqlalchemy import insert
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.models import Job, JobRow, JobShipment, JobStatus, ProcessingStatus
from app.services.csv_parser import CSVParseError, RowStatus, iter_parsed_csv_rows
from app.services.task_scheduler import schedule_job_lookup_tasks


class UploadTooLargeError(ValueError):
    """Raised when an uploaded CSV stream exceeds the configured byte limit."""


class _SizeLimitedBinaryStream(io.RawIOBase):
    """Wraps a binary stream and enforces a maximum byte count while reading."""

    def __init__(self, wrapped: BinaryIO, max_bytes: int) -> None:
        self._wrapped = wrapped
        self._max_bytes = max_bytes
        self._bytes_read = 0

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        chunk = self._wrapped.read(size)
        self._bytes_read += len(chunk)
        if self._bytes_read > self._max_bytes:
            raise UploadTooLargeError(
                f"Uploaded file exceeds maximum allowed size of {self._max_bytes} bytes"
            )
        return chunk

    def readinto(self, b: bytearray | memoryview) -> int:  # type: ignore[override]
        chunk = self.read(len(b))
        n = len(chunk)
        b[:n] = chunk
        return n


def _flush_chunk(
    db: Session,
    pending_shipments: list[dict],
    pending_rows: list[dict],
) -> None:
    """Bulk-insert one bounded chunk of shipments followed by rows.

    Uses PostgreSQL ``COPY ... FROM STDIN`` over the active SQLAlchemy
    transaction's psycopg connection for high-throughput bulk loading while
    preserving full ACID atomicity, constraints, and rollback safety.
    """
    if not pending_shipments and not pending_rows:
        return

    raw_conn = db.connection().connection.dbapi_connection
    cursor_factory = getattr(raw_conn, "cursor", None)
    use_copy = False
    if callable(cursor_factory):
        with raw_conn.cursor() as cur:
            if hasattr(cur, "copy"):
                use_copy = True
                if pending_shipments:
                    with cur.copy(
                        "COPY job_shipments (id, job_id, normalized_tracking_number) FROM STDIN"
                    ) as copy:
                        for s in pending_shipments:
                            copy.write_row(
                                (s["id"], s["job_id"], s["normalized_tracking_number"])
                            )
                    pending_shipments.clear()
                if pending_rows:
                    with cur.copy(
                        "COPY job_rows (id, job_id, row_index, raw_tracking_number, "
                        "normalized_tracking_number, order_id, parse_status, "
                        "processing_status, error, job_shipment_id) FROM STDIN"
                    ) as copy:
                        for r in pending_rows:
                            copy.write_row(
                                (
                                    r["id"],
                                    r["job_id"],
                                    r["row_index"],
                                    r["raw_tracking_number"],
                                    r["normalized_tracking_number"],
                                    r["order_id"],
                                    r["parse_status"],
                                    r["processing_status"],
                                    r["error"],
                                    r["job_shipment_id"],
                                )
                            )
                    pending_rows.clear()

    if not use_copy:
        if pending_shipments:
            db.execute(insert(JobShipment), pending_shipments)
            pending_shipments.clear()
        if pending_rows:
            db.execute(insert(JobRow), pending_rows)
            pending_rows.clear()


def ingest_csv_job(
    db: Session,
    filename: str,
    stream: BinaryIO,
    *,
    max_upload_bytes: int | None = None,
    batch_size: int | None = None,
) -> tuple[Job, int]:
    """Stream-parse a CSV file and persist Job, JobShipment, and JobRow atomically.

    Uses a single database transaction with bounded chunked bulk inserts so
    memory stays bounded and any mid-file parse or DB error rolls back cleanly.
    """
    settings = get_settings()
    limit_bytes = (
        max_upload_bytes if max_upload_bytes is not None else settings.max_upload_bytes
    )
    chunk_size = batch_size if batch_size is not None else settings.ingestion_batch_size

    safe_filename = (filename or "upload.csv").strip() or "upload.csv"
    limited_stream = _SizeLimitedBinaryStream(stream, max_bytes=limit_bytes)

    job_id = uuid.uuid4()
    shipment_ids_by_tracking: dict[str, uuid.UUID] = {}
    pending_shipments: list[dict] = []
    pending_rows: list[dict] = []

    total_rows = 0
    failed_rows = 0

    try:
        job = Job(
            id=job_id,
            filename=safe_filename,
            status=JobStatus.QUEUED.value,
        )
        db.add(job)
        db.flush()

        for parsed_row in iter_parsed_csv_rows(limited_stream):
            total_rows += 1

            if parsed_row.status == RowStatus.INVALID:
                failed_rows += 1
                pending_rows.append(
                    {
                        "id": uuid.uuid4(),
                        "job_id": job_id,
                        "row_index": parsed_row.row_index,
                        "raw_tracking_number": parsed_row.raw_tracking_number,
                        "normalized_tracking_number": parsed_row.normalized_tracking_number,
                        "order_id": parsed_row.order_id,
                        "parse_status": parsed_row.status.value,
                        "processing_status": ProcessingStatus.FAILED.value,
                        "error": parsed_row.error_reason,
                        "job_shipment_id": None,
                    }
                )
            else:
                normalized = parsed_row.normalized_tracking_number
                assert normalized is not None
                shipment_id = shipment_ids_by_tracking.get(normalized)
                if shipment_id is None:
                    shipment_id = uuid.uuid4()
                    shipment_ids_by_tracking[normalized] = shipment_id
                    pending_shipments.append(
                        {
                            "id": shipment_id,
                            "job_id": job_id,
                            "normalized_tracking_number": normalized,
                        }
                    )

                pending_rows.append(
                    {
                        "id": uuid.uuid4(),
                        "job_id": job_id,
                        "row_index": parsed_row.row_index,
                        "raw_tracking_number": parsed_row.raw_tracking_number,
                        "normalized_tracking_number": normalized,
                        "order_id": parsed_row.order_id,
                        "parse_status": parsed_row.status.value,
                        "processing_status": ProcessingStatus.PENDING.value,
                        "error": None,
                        "job_shipment_id": shipment_id,
                    }
                )

            if len(pending_rows) >= chunk_size:
                _flush_chunk(db, pending_shipments, pending_rows)

        if total_rows == 0:
            raise CSVParseError("CSV contains no data rows")

        _flush_chunk(db, pending_shipments, pending_rows)

        job.total_rows = total_rows
        job.failed_rows = failed_rows
        job.processed_rows = failed_rows
        job.successful_rows = 0
        job.not_found_rows = 0
        if failed_rows == total_rows:
            job.status = JobStatus.DONE.value
            job.completed_at = datetime.now(timezone.utc)
        else:
            schedule_job_lookup_tasks(db, job.id)

        db.commit()
        db.refresh(job)
        return job, len(shipment_ids_by_tracking)
    except Exception:
        db.rollback()
        raise
