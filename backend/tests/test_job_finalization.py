"""Tests for P0 incremental job counters, idempotent finalization, and reconciliation."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import io
import uuid

import pytest
from sqlalchemy import delete, event, func, select, update

from app.database.session import SessionLocal, engine
from app.models import (
    EnrichmentStepStatus,
    Job,
    JobRow,
    JobShipment,
    JobStatus,
    LookupStatus,
    ParseStatus,
    ProcessingStatus,
    ProcessingTask,
    TaskStatus,
    TaskType,
)
from app.services.job_finalization import (
    finalize_job_state,
    get_finalization_metrics,
    reconcile_job_counters,
    recover_completed_jobs,
    reset_finalization_metrics,
)
from app.services.job_ingestion import ingest_csv_job
from app.services.task_scheduler import complete_task


@pytest.fixture()
def cleanup_jobs():
    job_ids: list[uuid.UUID] = []
    yield job_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
            db.commit()


def test_1_ingestion_counter_initialization(cleanup_jobs: list[uuid.UUID]) -> None:
    """Test 1: Invalid rows initialize failed_rows and processed_rows; valid & dup remain pending."""
    csv_bytes = (
        b"tracking_number,order_id\n"
        b"PX1000001001,ORD-1\n"
        b"px-1000001001,ORD-2\n"
        b"PX1000001002,ORD-3\n"
        b"BAD!,ORD-4\n"
        b",ORD-5\n"
    )
    with SessionLocal() as db:
        job, unique_count = ingest_csv_job(db, "init.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        assert unique_count == 2
        assert job.total_rows == 5
        assert job.failed_rows == 2
        assert job.processed_rows == 2
        assert job.successful_rows == 0
        assert job.not_found_rows == 0
        pending = db.scalar(
            select(func.count(JobRow.id)).where(
                JobRow.job_id == job.id,
                JobRow.processing_status == ProcessingStatus.PENDING.value,
            )
        )
        assert pending == 3


def test_2_incremental_counters_match_authoritative_aggregation(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test 2: Mixed ok, duplicate, not_found, failed, and invalid rows match GROUP BY."""
    csv_bytes = (
        b"tracking_number,order_id\n"
        b"PX1000001011,ORD-1\n"
        b"px-1000001011,ORD-2\n"  # duplicate of ORD-1 -> both ok
        b"PX1000001012,ORD-3\n"   # not_found
        b"PX1000001013,ORD-4\n"   # failed
        b"INVALID,ORD-5\n"        # invalid at ingestion
    )
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "mix.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        # Mark initial lookup task completed so it doesn't block completion
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        shipments = {
            js.normalized_tracking_number: js
            for js in db.scalars(
                select(JobShipment).where(JobShipment.job_id == job_id)
            ).all()
        }
        # Mark PX...1011 ready for ok
        js_ok = shipments["PX1000001011"]
        js_ok.lookup_status = LookupStatus.COMPLETED.value
        js_ok.events_status = EnrichmentStepStatus.COMPLETED.value
        js_ok.address_status = EnrichmentStepStatus.SKIPPED.value

        # Simulate batch_lookup marking PX...1012 not_found
        js_nf = shipments["PX1000001012"]
        js_nf.lookup_status = LookupStatus.COMPLETED.value
        js_nf.overall_status = ProcessingStatus.NOT_FOUND.value
        db.execute(
            update(JobRow)
            .where(JobRow.job_id == job_id, JobRow.job_shipment_id == js_nf.id)
            .values(processing_status=ProcessingStatus.NOT_FOUND.value)
        )
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(
                not_found_rows=Job.not_found_rows + 1,
                processed_rows=Job.processed_rows + 1,
            )
        )

        # Mark PX...1013 failed
        js_fail = shipments["PX1000001013"]
        js_fail.overall_status = ProcessingStatus.FAILED.value
        db.flush()

        finalize_job_state(db, job_id, job_shipment_ids=[js_ok.id, js_fail.id])
        db.commit()

        reloaded = db.get(Job, job_id)
        assert reloaded is not None
        grouped = dict(
            db.execute(
                select(JobRow.processing_status, func.count(JobRow.id))
                .where(JobRow.job_id == job_id)
                .group_by(JobRow.processing_status)
            ).all()
        )
        assert reloaded.successful_rows == grouped.get("ok", 0) == 2
        assert reloaded.not_found_rows == grouped.get("not_found", 0) == 1
        assert reloaded.failed_rows == grouped.get("failed", 0) == 2
        assert reloaded.processed_rows == 5
        assert reloaded.status == JobStatus.DONE.value


def test_3_idempotency_repeated_finalization_produces_zero_deltas(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test 3: Repeated finalize_job_state calls never double-count."""
    csv_bytes = b"tracking_number\nPX1000001021\nPX1000001022\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "idem.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        js1 = db.scalars(
            select(JobShipment).where(
                JobShipment.job_id == job_id,
                JobShipment.normalized_tracking_number == "PX1000001021",
            )
        ).one()
        js1.lookup_status = LookupStatus.COMPLETED.value
        js1.events_status = EnrichmentStepStatus.COMPLETED.value
        js1.address_status = EnrichmentStepStatus.SKIPPED.value
        db.flush()

        finalize_job_state(db, job_id, job_shipment_ids=[js1.id])
        finalize_job_state(db, job_id, job_shipment_ids=[js1.id])
        finalize_job_state(db, job_id, job_shipment_ids=[js1.id])
        db.commit()

        reloaded = db.get(Job, job_id)
        assert reloaded is not None
        assert reloaded.successful_rows == 1
        assert reloaded.processed_rows == 1


def test_4_concurrent_finalization_distinct_and_overlapping_shipments(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test 4: Two concurrent sessions/threads finalizing distinct & overlapping shipments."""
    csv_bytes = b"tracking_number\nPX1000001031\nPX1000001032\nPX1000001033\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "conc.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        shipments = list(
            db.scalars(select(JobShipment).where(JobShipment.job_id == job_id)).all()
        )
        for js in shipments:
            js.lookup_status = LookupStatus.COMPLETED.value
            js.events_status = EnrichmentStepStatus.COMPLETED.value
            js.address_status = EnrichmentStepStatus.SKIPPED.value
        db.commit()
        ids = [js.id for js in shipments]

    def _fin(js_ids: list[uuid.UUID]) -> None:
        with SessionLocal() as db:
            finalize_job_state(db, job_id, job_shipment_ids=js_ids)
            db.commit()

    # Overlap ids[1] across both concurrent threads!
    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_fin, [ids[0], ids[1]])
        f2 = pool.submit(_fin, [ids[1], ids[2]])
        f1.result()
        f2.result()

    with SessionLocal() as db:
        reloaded = db.get(Job, job_id)
        assert reloaded is not None
        assert reloaded.successful_rows == 3
        assert reloaded.processed_rows == 3
        assert reloaded.status == JobStatus.DONE.value


def test_5_stale_lease_rollback_leaves_rows_and_counters_unchanged(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test 5: Failed lease fencing rolls back row transitions and job counter updates."""
    csv_bytes = b"tracking_number\nPX1000001041\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "stale.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        task = db.scalars(
            select(ProcessingTask).where(ProcessingTask.job_id == job_id)
        ).one()
        task.status = TaskStatus.RUNNING.value
        task.lease_token = uuid.uuid4()
        js = db.scalars(
            select(JobShipment).where(JobShipment.job_id == job_id)
        ).one()
        js.lookup_status = LookupStatus.COMPLETED.value
        js.events_status = EnrichmentStepStatus.COMPLETED.value
        js.address_status = EnrichmentStepStatus.SKIPPED.value
        db.commit()
        task_id, js_id = task.id, js.id

    with SessionLocal() as db:
        stale_token = uuid.uuid4()
        if not complete_task(db, task_id, stale_token):
            db.rollback()
        else:
            finalize_job_state(db, job_id, job_shipment_ids=[js_id])
            db.commit()

    with SessionLocal() as db:
        reloaded = db.get(Job, job_id)
        row = db.scalars(select(JobRow).where(JobRow.job_id == job_id)).one()
        assert reloaded is not None
        assert reloaded.successful_rows == 0
        assert reloaded.processed_rows == 0
        assert row.processing_status == ProcessingStatus.PENDING.value


def test_6_authoritative_completion_blocks_when_tasks_still_active(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test 6: Job does not transition to done while an active ProcessingTask remains."""
    csv_bytes = b"tracking_number\nPX1000001051\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "active_task.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        js = db.scalars(
            select(JobShipment).where(JobShipment.job_id == job_id)
        ).one()
        js.lookup_status = LookupStatus.COMPLETED.value
        js.events_status = EnrichmentStepStatus.COMPLETED.value
        js.address_status = EnrichmentStepStatus.SKIPPED.value
        db.flush()

        # Lookup task is still QUEUED -> job must NOT become DONE yet.
        finalize_job_state(db, job_id, job_shipment_ids=[js.id])
        db.commit()

        j1 = db.get(Job, job_id)
        assert j1 is not None
        assert j1.processed_rows == 1
        assert j1.status != JobStatus.DONE.value

        # Now complete the active task and check completion -> job transitions to DONE.
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        finalize_job_state(db, job_id, job_shipment_ids=[js.id], check_completion=True)
        db.commit()

        j2 = db.get(Job, job_id)
        assert j2 is not None
        assert j2.status == JobStatus.DONE.value
        assert j2.completed_at is not None


def test_7_reconcile_job_counters_repairs_drift(cleanup_jobs: list[uuid.UUID]) -> None:
    """Test 7: reconcile_job_counters repairs intentionally corrupted job counters."""
    csv_bytes = b"tracking_number\nPX1000001061\nINVALID\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "drift.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        # Corrupt counters intentionally
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(successful_rows=99, failed_rows=0, processed_rows=99)
        )
        db.flush()

        reconciled = reconcile_job_counters(db, job_id)
        db.commit()
        assert reconciled is not None
        assert reconciled.successful_rows == 0
        assert reconciled.failed_rows == 1
        assert reconciled.processed_rows == 1


def test_8_noop_finalization_skips_jobs_update_and_groupby(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test 8: No-op finalize_job_state runs zero UPDATE jobs and zero GROUP BY queries."""
    csv_bytes = b"tracking_number\nPX1000001071\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "noop.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        js = db.scalars(
            select(JobShipment).where(JobShipment.job_id == job_id)
        ).one()
        js_id = js.id
        db.commit()

    executed_sql: list[str] = []

    def _capture(conn, cursor, statement, parameters, context, executemany):
        executed_sql.append(statement)

    reset_finalization_metrics()
    event.listen(engine, "before_cursor_execute", _capture)
    try:
        with SessionLocal() as db:
            # Shipment is still pending -> 0 transitions -> no-op fast path!
            finalize_job_state(db, job_id, job_shipment_ids=[js_id])
            db.commit()
    finally:
        event.remove(engine, "before_cursor_execute", _capture)

    assert not any("UPDATE jobs" in sql for sql in executed_sql)
    assert not any("GROUP BY" in sql for sql in executed_sql)
    assert get_finalization_metrics().noop_calls >= 1


def test_a_zero_delta_final_task_completes_job(cleanup_jobs: list[uuid.UUID]) -> None:
    """Test A: Last task completing with 0 row delta transitions job to done when check_completion=True."""
    csv_bytes = b"tracking_number\nPX1000001081\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "zero_delta.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        job.status = JobStatus.RUNNING.value
        js = db.scalars(select(JobShipment).where(JobShipment.job_id == job_id)).one()
        js.lookup_status = LookupStatus.COMPLETED.value
        js.events_status = EnrichmentStepStatus.COMPLETED.value
        js.address_status = EnrichmentStepStatus.SKIPPED.value
        db.flush()

        # First call transitions the row while the lookup task is still QUEUED -> job stays running.
        finalize_job_state(db, job_id, job_shipment_ids=[js.id], check_completion=True)
        db.commit()
        assert db.get(Job, job_id).status == JobStatus.RUNNING.value  # type: ignore[union-attr]

        # Complete the final task, then call finalize_job_state with 0 row delta & check_completion=True.
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        finalize_job_state(db, job_id, job_shipment_ids=[js.id], check_completion=True)
        db.commit()
        reloaded = db.get(Job, job_id)
        assert reloaded is not None
        assert reloaded.status == JobStatus.DONE.value
        assert reloaded.completed_at is not None


def test_b_noop_without_completion_check_skips_reconciliation(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test B: Zero-delta call with check_completion=False runs zero UPDATE jobs and zero GROUP BY."""
    csv_bytes = b"tracking_number\nPX1000001082\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "noop_b.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        js_id = db.scalars(
            select(JobShipment.id).where(JobShipment.job_id == job_id)
        ).one()
        db.commit()

    executed_sql: list[str] = []

    def _capture(conn, cursor, statement, parameters, context, executemany):
        executed_sql.append(statement)

    reset_finalization_metrics()
    event.listen(engine, "before_cursor_execute", _capture)
    try:
        with SessionLocal() as db:
            finalize_job_state(db, job_id, job_shipment_ids=[js_id], check_completion=False)
            db.commit()
    finally:
        event.remove(engine, "before_cursor_execute", _capture)

    assert not any("UPDATE jobs" in sql for sql in executed_sql)
    assert not any("GROUP BY" in sql for sql in executed_sql)
    assert get_finalization_metrics().reconciliations == 0


def test_c_recovery_of_stuck_completed_job(cleanup_jobs: list[uuid.UUID]) -> None:
    """Test C: recover_completed_jobs transitions a stuck running job with all work done to done."""
    csv_bytes = b"tracking_number\nPX1000001083\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "stuck.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        db.execute(
            update(JobShipment)
            .where(JobShipment.job_id == job_id)
            .values(
                lookup_status=LookupStatus.COMPLETED.value,
                events_status=EnrichmentStepStatus.COMPLETED.value,
                address_status=EnrichmentStepStatus.SKIPPED.value,
                overall_status=ProcessingStatus.OK.value,
            )
        )
        db.execute(
            update(JobRow)
            .where(JobRow.job_id == job_id)
            .values(processing_status=ProcessingStatus.OK.value)
        )
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(
                status=JobStatus.RUNNING.value,
                successful_rows=1,
                processed_rows=1,
            )
        )
        db.commit()

    with SessionLocal() as db:
        recovered = recover_completed_jobs(db)
        db.commit()
        assert recovered >= 1
        reloaded = db.get(Job, job_id)
        assert reloaded is not None and reloaded.status == JobStatus.DONE.value


def test_d_recovery_does_not_prematurely_complete_jobs(
    cleanup_jobs: list[uuid.UUID],
) -> None:
    """Test D: Recovery leaves job running when active tasks, unscheduled work, or pending rows exist."""
    csv_bytes = b"tracking_number\nPX1000001084\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "not_ready.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        # Set counters to processed_rows == total_rows, but leave task QUEUED and shipment pending.
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(status=JobStatus.RUNNING.value, processed_rows=1, successful_rows=1)
        )
        db.commit()

    # 1. Task queued -> must stay running.
    with SessionLocal() as db:
        recover_completed_jobs(db)
        db.commit()
        assert db.get(Job, job_id).status == JobStatus.RUNNING.value  # type: ignore[union-attr]

    # 2. Task completed, but JobShipment still pending (unscheduled work) -> must stay running.
    with SessionLocal() as db:
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        db.commit()
    with SessionLocal() as db:
        recover_completed_jobs(db)
        db.commit()
        assert db.get(Job, job_id).status == JobStatus.RUNNING.value  # type: ignore[union-attr]

    # 3. JobShipment ok, but JobRow still pending -> authoritative reconciliation catches it and stays running.
    with SessionLocal() as db:
        db.execute(
            update(JobShipment)
            .where(JobShipment.job_id == job_id)
            .values(overall_status=ProcessingStatus.OK.value)
        )
        db.commit()
    with SessionLocal() as db:
        recover_completed_jobs(db)
        db.commit()
        reloaded = db.get(Job, job_id)
        assert reloaded is not None
        assert reloaded.status == JobStatus.RUNNING.value
        assert reloaded.processed_rows == 0


def test_e_concurrent_recovery_transitions_once(cleanup_jobs: list[uuid.UUID]) -> None:
    """Test E: Two concurrent recovery attempts finalize the job cleanly with exactly one transition."""
    csv_bytes = b"tracking_number\nPX1000001085\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "conc_rec.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        db.execute(
            update(JobShipment)
            .where(JobShipment.job_id == job_id)
            .values(overall_status=ProcessingStatus.OK.value)
        )
        db.execute(
            update(JobRow)
            .where(JobRow.job_id == job_id)
            .values(processing_status=ProcessingStatus.OK.value)
        )
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(status=JobStatus.RUNNING.value, successful_rows=1, processed_rows=1)
        )
        db.commit()

    def _run_rec() -> int:
        with SessionLocal() as db:
            n = recover_completed_jobs(db)
            db.commit()
            return n

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_run_rec)
        f2 = pool.submit(_run_rec)
        total = f1.result() + f2.result()

    assert total == 1
    with SessionLocal() as db:
        reloaded = db.get(Job, job_id)
        assert reloaded is not None and reloaded.status == JobStatus.DONE.value
        assert reloaded.processed_rows == 1


def test_f_cancelled_job_never_changed_to_done(cleanup_jobs: list[uuid.UUID]) -> None:
    """Test F: Recovery never overwrites a cancelled job to done."""
    csv_bytes = b"tracking_number\nPX1000001086\n"
    with SessionLocal() as db:
        job, _ = ingest_csv_job(db, "cancelled.csv", io.BytesIO(csv_bytes))
        cleanup_jobs.append(job.id)
        job_id = job.id
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        db.execute(
            update(JobShipment)
            .where(JobShipment.job_id == job_id)
            .values(overall_status=ProcessingStatus.OK.value)
        )
        db.execute(
            update(JobRow)
            .where(JobRow.job_id == job_id)
            .values(processing_status=ProcessingStatus.OK.value)
        )
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(status=JobStatus.CANCELLED.value, successful_rows=1, processed_rows=1)
        )
        db.commit()

    with SessionLocal() as db:
        recover_completed_jobs(db)
        reconcile_job_counters(db, job_id, mark_done_if_complete=True)
        db.commit()
        reloaded = db.get(Job, job_id)
        assert reloaded is not None and reloaded.status == JobStatus.CANCELLED.value
