"""Idempotent incremental job finalization and authoritative reconciliation (P0).

Replaces repeated full-job ``GROUP BY processing_status`` scans with atomic
conditional row transitions and incremental ``jobs`` counter updates, running
authoritative reconciliation only when a job appears ready for completion or
on explicit repair/recovery paths.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import time
import uuid

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.models import (
    EnrichmentStepStatus,
    Job,
    JobRow,
    JobShipment,
    JobStatus,
    LookupStatus,
    ProcessingStatus,
    ProcessingTask,
    TaskStatus,
)

logger = logging.getLogger(__name__)

_NON_TERMINAL_ROW_STATUSES = (
    ProcessingStatus.PENDING.value,
    ProcessingStatus.PROCESSING.value,
)
_ACTIVE_TASK_STATUSES = (
    TaskStatus.QUEUED.value,
    TaskStatus.RUNNING.value,
    TaskStatus.RETRY_WAIT.value,
)


@dataclass
class FinalizationMetrics:
    """Lightweight P0 observability counters for job finalization."""

    invocations: int = 0
    rows_transitioned: int = 0
    noop_calls: int = 0
    reconciliations: int = 0
    total_db_ms: float = 0.0
    counter_update_ms: float = 0.0


_metrics = FinalizationMetrics()


def get_finalization_metrics() -> FinalizationMetrics:
    return _metrics


def reset_finalization_metrics() -> None:
    _metrics.invocations = 0
    _metrics.rows_transitioned = 0
    _metrics.noop_calls = 0
    _metrics.reconciliations = 0
    _metrics.total_db_ms = 0.0
    _metrics.counter_update_ms = 0.0


def reconcile_job_counters(
    db: Session,
    job_id: uuid.UUID,
    *,
    mark_done_if_complete: bool = True,
) -> Job | None:
    """Authoritatively reconcile Job counters from JobRow statuses.

    Safe and idempotent. Only transitions the job to ``done`` when:
    - reconciled ``processed_rows == total_rows`` (and ``total_rows > 0``)
    - zero active ``ProcessingTask``s remain (``queued`` / ``running`` / ``retry_wait``)
    - job is not ``done`` or ``cancelled`` (guarded atomic UPDATE).
    """
    _metrics.reconciliations += 1
    now = datetime.now(timezone.utc)

    status_counts = db.execute(
        select(JobRow.processing_status, func.count(JobRow.id))
        .where(JobRow.job_id == job_id)
        .group_by(JobRow.processing_status)
    ).all()
    counts = {s: int(c) for s, c in status_counts}

    successful_rows = counts.get(ProcessingStatus.OK.value, 0)
    not_found_rows = counts.get(ProcessingStatus.NOT_FOUND.value, 0)
    failed_rows = counts.get(ProcessingStatus.FAILED.value, 0)
    processed_rows = successful_rows + not_found_rows + failed_rows

    row = db.execute(
        update(Job)
        .where(Job.id == job_id)
        .values(
            successful_rows=successful_rows,
            not_found_rows=not_found_rows,
            failed_rows=failed_rows,
            processed_rows=processed_rows,
        )
        .returning(Job.total_rows, Job.status)
    ).first()
    if row is None:
        return None

    total_rows, current_status = int(row[0]), str(row[1])

    if (
        mark_done_if_complete
        and total_rows > 0
        and processed_rows == total_rows
        and current_status not in (JobStatus.DONE.value, JobStatus.CANCELLED.value)
    ):
        active_tasks = int(
            db.scalar(
                select(func.count(ProcessingTask.id)).where(
                    ProcessingTask.job_id == job_id,
                    ProcessingTask.status.in_(_ACTIVE_TASK_STATUSES),
                )
            )
            or 0
        )
        pending_shipments = int(
            db.scalar(
                select(func.count(JobShipment.id)).where(
                    JobShipment.job_id == job_id,
                    JobShipment.overall_status.in_(_NON_TERMINAL_ROW_STATUSES),
                )
            )
            or 0
        )
        if active_tasks == 0 and pending_shipments == 0:
            done_res = db.execute(
                update(Job)
                .where(
                    Job.id == job_id,
                    Job.status.notin_(
                        [JobStatus.DONE.value, JobStatus.CANCELLED.value]
                    ),
                )
                .values(status=JobStatus.DONE.value, completed_at=now)
            )
            if int(done_res.rowcount or 0) > 0:
                logger.info(
                    "Job finalized job_id=%s total=%s ok=%s not_found=%s failed=%s",
                    job_id,
                    total_rows,
                    successful_rows,
                    not_found_rows,
                    failed_rows,
                )

    db.flush()
    return db.get(Job, job_id)


def finalize_job_state(
    db: Session,
    job_id: uuid.UUID,
    *,
    job_shipment_ids: Sequence[uuid.UUID] | None = None,
    check_completion: bool = False,
    update_job_counters: bool = True,
) -> Job | None:
    """Advance completed/failed JobShipments & JobRows incrementally and reconcile only at completion.

    - Only transitions ``JobRow``s with ``processing_status IN ('pending', 'processing')``.
    - Increments ``jobs`` counters atomically by exact ``rowcount`` deltas.
    - Performs zero ``jobs`` updates and zero ``GROUP BY`` scans on no-op calls.
    """
    t0 = time.perf_counter()
    _metrics.invocations += 1
    now = datetime.now(timezone.utc)

    ok_delta = 0
    not_found_delta = 0
    failed_delta = 0

    # 1. Finalize JobShipments whose lookup, events, and address stages are all complete/skipped
    # in a single UPDATE ... RETURNING statement.
    ready_upd = (
        update(JobShipment)
        .where(
            JobShipment.job_id == job_id,
            JobShipment.lookup_status == LookupStatus.COMPLETED.value,
            JobShipment.events_status == EnrichmentStepStatus.COMPLETED.value,
            JobShipment.address_status.in_(
                [
                    EnrichmentStepStatus.COMPLETED.value,
                    EnrichmentStepStatus.SKIPPED.value,
                ]
            ),
            JobShipment.overall_status != ProcessingStatus.OK.value,
        )
        .values(overall_status=ProcessingStatus.OK.value, updated_at=now)
        .returning(JobShipment.id)
    )
    if job_shipment_ids is not None:
        ready_upd = (
            ready_upd.where(JobShipment.id.in_(job_shipment_ids))
            if job_shipment_ids
            else ready_upd.where(False)
        )
    ready_shipment_ids = list(db.scalars(ready_upd).all())
    if ready_shipment_ids:
        ok_res = db.execute(
            update(JobRow)
            .where(
                JobRow.job_id == job_id,
                JobRow.job_shipment_id.in_(ready_shipment_ids),
                JobRow.processing_status.in_(_NON_TERMINAL_ROW_STATUSES),
            )
            .values(processing_status=ProcessingStatus.OK.value, updated_at=now)
        )
        ok_delta = int(ok_res.rowcount or 0)

    # If a scoped job_shipment_ids set was completely transitioned to OK above,
    # none of those shipments can be FAILED or NOT_FOUND — skip steps 2 and 2b.
    all_scoped_ok = (
        job_shipment_ids is not None
        and len(ready_shipment_ids) >= len(set(job_shipment_ids))
    )

    # 2. Propagate permanently failed JobShipments to their non-terminal JobRows.
    if not all_scoped_ok:
        failed_stmt = select(JobShipment.id).where(
            JobShipment.job_id == job_id,
            JobShipment.overall_status == ProcessingStatus.FAILED.value,
        )
        if job_shipment_ids is not None:
            failed_stmt = (
                failed_stmt.where(JobShipment.id.in_(job_shipment_ids))
                if job_shipment_ids
                else failed_stmt.where(False)
            )
        failed_shipment_ids = list(db.scalars(failed_stmt).all())
        if failed_shipment_ids:
            fail_res = db.execute(
                update(JobRow)
                .where(
                    JobRow.job_id == job_id,
                    JobRow.job_shipment_id.in_(failed_shipment_ids),
                    JobRow.processing_status.in_(_NON_TERMINAL_ROW_STATUSES),
                )
                .values(processing_status=ProcessingStatus.FAILED.value, updated_at=now)
            )
            failed_delta = int(fail_res.rowcount or 0)

        # 2b. Propagate not_found JobShipments to their non-terminal JobRows.
        nf_stmt = select(JobShipment.id).where(
            JobShipment.job_id == job_id,
            JobShipment.overall_status == ProcessingStatus.NOT_FOUND.value,
        )
        if job_shipment_ids is not None:
            nf_stmt = (
                nf_stmt.where(JobShipment.id.in_(job_shipment_ids))
                if job_shipment_ids
                else nf_stmt.where(False)
            )
        nf_shipment_ids = list(db.scalars(nf_stmt).all())
        if nf_shipment_ids:
            nf_res = db.execute(
                update(JobRow)
                .where(
                    JobRow.job_id == job_id,
                    JobRow.job_shipment_id.in_(nf_shipment_ids),
                    JobRow.processing_status.in_(_NON_TERMINAL_ROW_STATUSES),
                )
                .values(processing_status=ProcessingStatus.NOT_FOUND.value, updated_at=now)
            )
            not_found_delta = int(nf_res.rowcount or 0)

    total_delta = ok_delta + not_found_delta + failed_delta
    _metrics.rows_transitioned += total_delta

    # No-op fast path: zero row transitions and no explicit completion check.
    if total_delta == 0 and not check_completion:
        _metrics.noop_calls += 1
        _metrics.total_db_ms += (time.perf_counter() - t0) * 1000.0
        return None

    # Lock-free hot path: skip shared `jobs` row UPDATE on per-shipment commits;
    # only reconcile `jobs` counters and transition to `done` when zero active tasks remain.
    if not update_job_counters:
        if check_completion:
            has_active = db.scalar(
                select(ProcessingTask.id)
                .where(
                    ProcessingTask.job_id == job_id,
                    ProcessingTask.status.in_(_ACTIVE_TASK_STATUSES),
                )
                .limit(1)
            )
            if has_active is None:
                job = reconcile_job_counters(db, job_id, mark_done_if_complete=True)
                _metrics.total_db_ms += (time.perf_counter() - t0) * 1000.0
                return job
        _metrics.total_db_ms += (time.perf_counter() - t0) * 1000.0
        return None

    t_cnt = time.perf_counter()
    if total_delta > 0:
        row = db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(
                successful_rows=Job.successful_rows + ok_delta,
                not_found_rows=Job.not_found_rows + not_found_delta,
                failed_rows=Job.failed_rows + failed_delta,
                processed_rows=Job.processed_rows + total_delta,
            )
            .returning(Job.processed_rows, Job.total_rows, Job.status)
        ).first()
    else:
        row = db.execute(
            select(Job.processed_rows, Job.total_rows, Job.status).where(
                Job.id == job_id
            )
        ).first()
    _metrics.counter_update_ms += (time.perf_counter() - t_cnt) * 1000.0

    if row is None:
        _metrics.total_db_ms += (time.perf_counter() - t0) * 1000.0
        return None

    processed_rows, total_rows, current_status = int(row[0]), int(row[1]), str(row[2])

    # Run authoritative reconciliation when job appears ready for completion
    # OR when check_completion=True and zero active tasks remain (since
    # events_page completions defer incremental jobs-row counter updates).
    if current_status not in (JobStatus.DONE.value, JobStatus.CANCELLED.value):
        should_reconcile = total_rows > 0 and processed_rows >= total_rows
        if not should_reconcile and check_completion:
            has_active = db.scalar(
                select(ProcessingTask.id)
                .where(
                    ProcessingTask.job_id == job_id,
                    ProcessingTask.status.in_(_ACTIVE_TASK_STATUSES),
                )
                .limit(1)
            )
            should_reconcile = has_active is None
        if should_reconcile:
            reconciled = reconcile_job_counters(db, job_id, mark_done_if_complete=True)
            _metrics.total_db_ms += (time.perf_counter() - t0) * 1000.0
            return reconciled

    db.flush()
    _metrics.total_db_ms += (time.perf_counter() - t0) * 1000.0
    return None


def recover_completed_jobs(
    db: Session,
    *,
    stale_grace_seconds: float = 30.0,
    max_candidates: int = 20,
) -> int:
    """Periodic safety net: finalize running jobs whose rows are terminal and tasks are done.

    Selects up to ``max_candidates`` running jobs that either already have
    ``processed_rows >= total_rows`` OR have no active tasks (``queued``,
    ``running``, ``retry_wait``) after ``stale_grace_seconds``. Locks each
    candidate row with ``FOR UPDATE SKIP LOCKED`` to preserve concurrency
    safety, runs ``finalize_job_state`` + ``reconcile_job_counters``, and
    only marks a job ``done`` when every expected input row is terminal.
    Never creates synthetic JobRows.
    """
    from datetime import timedelta
    from sqlalchemy import exists, or_

    cutoff = datetime.now(timezone.utc) - timedelta(seconds=stale_grace_seconds)
    has_active_task = exists(
        select(ProcessingTask.id).where(
            ProcessingTask.job_id == Job.id,
            ProcessingTask.status.in_(_ACTIVE_TASK_STATUSES),
        )
    )
    candidate_ids = list(
        db.scalars(
            select(Job.id)
            .where(
                Job.status == JobStatus.RUNNING.value,
                Job.total_rows > 0,
                or_(
                    Job.processed_rows >= Job.total_rows,
                    (~has_active_task) & (Job.created_at <= cutoff),
                ),
            )
            .order_by(Job.created_at.asc())
            .limit(max_candidates)
        ).all()
    )
    if not candidate_ids:
        return 0

    finalized = 0
    for job_id in candidate_ids:
        locked = db.scalar(
            select(Job.id)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING.value,
            )
            .with_for_update(skip_locked=True)
        )
        if locked is None:
            continue

        active_tasks = int(
            db.scalar(
                select(func.count(ProcessingTask.id)).where(
                    ProcessingTask.job_id == job_id,
                    ProcessingTask.status.in_(_ACTIVE_TASK_STATUSES),
                )
            )
            or 0
        )
        if active_tasks > 0:
            continue

        # Propagate any terminal JobShipments (ok / not_found / failed) to JobRows first.
        finalize_job_state(db, job_id, check_completion=True)
        job = reconcile_job_counters(db, job_id, mark_done_if_complete=True)
        if job is not None and job.status == JobStatus.DONE.value:
            finalized += 1
        elif job is not None:
            actual_rows = int(
                db.scalar(
                    select(func.count(JobRow.id)).where(JobRow.job_id == job_id)
                )
                or 0
            )
            logger.warning(
                "Stale running job has no active tasks but incomplete terminal rows: "
                "job_id=%s total_rows=%s actual_job_rows=%s processed_rows=%s",
                job_id,
                job.total_rows,
                actual_rows,
                job.processed_rows,
            )

    return finalized
