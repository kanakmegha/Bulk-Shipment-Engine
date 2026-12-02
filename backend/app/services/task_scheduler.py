"""PostgreSQL-backed task scheduler, atomic claiming, lease management, and recovery (Phase 6B)."""

from __future__ import annotations

from collections.abc import Sequence
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import case, func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models import (
    AddressValidation,
    AddressValidationStatus,
    EnrichmentStepStatus,
    Job,
    JobShipment,
    JobStatus,
    LookupStatus,
    ProcessingTask,
    ProcessingTaskItem,
    TaskItemStatus,
    TaskStatus,
    TaskType,
)
from app.services.address_validation import (
    build_address_validation_batches,
    prepare_job_address_validations,
)
from app.services.batch_lookup import build_lookup_batches

logger = logging.getLogger(__name__)

ACTIVE_TASK_STATUSES = (
    TaskStatus.QUEUED.value,
    TaskStatus.RUNNING.value,
    TaskStatus.RETRY_WAIT.value,
)


def schedule_job_lookup_tasks(db: Session, job_id: uuid.UUID) -> list[uuid.UUID]:
    """Create lookup_batch tasks (<=25 items each) for pending unscheduled JobShipments."""
    already_scheduled = set(
        db.scalars(
            select(ProcessingTaskItem.job_shipment_id)
            .join(ProcessingTask, ProcessingTaskItem.task_id == ProcessingTask.id)
            .where(
                ProcessingTask.job_id == job_id,
                ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
                ProcessingTask.status.in_(ACTIVE_TASK_STATUSES),
                ProcessingTaskItem.job_shipment_id.is_not(None),
            )
        ).all()
    )

    pending_shipments = [
        js
        for js in db.scalars(
            select(JobShipment)
            .where(
                JobShipment.job_id == job_id,
                JobShipment.lookup_status == LookupStatus.PENDING.value,
            )
            .order_by(JobShipment.created_at.asc())
        ).all()
        if js.id not in already_scheduled
    ]

    batches = build_lookup_batches(pending_shipments)
    created_task_ids: list[uuid.UUID] = []

    for batch in batches:
        task_id = uuid.uuid4()
        db.add(
            ProcessingTask(
                id=task_id,
                job_id=job_id,
                task_type=TaskType.LOOKUP_BATCH.value,
                status=TaskStatus.QUEUED.value,
            )
        )
        db.flush()
        db.add_all(
            [
                ProcessingTaskItem(
                    id=uuid.uuid4(),
                    task_id=task_id,
                    job_id=job_id,
                    item_index=idx,
                    job_shipment_id=js.id,
                    status=TaskItemStatus.PENDING.value,
                )
                for idx, js in enumerate(batch)
            ]
        )
        created_task_ids.append(task_id)
        logger.info(
            "Task created task_id=%s job_id=%s task_type=lookup_batch items=%s",
            task_id,
            job_id,
            len(batch),
        )

    db.flush()
    return created_task_ids


def schedule_events_tasks_for_job(
    db: Session,
    job_id: uuid.UUID,
    *,
    job_shipment_ids: Sequence[uuid.UUID] | None = None,
) -> list[uuid.UUID]:
    """Create one active events_page task per looked-up JobShipment needing events.

    Uses a single set-based bulk INSERT ... ON CONFLICT DO NOTHING matching
    ``uq_processing_tasks_active_events_page`` to avoid O(N) round-trips.
    """
    stmt_candidates = select(JobShipment.id).where(
        JobShipment.job_id == job_id,
        JobShipment.lookup_status == LookupStatus.COMPLETED.value,
        JobShipment.shipment_id.is_not(None),
        JobShipment.events_status == EnrichmentStepStatus.PENDING.value,
    )
    if job_shipment_ids is not None:
        if not job_shipment_ids:
            return []
        stmt_candidates = stmt_candidates.where(JobShipment.id.in_(job_shipment_ids))

    candidates = list(db.scalars(stmt_candidates).all())
    if not candidates:
        return []

    rows = [
        {
            "id": uuid.uuid4(),
            "job_id": job_id,
            "job_shipment_id": js_id,
            "task_type": TaskType.EVENTS_PAGE.value,
            "status": TaskStatus.QUEUED.value,
        }
        for js_id in candidates
    ]
    insert_stmt = (
        pg_insert(ProcessingTask)
        .values(rows)
        .on_conflict_do_nothing(
            index_elements=["job_shipment_id"],
            index_where=text(
                "task_type = 'events_page' AND status IN ('queued', 'running', 'retry_wait')"
            ),
        )
        .returning(ProcessingTask.id)
    )
    created = list(db.scalars(insert_stmt).all())
    if created:
        logger.info(
            "Scheduled %s events_page tasks for job_id=%s (candidates=%s)",
            len(created),
            job_id,
            len(candidates),
        )
    db.flush()
    return created


def _address_schedule_lock_key(job_id: uuid.UUID) -> str:
    return f"addr_sched:{job_id}"


def schedule_address_validation_tasks_for_job(
    db: Session,
    job_id: uuid.UUID,
    *,
    job_shipment_ids: Sequence[uuid.UUID] | None = None,
    blocking_lock: bool | None = None,
) -> list[uuid.UUID]:
    """Prepare per-job deduplicated AddressValidations and enqueue batches (<=10 each).

    Uses a transaction-scoped PostgreSQL advisory lock so concurrent lookup_batch
    workers never race to schedule duplicate address_validate_batch tasks:
    - Incremental calls (while lookup_batch tasks remain active) use
      ``pg_try_advisory_xact_lock`` and skip immediately on contention.
    - Final-flush calls (when no active lookup_batch tasks remain, or when
      ``job_shipment_ids is None``) default to blocking ``pg_advisory_xact_lock``
      to guarantee every remaining eligible address (including a final partial
      batch < 10) is scheduled.
    """
    prepare_job_address_validations(db, job_id, job_shipment_ids=job_shipment_ids)

    has_active_lookups = (
        db.scalar(
            select(ProcessingTask.id)
            .where(
                ProcessingTask.job_id == job_id,
                ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
                ProcessingTask.status.in_(ACTIVE_TASK_STATUSES),
            )
            .limit(1)
        )
        is not None
    )

    use_blocking = (
        blocking_lock
        if blocking_lock is not None
        else (job_shipment_ids is None or not has_active_lookups)
    )
    lock_key = _address_schedule_lock_key(job_id)
    if use_blocking:
        db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
            {"lock_key": lock_key},
        )
    else:
        acquired = bool(
            db.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtext(:lock_key))"),
                {"lock_key": lock_key},
            )
        )
        if not acquired:
            return []

    active_task_exists = (
        select(ProcessingTaskItem.id)
        .join(ProcessingTask, ProcessingTaskItem.task_id == ProcessingTask.id)
        .where(
            ProcessingTask.job_id == job_id,
            ProcessingTask.task_type == TaskType.ADDRESS_VALIDATE_BATCH.value,
            ProcessingTask.status.in_(ACTIVE_TASK_STATUSES),
            ProcessingTaskItem.address_fingerprint
            == AddressValidation.address_fingerprint,
        )
        .exists()
    )
    unscheduled_rows = db.execute(
        select(AddressValidation.id, AddressValidation.address_fingerprint)
        .where(
            AddressValidation.job_id == job_id,
            AddressValidation.validation_status
            == AddressValidationStatus.PENDING.value,
            ~active_task_exists,
        )
        .order_by(AddressValidation.created_at.asc())
    ).all()
    if not unscheduled_rows:
        return []

    fp_by_id = {row.id: row.address_fingerprint for row in unscheduled_rows}
    batches = build_address_validation_batches([row.id for row in unscheduled_rows])

    # When called incrementally while lookup_batch tasks are still active,
    # defer partial remainders (<10) so they pack into full 10-item batches.
    if job_shipment_ids is not None and has_active_lookups and batches and len(batches[-1]) < 10:
        batches = [b for b in batches if len(b) == 10]

    created_task_ids: list[uuid.UUID] = []
    for batch_ids in batches:
        task_id = uuid.uuid4()
        db.add(
            ProcessingTask(
                id=task_id,
                job_id=job_id,
                task_type=TaskType.ADDRESS_VALIDATE_BATCH.value,
                status=TaskStatus.QUEUED.value,
            )
        )
        db.flush()
        db.add_all(
            [
                ProcessingTaskItem(
                    id=uuid.uuid4(),
                    task_id=task_id,
                    job_id=job_id,
                    item_index=idx,
                    address_fingerprint=fp_by_id[vid],
                    status=TaskItemStatus.PENDING.value,
                )
                for idx, vid in enumerate(batch_ids)
            ]
        )
        created_task_ids.append(task_id)
        logger.info(
            "Task created task_id=%s job_id=%s task_type=address_validate_batch items=%s",
            task_id,
            job_id,
            len(batch_ids),
        )

    db.flush()
    return created_task_ids


def reconcile_unscheduled_address_validations(db: Session) -> int:
    """Schedule any remaining pending AddressValidations for jobs whose lookups finished.

    Acts as a crash/contention-safe recovery backstop so pending addresses can
    never remain permanently unscheduled.
    """
    active_lookup_exists = (
        select(ProcessingTask.id)
        .where(
            ProcessingTask.job_id == AddressValidation.job_id,
            ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
            ProcessingTask.status.in_(ACTIVE_TASK_STATUSES),
        )
        .exists()
    )
    active_addr_exists = (
        select(ProcessingTaskItem.id)
        .join(ProcessingTask, ProcessingTaskItem.task_id == ProcessingTask.id)
        .where(
            ProcessingTask.job_id == AddressValidation.job_id,
            ProcessingTask.task_type == TaskType.ADDRESS_VALIDATE_BATCH.value,
            ProcessingTask.status.in_(ACTIVE_TASK_STATUSES),
            ProcessingTaskItem.address_fingerprint
            == AddressValidation.address_fingerprint,
        )
        .exists()
    )
    job_ids = list(
        db.scalars(
            select(AddressValidation.job_id)
            .distinct()
            .join(Job, Job.id == AddressValidation.job_id)
            .where(
                Job.status.in_([JobStatus.QUEUED.value, JobStatus.RUNNING.value]),
                AddressValidation.validation_status
                == AddressValidationStatus.PENDING.value,
                ~active_lookup_exists,
                ~active_addr_exists,
            )
        ).all()
    )
    total_created = 0
    for jid in job_ids:
        created = schedule_address_validation_tasks_for_job(
            db, jid, job_shipment_ids=None, blocking_lock=False
        )
        total_created += len(created)
    return total_created


def claim_next_task(
    db: Session,
    worker_id: str,
    *,
    lease_seconds: float = 60.0,
    now: datetime | None = None,
    timings_out: dict[str, float] | None = None,
) -> ProcessingTask | None:
    """Atomically claim one eligible task using fair-share per-job scheduling.

    Orders active jobs by fewest currently running tasks (tie-broken by oldest
    job creation time) so newly submitted smaller jobs immediately receive
    worker capacity instead of starving behind large jobs. Within each job,
    uses ``FOR UPDATE SKIP LOCKED`` over ready tasks (``available_at <= now``).
    """
    current = now or datetime.now(timezone.utc)
    t_start = time.perf_counter()
    lease_token = uuid.uuid4()
    lease_until = current + timedelta(seconds=lease_seconds)

    # Single atomic CTE: fair-share per-job ordering, lookup_batch priority,
    # FOR UPDATE OF pt SKIP LOCKED, and in-place lease update in one round-trip.
    claim_stmt = text(
        """
        WITH active_jobs AS (
            SELECT
                j.id AS job_id,
                j.status AS job_status,
                j.created_at AS job_created_at,
                COALESCE(r.running_cnt, 0) AS running_cnt
            FROM jobs j
            LEFT JOIN (
                SELECT job_id, COUNT(id) AS running_cnt
                FROM processing_tasks
                WHERE status = :running_status
                GROUP BY job_id
            ) r ON r.job_id = j.id
            WHERE j.status IN (:job_queued, :job_running)
        ),
        candidate AS (
            SELECT pt.id, aj.job_status
            FROM processing_tasks pt
            JOIN active_jobs aj ON aj.job_id = pt.job_id
            WHERE pt.status IN (:task_queued, :task_retry_wait)
              AND pt.available_at <= :now
            ORDER BY
                aj.running_cnt ASC,
                aj.job_created_at ASC,
                CASE WHEN pt.task_type = :lookup_batch THEN 0 ELSE 1 END ASC,
                pt.available_at ASC,
                pt.created_at ASC
            FOR UPDATE OF pt SKIP LOCKED
            LIMIT 1
        )
        UPDATE processing_tasks pt
        SET
            status = :running_status,
            locked_by = :worker_id,
            lease_token = :lease_token,
            lease_until = :lease_until,
            heartbeat_at = :now,
            started_at = COALESCE(pt.started_at, :now),
            attempt_count = pt.attempt_count + 1,
            updated_at = :now
        FROM candidate c
        WHERE pt.id = c.id
        RETURNING
            pt.id,
            pt.job_id,
            pt.task_type,
            pt.status,
            pt.job_shipment_id,
            pt.attempt_count,
            pt.available_at,
            pt.locked_by,
            pt.lease_token,
            pt.lease_until,
            pt.heartbeat_at,
            pt.started_at,
            pt.completed_at,
            pt.next_cursor,
            pt.pages_completed,
            pt.records_fetched,
            pt.last_page_fetched_at,
            pt.last_error,
            pt.created_at,
            pt.updated_at,
            pt.cursor_restart_count,
            c.job_status AS claimed_job_status
        """
    )

    row = db.execute(
        claim_stmt,
        {
            "running_status": TaskStatus.RUNNING.value,
            "job_queued": JobStatus.QUEUED.value,
            "job_running": JobStatus.RUNNING.value,
            "task_queued": TaskStatus.QUEUED.value,
            "task_retry_wait": TaskStatus.RETRY_WAIT.value,
            "lookup_batch": TaskType.LOOKUP_BATCH.value,
            "now": current,
            "worker_id": worker_id,
            "lease_token": lease_token,
            "lease_until": lease_until,
        },
    ).mappings().first()
    t_claim = time.perf_counter()

    if row is None:
        if timings_out is not None:
            timings_out["jobs_ms"] = 0.0
            timings_out["lookup_probe_ms"] = 0.0
            timings_out["claim_sql_ms"] = (t_claim - t_start) * 1000.0
            timings_out["job_upd_ms"] = 0.0
        return None

    t_before_upd = time.perf_counter()
    if row["claimed_job_status"] == JobStatus.QUEUED.value:
        db.execute(
            update(Job)
            .where(Job.id == row["job_id"], Job.status == JobStatus.QUEUED.value)
            .values(status=JobStatus.RUNNING.value, started_at=current)
        )
    t_after_upd = time.perf_counter()

    task = ProcessingTask(
        id=row["id"],
        job_id=row["job_id"],
        task_type=row["task_type"],
        status=row["status"],
        job_shipment_id=row["job_shipment_id"],
        attempt_count=row["attempt_count"],
        available_at=row["available_at"],
        locked_by=row["locked_by"],
        lease_token=row["lease_token"],
        lease_until=row["lease_until"],
        heartbeat_at=row["heartbeat_at"],
        started_at=row["started_at"],
        completed_at=row["completed_at"],
        next_cursor=row["next_cursor"],
        pages_completed=row["pages_completed"],
        records_fetched=row["records_fetched"],
        last_page_fetched_at=row["last_page_fetched_at"],
        last_error=row["last_error"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        cursor_restart_count=row["cursor_restart_count"],
    )
    if timings_out is not None:
        timings_out["jobs_ms"] = 0.0
        timings_out["lookup_probe_ms"] = 0.0
        timings_out["claim_sql_ms"] = (t_claim - t_start) * 1000.0
        timings_out["job_upd_ms"] = (t_after_upd - t_before_upd) * 1000.0
    logger.info(
        "Task claimed task_id=%s job_id=%s task_type=%s worker_id=%s attempt=%s",
        task.id,
        task.job_id,
        task.task_type,
        worker_id,
        task.attempt_count,
    )
    return task


def claim_tasks_batch(
    db: Session,
    worker_id: str,
    *,
    limit: int = 16,
    max_validate_per_batch: int = 2,
    lease_seconds: float = 60.0,
    now: datetime | None = None,
    timings_out: dict[str, float] | None = None,
) -> list[ProcessingTask]:
    """Atomically claim up to ``limit`` eligible tasks with water-filling fair-share ordering.

    Uses ``ROW_NUMBER() OVER (PARTITION BY job_id ...)`` so fair-share balancing
    applies across every task in the batch (not just the first task), preserves
    ``lookup_batch`` priority and ``available_at``/``created_at`` ordering, caps
    in-memory ``address_validate_batch`` accumulation, and uses ``FOR UPDATE OF pt SKIP LOCKED``.
    """
    if limit <= 0:
        return []
    current = now or datetime.now(timezone.utc)
    t_start = time.perf_counter()
    lease_until = current + timedelta(seconds=lease_seconds)

    # Note: PostgreSQL does not allow FOR UPDATE directly with window functions in the
    # same SELECT block, so we rank eligible rows in a CTE and lock+update via SKIP LOCKED.
    batch_stmt = text(
        """
        WITH active_jobs AS (
            SELECT
                j.id AS job_id,
                j.status AS job_status,
                j.created_at AS job_created_at,
                COALESCE(r.running_cnt, 0) AS running_cnt
            FROM jobs j
            LEFT JOIN (
                SELECT job_id, COUNT(id) AS running_cnt
                FROM processing_tasks
                WHERE status = :running_status
                GROUP BY job_id
            ) r ON r.job_id = j.id
            WHERE j.status IN (:job_queued, :job_running)
        ),
        ranked AS (
            SELECT
                pt.id,
                aj.job_status,
                aj.running_cnt
                    + ROW_NUMBER() OVER (
                        PARTITION BY pt.job_id
                        ORDER BY
                            CASE WHEN pt.task_type = :lookup_batch THEN 0 ELSE 1 END ASC,
                            pt.available_at ASC,
                            pt.created_at ASC,
                            pt.id ASC
                    ) - 1 AS fair_rank,
                aj.job_created_at,
                CASE WHEN pt.task_type = :lookup_batch THEN 0 ELSE 1 END AS type_rank,
                pt.available_at,
                pt.created_at,
                pt.task_type,
                CASE
                    WHEN pt.task_type = :validate_batch THEN
                        ROW_NUMBER() OVER (
                            PARTITION BY pt.task_type
                            ORDER BY pt.available_at ASC, pt.created_at ASC, pt.id ASC
                        )
                    ELSE 0
                END AS validate_rn
            FROM processing_tasks pt
            JOIN active_jobs aj ON aj.job_id = pt.job_id
            WHERE pt.status IN (:task_queued, :task_retry_wait)
              AND pt.available_at <= :now
        ),
        locked AS (
            SELECT pt.id, r.job_status, r.fair_rank, r.job_created_at, r.type_rank, r.available_at, r.created_at
            FROM processing_tasks pt
            JOIN ranked r ON r.id = pt.id
            WHERE pt.status IN (:task_queued, :task_retry_wait)
              AND pt.available_at <= :now
              AND (r.task_type != :validate_batch OR r.validate_rn <= :max_validate)
            ORDER BY
                r.fair_rank ASC,
                r.job_created_at ASC,
                r.type_rank ASC,
                r.available_at ASC,
                r.created_at ASC
            FOR UPDATE OF pt SKIP LOCKED
            LIMIT :batch_limit
        )
        UPDATE processing_tasks pt
        SET
            status = :running_status,
            locked_by = :worker_id,
            lease_token = gen_random_uuid(),
            lease_until = :lease_until,
            heartbeat_at = :now,
            started_at = COALESCE(pt.started_at, :now),
            attempt_count = pt.attempt_count + 1,
            updated_at = :now
        FROM locked l
        WHERE pt.id = l.id
        RETURNING
            pt.id,
            pt.job_id,
            pt.task_type,
            pt.status,
            pt.job_shipment_id,
            pt.attempt_count,
            pt.available_at,
            pt.locked_by,
            pt.lease_token,
            pt.lease_until,
            pt.heartbeat_at,
            pt.started_at,
            pt.completed_at,
            pt.next_cursor,
            pt.pages_completed,
            pt.records_fetched,
            pt.last_page_fetched_at,
            pt.last_error,
            pt.created_at,
            pt.updated_at,
            pt.cursor_restart_count,
            l.job_status AS claimed_job_status
        """
    )

    rows = db.execute(
        batch_stmt,
        {
            "running_status": TaskStatus.RUNNING.value,
            "job_queued": JobStatus.QUEUED.value,
            "job_running": JobStatus.RUNNING.value,
            "task_queued": TaskStatus.QUEUED.value,
            "task_retry_wait": TaskStatus.RETRY_WAIT.value,
            "lookup_batch": TaskType.LOOKUP_BATCH.value,
            "validate_batch": TaskType.ADDRESS_VALIDATE_BATCH.value,
            "max_validate": max_validate_per_batch,
            "now": current,
            "worker_id": worker_id,
            "lease_until": lease_until,
            "batch_limit": limit,
        },
    ).mappings().all()
    t_claim = time.perf_counter()

    if not rows:
        if timings_out is not None:
            timings_out["claim_sql_ms"] = (t_claim - t_start) * 1000.0
            timings_out["job_upd_ms"] = 0.0
        return []

    t_before_upd = time.perf_counter()
    queued_job_ids = {
        r["job_id"] for r in rows if r["claimed_job_status"] == JobStatus.QUEUED.value
    }
    if queued_job_ids:
        db.execute(
            update(Job)
            .where(Job.id.in_(queued_job_ids), Job.status == JobStatus.QUEUED.value)
            .values(status=JobStatus.RUNNING.value, started_at=current)
        )
    t_after_upd = time.perf_counter()

    tasks = [
        ProcessingTask(
            id=r["id"],
            job_id=r["job_id"],
            task_type=r["task_type"],
            status=r["status"],
            job_shipment_id=r["job_shipment_id"],
            attempt_count=r["attempt_count"],
            available_at=r["available_at"],
            locked_by=r["locked_by"],
            lease_token=r["lease_token"],
            lease_until=r["lease_until"],
            heartbeat_at=r["heartbeat_at"],
            started_at=r["started_at"],
            completed_at=r["completed_at"],
            next_cursor=r["next_cursor"],
            pages_completed=r["pages_completed"],
            records_fetched=r["records_fetched"],
            last_page_fetched_at=r["last_page_fetched_at"],
            last_error=r["last_error"],
            created_at=r["created_at"],
            updated_at=r["updated_at"],
            cursor_restart_count=r["cursor_restart_count"],
        )
        for r in rows
    ]
    if timings_out is not None:
        timings_out["claim_sql_ms"] = (t_claim - t_start) * 1000.0
        timings_out["job_upd_ms"] = (t_after_upd - t_before_upd) * 1000.0
    return tasks


def release_unstarted_leases(
    db: Session,
    leases: Sequence[tuple[uuid.UUID, uuid.UUID]],
    *,
    now: datetime | None = None,
) -> int:
    """Release in-memory queued tasks back to ``queued`` on graceful shutdown.

    Only releases rows whose ``lease_token`` still matches and ``status = 'running'``,
    decrementing ``attempt_count`` (clamped at 0) because the task never executed.
    """
    if not leases:
        return 0
    current = now or datetime.now(timezone.utc)
    released = 0
    for task_id, lease_token in leases:
        res = db.execute(
            update(ProcessingTask)
            .where(
                ProcessingTask.id == task_id,
                ProcessingTask.lease_token == lease_token,
                ProcessingTask.status == TaskStatus.RUNNING.value,
            )
            .values(
                status=TaskStatus.QUEUED.value,
                locked_by=None,
                lease_token=None,
                lease_until=None,
                heartbeat_at=None,
                attempt_count=func.greatest(ProcessingTask.attempt_count - 1, 0),
                updated_at=current,
            )
        )
        released += int(res.rowcount or 0)
    return released


def heartbeat_task(
    db: Session,
    task_id: uuid.UUID,
    lease_token: uuid.UUID,
    *,
    lease_seconds: float = 60.0,
    now: datetime | None = None,
) -> bool:
    """Renew a running task's lease only if lease_token still matches."""
    current = now or datetime.now(timezone.utc)
    res = db.execute(
        update(ProcessingTask)
        .where(
            ProcessingTask.id == task_id,
            ProcessingTask.lease_token == lease_token,
            ProcessingTask.status == TaskStatus.RUNNING.value,
        )
        .values(
            heartbeat_at=current,
            lease_until=current + timedelta(seconds=lease_seconds),
            updated_at=current,
        )
    )
    return int(res.rowcount or 0) > 0


def complete_task(
    db: Session,
    task_id: uuid.UUID,
    lease_token: uuid.UUID,
    *,
    now: datetime | None = None,
) -> bool:
    """Mark a task completed using lease-token fencing."""
    current = now or datetime.now(timezone.utc)
    res = db.execute(
        update(ProcessingTask)
        .where(
            ProcessingTask.id == task_id,
            ProcessingTask.lease_token == lease_token,
            ProcessingTask.status == TaskStatus.RUNNING.value,
        )
        .values(
            status=TaskStatus.COMPLETED.value,
            completed_at=current,
            locked_by=None,
            lease_token=None,
            lease_until=None,
            updated_at=current,
        )
    )
    return int(res.rowcount or 0) > 0


def reschedule_task(
    db: Session,
    task_id: uuid.UUID,
    lease_token: uuid.UUID,
    *,
    available_at: datetime,
    last_error: str | None = None,
    reset_cursor: bool = False,
    refund_attempt: bool = False,
    now: datetime | None = None,
) -> bool:
    """Return a running task to retry_wait using lease-token fencing."""
    current = now or datetime.now(timezone.utc)
    values: dict = {
        "status": TaskStatus.RETRY_WAIT.value,
        "available_at": available_at,
        "locked_by": None,
        "lease_token": None,
        "lease_until": None,
        "updated_at": current,
    }
    if last_error is not None:
        values["last_error"] = last_error
    if reset_cursor:
        values["next_cursor"] = None
        values["pages_completed"] = 0
        values["records_fetched"] = 0
        values["last_page_fetched_at"] = None
    if refund_attempt:
        values["attempt_count"] = func.greatest(0, ProcessingTask.attempt_count - 1)

    res = db.execute(
        update(ProcessingTask)
        .where(
            ProcessingTask.id == task_id,
            ProcessingTask.lease_token == lease_token,
            ProcessingTask.status == TaskStatus.RUNNING.value,
        )
        .values(**values)
    )
    return int(res.rowcount or 0) > 0


def fail_task(
    db: Session,
    task_id: uuid.UUID,
    lease_token: uuid.UUID,
    *,
    last_error: str,
    now: datetime | None = None,
) -> bool:
    """Permanently fail a running task using lease-token fencing."""
    current = now or datetime.now(timezone.utc)
    res = db.execute(
        update(ProcessingTask)
        .where(
            ProcessingTask.id == task_id,
            ProcessingTask.lease_token == lease_token,
            ProcessingTask.status == TaskStatus.RUNNING.value,
        )
        .values(
            status=TaskStatus.FAILED.value,
            last_error=last_error,
            completed_at=current,
            locked_by=None,
            lease_token=None,
            lease_until=None,
            updated_at=current,
        )
    )
    return int(res.rowcount or 0) > 0


def reclaim_expired_leases(
    db: Session,
    *,
    max_attempts: int = 5,
    now: datetime | None = None,
) -> int:
    """Reclaim running tasks whose lease_until has expired."""
    current = now or datetime.now(timezone.utc)
    expired = db.scalars(
        select(ProcessingTask)
        .where(
            ProcessingTask.status == TaskStatus.RUNNING.value,
            ProcessingTask.lease_until < current,
        )
        .with_for_update(skip_locked=True)
    ).all()

    reclaimed = 0
    terminal_events_by_job: dict[uuid.UUID, list[uuid.UUID]] = {}
    for task in expired:
        reclaimed += 1
        if task.attempt_count >= max_attempts:
            task.status = TaskStatus.FAILED.value
            task.last_error = "lease_expired_max_attempts"
            task.completed_at = current
            if (
                task.task_type == TaskType.EVENTS_PAGE.value
                and task.job_shipment_id is not None
            ):
                terminal_events_by_job.setdefault(task.job_id, []).append(
                    task.job_shipment_id
                )
        else:
            task.status = TaskStatus.RETRY_WAIT.value
            task.available_at = current
            task.last_error = "lease_expired_reclaimed"
        task.locked_by = None
        task.lease_token = None
        task.lease_until = None
        task.updated_at = current
        logger.warning(
            "Lease expired and task reclaimed task_id=%s job_id=%s task_type=%s new_status=%s",
            task.id,
            task.job_id,
            task.task_type,
            task.status,
        )

    db.flush()

    if terminal_events_by_job:
        from app.models import ProcessingStatus
        from app.services.job_finalization import finalize_job_state

        for job_id, js_ids in terminal_events_by_job.items():
            db.execute(
                update(JobShipment)
                .where(
                    JobShipment.job_id == job_id,
                    JobShipment.id.in_(js_ids),
                    JobShipment.overall_status != ProcessingStatus.OK.value,
                )
                .values(
                    events_status=EnrichmentStepStatus.FAILED.value,
                    overall_status=ProcessingStatus.FAILED.value,
                    updated_at=current,
                )
            )
            finalize_job_state(
                db,
                job_id,
                job_shipment_ids=js_ids,
                check_completion=True,
                update_job_counters=True,
            )

    return reclaimed
