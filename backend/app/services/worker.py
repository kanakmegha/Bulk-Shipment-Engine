"""Asynchronous PostgreSQL-backed enrichment worker pool (Phase 6B).

Integrates Phase 5A–5D services with Phase 6A's ``ParceloRateLimiter``,
``task_scheduler``, and ``job_finalization``.

Key concurrency & reliability guarantees:
- All synchronous SQLAlchemy operations run in worker threads via
  ``asyncio.to_thread()``, creating and closing each ``Session`` within the
  same thread so Uvicorn's asyncio event loop is never starved.
- Active lease heartbeat renews the running task's lease every
  ``lease_seconds / 3`` in a separate session and aborts processing if lease
  ownership is lost.
- Strict lease-token fencing: task completion, rescheduling, failure, and
  downstream task updates check the fenced ``complete_task`` /
  ``reschedule_task`` / ``fail_task`` return value and roll back on stale
  leases.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import random
import time
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from sqlalchemy import String, Text, column, select, update, values
from sqlalchemy.dialects.postgresql import UUID as PgUUID
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.database.session import SessionLocal
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    EnrichmentStepStatus,
    JobShipment,
    LookupStatus,
    ProcessingStatus,
    ProcessingTask,
    ProcessingTaskItem,
    Shipment,
    TaskItemStatus,
    TaskStatus,
    TaskType,
)
from app.services.address_validation import (
    AddressItemOutcome,
    execute_address_validation_batch,
)
from app.services.batch_lookup import LookupItemOutcome, execute_batch_lookup
from app.services.event_pagination import (
    FetchedEventsPage,
    _refresh_shipment_event_aggregates,
    execute_events_page,
    fetch_events_page,
    persist_events_page,
)
from app.services.job_finalization import finalize_job_state, recover_completed_jobs
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import (
    ParceloCursorExpiredError,
    ParceloError,
    ParceloKeyLockedError,
    ParceloNotFoundError,
    ParceloRateLimitError,
)
from app.services.rate_limiter import (
    LocalParceloRateLimiter,
    ParceloRateLimiter,
    reconcile_rate_limit_config,
)
from app.services.task_scheduler import (
    claim_next_task,
    claim_tasks_batch,
    complete_task,
    fail_task,
    heartbeat_task,
    reclaim_expired_leases,
    reconcile_unscheduled_address_validations,
    release_unstarted_leases,
    reschedule_task,
    schedule_address_validation_tasks_for_job,
    schedule_events_tasks_for_job,
)

logger = logging.getLogger(__name__)

_TRANSIENT_PG_SQLSTATES = frozenset(
    {
        "40001",  # serialization_failure
        "40P01",  # deadlock_detected
        "53300",  # too_many_connections
        "57P01",  # admin_shutdown
        "57P02",  # crash_shutdown
        "57P03",  # cannot_connect_now
    }
)


class LeaseLostError(Exception):
    """Raised when a worker detects its task lease was reclaimed by another worker."""


@dataclass
class TaskTimings:
    """Separate phase timings (in milliseconds) for a single task execution."""

    claim_ms: float = 0.0
    rate_limit_ms: float = 0.0
    http_ms: float = 0.0
    parse_ms: float = 0.0
    db_persist_ms: float = 0.0
    total_ms: float = 0.0
    heartbeat_count: int = 0
    reservation_denials: int = 0
    reservation_wait_ms: float = 0.0
    reschedule_reason: str | None = None


def is_transient_db_error(exc: BaseException) -> bool:
    """Classify transient database connection, deadlock, and serialization errors."""
    if isinstance(exc, (OperationalError, InterfaceError)):
        return True
    if isinstance(exc, DBAPIError):
        if getattr(exc, "connection_invalidated", False):
            return True
        orig = getattr(exc, "orig", None)
        sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
        if isinstance(sqlstate, str) and (
            sqlstate in _TRANSIENT_PG_SQLSTATES or sqlstate.startswith("08")
        ):
            return True
    return False


def compute_backoff_seconds(
    attempt: int,
    *,
    base_seconds: float = 1.0,
    max_seconds: float = 30.0,
    jitter: bool = True,
) -> float:
    """Compute bounded exponential backoff with optional jitter."""
    delay = min(max_seconds, base_seconds * (2 ** max(0, attempt - 1)))
    if jitter:
        delay = delay * (0.75 + random.random() * 0.5)
    return delay


def _bucket_for_task_type(task_type: str) -> str:
    if task_type == TaskType.ADDRESS_VALIDATE_BATCH.value:
        return "validate"
    return "core"


@dataclass(frozen=True, slots=True)
class DispatchedTask:
    """In-memory handle for a durably leased task claimed by the dispatcher."""

    task_id: uuid.UUID
    job_id: uuid.UUID
    task_type: str
    lease_token: uuid.UUID
    attempt: int
    job_shipment_id: uuid.UUID | None
    next_cursor: str | None
    last_page_fetched_at: datetime | None
    preloaded_shipment_id: uuid.UUID | None
    preloaded_parcelo_id: str | None
    lease_until: datetime | None
    enqueued_at: float


@dataclass(frozen=True, slots=True)
class PendingEventPagePersist:
    """Completed HTTP events-page response queued for bounded durable persistence."""

    dispatched: DispatchedTask
    fetched: FetchedEventsPage
    enqueued_at: float
    rate_limit_ms: float


class EnrichmentWorker:
    """Executes individual claimed ProcessingTasks using Phase 5 services + Phase 6A limiter."""

    def __init__(
        self,
        session_factory: Callable[[], Session],
        client: ParceloClient,
        limiter: ParceloRateLimiter,
        *,
        worker_id: str,
        lease_seconds: float = 60.0,
        heartbeat_interval_seconds: float | None = None,
        max_attempts: int = 5,
        cursor_max_age_seconds: float | None = None,
        cursor_max_restarts: int | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        settings = get_settings()
        self._session_factory = session_factory
        self._client = client
        self._limiter = limiter
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self.heartbeat_interval_seconds = (
            heartbeat_interval_seconds
            if heartbeat_interval_seconds is not None
            else max(1.0, lease_seconds / 3.0)
        )
        self.max_attempts = max_attempts
        self.cursor_max_age_seconds = (
            cursor_max_age_seconds
            if cursor_max_age_seconds is not None
            else settings.event_cursor_max_age_seconds
        )
        self.cursor_max_restarts = (
            cursor_max_restarts
            if cursor_max_restarts is not None
            else settings.event_cursor_max_restarts
        )
        self._clock = clock
        self.last_timings: TaskTimings | None = None

    def _now(self) -> datetime:
        return self._clock() if self._clock is not None else datetime.now(timezone.utc)

    async def _heartbeat_loop(
        self,
        task_id: uuid.UUID,
        lease_token: uuid.UUID,
        lease_lost: asyncio.Event,
        timings: TaskTimings,
    ) -> None:
        """Periodically renew the task lease in a separate thread & SQLAlchemy session."""
        def _do_heartbeat() -> bool:
            with self._session_factory() as db:
                ok = heartbeat_task(
                    db,
                    task_id,
                    lease_token,
                    lease_seconds=self.lease_seconds,
                    now=self._now(),
                )
                db.commit()
                return ok

        while not lease_lost.is_set():
            await asyncio.sleep(self.heartbeat_interval_seconds)
            try:
                renewed = await asyncio.to_thread(_do_heartbeat)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Heartbeat error task_id=%s worker_id=%s", task_id, self.worker_id
                )
                continue

            if renewed:
                timings.heartbeat_count += 1
                logger.debug(
                    "Lease renewed task_id=%s worker_id=%s count=%s",
                    task_id,
                    self.worker_id,
                    timings.heartbeat_count,
                )
            else:
                logger.warning(
                    "Lease ownership lost during heartbeat task_id=%s worker_id=%s",
                    task_id,
                    self.worker_id,
                )
                lease_lost.set()
                return

    async def run_once(self) -> bool:
        """Claim and execute at most one eligible task. Returns True if a task was claimed."""
        total_start = time.perf_counter()
        timings = TaskTimings()

        t_dispatch = time.perf_counter()

        def _claim() -> tuple[uuid.UUID, uuid.UUID, str, uuid.UUID, int, uuid.UUID | None, str | None, datetime | None, uuid.UUID | None, str | None] | None:
            t_thread_start = time.perf_counter()
            ct: dict[str, float] = {}
            with self._session_factory() as db:
                t_checkout = time.perf_counter()
                task = claim_next_task(
                    db,
                    self.worker_id,
                    lease_seconds=self.lease_seconds,
                    now=self._now(),
                    timings_out=ct,
                )
                if task is None:
                    t_end = time.perf_counter()
                    logger.info(
                        "ClaimTrace claimed=False type=none thread_wait_ms=%.2f checkout_ms=%.2f "
                        "jobs_ms=%.2f lookup_probe_ms=%.2f claim_sql_ms=%.2f job_upd_ms=%.2f "
                        "preload_ms=0.00 commit_ms=0.00 total_ms=%.2f",
                        (t_thread_start - t_dispatch) * 1000.0,
                        (t_checkout - t_thread_start) * 1000.0,
                        ct.get("jobs_ms", 0.0),
                        ct.get("lookup_probe_ms", 0.0),
                        ct.get("claim_sql_ms", 0.0),
                        ct.get("job_upd_ms", 0.0),
                        (t_end - t_dispatch) * 1000.0,
                    )
                    return None
                assert task.lease_token is not None
                t_before_preload = time.perf_counter()
                preloaded_shipment_id: uuid.UUID | None = None
                preloaded_parcelo_id: str | None = None
                if (
                    task.task_type == TaskType.EVENTS_PAGE.value
                    and task.job_shipment_id is not None
                ):
                    target = db.execute(
                        select(Shipment.id, Shipment.parcelo_shipment_id)
                        .join(JobShipment, JobShipment.shipment_id == Shipment.id)
                        .where(JobShipment.id == task.job_shipment_id)
                    ).first()
                    if target is not None:
                        preloaded_shipment_id = target[0]
                        preloaded_parcelo_id = target[1]
                t_after_preload = time.perf_counter()
                info = (
                    task.id,
                    task.job_id,
                    task.task_type,
                    task.lease_token,
                    task.attempt_count,
                    task.job_shipment_id,
                    task.next_cursor,
                    task.last_page_fetched_at,
                    preloaded_shipment_id,
                    preloaded_parcelo_id,
                )
                db.commit()
                t_commit = time.perf_counter()
                logger.info(
                    "ClaimTrace claimed=True type=%s thread_wait_ms=%.2f checkout_ms=%.2f "
                    "jobs_ms=%.2f lookup_probe_ms=%.2f claim_sql_ms=%.2f job_upd_ms=%.2f "
                    "preload_ms=%.2f commit_ms=%.2f total_ms=%.2f",
                    task.task_type,
                    (t_thread_start - t_dispatch) * 1000.0,
                    (t_checkout - t_thread_start) * 1000.0,
                    ct.get("jobs_ms", 0.0),
                    ct.get("lookup_probe_ms", 0.0),
                    ct.get("claim_sql_ms", 0.0),
                    ct.get("job_upd_ms", 0.0),
                    (t_after_preload - t_before_preload) * 1000.0,
                    (t_commit - t_after_preload) * 1000.0,
                    (t_commit - t_dispatch) * 1000.0,
                )
                return info

        t0 = t_dispatch
        claimed = await asyncio.to_thread(_claim)
        timings.claim_ms = (time.perf_counter() - t0) * 1000.0
        if claimed is None:
            return False

        (
            task_id,
            job_id,
            task_type,
            lease_token,
            attempt,
            job_shipment_id,
            next_cursor,
            last_page_fetched_at,
            preloaded_shipment_id,
            preloaded_parcelo_id,
        ) = claimed
        await self._execute_claimed(
            task_id=task_id,
            job_id=job_id,
            task_type=task_type,
            lease_token=lease_token,
            attempt=attempt,
            job_shipment_id=job_shipment_id,
            next_cursor=next_cursor,
            last_page_fetched_at=last_page_fetched_at,
            preloaded_shipment_id=preloaded_shipment_id,
            preloaded_parcelo_id=preloaded_parcelo_id,
            total_start=total_start,
            timings=timings,
        )
        return True

    async def execute_dispatched(
        self,
        dispatched: DispatchedTask,
        *,
        lease_safety_margin_seconds: float = 5.0,
    ) -> bool:
        """Execute a task claimed by the in-memory dispatcher after verifying lease freshness."""
        total_start = time.perf_counter()
        timings = TaskTimings()
        timings.claim_ms = (total_start - dispatched.enqueued_at) * 1000.0
        now = self._now()
        if (
            dispatched.lease_until is not None
            and now >= dispatched.lease_until - timedelta(seconds=lease_safety_margin_seconds)
        ):
            logger.warning(
                "Dropping stale dispatched task_id=%s type=%s lease_until=%s now=%s",
                dispatched.task_id,
                dispatched.task_type,
                dispatched.lease_until,
                now,
            )
            return False
        await self._execute_claimed(
            task_id=dispatched.task_id,
            job_id=dispatched.job_id,
            task_type=dispatched.task_type,
            lease_token=dispatched.lease_token,
            attempt=dispatched.attempt,
            job_shipment_id=dispatched.job_shipment_id,
            next_cursor=dispatched.next_cursor,
            last_page_fetched_at=dispatched.last_page_fetched_at,
            preloaded_shipment_id=dispatched.preloaded_shipment_id,
            preloaded_parcelo_id=dispatched.preloaded_parcelo_id,
            total_start=total_start,
            timings=timings,
        )
        return True

    async def _execute_claimed(
        self,
        *,
        task_id: uuid.UUID,
        job_id: uuid.UUID,
        task_type: str,
        lease_token: uuid.UUID,
        attempt: int,
        job_shipment_id: uuid.UUID | None,
        next_cursor: str | None,
        last_page_fetched_at: datetime | None,
        preloaded_shipment_id: uuid.UUID | None,
        preloaded_parcelo_id: str | None,
        total_start: float,
        timings: TaskTimings,
    ) -> None:
        bucket = _bucket_for_task_type(task_type)

        # EVENTS_PAGE and ADDRESS_VALIDATE_BATCH acquire/release reservations
        # immediately before HTTP dispatch (after DB reads) to avoid holding
        # reservations or bunching requests across DB latency.
        reservation_id: uuid.UUID | None = None
        if task_type not in (
            TaskType.EVENTS_PAGE.value,
            TaskType.ADDRESS_VALIDATE_BATCH.value,
        ):
            rl_start = time.perf_counter()
            acq = await asyncio.to_thread(
                self._limiter.try_acquire, bucket, endpoint=task_type
            )
            timings.rate_limit_ms = (time.perf_counter() - rl_start) * 1000.0

            if not acq.acquired or acq.reservation_id is None:
                logger.info(
                    "Reservation denied task_id=%s bucket=%s reason=%s wait_s=%.2f",
                    task_id,
                    bucket,
                    acq.reason,
                    acq.wait_seconds,
                )

                def _reschedule_denied() -> None:
                    with self._session_factory() as db:
                        reschedule_task(
                            db,
                            task_id,
                            lease_token,
                            available_at=self._now()
                            + timedelta(seconds=max(0.05, acq.wait_seconds)),
                            refund_attempt=True,
                            now=self._now(),
                        )
                        db.commit()

                await asyncio.to_thread(_reschedule_denied)
                timings.total_ms = (time.perf_counter() - total_start) * 1000.0
                self.last_timings = timings
                return True

            reservation_id = acq.reservation_id
            logger.info(
                "Reservation acquired task_id=%s bucket=%s reservation_id=%s worker_id=%s",
                task_id,
                bucket,
                reservation_id,
                self.worker_id,
            )

        lease_lost = asyncio.Event()
        hb_task = asyncio.create_task(
            self._heartbeat_loop(task_id, lease_token, lease_lost, timings),
            name=f"hb-{task_id}",
        )

        try:
            if task_type == TaskType.LOOKUP_BATCH.value:
                await self._handle_lookup_batch(
                    task_id, job_id, lease_token, attempt, lease_lost, timings
                )
            elif task_type == TaskType.EVENTS_PAGE.value:
                assert job_shipment_id is not None
                await self._handle_events_page(
                    task_id,
                    job_id,
                    job_shipment_id,
                    lease_token,
                    attempt,
                    next_cursor,
                    last_page_fetched_at,
                    lease_lost,
                    timings,
                    canonical_shipment_id=preloaded_shipment_id,
                    parcelo_shipment_id=preloaded_parcelo_id,
                )
            elif task_type == TaskType.ADDRESS_VALIDATE_BATCH.value:
                await self._handle_address_validate_batch(
                    task_id, job_id, lease_token, attempt, lease_lost, timings
                )
            else:
                def _fail_unknown() -> None:
                    with self._session_factory() as db:
                        fail_task(
                            db,
                            task_id,
                            lease_token,
                            last_error=f"unknown_task_type:{task_type}",
                            now=self._now(),
                        )
                        db.commit()

                await asyncio.to_thread(_fail_unknown)
        except LeaseLostError:
            logger.warning(
                "Aborted task after lease loss task_id=%s job_id=%s worker_id=%s",
                task_id,
                job_id,
                self.worker_id,
            )
        except ParceloError as exc:
            await asyncio.to_thread(
                self._handle_parcelo_error,
                task_id=task_id,
                job_id=job_id,
                task_type=task_type,
                bucket=bucket,
                lease_token=lease_token,
                attempt=attempt,
                exc=exc,
            )
        except Exception as exc:
            if is_transient_db_error(exc) and attempt < self.max_attempts:
                delay = compute_backoff_seconds(attempt)
                logger.warning(
                    "Transient DB error task_id=%s job_id=%s attempt=%s retry_in=%.2fs: %s",
                    task_id,
                    job_id,
                    attempt,
                    delay,
                    exc,
                )

                def _reschedule_db_err() -> None:
                    with self._session_factory() as db:
                        reschedule_task(
                            db,
                            task_id,
                            lease_token,
                            available_at=self._now() + timedelta(seconds=delay),
                            last_error=f"transient_db_error:{type(exc).__name__}",
                            now=self._now(),
                        )
                        db.commit()

                await asyncio.to_thread(_reschedule_db_err)
            else:
                logger.exception(
                    "Unexpected error executing task_id=%s job_id=%s task_type=%s",
                    task_id,
                    job_id,
                    task_type,
                )

                def _fail_unexpected() -> None:
                    now = self._now()
                    with self._session_factory() as db:
                        if not fail_task(
                            db,
                            task_id,
                            lease_token,
                            last_error=f"unexpected_error:{type(exc).__name__}:{exc}",
                            now=now,
                        ):
                            db.rollback()
                            return
                        if task_type == TaskType.EVENTS_PAGE.value:
                            ev_js_id = (
                                job_shipment_id
                                if job_shipment_id is not None
                                else db.scalar(
                                    select(ProcessingTask.job_shipment_id).where(
                                        ProcessingTask.id == task_id
                                    )
                                )
                            )
                            if ev_js_id is not None:
                                js_row = db.get(JobShipment, ev_js_id)
                                if js_row is not None and js_row.shipment_id is not None:
                                    _refresh_shipment_event_aggregates(
                                        db, js_row.shipment_id
                                    )
                                db.execute(
                                    update(JobShipment)
                                    .where(
                                        JobShipment.id == ev_js_id,
                                        JobShipment.events_status
                                        != EnrichmentStepStatus.COMPLETED.value,
                                        JobShipment.overall_status.in_(
                                            [
                                                ProcessingStatus.PENDING.value,
                                                ProcessingStatus.PROCESSING.value,
                                            ]
                                        ),
                                    )
                                    .values(
                                        events_status=EnrichmentStepStatus.FAILED.value,
                                        overall_status=ProcessingStatus.FAILED.value,
                                        updated_at=now,
                                    )
                                )
                                finalize_job_state(
                                    db,
                                    job_id,
                                    job_shipment_ids=[ev_js_id],
                                    check_completion=True,
                                )
                        db.commit()

                await asyncio.to_thread(_fail_unexpected)
        finally:
            hb_task.cancel()
            try:
                await hb_task
            except asyncio.CancelledError:
                pass
            if reservation_id is not None:
                await asyncio.to_thread(self._limiter.release_reservation, reservation_id)
            timings.total_ms = (time.perf_counter() - total_start) * 1000.0
            self.last_timings = timings
            logger.info(
                "Task finished task_id=%s type=%s claim_ms=%.1f rate_limit_ms=%.1f "
                "http_ms=%.1f db_persist_ms=%.1f heartbeats=%s reservation_denials=%s "
                "reservation_wait_ms=%.1f reschedule_reason=%s total_ms=%.1f",
                task_id,
                task_type,
                timings.claim_ms,
                timings.rate_limit_ms,
                timings.http_ms,
                timings.db_persist_ms,
                timings.heartbeat_count,
                timings.reservation_denials,
                timings.reservation_wait_ms,
                timings.reschedule_reason or "none",
                timings.total_ms,
            )

        return True

    async def _handle_lookup_batch(
        self,
        task_id: uuid.UUID,
        job_id: uuid.UUID,
        lease_token: uuid.UUID,
        attempt: int,
        lease_lost: asyncio.Event,
        timings: TaskTimings,
    ) -> None:
        def _load_pending_items() -> tuple[list[uuid.UUID], list[uuid.UUID]]:
            with self._session_factory() as db:
                all_js_ids = [
                    js_id
                    for js_id in db.scalars(
                        select(ProcessingTaskItem.job_shipment_id)
                        .where(
                            ProcessingTaskItem.task_id == task_id,
                            ProcessingTaskItem.job_shipment_id.is_not(None),
                        )
                        .order_by(ProcessingTaskItem.item_index.asc())
                    ).all()
                    if js_id is not None
                ]
                items = db.scalars(
                    select(ProcessingTaskItem)
                    .join(
                        JobShipment,
                        ProcessingTaskItem.job_shipment_id == JobShipment.id,
                    )
                    .where(
                        ProcessingTaskItem.task_id == task_id,
                        ProcessingTaskItem.status.in_(
                            [TaskItemStatus.PENDING.value, TaskItemStatus.RETRYABLE.value]
                        ),
                        ProcessingTaskItem.job_shipment_id.is_not(None),
                        JobShipment.lookup_status == LookupStatus.PENDING.value,
                    )
                    .order_by(ProcessingTaskItem.item_index.asc())
                ).all()
                pending_js_ids = [
                    i.job_shipment_id for i in items if i.job_shipment_id is not None
                ]
                return all_js_ids, pending_js_ids

        all_js_ids, js_ids = await asyncio.to_thread(_load_pending_items)

        if lease_lost.is_set():
            raise LeaseLostError(f"Lease lost before lookup_batch HTTP call for {task_id}")

        if not js_ids:
            def _complete_already_looked_up() -> bool:
                with self._session_factory() as db:
                    if not complete_task(db, task_id, lease_token, now=self._now()):
                        db.rollback()
                        return False
                    schedule_events_tasks_for_job(db, job_id, job_shipment_ids=all_js_ids)
                    schedule_address_validation_tasks_for_job(
                        db, job_id, job_shipment_ids=all_js_ids
                    )
                    finalize_job_state(
                        db, job_id, job_shipment_ids=all_js_ids, check_completion=True
                    )
                    db.commit()
                    return True

            t_db = time.perf_counter()
            ok = await asyncio.to_thread(_complete_already_looked_up)
            timings.db_persist_ms += (time.perf_counter() - t_db) * 1000.0
            if not ok:
                raise LeaseLostError(f"Lease lost completing lookup_batch {task_id}")
            return

        t_http = time.perf_counter()
        result = await execute_batch_lookup(
            self._session_factory,
            self._client,
            js_ids,
            task_id=task_id,
            attempt_number=attempt,
        )
        timings.http_ms = (time.perf_counter() - t_http) * 1000.0

        if lease_lost.is_set():
            raise LeaseLostError(f"Lease lost after lookup_batch HTTP call for {task_id}")

        def _persist_and_finish() -> bool:
            with self._session_factory() as db:
                if result.retryable_count > 0 and attempt < self.max_attempts:
                    delay = compute_backoff_seconds(attempt)
                    owned = reschedule_task(
                        db,
                        task_id,
                        lease_token,
                        available_at=self._now() + timedelta(seconds=delay),
                        last_error="partial_batch_retryable",
                        now=self._now(),
                    )
                else:
                    owned = complete_task(db, task_id, lease_token, now=self._now())

                if not owned:
                    db.rollback()
                    return False

                if result.items:
                    outcome_map = {
                        LookupItemOutcome.FOUND: TaskItemStatus.COMPLETED.value,
                        LookupItemOutcome.NOT_FOUND: TaskItemStatus.NOT_FOUND.value,
                        LookupItemOutcome.INVALID: TaskItemStatus.FAILED.value,
                        LookupItemOutcome.RETRYABLE: TaskItemStatus.RETRYABLE.value,
                    }
                    item_rows = [
                        (
                            item_res.job_shipment_id,
                            outcome_map[item_res.outcome],
                            item_res.error,
                            item_res.parcelo_shipment_id,
                        )
                        for item_res in result.items
                    ]
                    v = values(
                        column("js_id", PgUUID(as_uuid=True)),
                        column("status", String),
                        column("error", Text),
                        column("result_ref", String),
                        name="item_updates",
                    ).data(item_rows)
                    db.execute(
                        update(ProcessingTaskItem)
                        .where(
                            ProcessingTaskItem.task_id == task_id,
                            ProcessingTaskItem.job_shipment_id == v.c.js_id,
                        )
                        .values(
                            status=v.c.status,
                            error=v.c.error,
                            result_reference=v.c.result_ref,
                        )
                    )

                affected_ids = [item.job_shipment_id for item in result.items]
                schedule_events_tasks_for_job(db, job_id, job_shipment_ids=affected_ids)
                schedule_address_validation_tasks_for_job(
                    db, job_id, job_shipment_ids=affected_ids
                )
                if result.terminal_rows_transitioned > 0:
                    finalize_job_state(
                        db,
                        job_id,
                        job_shipment_ids=affected_ids,
                        check_completion=True,
                    )
                db.commit()
                return True

        t_db = time.perf_counter()
        ok = await asyncio.to_thread(_persist_and_finish)
        timings.db_persist_ms += (time.perf_counter() - t_db) * 1000.0
        if not ok:
            raise LeaseLostError(f"Lease lost persisting lookup_batch {task_id}")

    async def _handle_events_page(
        self,
        task_id: uuid.UUID,
        job_id: uuid.UUID,
        job_shipment_id: uuid.UUID,
        lease_token: uuid.UUID,
        attempt: int,
        cursor: str | None,
        last_page_fetched_at: datetime | None,
        lease_lost: asyncio.Event,
        timings: TaskTimings,
        *,
        canonical_shipment_id: uuid.UUID | None = None,
        parcelo_shipment_id: str | None = None,
    ) -> None:
        def _reset_pagination_state() -> bool:
            """Reset pagination cursor/counters without touching cursor_restart_count."""
            with self._session_factory() as db:
                res = db.execute(
                    update(ProcessingTask)
                    .where(
                        ProcessingTask.id == task_id,
                        ProcessingTask.lease_token == lease_token,
                        ProcessingTask.status == TaskStatus.RUNNING.value,
                    )
                    .values(
                        next_cursor=None,
                        pages_completed=0,
                        records_fetched=0,
                        last_page_fetched_at=None,
                        updated_at=self._now(),
                    )
                )
                if int(res.rowcount or 0) == 0:
                    db.rollback()
                    return False
                db.commit()
                return True

        def _atomic_cursor_restart_or_fail() -> str:
            """Atomically increment cursor_restart_count and reset cursor if under limit.

            Returns:
                - 'restarted': counter incremented & cursor reset under valid lease.
                - 'max_restarts': limit reached; task failed and job finalized.
                - 'lease_lost': lease token no longer owns this task (no mutation).
            """
            now = self._now()
            with self._session_factory() as db:
                new_count = db.scalar(
                    update(ProcessingTask)
                    .where(
                        ProcessingTask.id == task_id,
                        ProcessingTask.lease_token == lease_token,
                        ProcessingTask.status == TaskStatus.RUNNING.value,
                        ProcessingTask.cursor_restart_count < self.cursor_max_restarts,
                    )
                    .values(
                        next_cursor=None,
                        pages_completed=0,
                        records_fetched=0,
                        last_page_fetched_at=None,
                        cursor_restart_count=ProcessingTask.cursor_restart_count + 1,
                        updated_at=now,
                    )
                    .returning(ProcessingTask.cursor_restart_count)
                )
                if new_count is not None:
                    db.commit()
                    logger.warning(
                        "Cursor expired (restart %s/%s), resetting to page 1 task_id=%s",
                        new_count,
                        self.cursor_max_restarts,
                        task_id,
                    )
                    return "restarted"

                # Either lease was lost or cursor_restart_count >= cursor_max_restarts.
                if not fail_task(
                    db,
                    task_id,
                    lease_token,
                    last_error="cursor_expired_max_restarts",
                    now=now,
                ):
                    db.rollback()
                    return "lease_lost"

                js_row = db.get(JobShipment, job_shipment_id)
                if js_row is not None and js_row.shipment_id is not None:
                    _refresh_shipment_event_aggregates(db, js_row.shipment_id)
                db.execute(
                    update(JobShipment)
                    .where(
                        JobShipment.id == job_shipment_id,
                        JobShipment.events_status != EnrichmentStepStatus.COMPLETED.value,
                        JobShipment.overall_status.in_(
                            [
                                ProcessingStatus.PENDING.value,
                                ProcessingStatus.PROCESSING.value,
                            ]
                        ),
                    )
                    .values(
                        events_status=EnrichmentStepStatus.FAILED.value,
                        overall_status=ProcessingStatus.FAILED.value,
                        updated_at=now,
                    )
                )
                finalize_job_state(
                    db, job_id, job_shipment_ids=[job_shipment_id], check_completion=True
                )
                db.commit()
                logger.error(
                    "Exceeded max cursor_expired restarts (%s) task_id=%s",
                    self.cursor_max_restarts,
                    task_id,
                )
                return "max_restarts"

        resolved_shipment_id: uuid.UUID | None = canonical_shipment_id
        resolved_parcelo_id: str | None = parcelo_shipment_id

        while True:
            if lease_lost.is_set():
                raise LeaseLostError(
                    f"Lease lost before events_page HTTP call for {task_id}"
                )

            rl_start = time.perf_counter()
            acq = await asyncio.to_thread(
                self._limiter.try_acquire, "core", endpoint=TaskType.EVENTS_PAGE.value
            )
            timings.rate_limit_ms += (time.perf_counter() - rl_start) * 1000.0

            if not acq.acquired or acq.reservation_id is None:
                timings.reservation_denials += 1
                timings.reservation_wait_ms += acq.wait_seconds * 1000.0
                timings.reschedule_reason = acq.reason
                logger.info(
                    "Events reservation denied mid-pagination task_id=%s reason=%s wait_s=%.2f",
                    task_id,
                    acq.reason,
                    acq.wait_seconds,
                )

                def _reschedule_rl() -> bool:
                    with self._session_factory() as db:
                        ok = reschedule_task(
                            db,
                            task_id,
                            lease_token,
                            available_at=self._now()
                            + timedelta(seconds=max(0.05, acq.wait_seconds)),
                            refund_attempt=True,
                            now=self._now(),
                        )
                        if not ok:
                            db.rollback()
                            return False
                        db.commit()
                        return True

                if not await asyncio.to_thread(_reschedule_rl):
                    raise LeaseLostError(
                        f"Lease lost rescheduling events_page {task_id}"
                    )
                return

            page_reservation_id = acq.reservation_id
            page_now = self._now()
            page_slot_released = False

            async def _release_page_reservation() -> None:
                nonlocal page_slot_released
                if page_slot_released:
                    return
                page_slot_released = True
                try:
                    await asyncio.to_thread(
                        self._limiter.release_reservation, page_reservation_id
                    )
                except Exception:
                    logger.exception(
                        "Failed to release reservation_id=%s task_id=%s",
                        page_reservation_id,
                        task_id,
                    )

            try:
                # Proactive cursor-age validation AFTER reservation acquisition and
                # immediately before the HTTP request.
                if cursor is not None and last_page_fetched_at is not None:
                    cursor_age = (page_now - last_page_fetched_at).total_seconds()
                    if cursor_age >= self.cursor_max_age_seconds:
                        logger.info(
                            "Proactively resetting stale event cursor task_id=%s age_s=%.1f",
                            task_id,
                            cursor_age,
                        )
                        if not await asyncio.to_thread(_reset_pagination_state):
                            raise LeaseLostError(
                                f"Lease lost during proactive cursor reset for {task_id}"
                            )
                        cursor = None
                        last_page_fetched_at = None

                def _on_events_complete(db: Session) -> bool:
                    if not complete_task(db, task_id, lease_token, now=page_now):
                        return False
                    finalize_job_state(
                        db,
                        job_id,
                        job_shipment_ids=[job_shipment_id],
                        check_completion=True,
                        update_job_counters=False,
                    )
                    return True

                t_http = time.perf_counter()
                result = await execute_events_page(
                    self._session_factory,
                    self._client,
                    job_shipment_id,
                    cursor=cursor,
                    task_id=task_id,
                    lease_token=lease_token,
                    attempt_number=attempt,
                    now=page_now,
                    canonical_shipment_id=resolved_shipment_id,
                    parcelo_shipment_id=resolved_parcelo_id,
                    on_complete_callback=_on_events_complete,
                    on_http_complete=_release_page_reservation,
                )
                resolved_shipment_id = result.shipment_id
                resolved_parcelo_id = result.parcelo_shipment_id
                timings.http_ms += result.http_ms
                timings.db_persist_ms += result.db_persist_ms
            except ParceloCursorExpiredError:
                outcome = await asyncio.to_thread(_atomic_cursor_restart_or_fail)
                if outcome == "lease_lost":
                    raise LeaseLostError(
                        f"Lease lost handling cursor_expired for {task_id}"
                    )
                if outcome == "max_restarts":
                    return
                cursor = None
                last_page_fetched_at = None
                continue
            finally:
                await _release_page_reservation()

            if result.lease_fenced_out or lease_lost.is_set():
                raise LeaseLostError(
                    f"Lease lost persisting events_page for {task_id}"
                )

            if result.is_complete:
                return

            cursor = result.next_cursor
            last_page_fetched_at = page_now

    async def _handle_address_validate_batch(
        self,
        task_id: uuid.UUID,
        job_id: uuid.UUID,
        lease_token: uuid.UUID,
        attempt: int,
        lease_lost: asyncio.Event,
        timings: TaskTimings,
    ) -> None:
        def _load_pending_addresses() -> list[uuid.UUID]:
            with self._session_factory() as db:
                fps = list(
                    db.scalars(
                        select(ProcessingTaskItem.address_fingerprint)
                        .where(
                            ProcessingTaskItem.task_id == task_id,
                            ProcessingTaskItem.status.in_(
                                [TaskItemStatus.PENDING.value, TaskItemStatus.RETRYABLE.value]
                            ),
                            ProcessingTaskItem.address_fingerprint.is_not(None),
                        )
                        .order_by(ProcessingTaskItem.item_index.asc())
                    ).all()
                )
                if not fps:
                    return []
                av_rows = db.scalars(
                    select(AddressValidation).where(
                        AddressValidation.job_id == job_id,
                        AddressValidation.address_fingerprint.in_(fps),
                        AddressValidation.validation_status
                        == AddressValidationStatus.PENDING.value,
                    )
                ).all()
                by_fp = {av.address_fingerprint: av.id for av in av_rows}
                return [by_fp[fp] for fp in fps if fp in by_fp]

        ordered_av_ids = await asyncio.to_thread(_load_pending_addresses)

        if lease_lost.is_set():
            raise LeaseLostError(f"Lease lost before address_validate_batch {task_id}")

        if not ordered_av_ids:
            def _complete_empty_av() -> bool:
                with self._session_factory() as db:
                    if not complete_task(db, task_id, lease_token, now=self._now()):
                        db.rollback()
                        return False
                    finalize_job_state(db, job_id, check_completion=True)
                    db.commit()
                    return True

            t_db = time.perf_counter()
            ok = await asyncio.to_thread(_complete_empty_av)
            timings.db_persist_ms += (time.perf_counter() - t_db) * 1000.0
            if not ok:
                raise LeaseLostError(f"Lease lost completing address_validate_batch {task_id}")
            return

        # Acquire validate reservation AFTER loading pending addresses and
        # immediately before HTTP dispatch so DB latency cannot bunch requests.
        rl_start = time.perf_counter()
        acq = await asyncio.to_thread(
            self._limiter.try_acquire,
            "validate",
            endpoint=TaskType.ADDRESS_VALIDATE_BATCH.value,
        )
        timings.rate_limit_ms += (time.perf_counter() - rl_start) * 1000.0

        if (
            (not acq.acquired or acq.reservation_id is None)
            and acq.reason == "rate_limit"
            and 0.0 < acq.wait_seconds <= 1.0
        ):
            timings.reservation_denials += 1
            timings.reservation_wait_ms += acq.wait_seconds * 1000.0
            if lease_lost.is_set():
                raise LeaseLostError(
                    f"Lease lost before validate short-wait sleep for {task_id}"
                )
            await asyncio.sleep(acq.wait_seconds)
            if lease_lost.is_set():
                raise LeaseLostError(
                    f"Lease lost during validate short-wait sleep for {task_id}"
                )
            rl_retry_start = time.perf_counter()
            acq = await asyncio.to_thread(
                self._limiter.try_acquire,
                "validate",
                endpoint=TaskType.ADDRESS_VALIDATE_BATCH.value,
            )
            timings.rate_limit_ms += (time.perf_counter() - rl_retry_start) * 1000.0

        if not acq.acquired or acq.reservation_id is None:
            timings.reservation_denials += 1
            timings.reservation_wait_ms += acq.wait_seconds * 1000.0
            timings.reschedule_reason = acq.reason
            logger.info(
                "Validate reservation denied task_id=%s reason=%s wait_s=%.2f",
                task_id,
                acq.reason,
                acq.wait_seconds,
            )

            def _reschedule_av_rl() -> bool:
                with self._session_factory() as db:
                    ok = reschedule_task(
                        db,
                        task_id,
                        lease_token,
                        available_at=self._now()
                        + timedelta(seconds=max(0.05, acq.wait_seconds)),
                        refund_attempt=True,
                        now=self._now(),
                    )
                    if not ok:
                        db.rollback()
                        return False
                    db.commit()
                    return True

            if not await asyncio.to_thread(_reschedule_av_rl):
                raise LeaseLostError(
                    f"Lease lost rescheduling address_validate_batch {task_id}"
                )
            return

        av_reservation_id = acq.reservation_id
        try:
            t_http = time.perf_counter()
            result = await execute_address_validation_batch(
                self._session_factory,
                self._client,
                ordered_av_ids,
                task_id=task_id,
                attempt_number=attempt,
            )
            timings.http_ms = (time.perf_counter() - t_http) * 1000.0
        finally:
            await asyncio.to_thread(
                self._limiter.release_reservation, av_reservation_id
            )

        if lease_lost.is_set():
            raise LeaseLostError(f"Lease lost after address_validate_batch {task_id}")

        def _finish_av() -> bool:
            with self._session_factory() as db:
                if result.missing_count > 0 and attempt < self.max_attempts:
                    delay = compute_backoff_seconds(attempt)
                    owned = reschedule_task(
                        db,
                        task_id,
                        lease_token,
                        available_at=self._now() + timedelta(seconds=delay),
                        last_error="partial_address_batch_missing",
                        now=self._now(),
                    )
                else:
                    owned = complete_task(db, task_id, lease_token, now=self._now())

                if not owned:
                    db.rollback()
                    return False

                for item_res in result.items:
                    item_status = (
                        TaskItemStatus.RETRYABLE.value
                        if item_res.outcome == AddressItemOutcome.MISSING
                        else TaskItemStatus.COMPLETED.value
                    )
                    db.execute(
                        update(ProcessingTaskItem)
                        .where(
                            ProcessingTaskItem.task_id == task_id,
                            ProcessingTaskItem.address_fingerprint
                            == item_res.address_fingerprint,
                        )
                        .values(status=item_status, result_reference=item_res.outcome.value)
                    )

                affected_js_ids = list(
                    db.scalars(
                        select(JobShipment.id).where(
                            JobShipment.job_id == job_id,
                            JobShipment.address_validation_id.in_(ordered_av_ids),
                        )
                    ).all()
                )
                finalize_job_state(
                    db, job_id, job_shipment_ids=affected_js_ids, check_completion=True
                )
                db.commit()
                return True

        t_db = time.perf_counter()
        ok = await asyncio.to_thread(_finish_av)
        timings.db_persist_ms += (time.perf_counter() - t_db) * 1000.0
        if not ok:
            raise LeaseLostError(f"Lease lost finishing address_validate_batch {task_id}")

    def _handle_parcelo_error(
        self,
        *,
        task_id: uuid.UUID,
        job_id: uuid.UUID,
        task_type: str,
        bucket: str,
        lease_token: uuid.UUID,
        attempt: int,
        exc: ParceloError,
    ) -> None:
        now = self._now()

        if isinstance(exc, ParceloRateLimitError):
            self._limiter.record_429(
                bucket, retry_after_seconds=exc.retry_after, log_429=False
            )
            wait_s = float(exc.retry_after or compute_backoff_seconds(attempt))
            with self._session_factory() as db:
                reschedule_task(
                    db,
                    task_id,
                    lease_token,
                    available_at=now + timedelta(seconds=wait_s),
                    last_error=exc.error_type,
                    now=now,
                )
                db.commit()
            return

        if isinstance(exc, ParceloKeyLockedError):
            self._limiter.record_key_locked(retry_after_seconds=exc.retry_after)
            wait_s = float(exc.retry_after or 30)
            with self._session_factory() as db:
                reschedule_task(
                    db,
                    task_id,
                    lease_token,
                    available_at=now + timedelta(seconds=wait_s),
                    last_error=exc.error_type,
                    now=now,
                )
                db.commit()
            return

        if isinstance(exc, ParceloCursorExpiredError):
            logger.warning(
                "Cursor expired, restarting pagination task_id=%s job_id=%s",
                task_id,
                job_id,
            )
            with self._session_factory() as db:
                reschedule_task(
                    db,
                    task_id,
                    lease_token,
                    available_at=now,
                    last_error="cursor_expired_restarted",
                    reset_cursor=True,
                    now=now,
                )
                db.commit()
            return

        # Billable address validation safety: never blindly retry ambiguous outcomes!
        if (
            task_type == TaskType.ADDRESS_VALIDATE_BATCH.value
            and exc.outcome_unknown
        ):
            logger.error(
                "Ambiguous billable address validation outcome task_id=%s error_type=%s; halting retry",
                task_id,
                exc.error_type,
            )
            with self._session_factory() as db:
                if not fail_task(
                    db,
                    task_id,
                    lease_token,
                    last_error=f"ambiguous_billable_outcome:{exc.error_type}",
                    now=now,
                ):
                    db.rollback()
                    return
                fps = list(
                    db.scalars(
                        select(ProcessingTaskItem.address_fingerprint).where(
                            ProcessingTaskItem.task_id == task_id,
                            ProcessingTaskItem.address_fingerprint.is_not(None),
                        )
                    ).all()
                )
                if fps:
                    db.execute(
                        update(AddressValidation)
                        .where(
                            AddressValidation.job_id == job_id,
                            AddressValidation.address_fingerprint.in_(fps),
                            AddressValidation.validation_status
                            == AddressValidationStatus.PENDING.value,
                        )
                        .values(
                            validation_status=AddressValidationStatus.FAILED.value,
                            updated_at=now,
                        )
                    )
                    av_ids = list(
                        db.scalars(
                            select(AddressValidation.id).where(
                                AddressValidation.job_id == job_id,
                                AddressValidation.address_fingerprint.in_(fps),
                            )
                        ).all()
                    )
                    if av_ids:
                        db.execute(
                            update(JobShipment)
                            .where(
                                JobShipment.job_id == job_id,
                                JobShipment.address_validation_id.in_(av_ids),
                            )
                            .values(
                                address_status=EnrichmentStepStatus.FAILED.value,
                                overall_status=ProcessingStatus.FAILED.value,
                                updated_at=now,
                            )
                        )
                finalize_job_state(db, job_id, check_completion=True)
                db.commit()
            return

        if exc.retry_candidate and attempt < self.max_attempts:
            delay = compute_backoff_seconds(attempt)
            with self._session_factory() as db:
                reschedule_task(
                    db,
                    task_id,
                    lease_token,
                    available_at=now + timedelta(seconds=delay),
                    last_error=f"{exc.error_type}:{exc.message}",
                    now=now,
                )
                db.commit()
            return

        # Permanent failure or max attempts reached.
        with self._session_factory() as db:
            if not fail_task(
                db,
                task_id,
                lease_token,
                last_error=f"{exc.error_type}:{exc.message}",
                now=now,
            ):
                db.rollback()
                return
            if task_type == TaskType.LOOKUP_BATCH.value:
                js_ids = list(
                    db.scalars(
                        select(ProcessingTaskItem.job_shipment_id).where(
                            ProcessingTaskItem.task_id == task_id,
                            ProcessingTaskItem.job_shipment_id.is_not(None),
                        )
                    ).all()
                )
                if js_ids:
                    db.execute(
                        update(JobShipment)
                        .where(
                            JobShipment.id.in_(js_ids),
                            JobShipment.lookup_status == LookupStatus.PENDING.value,
                            JobShipment.overall_status.in_(
                                [
                                    ProcessingStatus.PENDING.value,
                                    ProcessingStatus.PROCESSING.value,
                                ]
                            ),
                        )
                        .values(
                            lookup_status=LookupStatus.FAILED.value,
                            events_status=EnrichmentStepStatus.SKIPPED.value,
                            address_status=EnrichmentStepStatus.SKIPPED.value,
                            overall_status=ProcessingStatus.FAILED.value,
                            updated_at=now,
                        )
                    )
            elif task_type == TaskType.EVENTS_PAGE.value:
                ev_js_id = db.scalar(
                    select(ProcessingTask.job_shipment_id).where(
                        ProcessingTask.id == task_id
                    )
                )
                if ev_js_id is not None:
                    js_row = db.get(JobShipment, ev_js_id)
                    if js_row is not None and js_row.shipment_id is not None:
                        _refresh_shipment_event_aggregates(db, js_row.shipment_id)
                    is_not_found = (
                        isinstance(exc, ParceloNotFoundError)
                        or exc.error_type == "shipment_not_found"
                    )
                    if is_not_found:
                        update_values = {
                            "events_status": EnrichmentStepStatus.SKIPPED.value,
                            "address_status": EnrichmentStepStatus.SKIPPED.value,
                            "overall_status": ProcessingStatus.NOT_FOUND.value,
                            "updated_at": now,
                        }
                    else:
                        update_values = {
                            "events_status": EnrichmentStepStatus.FAILED.value,
                            "overall_status": ProcessingStatus.FAILED.value,
                            "updated_at": now,
                        }
                    db.execute(
                        update(JobShipment)
                        .where(
                            JobShipment.id == ev_js_id,
                            JobShipment.events_status
                            != EnrichmentStepStatus.COMPLETED.value,
                            JobShipment.overall_status.in_(
                                [
                                    ProcessingStatus.PENDING.value,
                                    ProcessingStatus.PROCESSING.value,
                                ]
                            ),
                        )
                        .values(**update_values)
                    )
            elif task_type == TaskType.ADDRESS_VALIDATE_BATCH.value:
                fps = list(
                    db.scalars(
                        select(ProcessingTaskItem.address_fingerprint).where(
                            ProcessingTaskItem.task_id == task_id,
                            ProcessingTaskItem.address_fingerprint.is_not(None),
                        )
                    ).all()
                )
                if fps:
                    db.execute(
                        update(AddressValidation)
                        .where(
                            AddressValidation.job_id == job_id,
                            AddressValidation.address_fingerprint.in_(fps),
                            AddressValidation.validation_status
                            == AddressValidationStatus.PENDING.value,
                        )
                        .values(
                            validation_status=AddressValidationStatus.FAILED.value,
                            updated_at=now,
                        )
                    )
                    av_ids = list(
                        db.scalars(
                            select(AddressValidation.id).where(
                                AddressValidation.job_id == job_id,
                                AddressValidation.address_fingerprint.in_(fps),
                            )
                        ).all()
                    )
                    if av_ids:
                        db.execute(
                            update(JobShipment)
                            .where(
                                JobShipment.job_id == job_id,
                                JobShipment.address_validation_id.in_(av_ids),
                            )
                            .values(
                                address_status=EnrichmentStepStatus.FAILED.value,
                                overall_status=ProcessingStatus.FAILED.value,
                                updated_at=now,
                            )
                        )
            finalize_job_state(db, job_id, check_completion=True)
            db.commit()


IDLE_BACKOFF_STEPS_SECONDS: tuple[float, ...] = (0.25, 0.5, 1.0, 2.0)
IDLE_BACKOFF_JITTER_RATIO: float = 0.15


def compute_idle_backoff_seconds(
    idle_step: int,
    *,
    steps: tuple[float, ...] = IDLE_BACKOFF_STEPS_SECONDS,
    jitter_ratio: float = IDLE_BACKOFF_JITTER_RATIO,
    rng: Callable[[float, float], float] = random.uniform,
) -> float:
    """Compute bounded idle polling delay with symmetric ±jitter_ratio jitter."""
    idx = max(0, min(idle_step, len(steps) - 1))
    base = steps[idx]
    if jitter_ratio <= 0.0:
        return base
    factor = rng(1.0 - jitter_ratio, 1.0 + jitter_ratio)
    return max(0.01, base * factor)


class WorkerPool:
    """Manages bounded background asyncio workers and expired-lease recovery."""

    def __init__(
        self,
        session_factory: Callable[[], Session] = SessionLocal,
        *,
        idle_backoff_steps: tuple[float, ...] = IDLE_BACKOFF_STEPS_SECONDS,
        idle_jitter_ratio: float = IDLE_BACKOFF_JITTER_RATIO,
    ) -> None:
        settings = get_settings()
        self._session_factory = session_factory
        self._concurrency = max(1, settings.worker_concurrency)
        self._persist_concurrency = max(1, settings.persist_worker_concurrency)
        self._poll_interval = settings.worker_poll_interval_seconds
        self._idle_backoff_steps = idle_backoff_steps
        self._idle_jitter_ratio = idle_jitter_ratio
        self._lease_seconds = settings.worker_lease_seconds
        self._max_attempts = settings.worker_max_attempts
        self._recovery_interval = settings.worker_recovery_interval_seconds
        self._stop_event = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._work_seq: int = 0
        self._work_event = asyncio.Event()
        self._dispatch_queue: asyncio.Queue[DispatchedTask] = asyncio.Queue(maxsize=20)
        self._continuation_queue: asyncio.Queue[DispatchedTask] = asyncio.Queue()
        self._persist_queue: asyncio.Queue[PendingEventPagePersist] = asyncio.Queue(maxsize=32)
        self._queue_space_event = asyncio.Event()
        self._queue_space_event.set()
        self._tasks: list[asyncio.Task] = []
        self._persist_tasks: list[asyncio.Task] = []
        self._client: ParceloClient | None = None

    def _notify_on_loop(self) -> None:
        self._work_seq += 1
        previous = self._work_event
        self._work_event = asyncio.Event()
        previous.set()

    def notify_work_available(self) -> None:
        """Wake all idle workers safely from either the event loop or a worker thread."""
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if (
            self._loop is not None
            and running is not self._loop
            and not self._loop.is_closed()
        ):
            self._loop.call_soon_threadsafe(self._notify_on_loop)
        else:
            self._notify_on_loop()

    async def start(self) -> None:
        if self._tasks:
            return
        self._stop_event.clear()
        self._loop = asyncio.get_running_loop()
        self._client = ParceloClient()

        # Reconcile rate-limit bucket configuration and recover abandoned leases on startup.
        def _startup_reclaim() -> int:
            with self._session_factory() as db:
                reconcile_rate_limit_config(db)
                reclaimed = reclaim_expired_leases(db, max_attempts=self._max_attempts)
                reconcile_unscheduled_address_validations(db)
                db.commit()
                return reclaimed

        reclaimed = await asyncio.to_thread(_startup_reclaim)
        if reclaimed:
            logger.info("Startup reclaimed %s expired tasks", reclaimed)

        settings = get_settings()
        shared_local_limiter: LocalParceloRateLimiter | None = None
        if settings.rate_limit_mode.lower() == "local":
            shared_local_limiter = LocalParceloRateLimiter(self._session_factory)
            await asyncio.to_thread(shared_local_limiter.sync_from_db)

        for i in range(self._concurrency):
            worker_id = f"worker-{i + 1}-{uuid.uuid4().hex[:6]}"
            limiter: ParceloRateLimiter = (
                shared_local_limiter
                if shared_local_limiter is not None
                else ParceloRateLimiter(self._session_factory, worker_id=worker_id)
            )
            worker = EnrichmentWorker(
                self._session_factory,
                self._client,
                limiter,
                worker_id=worker_id,
                lease_seconds=self._lease_seconds,
                max_attempts=self._max_attempts,
            )
            self._tasks.append(
                asyncio.create_task(self._worker_loop(worker), name=worker_id)
            )

        for i in range(self._persist_concurrency):
            self._persist_tasks.append(
                asyncio.create_task(
                    self._persist_worker_loop(i + 1), name=f"persist-worker-{i + 1}"
                )
            )
        self._tasks.append(
            asyncio.create_task(self._dispatcher_loop(), name="task-dispatcher")
        )
        self._tasks.append(
            asyncio.create_task(self._recovery_loop(), name="lease-recovery")
        )
        logger.info(
            "WorkerPool started with %s HTTP workers + %s persist workers + batch dispatcher (rate_limit_mode=%s)",
            self._concurrency,
            self._persist_concurrency,
            settings.rate_limit_mode,
        )

    async def stop(self) -> None:
        self._stop_event.set()
        self._queue_space_event.set()
        self._notify_on_loop()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        for task in self._persist_tasks:
            task.cancel()
        if self._persist_tasks:
            await asyncio.gather(*self._persist_tasks, return_exceptions=True)
            self._persist_tasks.clear()
        # Drain any unclaimed tasks in memory and release their durable leases cleanly.
        unstarted: list[tuple[uuid.UUID, uuid.UUID]] = []
        while not self._dispatch_queue.empty():
            try:
                item = self._dispatch_queue.get_nowait()
                unstarted.append((item.task_id, item.lease_token))
            except asyncio.QueueEmpty:
                break
        if unstarted:
            def _release_all() -> int:
                with self._session_factory() as db:
                    n = release_unstarted_leases(db, unstarted)
                    db.commit()
                    return n
            released = await asyncio.to_thread(_release_all)
            logger.info("Released %s unstarted queued task leases on shutdown", released)
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        logger.info("WorkerPool stopped cleanly")

    async def _dispatcher_loop(self) -> None:
        """Batch-claim tasks from PostgreSQL into the bounded in-memory dispatch queue."""
        dispatcher_id = f"dispatcher-{uuid.uuid4().hex[:6]}"
        idle_step = 0
        while not self._stop_event.is_set():
            try:
                # Backpressure: only claim when dispatch_queue has <= 8 items and persist_queue is not saturated.
                if self._dispatch_queue.qsize() > 8 or self._persist_queue.qsize() >= 24:
                    self._queue_space_event.clear()
                    if self._dispatch_queue.qsize() > 8 or self._persist_queue.qsize() >= 24:
                        try:
                            await asyncio.wait_for(self._queue_space_event.wait(), timeout=0.05)
                        except asyncio.TimeoutError:
                            pass
                        continue

                batch_limit = min(12, 20 - self._dispatch_queue.qsize())
                if batch_limit <= 0:
                    await asyncio.sleep(0.01)
                    continue

                seq_before = self._work_seq
                wait_event = self._work_event

                def _claim_batch() -> list[DispatchedTask]:
                    t0 = time.perf_counter()
                    ct: dict[str, float] = {}
                    with self._session_factory() as db:
                        tasks = claim_tasks_batch(
                            db,
                            dispatcher_id,
                            limit=batch_limit,
                            lease_seconds=self._lease_seconds,
                            timings_out=ct,
                        )
                        if not tasks:
                            return []
                        t_pre = time.perf_counter()
                        ev_js_ids = [
                            t.job_shipment_id
                            for t in tasks
                            if t.task_type == TaskType.EVENTS_PAGE.value
                            and t.job_shipment_id is not None
                        ]
                        preload_map: dict[uuid.UUID, tuple[uuid.UUID, str]] = {}
                        if ev_js_ids:
                            rows = db.execute(
                                select(
                                    JobShipment.id,
                                    Shipment.id,
                                    Shipment.parcelo_shipment_id,
                                )
                                .join(Shipment, JobShipment.shipment_id == Shipment.id)
                                .where(JobShipment.id.in_(ev_js_ids))
                            ).all()
                            preload_map = {r[0]: (r[1], r[2]) for r in rows}
                        t_after_pre = time.perf_counter()
                        enq_time = time.perf_counter()
                        dispatched: list[DispatchedTask] = []
                        for t in tasks:
                            assert t.lease_token is not None
                            pre = (
                                preload_map.get(t.job_shipment_id)
                                if t.job_shipment_id is not None
                                else None
                            )
                            dispatched.append(
                                DispatchedTask(
                                    task_id=t.id,
                                    job_id=t.job_id,
                                    task_type=t.task_type,
                                    lease_token=t.lease_token,
                                    attempt=t.attempt_count,
                                    job_shipment_id=t.job_shipment_id,
                                    next_cursor=t.next_cursor,
                                    last_page_fetched_at=t.last_page_fetched_at,
                                    preloaded_shipment_id=pre[0] if pre else None,
                                    preloaded_parcelo_id=pre[1] if pre else None,
                                    lease_until=t.lease_until,
                                    enqueued_at=enq_time,
                                )
                            )
                        db.commit()
                        t_commit = time.perf_counter()
                        logger.info(
                            "BatchClaim claimed=%d claim_sql_ms=%.2f preload_ms=%.2f commit_ms=%.2f total_ms=%.2f",
                            len(dispatched),
                            ct.get("claim_sql_ms", 0.0),
                            (t_after_pre - t_pre) * 1000.0,
                            (t_commit - t_after_pre) * 1000.0,
                            (t_commit - t0) * 1000.0,
                        )
                        return dispatched

                claimed_batch = await asyncio.to_thread(_claim_batch)
                if claimed_batch:
                    idle_step = 0
                    for item in claimed_batch:
                        await self._dispatch_queue.put(item)
                    await asyncio.sleep(0)
                    continue

                if self._work_seq != seq_before:
                    idle_step = 0
                    continue

                delay = compute_idle_backoff_seconds(
                    idle_step,
                    steps=self._idle_backoff_steps,
                    jitter_ratio=self._idle_jitter_ratio,
                )
                idle_step = min(idle_step + 1, len(self._idle_backoff_steps) - 1)
                try:
                    await asyncio.wait_for(wait_event.wait(), timeout=delay)
                    idle_step = 0
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Unhandled error in task-dispatcher")
                await asyncio.sleep(self._poll_interval)

    async def _worker_loop(self, worker: EnrichmentWorker) -> None:
        while not self._stop_event.is_set():
            try:
                from_continuation = False
                try:
                    dispatched = self._continuation_queue.get_nowait()
                    from_continuation = True
                except asyncio.QueueEmpty:
                    dispatched = await self._dispatch_queue.get()
                    if self._dispatch_queue.qsize() <= 8:
                        self._queue_space_event.set()
                try:
                    if (
                        dispatched.task_type == TaskType.EVENTS_PAGE.value
                        and dispatched.job_shipment_id is not None
                    ):
                        await self._run_events_http_stage(worker, dispatched)
                    else:
                        did_work = await worker.execute_dispatched(dispatched)
                        if did_work:
                            self.notify_work_available()
                finally:
                    if from_continuation:
                        self._continuation_queue.task_done()
                    else:
                        self._dispatch_queue.task_done()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Unhandled error in worker_id=%s", worker.worker_id)
                await asyncio.sleep(self._poll_interval)

    async def _run_events_http_stage(
        self, worker: EnrichmentWorker, dispatched: DispatchedTask
    ) -> None:
        """Fetch one events page over HTTP, release HTTP slot immediately, enqueue for persistence."""
        now = worker._now()
        if (
            dispatched.lease_until is not None
            and now >= dispatched.lease_until - timedelta(seconds=5.0)
        ):
            logger.warning(
                "Dropping stale dispatched events_page task_id=%s lease_until=%s now=%s",
                dispatched.task_id,
                dispatched.lease_until,
                now,
            )
            return

        assert dispatched.job_shipment_id is not None
        rl_start = time.perf_counter()
        decision = await asyncio.to_thread(worker._limiter.try_acquire, "core")
        rate_limit_ms = (time.perf_counter() - rl_start) * 1000.0
        if not decision.acquired or decision.reservation_id is None:
            wait = max(0.05, decision.wait_seconds)

            def _resched_rl() -> None:
                with self._session_factory() as db:
                    reschedule_task(
                        db,
                        dispatched.task_id,
                        dispatched.lease_token,
                        available_at=worker._now() + timedelta(seconds=wait),
                        last_error=f"rate_limit:{decision.reason}",
                        decrement_attempt=True,
                        now=worker._now(),
                    )
                    db.commit()

            await asyncio.to_thread(_resched_rl)
            return

        res_id = decision.reservation_id
        released = False

        async def _release_slot() -> None:
            nonlocal released
            if not released:
                released = True
                await asyncio.to_thread(worker._limiter.release_reservation, res_id)

        try:
            fetched = await fetch_events_page(
                self._session_factory,
                worker._client,
                dispatched.job_shipment_id,
                cursor=dispatched.next_cursor,
                task_id=dispatched.task_id,
                attempt_number=dispatched.attempt,
                canonical_shipment_id=dispatched.preloaded_shipment_id,
                parcelo_shipment_id=dispatched.preloaded_parcelo_id,
                on_http_complete=_release_slot,
            )
        except ParceloError as exc:
            await _release_slot()
            await asyncio.to_thread(
                worker._handle_parcelo_error,
                task_id=dispatched.task_id,
                job_id=dispatched.job_id,
                task_type=dispatched.task_type,
                bucket="core",
                lease_token=dispatched.lease_token,
                attempt=dispatched.attempt,
                exc=exc,
            )
            self.notify_work_available()
            return
        except Exception as exc:
            await _release_slot()
            logger.exception(
                "Unexpected error in events HTTP stage task_id=%s type=%s",
                dispatched.task_id,
                dispatched.task_type,
            )

            def _recover_unexpected() -> None:
                err_now = worker._now()
                with self._session_factory() as db:
                    if dispatched.attempt < worker.max_attempts:
                        delay = compute_backoff_seconds(dispatched.attempt)
                        reschedule_task(
                            db,
                            dispatched.task_id,
                            dispatched.lease_token,
                            available_at=err_now + timedelta(seconds=delay),
                            last_error=f"unexpected:{type(exc).__name__}",
                            now=err_now,
                        )
                    else:
                        fail_task(
                            db,
                            dispatched.task_id,
                            dispatched.lease_token,
                            last_error=f"unexpected:{type(exc).__name__}",
                            now=err_now,
                        )
                    db.commit()

            await asyncio.to_thread(_recover_unexpected)
            self.notify_work_available()
            return
        finally:
            await _release_slot()

        # Bounded persistence queue: applies backpressure to HTTP workers when full.
        if self._persist_queue.full():
            logger.info("PersistQueue full (size=%d); applying backpressure", self._persist_queue.qsize())
        await self._persist_queue.put(
            PendingEventPagePersist(
                dispatched=dispatched,
                fetched=fetched,
                enqueued_at=time.perf_counter(),
                rate_limit_ms=rate_limit_ms,
            )
        )

    async def _persist_worker_loop(self, worker_idx: int) -> None:
        """Durably persist completed events-page HTTP responses and dispatch next page after commit."""
        while not self._stop_event.is_set():
            try:
                item = await self._persist_queue.get()
                if self._persist_queue.qsize() < 24 and self._dispatch_queue.qsize() <= 8:
                    self._queue_space_event.set()
                try:
                    q_wait_ms = (time.perf_counter() - item.enqueued_at) * 1000.0
                    d = item.dispatched
                    assert d.job_shipment_id is not None
                    page_now = datetime.now(timezone.utc)

                    def _on_events_complete(db: Session) -> bool:
                        if not complete_task(db, d.task_id, d.lease_token, now=page_now):
                            return False
                        finalize_job_state(
                            db,
                            d.job_id,
                            job_shipment_ids=[d.job_shipment_id],
                            check_completion=True,
                            update_job_counters=False,
                        )
                        return True

                    result = await persist_events_page(
                        self._session_factory,
                        item.fetched,
                        task_id=d.task_id,
                        lease_token=d.lease_token,
                        now=page_now,
                        on_complete_callback=_on_events_complete,
                    )
                    logger.info(
                        "PersistStage worker=%d task_id=%s complete=%s fenced=%s q_wait_ms=%.2f q_depth=%d http_ms=%.2f db_ms=%.2f",
                        worker_idx,
                        d.task_id,
                        result.is_complete,
                        result.lease_fenced_out,
                        q_wait_ms,
                        self._persist_queue.qsize(),
                        result.http_ms,
                        result.db_persist_ms,
                    )
                    if result.lease_fenced_out:
                        continue
                    if result.is_complete:
                        self.notify_work_available()
                        continue

                    # Page N committed durably; only now dispatch page N+1 for this shipment.
                    next_lease_until = d.lease_until
                    now_after = datetime.now(timezone.utc)
                    if (
                        next_lease_until is not None
                        and next_lease_until - now_after < timedelta(seconds=25.0)
                    ):
                        def _renew() -> datetime | None:
                            with self._session_factory() as db:
                                ok = heartbeat_task(
                                    db,
                                    d.task_id,
                                    d.lease_token,
                                    lease_seconds=self._lease_seconds,
                                    now=now_after,
                                )
                                db.commit()
                                return (
                                    now_after + timedelta(seconds=self._lease_seconds)
                                    if ok
                                    else None
                                )

                        renewed = await asyncio.to_thread(_renew)
                        if renewed is None:
                            continue
                        next_lease_until = renewed

                    self._continuation_queue.put_nowait(
                        DispatchedTask(
                            task_id=d.task_id,
                            job_id=d.job_id,
                            task_type=d.task_type,
                            lease_token=d.lease_token,
                            attempt=d.attempt,
                            job_shipment_id=d.job_shipment_id,
                            next_cursor=result.next_cursor,
                            last_page_fetched_at=page_now,
                            preloaded_shipment_id=result.shipment_id,
                            preloaded_parcelo_id=result.parcelo_shipment_id,
                            lease_until=next_lease_until,
                            enqueued_at=time.perf_counter(),
                        )
                    )
                finally:
                    self._persist_queue.task_done()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Unhandled error in persist-worker-%d", worker_idx)
                await asyncio.sleep(0.05)

    async def _recovery_loop(self) -> None:
        def _reclaim() -> int:
            with self._session_factory() as db:
                count = reclaim_expired_leases(db, max_attempts=self._max_attempts)
                reconcile_unscheduled_address_validations(db)
                recover_completed_jobs(db)
                db.commit()
                return count

        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(self._recovery_interval)
                reclaimed = await asyncio.to_thread(_reclaim)
                if reclaimed:
                    self.notify_work_available()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in lease recovery loop")
