"""Deterministic tests for address-validation scheduling, advisory locking, and final reconciliation."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import threading
import time
import uuid

from alembic import command
from alembic.config import Config
import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import get_settings
from app.database.session import engine
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    Job,
    JobStatus,
    ProcessingTask,
    ProcessingTaskItem,
    TaskStatus,
    TaskType,
)
from app.services.task_scheduler import (
    _address_schedule_lock_key,
    reconcile_unscheduled_address_validations,
    schedule_address_validation_tasks_for_job,
)


@pytest.fixture()
def isolated_db():
    """Isolated migrated PostgreSQL database for deterministic concurrency & lock tests."""
    base_url = make_url(get_settings().database_url)
    temp_db = f"addr_sched_test_{uuid.uuid4().hex[:8]}"
    temp_url = base_url.set(database=temp_db).render_as_string(hide_password=False)

    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    alembic_cfg = Config(str(alembic_ini))
    previous_env = os.environ.get("DATABASE_URL")
    temp_engine = None

    try:
        os.environ["DATABASE_URL"] = temp_url
        get_settings.cache_clear()
        command.upgrade(alembic_cfg, "head")
        temp_engine = create_engine(temp_url, pool_size=12, max_overflow=8, pool_pre_ping=True)
        yield sessionmaker(bind=temp_engine, autoflush=False, autocommit=False)
    finally:
        if temp_engine is not None:
            temp_engine.dispose()
        if previous_env is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_env
        get_settings.cache_clear()
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db AND pid <> pg_backend_pid()"
                ),
                {"db": temp_db},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{temp_db}"'))


def _seed_job_with_pending_addresses(
    db: Session,
    count: int,
    *,
    active_lookup_count: int = 0,
    completed_count: int = 0,
    failed_count: int = 0,
) -> uuid.UUID:
    job_id = uuid.uuid4()
    db.add(
        Job(
            id=job_id,
            filename="addr_sched_test.csv",
            status=JobStatus.RUNNING.value,
            total_rows=count + completed_count + failed_count,
        )
    )
    db.flush()

    for i in range(count):
        db.add(
            AddressValidation(
                id=uuid.uuid4(),
                job_id=job_id,
                address_fingerprint=f"fp-pending-{i:04d}",
                normalized_address={"street": f"{i} Main St", "city": "Austin", "state": "TX", "zip": "78701"},
                validation_status=AddressValidationStatus.PENDING.value,
            )
        )
    for i in range(completed_count):
        db.add(
            AddressValidation(
                id=uuid.uuid4(),
                job_id=job_id,
                address_fingerprint=f"fp-done-{i:04d}",
                normalized_address={"street": f"{i} Done St", "city": "Austin", "state": "TX", "zip": "78701"},
                validation_status=AddressValidationStatus.VALID.value,
            )
        )
    for i in range(failed_count):
        db.add(
            AddressValidation(
                id=uuid.uuid4(),
                job_id=job_id,
                address_fingerprint=f"fp-fail-{i:04d}",
                normalized_address={"street": f"{i} Fail St", "city": "Austin", "state": "TX", "zip": "78701"},
                validation_status=AddressValidationStatus.FAILED.value,
            )
        )
    for _ in range(active_lookup_count):
        db.add(
            ProcessingTask(
                id=uuid.uuid4(),
                job_id=job_id,
                task_type=TaskType.LOOKUP_BATCH.value,
                status=TaskStatus.QUEUED.value,
            )
        )
    db.commit()
    return job_id


def test_full_batches_of_10_and_deferred_partial_flush(isolated_db) -> None:
    """While lookups remain active, only full 10-item batches are enqueued; final flush enqueues remainder."""
    with isolated_db() as db:
        job_id = _seed_job_with_pending_addresses(
            db, 24, active_lookup_count=1, completed_count=3, failed_count=2
        )

    # Incremental call while 1 lookup_batch is still active -> 2 full batches of 10, 4 deferred
    with isolated_db() as db:
        created = schedule_address_validation_tasks_for_job(db, job_id, job_shipment_ids=[])
        db.commit()
        assert len(created) == 2

        sizes = list(
            db.scalars(
                select(func.count(ProcessingTaskItem.id))
                .where(ProcessingTaskItem.task_id.in_(created))
                .group_by(ProcessingTaskItem.task_id)
            ).all()
        )
        assert sorted(sizes) == [10, 10]

        # Complete the remaining lookup_batch, then run final flush -> 1 partial batch of 4
        db.execute(
            text(
                "UPDATE processing_tasks SET status = 'completed' "
                "WHERE job_id = :jid AND task_type = 'lookup_batch'"
            ),
            {"jid": job_id},
        )
        created_final = schedule_address_validation_tasks_for_job(db, job_id, job_shipment_ids=[])
        db.commit()
        assert len(created_final) == 1

        final_items = list(
            db.scalars(
                select(ProcessingTaskItem.address_fingerprint).where(
                    ProcessingTaskItem.task_id == created_final[0]
                )
            ).all()
        )
        assert len(final_items) == 4

        # Verify completed/failed validations were never scheduled and total scheduled == 24 unique
        all_fps = list(
            db.scalars(
                select(ProcessingTaskItem.address_fingerprint).where(
                    ProcessingTaskItem.job_id == job_id
                )
            ).all()
        )
        assert len(all_fps) == 24
        assert len(set(all_fps)) == 24
        assert all(fp.startswith("fp-pending-") for fp in all_fps)


def test_incremental_skips_immediately_on_advisory_lock_contention(isolated_db) -> None:
    """When another transaction holds the advisory lock, incremental scheduling skips without blocking."""
    with isolated_db() as db:
        job_id = _seed_job_with_pending_addresses(db, 15, active_lookup_count=1)

    lock_key = _address_schedule_lock_key(job_id)
    with isolated_db() as holder_db:
        holder_db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": lock_key}
        )
        t0 = time.perf_counter()
        with isolated_db() as contender_db:
            created = schedule_address_validation_tasks_for_job(
                contender_db, job_id, job_shipment_ids=[]
            )
            contender_db.commit()
        elapsed = time.perf_counter() - t0
        assert created == []
        assert elapsed < 1.0  # returned immediately without blocking
        holder_db.rollback()


def test_concurrent_lookup_completions_create_zero_duplicate_tasks(isolated_db) -> None:
    """8 concurrent workers scheduling for the same job create exactly one active item per fingerprint."""
    with isolated_db() as db:
        job_id = _seed_job_with_pending_addresses(db, 57, active_lookup_count=0)

    barrier = threading.Barrier(8)

    def _worker_schedule(_: int) -> list[uuid.UUID]:
        barrier.wait()
        with isolated_db() as db:
            ids = schedule_address_validation_tasks_for_job(
                db, job_id, job_shipment_ids=[]
            )
            db.commit()
            return ids

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_worker_schedule, range(8)))

    total_tasks = sum(len(r) for r in results)
    assert total_tasks == 6  # 5 full batches of 10 + 1 final partial batch of 7

    with isolated_db() as db:
        all_fps = list(
            db.scalars(
                select(ProcessingTaskItem.address_fingerprint).where(
                    ProcessingTaskItem.job_id == job_id
                )
            ).all()
        )
        assert len(all_fps) == 57
        assert len(set(all_fps)) == 57


def test_final_flush_waits_on_lock_contention_and_schedules_remaining(isolated_db) -> None:
    """When final flush hits lock contention, it waits for the holder to release and flushes remaining items."""
    with isolated_db() as db:
        job_id = _seed_job_with_pending_addresses(db, 7, active_lookup_count=0)

    lock_key = _address_schedule_lock_key(job_id)
    holder_acquired = threading.Event()

    def _hold_briefly() -> None:
        with isolated_db() as holder_db:
            holder_db.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": lock_key}
            )
            holder_acquired.set()
            time.sleep(0.25)
            holder_db.rollback()

    t = threading.Thread(target=_hold_briefly)
    t.start()
    holder_acquired.wait(timeout=5.0)

    with isolated_db() as db:
        created = schedule_address_validation_tasks_for_job(db, job_id, job_shipment_ids=[])
        db.commit()
    t.join(timeout=5.0)

    assert len(created) == 1
    with isolated_db() as db:
        cnt = db.scalar(
            select(func.count(ProcessingTaskItem.id)).where(
                ProcessingTaskItem.job_id == job_id
            )
        )
        assert cnt == 7


def test_reconcile_unscheduled_recovers_after_interruption_and_lock_contention(isolated_db) -> None:
    """Recovery reconciliation schedules orphaned pending addresses once lookups finish."""
    with isolated_db() as db:
        job_id = _seed_job_with_pending_addresses(db, 13, active_lookup_count=0)

    lock_key = _address_schedule_lock_key(job_id)

    # 1. While lock is held, recovery skips non-blockingly
    with isolated_db() as holder_db:
        holder_db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": lock_key}
        )
        with isolated_db() as rec_db:
            created_during_lock = reconcile_unscheduled_address_validations(rec_db)
            rec_db.commit()
        assert created_during_lock == 0
        holder_db.rollback()

    # 2. Next recovery tick schedules all 13 (10 + 3)
    with isolated_db() as rec_db:
        created_after = reconcile_unscheduled_address_validations(rec_db)
        rec_db.commit()
    assert created_after == 2

    # 3. Subsequent recovery tick is idempotent (0 created)
    with isolated_db() as rec_db:
        created_again = reconcile_unscheduled_address_validations(rec_db)
        rec_db.commit()
    assert created_again == 0
