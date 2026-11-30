from collections.abc import Generator
from datetime import datetime, timedelta, timezone
from pathlib import Path
import os
import uuid

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, delete, func, inspect, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.database.session import SessionLocal, engine
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    ApiRequestLog,
    InFlightReservation,
    Job,
    JobShipment,
    ProcessingTask,
    ProcessingTaskItem,
    RateLimitState,
    Shipment,
    ShipmentEvent,
    TaskItemStatus,
    TaskStatus,
    TaskType,
)


@pytest.fixture()
def db_session() -> Generator[Session, None, None]:
    """Provide a PostgreSQL session that rolls back after each test."""
    connection = engine.connect()
    transaction = connection.begin()
    session = SessionLocal(bind=connection)
    try:
        yield session
    finally:
        session.close()
        if transaction.is_active:
            transaction.rollback()
        connection.close()


def test_different_jobs_reference_same_canonical_shipment(db_session: Session) -> None:
    shipment = Shipment(
        parcelo_shipment_id="shp_1234567890",
        normalized_tracking_number="PX1234567890",
        carrier="ParceloExpress",
        status="in_transit",
        origin={"city": "Austin", "state": "TX", "country": "US"},
        destination={
            "line1": "100 Main St",
            "city": "Denver",
            "postal_code": "80202",
            "country": "US",
        },
    )
    job_a = Job(filename="job_a.csv")
    job_b = Job(filename="job_b.csv")
    db_session.add_all([shipment, job_a, job_b])
    db_session.flush()

    js_a = JobShipment(
        job_id=job_a.id,
        normalized_tracking_number="PX1234567890",
        shipment_id=shipment.id,
    )
    js_b = JobShipment(
        job_id=job_b.id,
        normalized_tracking_number="PX1234567890",
        shipment_id=shipment.id,
    )
    db_session.add_all([js_a, js_b])
    db_session.flush()

    assert js_a.shipment_id == shipment.id
    assert js_b.shipment_id == shipment.id


def test_per_job_address_deduplication_and_cross_job_fk_rejected(
    db_session: Session,
) -> None:
    job_a = Job(filename="job_a.csv")
    job_b = Job(filename="job_b.csv")
    db_session.add_all([job_a, job_b])
    db_session.flush()

    addr_a = AddressValidation(
        job_id=job_a.id,
        address_fingerprint="fp_100_main_denver_80202_us",
        normalized_address={
            "line1": "100 main st",
            "city": "denver",
            "postal_code": "80202",
            "country": "us",
        },
        validation_status=AddressValidationStatus.VALID.value,
    )
    # Same fingerprint in Job B is allowed (per-job deduplication).
    addr_b = AddressValidation(
        job_id=job_b.id,
        address_fingerprint="fp_100_main_denver_80202_us",
        normalized_address={
            "line1": "100 main st",
            "city": "denver",
            "postal_code": "80202",
            "country": "us",
        },
        validation_status=AddressValidationStatus.VALID.value,
    )
    db_session.add_all([addr_a, addr_b])
    db_session.flush()

    # Duplicate fingerprint within the same job must be rejected.
    dup_addr_a = AddressValidation(
        job_id=job_a.id,
        address_fingerprint="fp_100_main_denver_80202_us",
        normalized_address={"line1": "100 main st"},
    )
    db_session.add(dup_addr_a)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_cross_job_address_validation_fk_on_job_shipment_rejected(
    db_session: Session,
) -> None:
    job_a = Job(filename="job_a.csv")
    job_b = Job(filename="job_b.csv")
    db_session.add_all([job_a, job_b])
    db_session.flush()

    addr_a = AddressValidation(
        job_id=job_a.id,
        address_fingerprint="fp_job_a_only",
        normalized_address={"line1": "1 A St"},
    )
    db_session.add(addr_a)
    db_session.flush()

    js_b = JobShipment(
        job_id=job_b.id,
        normalized_tracking_number="PX1234567890",
        address_validation_id=addr_a.id,
    )
    db_session.add(js_b)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_duplicate_upstream_shipment_event_rejected(db_session: Session) -> None:
    shipment = Shipment(
        parcelo_shipment_id="shp_evt_01",
        normalized_tracking_number="PX1111111111",
        carrier="ParceloExpress",
        status="in_transit",
    )
    db_session.add(shipment)
    db_session.flush()

    now = datetime.now(timezone.utc)
    db_session.add(
        ShipmentEvent(
            shipment_id=shipment.id,
            upstream_event_id="evt_001",
            occurred_at=now,
            description="Picked up",
            location="Austin, TX",
            raw_payload={"event_id": "evt_001"},
        )
    )
    db_session.flush()

    db_session.add(
        ShipmentEvent(
            shipment_id=shipment.id,
            upstream_event_id="evt_001",
            occurred_at=now,
            description="Picked up (replay)",
        )
    )
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_batch_task_items_partial_outcomes_and_duplicate_rejection(
    db_session: Session,
) -> None:
    job = Job(filename="batch.csv")
    db_session.add(job)
    db_session.flush()

    js_1 = JobShipment(job_id=job.id, normalized_tracking_number="PX1000000001")
    js_2 = JobShipment(job_id=job.id, normalized_tracking_number="PX1000000002")
    db_session.add_all([js_1, js_2])
    db_session.flush()

    task = ProcessingTask(job_id=job.id, task_type=TaskType.LOOKUP_BATCH.value)
    db_session.add(task)
    db_session.flush()

    item_1 = ProcessingTaskItem(
        task_id=task.id,
        job_id=job.id,
        item_index=0,
        job_shipment_id=js_1.id,
        status=TaskItemStatus.COMPLETED.value,
        result_reference="shp_1000000001",
    )
    item_2 = ProcessingTaskItem(
        task_id=task.id,
        job_id=job.id,
        item_index=1,
        job_shipment_id=js_2.id,
        status=TaskItemStatus.RETRYABLE.value,
        error="temporarily_unavailable",
    )
    db_session.add_all([item_1, item_2])
    db_session.flush()

    assert item_1.status == TaskItemStatus.COMPLETED.value
    assert item_2.status == TaskItemStatus.RETRYABLE.value

    # Duplicate job_shipment_id within the same batch task must be rejected.
    dup_item = ProcessingTaskItem(
        task_id=task.id,
        job_id=job.id,
        item_index=2,
        job_shipment_id=js_1.id,
        status=TaskItemStatus.PENDING.value,
    )
    db_session.add(dup_item)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_invalid_task_state_and_negative_attempt_count_rejected(
    db_session: Session,
) -> None:
    job = Job(filename="task_checks.csv")
    db_session.add(job)
    db_session.flush()

    bad_status = ProcessingTask(
        job_id=job.id,
        task_type=TaskType.LOOKUP_BATCH.value,
        status="unknown_state",
    )
    db_session.add(bad_status)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()

    job2 = Job(filename="task_checks_2.csv")
    db_session.add(job2)
    db_session.flush()

    bad_attempts = ProcessingTask(
        job_id=job2.id,
        task_type=TaskType.EVENTS_PAGE.value,
        attempt_count=-1,
    )
    db_session.add(bad_attempts)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_lease_token_pagination_checkpoint_and_ready_expired_queries(
    db_session: Session,
) -> None:
    job = Job(filename="lease_test.csv")
    db_session.add(job)
    db_session.flush()

    js = JobShipment(job_id=job.id, normalized_tracking_number="PX2000000001")
    db_session.add(js)
    db_session.flush()

    now = datetime.now(timezone.utc)
    lease_token = uuid.uuid4()

    ready_task = ProcessingTask(
        job_id=job.id,
        task_type=TaskType.LOOKUP_BATCH.value,
        status=TaskStatus.QUEUED.value,
        available_at=now - timedelta(seconds=5),
    )
    expired_running_task = ProcessingTask(
        job_id=job.id,
        task_type=TaskType.EVENTS_PAGE.value,
        status=TaskStatus.RUNNING.value,
        job_shipment_id=js.id,
        locked_by="worker-1",
        lease_token=lease_token,
        lease_until=now - timedelta(seconds=10),
        heartbeat_at=now - timedelta(seconds=30),
        started_at=now - timedelta(seconds=40),
        next_cursor="cur_page_2",
        pages_completed=1,
        records_fetched=50,
        last_page_fetched_at=now - timedelta(seconds=20),
    )
    db_session.add_all([ready_task, expired_running_task])
    db_session.flush()

    ready = db_session.scalars(
        select(ProcessingTask).where(
            ProcessingTask.job_id == job.id,
            ProcessingTask.status.in_([TaskStatus.QUEUED.value, TaskStatus.RETRY_WAIT.value]),
            ProcessingTask.available_at <= now,
        )
    ).all()
    assert [t.id for t in ready] == [ready_task.id]

    expired = db_session.scalars(
        select(ProcessingTask).where(
            ProcessingTask.job_id == job.id,
            ProcessingTask.status == TaskStatus.RUNNING.value,
            ProcessingTask.lease_until < now,
        )
    ).all()
    assert [t.id for t in expired] == [expired_running_task.id]
    assert expired[0].lease_token == lease_token
    assert expired[0].next_cursor == "cur_page_2"
    assert expired[0].pages_completed == 1
    assert expired[0].records_fetched == 50


def test_rate_limit_state_seeded_and_api_request_log_persists(
    db_session: Session,
) -> None:
    buckets = db_session.scalars(select(RateLimitState)).all()
    by_name = {b.bucket_name: b for b in buckets}
    assert set(by_name.keys()) == {"global", "core", "validate"}
    assert by_name["global"].max_concurrency == 16
    assert by_name["core"].burst_capacity == 100
    assert by_name["validate"].burst_capacity == 2

    log_entry = ApiRequestLog(
        endpoint="/v1/shipments:batchLookup",
        attempt_number=1,
        http_status=429,
        duration_ms=42,
        error_type="rate_limited",
        error_message="Retry-After: 2",
    )
    db_session.add(log_entry)
    db_session.flush()
    assert log_entry.id is not None


def test_global_concurrency_cap_enforced_at_database_level(
    db_session: Session,
) -> None:
    global_bucket = db_session.get(RateLimitState, "global")
    assert global_bucket is not None
    global_bucket.in_flight_count = 16
    db_session.flush()

    global_bucket.in_flight_count = 17
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_rolling_10s_429_window_query_detects_burst(db_session: Session) -> None:
    now = datetime.now(timezone.utc)
    # 11 HTTP 429 responses within the last 10 seconds + 1 older than 10s.
    logs = [
        ApiRequestLog(
            endpoint="/v1/shipments:batchLookup",
            attempt_number=1,
            http_status=429,
            duration_ms=10,
            request_timestamp=now - timedelta(seconds=i * 0.5),
            error_type="rate_limited",
        )
        for i in range(11)
    ]
    logs.append(
        ApiRequestLog(
            endpoint="/v1/shipments:batchLookup",
            attempt_number=1,
            http_status=429,
            duration_ms=10,
            request_timestamp=now - timedelta(seconds=15),
            error_type="rate_limited",
        )
    )
    db_session.add_all(logs)
    db_session.flush()

    rolling_count = db_session.scalar(
        select(func.count(ApiRequestLog.id)).where(
            ApiRequestLog.http_status == 429,
            ApiRequestLog.request_timestamp >= now - timedelta(seconds=10),
        )
    )
    assert rolling_count == 11


def test_batch_size_limits_enforced_for_lookup_25_and_address_10(
    db_session: Session,
) -> None:
    job = Job(filename="batch_limits.csv")
    db_session.add(job)
    db_session.flush()

    js = JobShipment(job_id=job.id, normalized_tracking_number="PX3000000001")
    addr = AddressValidation(
        job_id=job.id,
        address_fingerprint="fp_batch_limit_test",
        normalized_address={"line1": "1 Test Way"},
    )
    lookup_task = ProcessingTask(job_id=job.id, task_type=TaskType.LOOKUP_BATCH.value)
    addr_task = ProcessingTask(
        job_id=job.id, task_type=TaskType.ADDRESS_VALIDATE_BATCH.value
    )
    db_session.add_all([js, addr, lookup_task, addr_task])
    db_session.flush()

    # 26th lookup item (index 25) must be rejected.
    bad_lookup_item = ProcessingTaskItem(
        task_id=lookup_task.id,
        job_id=job.id,
        item_index=25,
        job_shipment_id=js.id,
    )
    db_session.add(bad_lookup_item)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()

    # Re-create parent objects in clean transaction for address batch test.
    job2 = Job(filename="batch_limits_addr.csv")
    db_session.add(job2)
    db_session.flush()
    addr2 = AddressValidation(
        job_id=job2.id,
        address_fingerprint="fp_batch_limit_test_2",
        normalized_address={"line1": "2 Test Way"},
    )
    addr_task2 = ProcessingTask(
        job_id=job2.id, task_type=TaskType.ADDRESS_VALIDATE_BATCH.value
    )
    db_session.add_all([addr2, addr_task2])
    db_session.flush()

    # 11th address validation item (index 10) must be rejected.
    bad_addr_item = ProcessingTaskItem(
        task_id=addr_task2.id,
        job_id=job2.id,
        item_index=10,
        address_fingerprint=addr2.address_fingerprint,
    )
    db_session.add(bad_addr_item)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_stale_worker_lease_token_fencing(db_session: Session) -> None:
    """A stale worker with an old lease_token cannot overwrite a reclaimed task."""
    job = Job(filename="fencing.csv")
    db_session.add(job)
    db_session.flush()

    js = JobShipment(job_id=job.id, normalized_tracking_number="PX4000000001")
    db_session.add(js)
    db_session.flush()

    token_worker_1 = uuid.uuid4()
    token_worker_2 = uuid.uuid4()

    task = ProcessingTask(
        job_id=job.id,
        job_shipment_id=js.id,
        task_type=TaskType.EVENTS_PAGE.value,
        status=TaskStatus.RUNNING.value,
        locked_by="worker-2",
        lease_token=token_worker_2,
        next_cursor="cur_from_worker_2",
    )
    db_session.add(task)
    db_session.flush()

    # Stale worker-1 attempts to advance cursor using its old lease_token.
    result = db_session.execute(
        update(ProcessingTask)
        .where(
            ProcessingTask.id == task.id,
            ProcessingTask.lease_token == token_worker_1,
            ProcessingTask.status == TaskStatus.RUNNING.value,
        )
        .values(next_cursor="stale_cursor_from_worker_1")
    )
    assert result.rowcount == 0
    db_session.refresh(task)
    assert task.next_cursor == "cur_from_worker_2"


def test_in_flight_reservations_create_expire_reclaim_and_global_cap(
    db_session: Session,
) -> None:
    now = datetime.now(timezone.utc)
    # Lock global row as the future coordinator will, then reserve 16 slots across buckets.
    global_row = db_session.scalars(
        select(RateLimitState)
        .where(RateLimitState.bucket_name == "global")
        .with_for_update()
    ).one()
    assert global_row.max_concurrency == 16

    reservations = [
        InFlightReservation(
            worker_id=f"worker-{i % 2}",
            bucket_name="core" if i < 14 else "validate",
            endpoint="/v1/shipments:batchLookup" if i < 14 else "/v1/addresses:validate",
            created_at=now - timedelta(seconds=10),
            expires_at=now + timedelta(seconds=20) if i < 14 else now - timedelta(seconds=1),
        )
        for i in range(16)
    ]
    db_session.add_all(reservations)
    db_session.flush()

    # Reclaim the 2 expired reservations (simulating crashed worker slots).
    reclaimed = db_session.execute(
        delete(InFlightReservation).where(InFlightReservation.expires_at <= now)
    )
    assert reclaimed.rowcount == 2

    active_count = db_session.scalar(
        select(func.count(InFlightReservation.id)).where(
            InFlightReservation.expires_at > now
        )
    )
    assert active_count == 14


def test_duplicate_item_index_within_task_rejected(db_session: Session) -> None:
    job = Job(filename="dup_idx.csv")
    db_session.add(job)
    db_session.flush()

    js1 = JobShipment(job_id=job.id, normalized_tracking_number="PX5000000001")
    js2 = JobShipment(job_id=job.id, normalized_tracking_number="PX5000000002")
    task = ProcessingTask(job_id=job.id, task_type=TaskType.LOOKUP_BATCH.value)
    db_session.add_all([js1, js2, task])
    db_session.flush()

    db_session.add(
        ProcessingTaskItem(
            task_id=task.id, job_id=job.id, item_index=0, job_shipment_id=js1.id
        )
    )
    db_session.flush()

    db_session.add(
        ProcessingTaskItem(
            task_id=task.id, job_id=job.id, item_index=0, job_shipment_id=js2.id
        )
    )
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_events_page_requires_job_shipment_id(db_session: Session) -> None:
    job = Job(filename="events_req.csv")
    db_session.add(job)
    db_session.flush()

    bad_task = ProcessingTask(
        job_id=job.id,
        task_type=TaskType.EVENTS_PAGE.value,
        job_shipment_id=None,
    )
    db_session.add(bad_task)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_single_active_events_page_per_shipment_and_allows_after_completion(
    db_session: Session,
) -> None:
    job = Job(filename="events_unique.csv")
    db_session.add(job)
    db_session.flush()

    js = JobShipment(job_id=job.id, normalized_tracking_number="PX6000000001")
    db_session.add(js)
    db_session.flush()

    t1 = ProcessingTask(
        job_id=job.id,
        job_shipment_id=js.id,
        task_type=TaskType.EVENTS_PAGE.value,
        status=TaskStatus.RUNNING.value,
    )
    db_session.add(t1)
    db_session.flush()

    # Second active events_page task for the same shipment must be rejected.
    t2 = ProcessingTask(
        job_id=job.id,
        job_shipment_id=js.id,
        task_type=TaskType.EVENTS_PAGE.value,
        status=TaskStatus.QUEUED.value,
    )
    db_session.add(t2)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()

    # Once the first task is completed, a new events_page task is allowed.
    job2 = Job(filename="events_unique_2.csv")
    db_session.add(job2)
    db_session.flush()
    js2 = JobShipment(job_id=job2.id, normalized_tracking_number="PX6000000002")
    db_session.add(js2)
    db_session.flush()

    t_done = ProcessingTask(
        job_id=job2.id,
        job_shipment_id=js2.id,
        task_type=TaskType.EVENTS_PAGE.value,
        status=TaskStatus.COMPLETED.value,
    )
    t_next = ProcessingTask(
        job_id=job2.id,
        job_shipment_id=js2.id,
        task_type=TaskType.EVENTS_PAGE.value,
        status=TaskStatus.QUEUED.value,
    )
    db_session.add_all([t_done, t_next])
    db_session.flush()
    assert t_next.id is not None


def test_incremental_migration_0001_to_0002_and_back_in_isolated_db() -> None:
    """Verify upgrading from 0001 -> 0002 with existing data, then downgrading."""
    base_url = make_url(get_settings().database_url)
    temp_db = f"migration_0002_test_{uuid.uuid4().hex[:8]}"
    temp_url = base_url.set(database=temp_db).render_as_string(hide_password=False)

    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    alembic_cfg = Config(str(alembic_ini))
    previous_env = os.environ.get("DATABASE_URL")

    try:
        os.environ["DATABASE_URL"] = temp_url
        get_settings.cache_clear()

        # 1. Start at 0001 and insert a job to confirm existing data survives 0002.
        command.upgrade(alembic_cfg, "0001_core_job_tables")
        temp_engine = create_engine(temp_url, future=True)
        try:
            with temp_engine.begin() as conn:
                conn.execute(
                    text(
                        "INSERT INTO jobs (id, filename) VALUES (:id, 'existing.csv')"
                    ),
                    {"id": str(uuid.uuid4())},
                )
        finally:
            temp_engine.dispose()

        # 2. Upgrade to head (0002) and verify all 9 tables + existing job row.
        command.upgrade(alembic_cfg, "head")
        temp_engine = create_engine(temp_url, future=True)
        try:
            tables = set(inspect(temp_engine).get_table_names())
            expected = {
                "jobs",
                "job_rows",
                "job_shipments",
                "shipments",
                "shipment_events",
                "address_validations",
                "processing_tasks",
                "processing_task_items",
                "rate_limit_state",
                "api_request_logs",
            }
            assert expected.issubset(tables)
            with temp_engine.connect() as conn:
                count = conn.execute(text("SELECT COUNT(*) FROM jobs")).scalar()
                assert count == 1
        finally:
            temp_engine.dispose()

        # 3. Downgrade to 0001 and verify 0002 tables are cleanly removed.
        command.downgrade(alembic_cfg, "0001_core_job_tables")
        temp_engine = create_engine(temp_url, future=True)
        try:
            tables = set(inspect(temp_engine).get_table_names())
            assert "shipments" not in tables
            assert "processing_tasks" not in tables
            assert {"jobs", "job_rows", "job_shipments"}.issubset(tables)
        finally:
            temp_engine.dispose()
    finally:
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
