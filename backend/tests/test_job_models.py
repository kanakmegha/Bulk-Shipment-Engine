from collections.abc import Generator
from pathlib import Path
import os
import uuid

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import get_settings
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


def test_create_job_defaults(db_session: Session) -> None:
    job = Job(filename="shipments.csv")
    db_session.add(job)
    db_session.flush()

    assert job.id is not None
    assert job.filename == "shipments.csv"
    assert job.status == JobStatus.QUEUED.value
    assert job.total_rows == 0
    assert job.processed_rows == 0
    assert job.successful_rows == 0
    assert job.not_found_rows == 0
    assert job.failed_rows == 0
    assert job.created_at is not None
    assert job.created_at.tzinfo is not None
    assert job.started_at is None
    assert job.completed_at is None
    assert job.cancel_requested_at is None


def test_create_multiple_job_rows_and_shipments_with_duplicates(
    db_session: Session,
) -> None:
    """Verify 4 rows (with 3 sharing PX1234567890) map to 2 job_shipments."""
    job = Job(filename="duplicates.csv", total_rows=4)
    db_session.add(job)
    db_session.flush()

    shipment_a = JobShipment(job_id=job.id, normalized_tracking_number="PX1234567890")
    shipment_b = JobShipment(job_id=job.id, normalized_tracking_number="PX9876543210")
    db_session.add_all([shipment_a, shipment_b])
    db_session.flush()

    rows = [
        JobRow(
            job_id=job.id,
            row_index=1,
            raw_tracking_number="PX1234567890",
            normalized_tracking_number="PX1234567890",
            order_id="ORD-1",
            parse_status=ParseStatus.VALID.value,
            job_shipment_id=shipment_a.id,
        ),
        JobRow(
            job_id=job.id,
            row_index=2,
            raw_tracking_number="px-1234567890",
            normalized_tracking_number="PX1234567890",
            order_id="ORD-2",
            parse_status=ParseStatus.DUPLICATE.value,
            job_shipment_id=shipment_a.id,
        ),
        JobRow(
            job_id=job.id,
            row_index=3,
            raw_tracking_number="PX9876543210",
            normalized_tracking_number="PX9876543210",
            order_id="ORD-3",
            parse_status=ParseStatus.VALID.value,
            job_shipment_id=shipment_b.id,
        ),
        JobRow(
            job_id=job.id,
            row_index=4,
            raw_tracking_number="PX1234567890",
            normalized_tracking_number="PX1234567890",
            order_id="ORD-4",
            parse_status=ParseStatus.DUPLICATE.value,
            job_shipment_id=shipment_a.id,
        ),
    ]
    db_session.add_all(rows)
    db_session.flush()

    db_session.refresh(job)
    db_session.refresh(shipment_a)
    db_session.refresh(shipment_b)

    assert len(job.rows) == 4
    assert len(job.shipments) == 2
    assert len(shipment_a.rows) == 3
    assert len(shipment_b.rows) == 1
    assert shipment_a.lookup_status == LookupStatus.PENDING.value
    assert shipment_a.events_status == EnrichmentStepStatus.PENDING.value
    assert shipment_a.address_status == EnrichmentStepStatus.PENDING.value
    assert shipment_a.overall_status == ProcessingStatus.PENDING.value


def test_cross_job_shipment_reference_is_rejected(db_session: Session) -> None:
    """A job_row belonging to Job B must not reference a job_shipment from Job A."""
    job_a = Job(filename="job_a.csv")
    job_b = Job(filename="job_b.csv")
    db_session.add_all([job_a, job_b])
    db_session.flush()

    shipment_a = JobShipment(
        job_id=job_a.id, normalized_tracking_number="PX1234567890"
    )
    db_session.add(shipment_a)
    db_session.flush()

    cross_job_row = JobRow(
        job_id=job_b.id,
        row_index=1,
        raw_tracking_number="PX1234567890",
        normalized_tracking_number="PX1234567890",
        parse_status=ParseStatus.VALID.value,
        job_shipment_id=shipment_a.id,
    )
    db_session.add(cross_job_row)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_invalid_row_has_no_job_shipment_and_constraint_enforced(
    db_session: Session,
) -> None:
    job = Job(filename="invalid.csv", total_rows=1)
    db_session.add(job)
    db_session.flush()

    invalid_row = JobRow(
        job_id=job.id,
        row_index=1,
        raw_tracking_number="BAD-123",
        normalized_tracking_number="BAD123",
        order_id="ORD-BAD",
        parse_status=ParseStatus.INVALID.value,
        processing_status=ProcessingStatus.FAILED.value,
        error="invalid_format",
        job_shipment_id=None,
    )
    db_session.add(invalid_row)
    db_session.flush()
    assert invalid_row.job_shipment_id is None

    # Attempting to attach a job_shipment to an invalid row must violate the check constraint.
    shipment = JobShipment(job_id=job.id, normalized_tracking_number="PX1234567890")
    db_session.add(shipment)
    db_session.flush()

    bad_invalid_row = JobRow(
        job_id=job.id,
        row_index=2,
        raw_tracking_number="BAD-456",
        normalized_tracking_number="BAD456",
        parse_status=ParseStatus.INVALID.value,
        job_shipment_id=shipment.id,
    )
    db_session.add(bad_invalid_row)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_unique_job_row_index_constraint(db_session: Session) -> None:
    job = Job(filename="unique_row.csv")
    db_session.add(job)
    db_session.flush()

    db_session.add(
        JobRow(
            job_id=job.id,
            row_index=1,
            raw_tracking_number="PX1234567890",
            normalized_tracking_number="PX1234567890",
            parse_status=ParseStatus.VALID.value,
        )
    )
    db_session.flush()

    db_session.add(
        JobRow(
            job_id=job.id,
            row_index=1,
            raw_tracking_number="PX9876543210",
            normalized_tracking_number="PX9876543210",
            parse_status=ParseStatus.VALID.value,
        )
    )
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_unique_job_shipment_tracking_number_constraint(db_session: Session) -> None:
    job = Job(filename="unique_shipment.csv")
    db_session.add(job)
    db_session.flush()

    db_session.add(JobShipment(job_id=job.id, normalized_tracking_number="PX1234567890"))
    db_session.flush()

    db_session.add(JobShipment(job_id=job.id, normalized_tracking_number="PX1234567890"))
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_deleting_job_cascades_to_rows_and_shipments(db_session: Session) -> None:
    job = Job(filename="cascade.csv")
    db_session.add(job)
    db_session.flush()

    shipment = JobShipment(job_id=job.id, normalized_tracking_number="PX1234567890")
    db_session.add(shipment)
    db_session.flush()

    row = JobRow(
        job_id=job.id,
        row_index=1,
        raw_tracking_number="PX1234567890",
        normalized_tracking_number="PX1234567890",
        parse_status=ParseStatus.VALID.value,
        job_shipment_id=shipment.id,
    )
    db_session.add(row)
    db_session.flush()

    job_id = job.id
    db_session.delete(job)
    db_session.flush()

    remaining_rows = db_session.scalars(
        select(JobRow).where(JobRow.job_id == job_id)
    ).all()
    remaining_shipments = db_session.scalars(
        select(JobShipment).where(JobShipment.job_id == job_id)
    ).all()
    assert remaining_rows == []
    assert remaining_shipments == []


def test_deleting_job_shipment_nulls_only_job_shipment_id_on_rows(
    db_session: Session,
) -> None:
    """Deleting a job_shipment sets job_shipment_id=NULL while preserving job_rows."""
    job = Job(filename="delete_shipment.csv")
    db_session.add(job)
    db_session.flush()

    shipment = JobShipment(job_id=job.id, normalized_tracking_number="PX1234567890")
    db_session.add(shipment)
    db_session.flush()

    row = JobRow(
        job_id=job.id,
        row_index=1,
        raw_tracking_number="PX1234567890",
        normalized_tracking_number="PX1234567890",
        parse_status=ParseStatus.VALID.value,
        job_shipment_id=shipment.id,
    )
    db_session.add(row)
    db_session.flush()

    row_id = row.id
    db_session.delete(shipment)
    db_session.flush()
    db_session.expire_all()

    preserved_row = db_session.get(JobRow, row_id)
    assert preserved_row is not None
    assert preserved_row.job_id == job.id
    assert preserved_row.job_shipment_id is None


@pytest.mark.parametrize(
    "counter_field",
    [
        "total_rows",
        "processed_rows",
        "successful_rows",
        "not_found_rows",
        "failed_rows",
    ],
)
def test_job_counter_check_constraints(
    db_session: Session, counter_field: str
) -> None:
    job = Job(filename="bad_counter.csv", **{counter_field: -1})
    db_session.add(job)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()


def test_alembic_migration_upgrade_and_downgrade_in_isolated_database() -> None:
    """Run upgrade/downgrade against a temporary database so enrichment_db is untouched."""
    base_url = make_url(get_settings().database_url)
    temp_db = f"migration_test_{uuid.uuid4().hex[:8]}"
    temp_url = base_url.set(database=temp_db).render_as_string(hide_password=False)

    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    alembic_cfg = Config(str(alembic_ini))
    previous_env = os.environ.get("DATABASE_URL")

    try:
        os.environ["DATABASE_URL"] = temp_url
        get_settings.cache_clear()

        command.upgrade(alembic_cfg, "head")
        temp_engine = create_engine(temp_url, future=True)
        try:
            tables = set(inspect(temp_engine).get_table_names())
            assert {"jobs", "job_rows", "job_shipments"}.issubset(tables)
        finally:
            temp_engine.dispose()

        command.downgrade(alembic_cfg, "base")
        temp_engine = create_engine(temp_url, future=True)
        try:
            tables = set(inspect(temp_engine).get_table_names())
            assert "jobs" not in tables
            assert "job_rows" not in tables
            assert "job_shipments" not in tables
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
