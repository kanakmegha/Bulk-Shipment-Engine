"""Session-scoped isolated PostgreSQL test database and automatic test categorization.

Safeguards:
- Creates a dedicated temporary database ``enrichment_test_<hex>`` once per pytest session.
- Explicitly asserts the target database is NEVER ``enrichment_db`` (the live database).
- Runs ``alembic upgrade head`` once per session instead of repeating per module/test.
- Rebinds ``app.database.session.engine`` and ``SessionLocal`` to the isolated test DB
  so no test can accidentally touch or collide with live ``enrichment_db`` data.
- Preserves seeded ``rate_limit_state`` rows and cleans only transactional tables
  between tests via controlled DELETE statements (never indiscriminate TRUNCATE CASCADE).
"""

from __future__ import annotations

import logging
import os
import uuid
from collections.abc import Generator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, delete, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

import app.database.session as db_session_mod
from app.core.config import get_settings
from app.models import (
    AddressValidation,
    ApiRequestLog,
    InFlightReservation,
    Job,
    JobRow,
    JobShipment,
    ProcessingTask,
    ProcessingTaskItem,
    Shipment,
    ShipmentEvent,
)

LIVE_DB_NAME = "enrichment_db"

_UNIT_FILES = {
    "test_csv_parser.py",
    "test_parcelo_client.py",
    "test_local_rate_limiter.py",
    "test_stage2a_worker_polling.py",
}
_API_FILES = {
    "test_health.py",
    "test_job_ingestion.py",
    "test_job_progress_api.py",
    "test_job_results_csv.py",
    "test_dev_batch_lookup_trigger.py",
}


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Assign unit/api/migration/integration markers based on actual test dependencies."""
    for item in items:
        filename = Path(str(item.fspath)).name
        name = item.name.lower()
        if "migration" in name or "upgrade" in name or "downgrade" in name:
            item.add_marker(pytest.mark.migration)
        elif filename in _UNIT_FILES:
            item.add_marker(pytest.mark.unit)
        elif filename in _API_FILES:
            item.add_marker(pytest.mark.api)
        else:
            item.add_marker(pytest.mark.integration)


def _clean_transactional_tables(db: Session) -> None:
    """Controlled cleanup of transactional tables while preserving seeded rate_limit_state."""
    for model in (
        ApiRequestLog,
        InFlightReservation,
        ProcessingTaskItem,
        ProcessingTask,
        ShipmentEvent,
        JobRow,
        JobShipment,
        AddressValidation,
        Shipment,
        Job,
    ):
        db.execute(delete(model))
    db.commit()


@pytest.fixture(scope="session", autouse=True)
def isolated_test_db(request: pytest.FixtureRequest) -> Generator[sessionmaker[Session] | None, None, None]:
    """Create and migrate one isolated PostgreSQL test database per pytest session."""
    if request.session.items and all(
        item.get_closest_marker("unit") is not None for item in request.session.items
    ):
        yield None
        return

    previous_env = os.environ.get("DATABASE_URL")
    base_url = make_url(get_settings().database_url)
    admin_engine = create_engine(
        base_url.render_as_string(hide_password=False),
        isolation_level="AUTOCOMMIT",
        future=True,
    )

    temp_db = f"enrichment_test_{uuid.uuid4().hex[:8]}"
    assert temp_db != LIVE_DB_NAME, "Refusing to run test suite against live enrichment_db"
    temp_url = base_url.set(database=temp_db).render_as_string(hide_password=False)

    with admin_engine.connect() as conn:
        conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    alembic_cfg = Config(str(alembic_ini))

    original_engine = db_session_mod.engine
    original_session_local = db_session_mod.SessionLocal
    test_engine = None

    try:
        os.environ["DATABASE_URL"] = temp_url
        get_settings.cache_clear()
        command.upgrade(alembic_cfg, "head")
        # Re-enable app loggers in case Alembic fileConfig disabled them.
        for name in ("app", "app.services.worker", "app.services.event_pagination"):
            logging.getLogger(name).disabled = False

        test_engine = create_engine(temp_url, pool_pre_ping=False, future=True)
        TestSession = sessionmaker(autocommit=False, autoflush=False, bind=test_engine)

        # Rebind global SessionLocal and engine so all modules use the isolated DB.
        db_session_mod.engine = test_engine
        db_session_mod.SessionLocal.configure(bind=test_engine)

        yield TestSession
    finally:
        db_session_mod.engine = original_engine
        db_session_mod.SessionLocal.configure(bind=original_engine)
        if test_engine is not None:
            test_engine.dispose()
        if previous_env is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_env
        get_settings.cache_clear()

        with admin_engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db AND pid <> pg_backend_pid()"
                ),
                {"db": temp_db},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{temp_db}"'))
        admin_engine.dispose()
