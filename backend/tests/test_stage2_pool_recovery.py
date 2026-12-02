"""Focused tests for Change 2B: connection pool config and stale-connection recovery."""

from __future__ import annotations

from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError, OperationalError

from app.core.config import get_settings
from app.database.session import engine
from app.services.worker import is_transient_db_error


def test_engine_pool_configuration() -> None:
    """Verify pool_pre_ping=False and pool_recycle=300 on the shared engine."""
    assert engine.pool._pre_ping is False
    assert engine.pool._recycle == 300


def test_terminated_pooled_connection_classified_as_transient_and_recovers() -> None:
    """Simulate a PostgreSQL backend termination (restart) on a pooled connection and verify recovery."""
    test_engine = create_engine(
        get_settings().database_url,
        pool_pre_ping=False,
        pool_recycle=300,
        pool_size=1,
        max_overflow=0,
        future=True,
    )
    admin_engine = create_engine(
        get_settings().database_url,
        isolation_level="AUTOCOMMIT",
        future=True,
    )
    try:
        # 1. Checkout connection and record its backend PID, then return it to the pool.
        with test_engine.connect() as conn:
            pid = conn.execute(text("SELECT pg_backend_pid()")).scalar_one()

        # 2. Terminate that backend externally (simulating PostgreSQL restart / network drop).
        with admin_engine.connect() as admin_conn:
            admin_conn.execute(
                text("SELECT pg_terminate_backend(:pid)"), {"pid": pid}
            )

        # 3. Next query on the stale pooled connection fails with a transient DB error
        #    and SQLAlchemy invalidates the broken connection.
        caught: Exception | None = None
        try:
            with test_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
        except (OperationalError, DBAPIError) as exc:
            caught = exc

        assert caught is not None
        assert is_transient_db_error(caught) is True

        # 4. Subsequent checkout transparently opens a fresh healthy connection.
        with test_engine.connect() as conn:
            new_pid = conn.execute(text("SELECT pg_backend_pid()")).scalar_one()
            assert new_pid != pid
    finally:
        test_engine.dispose()
        admin_engine.dispose()
