from collections.abc import Generator
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from app.database.session import get_db
from app.main import app


def _override_db_ok() -> Generator[MagicMock, None, None]:
    mock_session = MagicMock()
    mock_result = MagicMock()
    mock_result.scalar.return_value = 1
    mock_session.execute.return_value = mock_result
    yield mock_session


def _override_db_unavailable() -> Generator[MagicMock, None, None]:
    mock_session = MagicMock()
    mock_session.execute.side_effect = OperationalError(
        "SELECT 1", {}, Exception("connection refused")
    )
    yield mock_session


def test_health_returns_ok() -> None:
    client = TestClient(app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_health_db_succeeds_when_database_available() -> None:
    app.dependency_overrides[get_db] = _override_db_ok
    try:
        client = TestClient(app)
        response = client.get("/health/db")
        assert response.status_code == 200
        assert response.json() == {"status": "ok", "database": "reachable"}
    finally:
        app.dependency_overrides.clear()


def test_health_db_returns_503_when_database_unavailable() -> None:
    app.dependency_overrides[get_db] = _override_db_unavailable
    try:
        client = TestClient(app)
        response = client.get("/health/db")
        assert response.status_code == 503
        body = response.json()
        assert body == {"detail": "Database unavailable"}
        assert "password" not in str(body).lower()
    finally:
        app.dependency_overrides.clear()


def test_health_parcelo_reachable() -> None:
    with patch("app.api.health.check_parcelo_health", new=AsyncMock(return_value=True)):
        client = TestClient(app)
        response = client.get("/health/parcelo")
        assert response.status_code == 200
        assert response.json() == {"status": "ok", "parcelo": "reachable"}


def test_health_parcelo_unreachable() -> None:
    with patch("app.api.health.check_parcelo_health", new=AsyncMock(return_value=False)):
        client = TestClient(app)
        response = client.get("/health/parcelo")
        assert response.status_code == 503
        assert response.json() == {"detail": "Parcelo service unavailable"}
