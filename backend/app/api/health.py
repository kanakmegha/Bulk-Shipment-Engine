import logging

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.database.session import check_db_connection, get_db
from app.services.parcelo_client import check_parcelo_health

logger = logging.getLogger(__name__)

router = APIRouter(tags=["health"])


@router.get("/health")
def health() -> dict[str, str]:
    """Liveness check for the FastAPI backend."""
    return {"status": "ok"}


@router.get("/health/db")
def health_db(db: Session = Depends(get_db)) -> dict[str, str]:
    """Readiness check verifying connectivity to PostgreSQL."""
    try:
        if check_db_connection(db):
            return {"status": "ok", "database": "reachable"}
    except SQLAlchemyError:
        logger.warning("Database connectivity check failed.")

    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Database unavailable",
    )


@router.get("/health/parcelo")
async def health_parcelo() -> dict[str, str]:
    """Connectivity check for the Parcelo mock service."""
    is_healthy = await check_parcelo_health()
    if is_healthy:
        return {"status": "ok", "parcelo": "reachable"}

    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Parcelo service unavailable",
    )
