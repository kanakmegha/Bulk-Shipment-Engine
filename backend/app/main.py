from contextlib import asynccontextmanager
import logging
import sys

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.dev import router as dev_router
from app.api.health import router as health_router
from app.api.jobs import router as jobs_router
from app.core.config import get_settings
from app.services.worker import WorkerPool


def _configure_app_logging(log_level: str) -> None:
    """Attach a single stdout StreamHandler to the ``app`` logger without duplicates."""
    app_logger = logging.getLogger("app")
    level = getattr(logging, log_level.upper(), logging.INFO)
    app_logger.setLevel(level)
    if not app_logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
        )
        app_logger.addHandler(handler)
    app_logger.propagate = False


def create_app() -> FastAPI:
    settings = get_settings()
    _configure_app_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        pool: WorkerPool | None = None
        if settings.worker_enabled:
            pool = WorkerPool()
            _app.state.worker_pool = pool
            await pool.start()
        else:
            _app.state.worker_pool = None
        try:
            yield
        finally:
            if pool is not None:
                await pool.stop()
            _app.state.worker_pool = None

    application = FastAPI(
        title=settings.app_name,
        version="0.1.0",
        lifespan=lifespan,
    )

    application.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["*"],
    )

    application.include_router(health_router)
    application.include_router(jobs_router, prefix="/jobs")
    application.include_router(jobs_router, prefix="/api/v1/jobs")
    if settings.environment.lower() == "development":
        application.include_router(dev_router)
    return application


app = create_app()
