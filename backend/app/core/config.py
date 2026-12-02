from functools import lru_cache
from typing import List

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    app_name: str = "Bulk Shipment Enrichment Engine"
    environment: str = "development"
    log_level: str = "INFO"

    database_url: str = "postgresql+psycopg://postgres:postgres@postgres:5432/enrichment_db"
    db_pool_size: int = 20
    db_max_overflow: int = 20
    db_pool_timeout: float = 30.0
    parcelo_base_url: str = "http://parcelo:4000"
    parcelo_api_key: str = "candidate"
    parcelo_timeout_seconds: float = 3.0
    parcelo_connect_timeout: float = 3.0
    parcelo_read_timeout: float = 10.0
    parcelo_write_timeout: float = 5.0
    parcelo_pool_timeout: float = 5.0

    cors_origins: str = "http://localhost:5173,http://127.0.0.1:5173"
    max_upload_bytes: int = 10 * 1024 * 1024  # 10 MB
    ingestion_batch_size: int = 1000

    worker_enabled: bool = True
    worker_concurrency: int = 12
    persist_worker_concurrency: int = 4
    worker_poll_interval_seconds: float = 0.25
    worker_lease_seconds: float = 60.0
    worker_max_attempts: int = 5
    worker_recovery_interval_seconds: float = 10.0
    # Parcelo event cursors expire after 60s; proactively restart at 50s.
    event_cursor_max_age_seconds: float = 50.0
    event_cursor_max_restarts: int = 3
    rate_limit_mode: str = "local"

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @property
    def cors_origin_list(self) -> List[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
