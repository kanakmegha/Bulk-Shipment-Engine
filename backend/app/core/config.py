from functools import lru_cache
from typing import List

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    app_name: str = "Bulk Shipment Enrichment Engine"
    environment: str = "development"
    log_level: str = "INFO"

    database_url: str = "postgresql+psycopg://postgres:postgres@postgres:5432/enrichment_db"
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
