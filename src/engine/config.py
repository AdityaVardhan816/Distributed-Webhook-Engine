from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Configuration for API server and worker pool."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    engine_env: Literal["local", "production"] = "local"
    api_host: str = "0.0.0.0"
    api_port: int = 8100
    log_level: str = "INFO"

    database_url: str = "sqlite+aiosqlite:///./webhook_engine.db"
    redis_url: str = "redis://localhost:6379/1"
    use_external_redis: bool = False

    # Worker pool configuration
    embedded_worker: bool = True
    worker_concurrency: int = Field(default=16, ge=1, le=256)
    worker_poll_interval_sec: float = Field(default=0.1, gt=0.01)
    worker_batch_size: int = Field(default=25, ge=1, le=500)
    task_lease_seconds: float = Field(default=30.0, gt=1.0)
    reaper_interval_sec: float = Field(default=5.0, gt=0.2)

    # Delivery retry, backoff, and endpoint circuit breaker
    max_delivery_attempts: int = Field(default=5, ge=1, le=20)
    base_backoff_seconds: float = Field(default=0.5, gt=0.01)
    max_backoff_seconds: float = Field(default=30.0, gt=0.1)
    delivery_timeout_seconds: float = Field(default=5.0, gt=0.1)
    cb_failure_threshold: int = Field(default=5, ge=1)
    cb_cooldown_seconds: float = Field(default=15.0, gt=0.1)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
