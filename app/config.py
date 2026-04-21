"""Runtime configuration, loaded from environment variables.

All services (api, worker, tests) share this single settings object so we
have one source of truth and one place to document each knob.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # --- Infrastructure -----------------------------------------------------
    database_url: str = Field(
        default="postgresql+asyncpg://app:app@localhost:5432/events",
        description="SQLAlchemy async URL. SQLite is used in tests.",
    )
    redis_url: str = Field(default="redis://localhost:6379/0")

    # --- Queue --------------------------------------------------------------
    stream_name: str = Field(default="tx_events")
    consumer_group: str = Field(default="tx_workers")
    dlq_stream: str = Field(default="tx_events.dlq")

    batch_size: int = Field(default=64, ge=1, le=1000)
    block_ms: int = Field(default=2000, ge=0)
    # After N redeliveries we push the message to the DLQ stream and ack the
    # original so a poison pill can't block the consumer forever.
    max_deliveries: int = Field(default=8, ge=1)
    # Consumer will reclaim messages pending longer than this (crashed peers).
    idle_reclaim_ms: int = Field(default=30_000, ge=1000)

    # --- Business logic -----------------------------------------------------
    # Probability (0..1) that a rate lookup fakes a transient outage. Used to
    # demo retry/backoff; set to 0.0 in "production".
    rate_failure_rate: float = Field(default=0.0, ge=0.0, le=1.0)

    # --- Observability ------------------------------------------------------
    log_level: str = Field(default="INFO")

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Cached accessor - env is read once per process."""
    return Settings()
