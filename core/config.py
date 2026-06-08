"""Application configuration for the Aether Telemetry Pipeline.

Settings are loaded from environment variables (and optionally a .env file)
via Pydantic BaseSettings.  A module-level singleton is available through
:func:`get_settings` which uses ``functools.lru_cache`` for zero-overhead
repeat access.
"""

from __future__ import annotations

import functools
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Validated runtime configuration for the telemetry pipeline service.

    Attributes:
        REDIS_URL: Full Redis connection URL consumed by :class:`RedisConsumer`.
        DUCKDB_PATH: DuckDB database file path.  Use ``":memory:"`` for an
            ephemeral in-process database (default; suitable for development
            and testing).
        API_PORT: TCP port on which the FastAPI service listens.
        LOG_LEVEL: Python logging verbosity level string.
        INGEST_POLL_INTERVAL_MS: Milliseconds between Redis poll cycles inside
            :class:`RedisConsumer`.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    # --- Infrastructure ---
    REDIS_URL: str = Field(
        default="redis://localhost:6379/0",
        description="Redis connection URL",
    )

    # --- Storage ---
    DUCKDB_PATH: str = Field(
        default=":memory:",
        description="DuckDB database path (':memory:' for ephemeral)",
    )

    # --- API ---
    API_PORT: int = Field(
        default=8001,
        description="FastAPI service TCP port",
        ge=1,
        le=65535,
    )

    # --- Observability ---
    LOG_LEVEL: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        description="Logging verbosity level",
    )

    # --- Ingestion ---
    INGEST_POLL_INTERVAL_MS: int = Field(
        default=500,
        description="Milliseconds between Redis poll cycles",
        ge=10,
        le=60_000,
    )

    @field_validator("REDIS_URL")
    @classmethod
    def validate_redis_url(cls, v: str) -> str:
        """Ensure the Redis URL uses a recognised scheme."""
        if not (v.startswith("redis://") or v.startswith("rediss://")):
            raise ValueError("REDIS_URL must start with redis:// or rediss://")
        return v

    @property
    def ingest_poll_interval_seconds(self) -> float:
        """Return the ingest poll interval converted to seconds."""
        return self.INGEST_POLL_INTERVAL_MS / 1000.0


@functools.lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the cached application settings singleton.

    Returns:
        A fully validated :class:`Settings` instance.

    Raises:
        pydantic_settings.ValidationError: If required environment variables
            are missing or values fail validation.
    """
    return Settings()
