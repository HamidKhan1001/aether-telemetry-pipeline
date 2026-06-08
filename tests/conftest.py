"""Shared pytest fixtures for the aether-telemetry-pipeline test suite."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from httpx import AsyncClient

from models.metrics import FrameMetric, SystemMetric, WorkerMetric
from pipeline.analytics.duckdb_engine import DuckDBEngine


# ---------------------------------------------------------------------------
# DuckDB engine fixture (in-memory)
# ---------------------------------------------------------------------------


@pytest.fixture
def engine() -> DuckDBEngine:
    """Return a fresh in-memory :class:`DuckDBEngine` for each test."""
    db = DuckDBEngine(db_path=":memory:")
    yield db
    db.close()


# ---------------------------------------------------------------------------
# Redis mock fixture
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_redis() -> AsyncMock:
    """Return a fully-mocked async Redis client."""
    client = AsyncMock()
    client.rpop = AsyncMock(return_value=None)
    client.keys = AsyncMock(return_value=[])
    client.lpush = AsyncMock(return_value=1)
    client.ping = AsyncMock(return_value=True)
    client.close = AsyncMock()
    client.aclose = AsyncMock()
    return client


# ---------------------------------------------------------------------------
# Sample metric fixtures
# ---------------------------------------------------------------------------


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


@pytest.fixture
def sample_frame_metric() -> FrameMetric:
    return FrameMetric(
        session_id="session-test-001",
        source_app="aether-ingest",
        frame_count=25,
        token_est=5000,
        ts_ms=_now_ms(),
    )


@pytest.fixture
def sample_worker_metric() -> WorkerMetric:
    return WorkerMetric(
        job_id="3fa85f64-5717-4562-b3fc-2c963f66afa6",
        session_id="session-test-001",
        model="claude-sonnet-4-6",
        latency_ms=850.0,
        token_count=512,
        ts_ms=_now_ms(),
    )


@pytest.fixture
def sample_system_metric() -> SystemMetric:
    return SystemMetric(
        service="aether-worker-pool",
        metric_name="queue_depth",
        value=17.0,
        ts_ms=_now_ms(),
    )


# ---------------------------------------------------------------------------
# FastAPI test client fixture
# ---------------------------------------------------------------------------


@pytest.fixture
def test_client(engine: DuckDBEngine) -> TestClient:
    """Return a synchronous test client wired to a fresh in-memory engine.

    The lifespan is bypassed; the engine is injected directly into
    ``app.state`` so that route dependencies can resolve it.
    """
    from api.main import create_app

    application = create_app()
    application.state.engine = engine

    # Prevent lifespan from running (no Redis needed for unit tests).
    with TestClient(application, raise_server_exceptions=True) as client:
        yield client


# ---------------------------------------------------------------------------
# Settings override
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def override_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Inject safe test defaults for all environment variables."""
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DUCKDB_PATH", ":memory:")
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")

    from core.config import get_settings
    get_settings.cache_clear()
