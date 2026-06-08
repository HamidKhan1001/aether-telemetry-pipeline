"""FastAPI application factory for the Aether Telemetry Pipeline.

Wires together:
- DuckDB analytics engine (shared application state)
- Redis consumer (background asyncio task)
- v1 metrics router
- Health endpoint
- Structured JSON logging via structlog

Lifespan sequence
-----------------
Startup:
  1. Validate settings.
  2. Configure structured logging.
  3. Create DuckDB engine and attach to ``app.state.engine``.
  4. Connect to Redis.
  5. Start :class:`~pipeline.ingestion.redis_consumer.RedisConsumer` as a
     background asyncio task.

Shutdown:
  1. Stop the Redis consumer (graceful drain).
  2. Cancel the background task.
  3. Close the Redis connection.
  4. Close the DuckDB engine.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import redis.asyncio as aioredis
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from api.v1.metrics import router as metrics_router
from core.config import get_settings
from core.logging import configure_logging, get_logger
from pipeline.analytics.duckdb_engine import DuckDBEngine
from pipeline.ingestion.redis_consumer import RedisConsumer

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Manage application startup and graceful shutdown.

    All resources are attached to ``app.state`` so that they can be accessed
    from route handlers and dependency-injection functions.

    Yields:
        Control to FastAPI while the application is running.
    """
    settings = get_settings()
    configure_logging(log_level=settings.LOG_LEVEL)

    log = get_logger(__name__)
    log.info(
        "telemetry_pipeline_starting",
        api_port=settings.API_PORT,
        duckdb_path=settings.DUCKDB_PATH,
    )

    # --- DuckDB engine ---
    engine = DuckDBEngine(db_path=settings.DUCKDB_PATH)
    app.state.engine = engine

    # --- Redis ---
    redis_client: aioredis.Redis = aioredis.from_url(
        settings.REDIS_URL,
        encoding="utf-8",
        decode_responses=False,
        socket_connect_timeout=5,
        socket_timeout=5,
        retry_on_timeout=True,
    )

    try:
        await redis_client.ping()
        log.info("redis_connected", url=settings.REDIS_URL)
    except Exception as exc:  # pylint: disable=broad-except
        log.error("redis_connection_failed", error=str(exc))
        # Non-fatal: API still serves stale data; consumer won't start.

    # --- Redis consumer (background task) ---
    consumer = RedisConsumer(
        redis_client=redis_client,
        engine=engine,
        settings=settings,
    )
    app.state.consumer = consumer

    consumer_task: asyncio.Task[None] = asyncio.create_task(
        consumer.run(),
        name="redis-consumer",
    )
    app.state.consumer_task = consumer_task
    log.info("redis_consumer_task_started")

    # ---- yield control to FastAPI ----
    yield

    # ---- Shutdown ----
    log.info("telemetry_pipeline_shutting_down")

    await consumer.stop()

    if not consumer_task.done():
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass

    try:
        await redis_client.aclose()
        log.info("redis_connection_closed")
    except Exception as exc:  # pylint: disable=broad-except
        log.warning("redis_close_error", error=str(exc))

    engine.close()
    log.info("duckdb_engine_closed")
    log.info("telemetry_pipeline_stopped")


def create_app() -> FastAPI:
    """Construct and configure the FastAPI application.

    Returns:
        A fully configured :class:`fastapi.FastAPI` instance.
    """
    settings = get_settings()

    app = FastAPI(
        title="Aether Telemetry Pipeline",
        description=(
            "Real-time analytics API for the Project Aether distributed "
            "agent orchestration mesh.  Ingests metrics from Redis and "
            "exposes aggregated analytics via a REST API backed by DuckDB."
        ),
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )

    # CORS — tighten origins in production.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )

    # ---- Routes ----
    app.include_router(metrics_router, prefix="/v1")

    @app.get(
        "/health",
        tags=["ops"],
        summary="Health check",
        response_class=JSONResponse,
    )
    async def health() -> dict[str, str]:
        """Return a simple liveness probe response."""
        return {"status": "ok", "service": "aether-telemetry-pipeline"}

    return app


# Module-level application instance used by uvicorn.
app: FastAPI = create_app()
