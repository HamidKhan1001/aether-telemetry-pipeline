"""Redis consumer for the Aether Telemetry Pipeline.

:class:`RedisConsumer` runs as a long-lived asyncio background task.  It
polls two categories of Redis keys:

1. ``aether:telemetry:metrics`` — raw metric dictionaries published by any
   Aether service.
2. ``aether:worker:results:*``  — :class:`~models.metrics.WorkerMetric`
   records produced by the worker pool.

Each record is deserialised, classified, and forwarded to the appropriate
insert method on :class:`~pipeline.analytics.duckdb_engine.DuckDBEngine`.
Parse errors are logged and silently dropped so that a single malformed
record cannot stall the consumer.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Any, Optional

import redis.asyncio as aioredis

from core.config import Settings, get_settings
from core.logging import get_logger
from models.metrics import FrameMetric, SystemMetric, WorkerMetric
from pipeline.analytics.duckdb_engine import DuckDBEngine

logger = get_logger(__name__)

_TELEMETRY_METRICS_KEY: str = "aether:telemetry:metrics"
_WORKER_RESULTS_KEY_PREFIX: str = "aether:worker:results:"


def _now_ms() -> int:
    """Return the current UTC time as a Unix millisecond timestamp."""
    return int(datetime.now(timezone.utc).timestamp() * 1000)


class RedisConsumer:
    """Async Redis consumer that feeds metrics into the DuckDB engine.

    Args:
        redis_client: An initialised async Redis client.
        engine: A :class:`DuckDBEngine` instance to write metrics into.
        settings: Application settings; defaults to the global singleton.
    """

    def __init__(
        self,
        redis_client: aioredis.Redis,
        engine: DuckDBEngine,
        settings: Optional[Settings] = None,
    ) -> None:
        self._redis: aioredis.Redis = redis_client
        self._engine: DuckDBEngine = engine
        self._settings: Settings = settings or get_settings()
        self._running: bool = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """Start the consumer polling loop.

        Runs until :meth:`stop` is called.  All exceptions within individual
        poll cycles are caught and logged so the loop never terminates
        unexpectedly due to transient errors.
        """
        self._running = True
        poll_interval = self._settings.ingest_poll_interval_seconds

        logger.info(
            "redis_consumer_starting",
            poll_interval_ms=self._settings.INGEST_POLL_INTERVAL_MS,
        )

        while self._running:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                logger.info("redis_consumer_cancelled")
                break
            except Exception as exc:  # pylint: disable=broad-except
                logger.error(
                    "redis_consumer_poll_error",
                    error=str(exc),
                    exc_info=True,
                )

            await asyncio.sleep(poll_interval)

        logger.info("redis_consumer_stopped")

    async def stop(self) -> None:
        """Signal the consumer to stop after the current poll cycle."""
        logger.info("redis_consumer_stop_requested")
        self._running = False

    # ------------------------------------------------------------------
    # Polling
    # ------------------------------------------------------------------

    async def _poll_once(self) -> None:
        """Execute one full poll cycle across all monitored Redis keys."""
        await self._drain_telemetry_metrics()
        await self._drain_worker_results()

    async def _drain_telemetry_metrics(self) -> None:
        """Drain all records from ``aether:telemetry:metrics``."""
        while True:
            try:
                raw: Optional[bytes] = await self._redis.rpop(_TELEMETRY_METRICS_KEY)
            except Exception as exc:  # pylint: disable=broad-except
                logger.error("redis_rpop_error", key=_TELEMETRY_METRICS_KEY, error=str(exc))
                break

            if raw is None:
                break

            self._process_telemetry_record(raw)

    async def _drain_worker_results(self) -> None:
        """Scan ``aether:worker:results:*`` and drain each matching list."""
        try:
            keys: list[bytes] = await self._redis.keys(f"{_WORKER_RESULTS_KEY_PREFIX}*")
        except Exception as exc:  # pylint: disable=broad-except
            logger.error("redis_keys_scan_error", error=str(exc))
            return

        for raw_key in keys:
            key = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
            await self._drain_worker_result_list(key)

    async def _drain_worker_result_list(self, key: str) -> None:
        """Drain all records from a single worker result list."""
        while True:
            try:
                raw: Optional[bytes] = await self._redis.rpop(key)
            except Exception as exc:  # pylint: disable=broad-except
                logger.error("redis_rpop_error", key=key, error=str(exc))
                break

            if raw is None:
                break

            self._process_worker_result_record(raw, key)

    # ------------------------------------------------------------------
    # Record processing
    # ------------------------------------------------------------------

    def _process_telemetry_record(self, raw: bytes) -> None:
        """Parse and route a raw telemetry record to the correct insert method.

        The ``metric_type`` field is used to dispatch to the appropriate
        handler.  Supported values: ``frame``, ``worker``, ``system``.
        Records with unknown types are inserted as system metrics.

        Args:
            raw: Raw bytes from Redis.
        """
        try:
            data: dict[str, Any] = json.loads(raw.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.warning("telemetry_record_parse_error", error=str(exc), raw=raw[:100])
            return

        metric_type = data.get("metric_type", "").lower()

        try:
            if metric_type == "frame":
                self._insert_frame_metric(data)
            elif metric_type == "worker":
                self._insert_worker_metric(data)
            else:
                self._insert_system_metric(data)
        except Exception as exc:  # pylint: disable=broad-except
            logger.error(
                "telemetry_record_insert_error",
                metric_type=metric_type,
                error=str(exc),
                exc_info=True,
            )

    def _process_worker_result_record(self, raw: bytes, source_key: str) -> None:
        """Parse a worker result record and insert it as a WorkerMetric.

        Args:
            raw: Raw bytes from Redis.
            source_key: Redis key the record was dequeued from.
        """
        try:
            data: dict[str, Any] = json.loads(raw.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.warning(
                "worker_result_parse_error",
                key=source_key,
                error=str(exc),
            )
            return

        try:
            metric = WorkerMetric(
                job_id=str(data.get("job_id", "unknown")),
                session_id=str(data.get("session_id", "unknown")),
                model=str(data.get("model", "unknown")),
                latency_ms=float(data.get("latency_ms", 0.0)),
                token_count=int(data.get("token_count", 0)),
                ts_ms=int(data.get("ts_ms", _now_ms())),
            )
            self._engine.insert_worker_metric(metric)
            logger.debug(
                "worker_metric_inserted",
                job_id=metric.job_id,
                session_id=metric.session_id,
            )
        except Exception as exc:  # pylint: disable=broad-except
            logger.error(
                "worker_metric_insert_error",
                key=source_key,
                error=str(exc),
                exc_info=True,
            )

    # ------------------------------------------------------------------
    # Type-specific insert helpers
    # ------------------------------------------------------------------

    def _insert_frame_metric(self, data: dict[str, Any]) -> None:
        metric = FrameMetric(
            session_id=str(data["session_id"]),
            source_app=str(data["source_app"]),
            frame_count=int(data.get("frame_count", 0)),
            token_est=int(data.get("token_est", 0)),
            ts_ms=int(data.get("ts_ms", _now_ms())),
        )
        self._engine.insert_frame_metric(metric)
        logger.debug("frame_metric_inserted", session_id=metric.session_id)

    def _insert_worker_metric(self, data: dict[str, Any]) -> None:
        metric = WorkerMetric(
            job_id=str(data["job_id"]),
            session_id=str(data["session_id"]),
            model=str(data.get("model", "unknown")),
            latency_ms=float(data.get("latency_ms", 0.0)),
            token_count=int(data.get("token_count", 0)),
            ts_ms=int(data.get("ts_ms", _now_ms())),
        )
        self._engine.insert_worker_metric(metric)
        logger.debug("worker_metric_inserted", job_id=metric.job_id)

    def _insert_system_metric(self, data: dict[str, Any]) -> None:
        metric = SystemMetric(
            service=str(data.get("service", "unknown")),
            metric_name=str(data.get("metric_name", "unknown")),
            value=float(data.get("value", 0.0)),
            ts_ms=int(data.get("ts_ms", _now_ms())),
        )
        self._engine.insert_system_metric(metric)
        logger.debug("system_metric_inserted", service=metric.service)
