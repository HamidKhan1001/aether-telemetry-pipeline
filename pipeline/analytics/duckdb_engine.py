"""DuckDB analytics engine for the Aether Telemetry Pipeline.

:class:`DuckDBEngine` owns a single DuckDB connection and exposes typed
insert/query methods for the three metric tables.  A threading lock guards
all database operations so the engine can be shared safely between the
FastAPI request handlers (running on the asyncio thread) and the background
:class:`~pipeline.ingestion.redis_consumer.RedisConsumer` task.

Schema
------
- ``frame_metrics``  — Per-batch ingest statistics.
- ``worker_metrics`` — Per-job LLM execution statistics.
- ``system_metrics`` — Generic service health indicators.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Any, Generator

import duckdb

from models.metrics import FrameMetric, MetricSummary, SystemMetric, WorkerMetric

# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

_DDL_FRAME_METRICS = """
CREATE TABLE IF NOT EXISTS frame_metrics (
    session_id  VARCHAR      NOT NULL,
    source_app  VARCHAR      NOT NULL,
    frame_count INTEGER      NOT NULL,
    token_est   INTEGER      NOT NULL,
    ts_ms       BIGINT       NOT NULL
);
"""

_DDL_WORKER_METRICS = """
CREATE TABLE IF NOT EXISTS worker_metrics (
    job_id      VARCHAR      NOT NULL,
    session_id  VARCHAR      NOT NULL,
    model       VARCHAR      NOT NULL,
    latency_ms  DOUBLE       NOT NULL,
    token_count INTEGER      NOT NULL,
    ts_ms       BIGINT       NOT NULL
);
"""

_DDL_SYSTEM_METRICS = """
CREATE TABLE IF NOT EXISTS system_metrics (
    service      VARCHAR  NOT NULL,
    metric_name  VARCHAR  NOT NULL,
    value        DOUBLE   NOT NULL,
    ts_ms        BIGINT   NOT NULL
);
"""


class DuckDBEngine:
    """Thread-safe DuckDB analytics engine.

    Args:
        db_path: Path to the DuckDB file, or ``":memory:"`` for an ephemeral
            in-process database.
    """

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path: str = db_path
        self._lock: threading.Lock = threading.Lock()
        self._conn: duckdb.DuckDBPyConnection = duckdb.connect(db_path)
        self._create_tables()

    # ------------------------------------------------------------------
    # Table creation
    # ------------------------------------------------------------------

    def _create_tables(self) -> None:
        """Create all metric tables (idempotent — uses IF NOT EXISTS)."""
        with self._locked_conn() as conn:
            conn.execute(_DDL_FRAME_METRICS)
            conn.execute(_DDL_WORKER_METRICS)
            conn.execute(_DDL_SYSTEM_METRICS)

    # ------------------------------------------------------------------
    # Context manager
    # ------------------------------------------------------------------

    @contextmanager
    def _locked_conn(self) -> Generator[duckdb.DuckDBPyConnection, None, None]:
        """Acquire the thread lock and yield the underlying connection."""
        with self._lock:
            yield self._conn

    # ------------------------------------------------------------------
    # Insert methods
    # ------------------------------------------------------------------

    def insert_frame_metric(self, metric: FrameMetric) -> None:
        """Insert a single :class:`~models.metrics.FrameMetric` row.

        Args:
            metric: The frame metric to persist.
        """
        with self._locked_conn() as conn:
            conn.execute(
                """
                INSERT INTO frame_metrics
                    (session_id, source_app, frame_count, token_est, ts_ms)
                VALUES (?, ?, ?, ?, ?)
                """,
                [
                    metric.session_id,
                    metric.source_app,
                    metric.frame_count,
                    metric.token_est,
                    metric.ts_ms,
                ],
            )

    def insert_worker_metric(self, metric: WorkerMetric) -> None:
        """Insert a single :class:`~models.metrics.WorkerMetric` row.

        Args:
            metric: The worker metric to persist.
        """
        with self._locked_conn() as conn:
            conn.execute(
                """
                INSERT INTO worker_metrics
                    (job_id, session_id, model, latency_ms, token_count, ts_ms)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    metric.job_id,
                    metric.session_id,
                    metric.model,
                    metric.latency_ms,
                    metric.token_count,
                    metric.ts_ms,
                ],
            )

    def insert_system_metric(self, metric: SystemMetric) -> None:
        """Insert a single :class:`~models.metrics.SystemMetric` row.

        Args:
            metric: The system metric to persist.
        """
        with self._locked_conn() as conn:
            conn.execute(
                """
                INSERT INTO system_metrics
                    (service, metric_name, value, ts_ms)
                VALUES (?, ?, ?, ?)
                """,
                [
                    metric.service,
                    metric.metric_name,
                    metric.value,
                    metric.ts_ms,
                ],
            )

    # ------------------------------------------------------------------
    # Query methods
    # ------------------------------------------------------------------

    def get_summary(self) -> list[MetricSummary]:
        """Return an aggregated summary for each source application.

        Joins ``frame_metrics`` and ``worker_metrics`` on ``session_id`` to
        compute per-app aggregations.

        Returns:
            A list of :class:`~models.metrics.MetricSummary` objects, one
            per distinct ``source_app``.
        """
        query = """
        SELECT
            f.source_app,
            COALESCE(SUM(f.frame_count), 0)               AS total_frames,
            COALESCE(SUM(f.token_est),   0)               AS total_tokens,
            COALESCE(AVG(f.frame_count), 0.0)             AS avg_batch_size,
            COALESCE(AVG(w.latency_ms),  0.0)             AS avg_latency_ms,
            COALESCE(
                PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY w.latency_ms),
                0.0
            )                                             AS p95_latency_ms
        FROM frame_metrics f
        LEFT JOIN worker_metrics w
            ON f.session_id = w.session_id
        GROUP BY f.source_app
        ORDER BY total_frames DESC
        """
        with self._locked_conn() as conn:
            rows = conn.execute(query).fetchall()

        return [
            MetricSummary(
                source_app=row[0],
                total_frames=int(row[1]),
                total_tokens=int(row[2]),
                avg_batch_size=float(row[3]),
                avg_latency_ms=float(row[4]),
                p95_latency_ms=float(row[5]),
            )
            for row in rows
        ]

    def get_token_velocity(self, window_minutes: int = 5) -> dict[str, Any]:
        """Return token ingestion velocity over a sliding time window.

        Args:
            window_minutes: Number of minutes to look back from the most
                recent metric timestamp.

        Returns:
            A dictionary with keys ``window_minutes``, ``total_tokens``,
            ``total_frames``, ``tokens_per_minute``, and ``frames_per_minute``.
        """
        query = """
        WITH latest AS (
            SELECT MAX(ts_ms) AS max_ts FROM frame_metrics
        )
        SELECT
            COALESCE(SUM(f.token_est),   0) AS total_tokens,
            COALESCE(SUM(f.frame_count), 0) AS total_frames,
            COUNT(*)                         AS batch_count
        FROM frame_metrics f, latest
        WHERE f.ts_ms >= (latest.max_ts - ? * 60 * 1000)
        """
        with self._locked_conn() as conn:
            row = conn.execute(query, [window_minutes]).fetchone()

        total_tokens = int(row[0]) if row else 0
        total_frames = int(row[1]) if row else 0

        return {
            "window_minutes": window_minutes,
            "total_tokens": total_tokens,
            "total_frames": total_frames,
            "tokens_per_minute": round(total_tokens / max(window_minutes, 1), 2),
            "frames_per_minute": round(total_frames / max(window_minutes, 1), 2),
        }

    def get_session_stats(self, session_id: str) -> dict[str, Any]:
        """Return aggregated statistics for a single session.

        Args:
            session_id: The session identifier to query.

        Returns:
            A dictionary containing frame, token, and latency aggregations
            for the requested session.
        """
        frame_query = """
        SELECT
            COUNT(*)            AS batch_count,
            SUM(frame_count)    AS total_frames,
            SUM(token_est)      AS total_tokens,
            MIN(ts_ms)          AS first_ts_ms,
            MAX(ts_ms)          AS last_ts_ms
        FROM frame_metrics
        WHERE session_id = ?
        """
        worker_query = """
        SELECT
            COUNT(*)                                                  AS job_count,
            COALESCE(AVG(latency_ms),   0.0)                         AS avg_latency_ms,
            COALESCE(MAX(latency_ms),   0.0)                         AS max_latency_ms,
            COALESCE(SUM(token_count),  0)                           AS total_tokens_used,
            COALESCE(
                PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms),
                0.0
            )                                                        AS p95_latency_ms
        FROM worker_metrics
        WHERE session_id = ?
        """
        with self._locked_conn() as conn:
            f_row = conn.execute(frame_query, [session_id]).fetchone()
            w_row = conn.execute(worker_query, [session_id]).fetchone()

        return {
            "session_id": session_id,
            "batch_count": int(f_row[0]) if f_row else 0,
            "total_frames": int(f_row[1] or 0) if f_row else 0,
            "total_token_est": int(f_row[2] or 0) if f_row else 0,
            "first_ts_ms": int(f_row[3] or 0) if f_row else 0,
            "last_ts_ms": int(f_row[4] or 0) if f_row else 0,
            "job_count": int(w_row[0]) if w_row else 0,
            "avg_latency_ms": float(w_row[1] or 0.0) if w_row else 0.0,
            "max_latency_ms": float(w_row[2] or 0.0) if w_row else 0.0,
            "total_tokens_used": int(w_row[3] or 0) if w_row else 0,
            "p95_latency_ms": float(w_row[4] or 0.0) if w_row else 0.0,
        }

    def get_error_rate(self) -> float:
        """Calculate the service error rate from system metrics.

        Reads ``error_count`` and ``request_count`` metrics from
        ``system_metrics`` and returns the ratio.

        Returns:
            A float between 0.0 and 1.0 representing the error rate.
            Returns 0.0 when no request metrics are available.
        """
        query = """
        SELECT
            SUM(CASE WHEN metric_name = 'error_count'   THEN value ELSE 0 END) AS errors,
            SUM(CASE WHEN metric_name = 'request_count' THEN value ELSE 0 END) AS requests
        FROM system_metrics
        """
        with self._locked_conn() as conn:
            row = conn.execute(query).fetchone()

        if not row or not row[1] or row[1] == 0:
            return 0.0

        return round(float(row[0]) / float(row[1]), 6)

    def close(self) -> None:
        """Close the underlying DuckDB connection."""
        with self._lock:
            self._conn.close()
