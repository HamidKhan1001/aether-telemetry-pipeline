"""Unit and integration tests for the Aether Telemetry Pipeline.

Coverage:
- DuckDBEngine insert + query operations
- get_summary() aggregation correctness
- get_token_velocity() sliding window
- API /v1/metrics/summary endpoint
- API /v1/metrics/velocity endpoint
- API /v1/metrics/session/{session_id} endpoint
- API /v1/metrics/error-rate endpoint
- API /v1/metrics/ingest (manual push)
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from models.metrics import FrameMetric, MetricSummary, SystemMetric, WorkerMetric
from pipeline.analytics.duckdb_engine import DuckDBEngine
from pipeline.ingestion.redis_consumer import RedisConsumer


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


# ===========================================================================
# DuckDBEngine — insert + basic query
# ===========================================================================


class TestDuckDBEngineInsert:
    """Verify that insert methods write rows that are subsequently queryable."""

    def test_insert_frame_metric(self, engine: DuckDBEngine, sample_frame_metric: FrameMetric) -> None:
        engine.insert_frame_metric(sample_frame_metric)
        with engine._locked_conn() as conn:
            count = conn.execute("SELECT COUNT(*) FROM frame_metrics").fetchone()[0]
        assert count == 1

    def test_insert_worker_metric(
        self, engine: DuckDBEngine, sample_worker_metric: WorkerMetric
    ) -> None:
        engine.insert_worker_metric(sample_worker_metric)
        with engine._locked_conn() as conn:
            count = conn.execute("SELECT COUNT(*) FROM worker_metrics").fetchone()[0]
        assert count == 1

    def test_insert_system_metric(
        self, engine: DuckDBEngine, sample_system_metric: SystemMetric
    ) -> None:
        engine.insert_system_metric(sample_system_metric)
        with engine._locked_conn() as conn:
            count = conn.execute("SELECT COUNT(*) FROM system_metrics").fetchone()[0]
        assert count == 1

    def test_insert_multiple_frame_metrics(self, engine: DuckDBEngine) -> None:
        for i in range(10):
            engine.insert_frame_metric(
                FrameMetric(
                    session_id=f"session-{i}",
                    source_app="test-app",
                    frame_count=i + 1,
                    token_est=(i + 1) * 100,
                    ts_ms=_now_ms(),
                )
            )
        with engine._locked_conn() as conn:
            count = conn.execute("SELECT COUNT(*) FROM frame_metrics").fetchone()[0]
        assert count == 10


# ===========================================================================
# DuckDBEngine — get_summary()
# ===========================================================================


class TestDuckDBEngineGetSummary:
    """Verify the aggregation logic in get_summary()."""

    def _seed_app(
        self,
        engine: DuckDBEngine,
        source_app: str,
        session_id: str,
        frame_count: int,
        token_est: int,
        latency_ms: float,
        token_count: int,
    ) -> None:
        engine.insert_frame_metric(
            FrameMetric(
                session_id=session_id,
                source_app=source_app,
                frame_count=frame_count,
                token_est=token_est,
                ts_ms=_now_ms(),
            )
        )
        engine.insert_worker_metric(
            WorkerMetric(
                job_id=f"job-{session_id}",
                session_id=session_id,
                model="claude-sonnet-4-6",
                latency_ms=latency_ms,
                token_count=token_count,
                ts_ms=_now_ms(),
            )
        )

    def test_summary_empty_database_returns_empty_list(self, engine: DuckDBEngine) -> None:
        assert engine.get_summary() == []

    def test_summary_single_app(self, engine: DuckDBEngine) -> None:
        self._seed_app(
            engine,
            source_app="app-a",
            session_id="s1",
            frame_count=50,
            token_est=10000,
            latency_ms=500.0,
            token_count=512,
        )
        summaries = engine.get_summary()
        assert len(summaries) == 1
        s = summaries[0]
        assert s.source_app == "app-a"
        assert s.total_frames == 50
        assert s.total_tokens == 10000
        assert s.avg_latency_ms == pytest.approx(500.0)

    def test_summary_multiple_apps(self, engine: DuckDBEngine) -> None:
        for app in ("app-x", "app-y", "app-z"):
            self._seed_app(
                engine,
                source_app=app,
                session_id=f"session-{app}",
                frame_count=100,
                token_est=20000,
                latency_ms=1000.0,
                token_count=256,
            )
        summaries = engine.get_summary()
        assert len(summaries) == 3
        app_names = {s.source_app for s in summaries}
        assert app_names == {"app-x", "app-y", "app-z"}

    def test_summary_total_tokens_aggregated(self, engine: DuckDBEngine) -> None:
        for i in range(3):
            engine.insert_frame_metric(
                FrameMetric(
                    session_id=f"s{i}",
                    source_app="accumulator",
                    frame_count=10,
                    token_est=1000,
                    ts_ms=_now_ms(),
                )
            )
        summaries = engine.get_summary()
        assert len(summaries) == 1
        assert summaries[0].total_tokens == 3000
        assert summaries[0].total_frames == 30


# ===========================================================================
# DuckDBEngine — get_token_velocity()
# ===========================================================================


class TestDuckDBEngineTokenVelocity:
    """Verify the token velocity sliding window calculation."""

    def test_velocity_empty_returns_zeros(self, engine: DuckDBEngine) -> None:
        result = engine.get_token_velocity(window_minutes=5)
        assert result["total_tokens"] == 0
        assert result["total_frames"] == 0
        assert result["tokens_per_minute"] == 0.0

    def test_velocity_returns_correct_window_minutes(self, engine: DuckDBEngine) -> None:
        result = engine.get_token_velocity(window_minutes=15)
        assert result["window_minutes"] == 15

    def test_velocity_counts_within_window(self, engine: DuckDBEngine) -> None:
        now = _now_ms()
        # Insert 3 batches all at 'now' — all within any window.
        for i in range(3):
            engine.insert_frame_metric(
                FrameMetric(
                    session_id=f"s{i}",
                    source_app="velocity-app",
                    frame_count=100,
                    token_est=5000,
                    ts_ms=now,
                )
            )

        result = engine.get_token_velocity(window_minutes=5)
        assert result["total_tokens"] == 15000
        assert result["total_frames"] == 300
        assert result["tokens_per_minute"] == pytest.approx(3000.0)

    def test_velocity_excludes_old_records(self, engine: DuckDBEngine) -> None:
        """Records older than the window should be excluded."""
        now = _now_ms()
        # Old record: 60 minutes ago
        old_ts = now - (60 * 60 * 1000)
        engine.insert_frame_metric(
            FrameMetric(
                session_id="old-session",
                source_app="old-app",
                frame_count=999,
                token_est=999_000,
                ts_ms=old_ts,
            )
        )
        # Recent record: now
        engine.insert_frame_metric(
            FrameMetric(
                session_id="new-session",
                source_app="new-app",
                frame_count=10,
                token_est=100,
                ts_ms=now,
            )
        )

        result = engine.get_token_velocity(window_minutes=5)
        # Only the recent record should be within the window.
        assert result["total_frames"] == 10
        assert result["total_tokens"] == 100


# ===========================================================================
# DuckDBEngine — get_error_rate()
# ===========================================================================


class TestDuckDBEngineErrorRate:
    def test_error_rate_no_data(self, engine: DuckDBEngine) -> None:
        assert engine.get_error_rate() == 0.0

    def test_error_rate_zero_errors(self, engine: DuckDBEngine) -> None:
        engine.insert_system_metric(
            SystemMetric(service="svc", metric_name="request_count", value=100.0, ts_ms=_now_ms())
        )
        assert engine.get_error_rate() == 0.0

    def test_error_rate_calculation(self, engine: DuckDBEngine) -> None:
        engine.insert_system_metric(
            SystemMetric(service="svc", metric_name="request_count", value=100.0, ts_ms=_now_ms())
        )
        engine.insert_system_metric(
            SystemMetric(service="svc", metric_name="error_count", value=5.0, ts_ms=_now_ms())
        )
        assert engine.get_error_rate() == pytest.approx(0.05)


# ===========================================================================
# API endpoints
# ===========================================================================


class TestMetricsAPIEndpoints:
    """Integration tests for the FastAPI metrics router."""

    def test_health_endpoint(self, test_client: TestClient) -> None:
        response = test_client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"

    def test_summary_endpoint_empty(self, test_client: TestClient) -> None:
        response = test_client.get("/v1/metrics/summary")
        assert response.status_code == 200
        assert response.json() == []

    def test_summary_endpoint_with_data(
        self,
        test_client: TestClient,
        engine: DuckDBEngine,
        sample_frame_metric: FrameMetric,
    ) -> None:
        engine.insert_frame_metric(sample_frame_metric)
        response = test_client.get("/v1/metrics/summary")
        assert response.status_code == 200
        data = response.json()
        assert len(data) == 1
        assert data[0]["source_app"] == sample_frame_metric.source_app

    def test_velocity_endpoint_default_window(self, test_client: TestClient) -> None:
        response = test_client.get("/v1/metrics/velocity")
        assert response.status_code == 200
        body = response.json()
        assert body["window_minutes"] == 5
        assert "total_tokens" in body
        assert "tokens_per_minute" in body

    def test_velocity_endpoint_custom_window(self, test_client: TestClient) -> None:
        response = test_client.get("/v1/metrics/velocity?window_minutes=15")
        assert response.status_code == 200
        assert response.json()["window_minutes"] == 15

    def test_session_stats_not_found(self, test_client: TestClient) -> None:
        response = test_client.get("/v1/metrics/session/nonexistent-session")
        assert response.status_code == 404

    def test_session_stats_found(
        self,
        test_client: TestClient,
        engine: DuckDBEngine,
        sample_frame_metric: FrameMetric,
    ) -> None:
        engine.insert_frame_metric(sample_frame_metric)
        response = test_client.get(
            f"/v1/metrics/session/{sample_frame_metric.session_id}"
        )
        assert response.status_code == 200
        body = response.json()
        assert body["session_id"] == sample_frame_metric.session_id
        assert body["total_frames"] == sample_frame_metric.frame_count

    def test_error_rate_endpoint(self, test_client: TestClient) -> None:
        response = test_client.get("/v1/metrics/error-rate")
        assert response.status_code == 200
        body = response.json()
        assert "error_rate" in body
        assert "sampled_at" in body

    def test_ingest_frame_metric(self, test_client: TestClient) -> None:
        payload = {
            "metric_type": "frame",
            "data": {
                "session_id": "session-api-test",
                "source_app": "api-test-app",
                "frame_count": 10,
                "token_est": 2000,
                "ts_ms": _now_ms(),
            },
        }
        response = test_client.post("/v1/metrics/ingest", json=payload)
        assert response.status_code == 202
        assert response.json()["status"] == "accepted"

    def test_ingest_worker_metric(self, test_client: TestClient) -> None:
        payload = {
            "metric_type": "worker",
            "data": {
                "job_id": "job-api-test-001",
                "session_id": "session-api-test",
                "model": "claude-sonnet-4-6",
                "latency_ms": 1100.5,
                "token_count": 768,
                "ts_ms": _now_ms(),
            },
        }
        response = test_client.post("/v1/metrics/ingest", json=payload)
        assert response.status_code == 202

    def test_ingest_system_metric(self, test_client: TestClient) -> None:
        payload = {
            "metric_type": "system",
            "data": {
                "service": "test-service",
                "metric_name": "cpu_percent",
                "value": 42.5,
                "ts_ms": _now_ms(),
            },
        }
        response = test_client.post("/v1/metrics/ingest", json=payload)
        assert response.status_code == 202

    def test_ingest_unknown_metric_type(self, test_client: TestClient) -> None:
        payload = {"metric_type": "unknown_type", "data": {}}
        response = test_client.post("/v1/metrics/ingest", json=payload)
        assert response.status_code == 400


# ===========================================================================
# RedisConsumer — parsing
# ===========================================================================


class TestRedisConsumerParsing:
    """Verify that RedisConsumer correctly routes and inserts parsed records."""

    @pytest.mark.asyncio
    async def test_drain_telemetry_frame_record(
        self,
        mock_redis: AsyncMock,
        engine: DuckDBEngine,
    ) -> None:
        """Consumer should insert a FrameMetric when metric_type='frame'."""
        record = json.dumps(
            {
                "metric_type": "frame",
                "session_id": "s-consumer-test",
                "source_app": "consumer-app",
                "frame_count": 5,
                "token_est": 500,
                "ts_ms": _now_ms(),
            }
        ).encode()

        # Return the record once, then None to stop draining.
        mock_redis.rpop = AsyncMock(side_effect=[record, None])
        mock_redis.keys = AsyncMock(return_value=[])

        from core.config import get_settings

        consumer = RedisConsumer(
            redis_client=mock_redis,
            engine=engine,
            settings=get_settings(),
        )
        await consumer._poll_once()

        with engine._locked_conn() as conn:
            count = conn.execute("SELECT COUNT(*) FROM frame_metrics").fetchone()[0]
        assert count == 1

    @pytest.mark.asyncio
    async def test_drain_telemetry_malformed_json_is_skipped(
        self,
        mock_redis: AsyncMock,
        engine: DuckDBEngine,
    ) -> None:
        """Malformed JSON records must be silently dropped."""
        mock_redis.rpop = AsyncMock(side_effect=[b"not-valid-json", None])
        mock_redis.keys = AsyncMock(return_value=[])

        from core.config import get_settings

        consumer = RedisConsumer(
            redis_client=mock_redis,
            engine=engine,
            settings=get_settings(),
        )
        # Should not raise.
        await consumer._poll_once()

        with engine._locked_conn() as conn:
            frame_count = conn.execute("SELECT COUNT(*) FROM frame_metrics").fetchone()[0]
        assert frame_count == 0
