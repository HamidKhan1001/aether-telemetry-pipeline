"""Pydantic v2 metric models for the Aether Telemetry Pipeline.

These models represent the three categories of metrics emitted by the Aether
mesh and the aggregated summary views used by the analytics API.

Categories
----------
- :class:`FrameMetric`   — Ingest-side frame batch statistics.
- :class:`WorkerMetric`  — LLM worker job execution statistics.
- :class:`SystemMetric`  — Generic service-level health indicators.
- :class:`MetricSummary` — Aggregated per-source-app analytics view.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class FrameMetric(BaseModel):
    """A single batch of context frames captured by an ingest service.

    Attributes:
        session_id: Logical session grouping for this batch.
        source_app: Name of the application that produced the frames.
        frame_count: Number of individual frames in the batch.
        token_est: Estimated token count for the batch payload.
        ts_ms: Unix timestamp (milliseconds) when the metric was recorded.
    """

    session_id: str = Field(..., description="Session grouping identifier", min_length=1)
    source_app: str = Field(..., description="Originating application name", min_length=1)
    frame_count: int = Field(..., description="Number of frames in the batch", ge=0)
    token_est: int = Field(..., description="Estimated token count for the batch", ge=0)
    ts_ms: int = Field(..., description="Unix timestamp in milliseconds", gt=0)

    model_config = {
        "json_schema_extra": {
            "example": {
                "session_id": "session-abc-123",
                "source_app": "aether-ingest",
                "frame_count": 42,
                "token_est": 8192,
                "ts_ms": 1749340800000,
            }
        }
    }


class WorkerMetric(BaseModel):
    """Execution statistics for a single LLM worker job.

    Attributes:
        job_id: UUID string of the processed job.
        session_id: Session grouping identifier.
        model: Claude model identifier used for inference.
        latency_ms: End-to-end job processing latency in milliseconds.
        token_count: Total tokens consumed (input + output).
        ts_ms: Unix timestamp (milliseconds) when the metric was recorded.
    """

    job_id: str = Field(..., description="UUID of the processed job", min_length=1)
    session_id: str = Field(..., description="Session grouping identifier", min_length=1)
    model: str = Field(..., description="Claude model identifier", min_length=1)
    latency_ms: float = Field(..., description="Processing latency in milliseconds", ge=0.0)
    token_count: int = Field(..., description="Total tokens consumed", ge=0)
    ts_ms: int = Field(..., description="Unix timestamp in milliseconds", gt=0)

    model_config = {
        "json_schema_extra": {
            "example": {
                "job_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
                "session_id": "session-abc-123",
                "model": "claude-sonnet-4-6",
                "latency_ms": 1234.5,
                "token_count": 512,
                "ts_ms": 1749340800000,
            }
        }
    }


class SystemMetric(BaseModel):
    """A generic service-level health or performance indicator.

    Attributes:
        service: Name of the service emitting this metric.
        metric_name: Metric identifier (e.g. ``cpu_percent``, ``queue_depth``).
        value: Numeric metric value.
        ts_ms: Unix timestamp (milliseconds) when the metric was recorded.
    """

    service: str = Field(..., description="Emitting service name", min_length=1)
    metric_name: str = Field(..., description="Metric identifier", min_length=1)
    value: float = Field(..., description="Numeric metric value")
    ts_ms: int = Field(..., description="Unix timestamp in milliseconds", gt=0)

    model_config = {
        "json_schema_extra": {
            "example": {
                "service": "aether-worker-pool",
                "metric_name": "queue_depth",
                "value": 17.0,
                "ts_ms": 1749340800000,
            }
        }
    }


class MetricSummary(BaseModel):
    """Aggregated analytics summary per source application.

    Attributes:
        source_app: Application name this summary covers.
        total_frames: Total number of frames processed by this app.
        total_tokens: Cumulative estimated token count.
        avg_batch_size: Mean frames-per-batch over the observation window.
        avg_latency_ms: Mean worker job latency in milliseconds.
        p95_latency_ms: 95th-percentile worker job latency in milliseconds.
    """

    source_app: str = Field(..., description="Application name")
    total_frames: int = Field(..., description="Total frames processed", ge=0)
    total_tokens: int = Field(..., description="Total estimated tokens", ge=0)
    avg_batch_size: float = Field(..., description="Mean batch size", ge=0.0)
    avg_latency_ms: float = Field(..., description="Mean worker latency (ms)", ge=0.0)
    p95_latency_ms: float = Field(..., description="P95 worker latency (ms)", ge=0.0)

    model_config = {
        "json_schema_extra": {
            "example": {
                "source_app": "aether-ingest",
                "total_frames": 10000,
                "total_tokens": 2048000,
                "avg_batch_size": 35.7,
                "avg_latency_ms": 850.4,
                "p95_latency_ms": 1920.0,
            }
        }
    }
