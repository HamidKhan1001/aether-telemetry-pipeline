"""FastAPI v1 metrics router for the Aether Telemetry Pipeline.

Exposes five endpoints over the DuckDB analytics engine:

- ``GET  /metrics/summary``              — per-app aggregated summary
- ``GET  /metrics/velocity``             — token/frame ingestion velocity
- ``GET  /metrics/session/{session_id}`` — per-session detailed stats
- ``GET  /metrics/error-rate``           — current service error rate
- ``POST /metrics/ingest``               — manual metric push
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field

from core.logging import get_logger
from models.metrics import FrameMetric, MetricSummary, SystemMetric, WorkerMetric
from pipeline.analytics.duckdb_engine import DuckDBEngine

logger = get_logger(__name__)

router = APIRouter(prefix="/metrics", tags=["metrics"])


# ---------------------------------------------------------------------------
# Dependency helpers
# ---------------------------------------------------------------------------


def _get_engine(request: Request) -> DuckDBEngine:
    """Extract the :class:`DuckDBEngine` from the FastAPI application state.

    Args:
        request: Incoming HTTP request.

    Returns:
        The shared :class:`DuckDBEngine` instance.

    Raises:
        HTTPException: 503 if the engine is not initialised.
    """
    engine: Optional[DuckDBEngine] = getattr(request.app.state, "engine", None)
    if engine is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Analytics engine not available.",
        )
    return engine


# ---------------------------------------------------------------------------
# Request / response schemas
# ---------------------------------------------------------------------------


class IngestMetricRequest(BaseModel):
    """Payload for the manual metric ingest endpoint.

    Attributes:
        metric_type: One of ``frame``, ``worker``, or ``system``.
        data: Metric payload matching the corresponding Pydantic model.
    """

    metric_type: str = Field(..., description="Metric type: frame | worker | system")
    data: dict[str, Any] = Field(..., description="Metric payload")


class VelocityResponse(BaseModel):
    """Token and frame ingestion velocity over a time window."""

    window_minutes: int
    total_tokens: int
    total_frames: int
    tokens_per_minute: float
    frames_per_minute: float


class ErrorRateResponse(BaseModel):
    """Current service error rate."""

    error_rate: float
    sampled_at: str


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.get(
    "/summary",
    response_model=list[MetricSummary],
    summary="Per-application aggregated metrics summary",
    description=(
        "Returns one :class:`MetricSummary` entry per distinct ``source_app``, "
        "aggregating frame counts, token estimates, and LLM latency statistics."
    ),
)
async def get_summary(
    engine: DuckDBEngine = Depends(_get_engine),
) -> list[MetricSummary]:
    """Return aggregated per-app metric summaries."""
    try:
        return engine.get_summary()
    except Exception as exc:
        logger.error("get_summary_error", error=str(exc), exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve metric summary.",
        ) from exc


@router.get(
    "/velocity",
    response_model=VelocityResponse,
    summary="Token and frame ingestion velocity",
    description=(
        "Returns the total token and frame counts ingested within the specified "
        "sliding time window (default 5 minutes), along with per-minute rates."
    ),
)
async def get_velocity(
    window_minutes: int = Query(default=5, ge=1, le=1440, description="Look-back window in minutes"),
    engine: DuckDBEngine = Depends(_get_engine),
) -> VelocityResponse:
    """Return token ingestion velocity over a sliding window."""
    try:
        data = engine.get_token_velocity(window_minutes=window_minutes)
        return VelocityResponse(**data)
    except Exception as exc:
        logger.error("get_velocity_error", error=str(exc), exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve velocity metrics.",
        ) from exc


@router.get(
    "/session/{session_id}",
    response_model=dict[str, Any],
    summary="Per-session detailed statistics",
    description=(
        "Returns detailed frame, token, and latency aggregations for all "
        "activity associated with the given ``session_id``."
    ),
)
async def get_session_stats(
    session_id: str,
    engine: DuckDBEngine = Depends(_get_engine),
) -> dict[str, Any]:
    """Return aggregated statistics for a single session."""
    try:
        stats = engine.get_session_stats(session_id=session_id)
        if stats["batch_count"] == 0 and stats["job_count"] == 0:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Session '{session_id}' not found.",
            )
        return stats
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(
            "get_session_stats_error",
            session_id=session_id,
            error=str(exc),
            exc_info=True,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve session statistics.",
        ) from exc


@router.get(
    "/error-rate",
    response_model=ErrorRateResponse,
    summary="Current service error rate",
    description=(
        "Computes the error rate from ``error_count`` and ``request_count`` "
        "system metrics stored in DuckDB. Returns 0.0 when no data is available."
    ),
)
async def get_error_rate(
    engine: DuckDBEngine = Depends(_get_engine),
) -> ErrorRateResponse:
    """Return the current service error rate."""
    try:
        error_rate = engine.get_error_rate()
        return ErrorRateResponse(
            error_rate=error_rate,
            sampled_at=datetime.now(timezone.utc).isoformat(),
        )
    except Exception as exc:
        logger.error("get_error_rate_error", error=str(exc), exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve error rate.",
        ) from exc


@router.post(
    "/ingest",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Manual metric push",
    description=(
        "Allows any service to push a metric directly via HTTP rather than "
        "through the Redis pipeline. Accepts ``frame``, ``worker``, and "
        "``system`` metric types."
    ),
)
async def ingest_metric(
    payload: IngestMetricRequest,
    engine: DuckDBEngine = Depends(_get_engine),
) -> dict[str, str]:
    """Insert a manually pushed metric into the analytics engine."""
    metric_type = payload.metric_type.lower()

    try:
        if metric_type == "frame":
            metric = FrameMetric.model_validate(payload.data)
            engine.insert_frame_metric(metric)
        elif metric_type == "worker":
            metric = WorkerMetric.model_validate(payload.data)
            engine.insert_worker_metric(metric)
        elif metric_type == "system":
            metric = SystemMetric.model_validate(payload.data)
            engine.insert_system_metric(metric)
        else:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Unknown metric_type '{metric_type}'. Expected: frame | worker | system",
            )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(
            "ingest_metric_error",
            metric_type=metric_type,
            error=str(exc),
            exc_info=True,
        )
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Failed to ingest metric: {exc}",
        ) from exc

    logger.info("metric_manually_ingested", metric_type=metric_type)
    return {"status": "accepted", "metric_type": metric_type}
