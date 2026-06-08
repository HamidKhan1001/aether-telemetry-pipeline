# Aether Telemetry Pipeline

A real-time analytics service that is part of the **Project Aether** distributed agent orchestration mesh. It continuously consumes metrics from Redis, persists them in DuckDB, and exposes aggregated analytics through a FastAPI REST API.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│               aether-telemetry-pipeline                      │
│                                                              │
│  Redis (aether:telemetry:metrics)                            │
│  Redis (aether:worker:results:*)                             │
│       │  rpop (poll every INGEST_POLL_INTERVAL_MS)           │
│       ▼                                                      │
│  RedisConsumer (asyncio background task)                     │
│       │  parse JSON → classify metric_type                   │
│       ▼                                                      │
│  DuckDBEngine (thread-safe, lock-guarded)                    │
│       │  frame_metrics / worker_metrics / system_metrics     │
│       ▼                                                      │
│  FastAPI (uvicorn)                                           │
│       │  GET  /v1/metrics/summary                            │
│       │  GET  /v1/metrics/velocity?window_minutes=N          │
│       │  GET  /v1/metrics/session/{session_id}               │
│       │  GET  /v1/metrics/error-rate                         │
│       │  POST /v1/metrics/ingest                             │
│       │  GET  /health                                        │
└──────────────────────────────────────────────────────────────┘
```

### Key design decisions

| Concern | Approach |
|---|---|
| Analytics storage | DuckDB in-process — zero-dependency OLAP, columnar storage |
| Thread safety | Single `threading.Lock` guards all DuckDB operations |
| Background ingestion | `asyncio.create_task` wraps the Redis consumer loop |
| Graceful shutdown | FastAPI lifespan context manager stops consumer + closes DB |
| Observability | Structured JSON logs via `structlog` |
| Configuration | Pydantic `BaseSettings` with env-var + `.env` support |

---

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `REDIS_URL` | No | `redis://localhost:6379/0` | Redis connection URL |
| `DUCKDB_PATH` | No | `:memory:` | DuckDB file path (`:memory:` = ephemeral) |
| `API_PORT` | No | `8001` | FastAPI TCP listening port |
| `LOG_LEVEL` | No | `INFO` | Logging verbosity |
| `INGEST_POLL_INTERVAL_MS` | No | `500` | Milliseconds between Redis polls |

---

## Analytics Schema

### `frame_metrics`
| Column | Type | Description |
|---|---|---|
| `session_id` | VARCHAR | Session grouping identifier |
| `source_app` | VARCHAR | Originating application name |
| `frame_count` | INTEGER | Frames in the batch |
| `token_est` | INTEGER | Estimated token count |
| `ts_ms` | BIGINT | Unix timestamp (ms) |

### `worker_metrics`
| Column | Type | Description |
|---|---|---|
| `job_id` | VARCHAR | Job UUID |
| `session_id` | VARCHAR | Session grouping identifier |
| `model` | VARCHAR | Claude model identifier |
| `latency_ms` | DOUBLE | End-to-end latency (ms) |
| `token_count` | INTEGER | Total tokens consumed |
| `ts_ms` | BIGINT | Unix timestamp (ms) |

### `system_metrics`
| Column | Type | Description |
|---|---|---|
| `service` | VARCHAR | Emitting service name |
| `metric_name` | VARCHAR | Metric identifier |
| `value` | DOUBLE | Numeric metric value |
| `ts_ms` | BIGINT | Unix timestamp (ms) |

---

## API Reference

### `GET /v1/metrics/summary`
Returns one `MetricSummary` per distinct `source_app`:
```json
[
  {
    "source_app": "aether-ingest",
    "total_frames": 10000,
    "total_tokens": 2048000,
    "avg_batch_size": 35.7,
    "avg_latency_ms": 850.4,
    "p95_latency_ms": 1920.0
  }
]
```

### `GET /v1/metrics/velocity?window_minutes=5`
Returns token/frame ingestion rate over a sliding window:
```json
{
  "window_minutes": 5,
  "total_tokens": 102400,
  "total_frames": 512,
  "tokens_per_minute": 20480.0,
  "frames_per_minute": 102.4
}
```

### `GET /v1/metrics/session/{session_id}`
Returns detailed statistics for a specific session.

### `GET /v1/metrics/error-rate`
```json
{"error_rate": 0.012, "sampled_at": "2026-06-08T12:00:00+00:00"}
```

### `POST /v1/metrics/ingest`
```json
{"metric_type": "frame", "data": {"session_id": "s1", "source_app": "app", "frame_count": 10, "token_est": 2000, "ts_ms": 1749340800000}}
```

---

## Dashboard Query Examples

```sql
-- Top 10 sessions by token consumption
SELECT session_id, SUM(token_est) AS total_tokens
FROM frame_metrics
GROUP BY session_id
ORDER BY total_tokens DESC
LIMIT 10;

-- P95 latency per model over the last hour
SELECT model,
       PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_ms,
       COUNT(*) AS jobs
FROM worker_metrics
WHERE ts_ms >= epoch_ms(now()) - 3600000
GROUP BY model;

-- Hourly token ingestion trend
SELECT DATE_TRUNC('hour', to_timestamp(ts_ms / 1000)) AS hour,
       SUM(token_est) AS tokens,
       SUM(frame_count) AS frames
FROM frame_metrics
GROUP BY 1
ORDER BY 1;

-- Error rate by service
SELECT service,
       SUM(CASE WHEN metric_name = 'error_count'   THEN value ELSE 0 END) /
       NULLIF(SUM(CASE WHEN metric_name = 'request_count' THEN value ELSE 0 END), 0) AS error_rate
FROM system_metrics
GROUP BY service;
```

---

## Local Setup

### Prerequisites
- Python 3.11+
- Redis 7+ (local or Docker)

### Quick start

```bash
cd aether-telemetry-pipeline

python3 -m venv .venv && source .venv/bin/activate

make install

# Start Redis
docker run -d -p 6379:6379 redis:7-alpine

# Run the API server
make run
# API available at http://localhost:8001
# Swagger UI at  http://localhost:8001/docs
```

### Running tests

```bash
make test
```

### Docker

```bash
make docker-build
docker run --rm -p 8001:8001 --env-file .env aether-telemetry-pipeline:latest
```

---

## Project Structure

```
aether-telemetry-pipeline/
├── pipeline/
│   ├── ingestion/
│   │   └── redis_consumer.py     # Async Redis poll loop → DuckDB inserts
│   └── analytics/
│       └── duckdb_engine.py      # Thread-safe DuckDB insert/query engine
├── api/
│   ├── main.py                   # FastAPI app factory + lifespan
│   └── v1/
│       └── metrics.py            # REST endpoints (summary, velocity, session, etc.)
├── models/
│   └── metrics.py                # Pydantic v2: FrameMetric, WorkerMetric, etc.
├── core/
│   └── config.py                 # Pydantic BaseSettings singleton
└── tests/
    ├── conftest.py               # Shared fixtures (in-memory DuckDB, mock Redis)
    └── test_pipeline.py          # Unit + API integration tests
```
