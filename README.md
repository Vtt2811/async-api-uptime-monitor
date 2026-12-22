# High-Concurrency Async API Uptime & Anomaly Monitor

A production-ready distributed uptime monitoring, latency anomaly detection, and real-time incident alerting platform built with **FastAPI**, **TimescaleDB (PostgreSQL 16)**, **Redis 7 (Streams + Pub/Sub)**, **WebSockets**, **Prometheus**, and a **standalone async poller worker**.

## Reliability Problems Solved

- **Unbounded Polling Storms:** Uses a bounded `asyncio.Semaphore` pool with keep-alive `httpx.AsyncClient` connections so a slow or broken target never stalls the fleet.
- **Transient Flaps & Retry Amplification:** Retries only transient failures (timeouts, transport errors, HTTP 5xx) with exponential backoff + full jitter, never retrying non-5xx status mismatches (e.g., `404` when expecting `200`).
- **Cascading Probes Against Dead Targets:** Per-endpoint persisted **Circuit Breaker** (`CLOSED` → `OPEN` → `HALF_OPEN` → `CLOSED`) short-circuits probes during cooldown to save network and CPU budgets.
- **Alert Fatigue & Micro-Jitter False Positives:** Rolling-baseline anomaly detector (`z-score` + multiplier + minimum latency floor) paired with a deduplicated incident state machine — **1** `OPENED` alert, **0** spam while ongoing, **1** `RESOLVED` recovery notice.
- **Time-Series Scale & Live Visibility:** Native TimescaleDB `check_results` **hypertable** powers fast `time_bucket` + `percentile_cont(0.50/0.95/0.99)` analytics while Redis Pub/Sub pushes live updates to WebSocket clients and Prometheus scrapes both `api:8000` and `worker:9100`.

## Architecture

```mermaid
flowchart LR
    DB[(TimescaleDB Hypertable: check_results)]
    REDIS[(Redis 7: Streams + Pub/Sub)]

    subgraph Worker [Standalone Async Worker :9100]
        SCH[Interval Scheduler] --> POOL[AsyncPoller: Semaphore + Jittered Retries]
        POOL --> CB[Circuit Breaker State Machine]
        CB --> ANOM[Rolling Anomaly Detector + Incident Dedup]
    end

    DB --> SCH
    POOL --> DB
    ANOM --> DB
    ANOM --> WH[Webhook Dispatcher: Generic / Slack]
    POOL --> REDIS
    ANOM --> REDIS

    subgraph API [FastAPI Control Plane :8000]
        REST[Endpoints / Analytics / Incidents / Simulator]
        WSHUB[WebSocketHub: WS /api/v1/ws/status]
    end

    REST --> DB
    REDIS --> WSHUB
    WSHUB --> CLIENTS[Live Dashboards / Clients]

    PROM[Prometheus :9090] -->|scrape /metrics| API
    PROM -->|scrape /metrics| Worker
```

## Tech Stack

| Layer | Technology |
| --- | --- |
| API & Concurrency | FastAPI, Uvicorn, `asyncio`, `httpx` pooled client, WebSockets, Pydantic v2 |
| Time-Series DB | TimescaleDB on PostgreSQL 16 (`check_results` hypertable, `time_bucket`, `percentile_cont`), SQLAlchemy 2.0 async, `psycopg[binary]`, Alembic |
| Messaging & Realtime | Redis 7 Streams (`XADD` + `XREVRANGE` replay) and Pub/Sub (`WebSocketHub` fan-out) |
| Observability | `prometheus-client` multi-target scraping (`api:8000` + `worker:9100`), `structlog` JSON logging with `X-Request-ID`, live `prom/prometheus` |
| CLI & Quality | Typer + Rich (`monitor`, `monitor-seed`, `uptime-worker`), `uv` (Python 3.12), `ruff` (incl. `T20`), strict `mypy`, `pytest` + `pytest-cov` (>=80%), non-root multi-stage `Dockerfile`, GitHub Actions CI |

## One-Command Docker Quickstart

```bash
# 1. Start TimescaleDB, Redis, FastAPI API, standalone Worker, and Prometheus
docker compose up -d --build --wait

# 2. Apply TimescaleDB migrations (creates hypertable & circuit breaker columns)
docker compose exec -T api alembic upgrade head

# 3. Idempotently seed 4 demo endpoints + 10 baseline checks per endpoint
docker compose exec -T api monitor-seed --with-history
```

### Live Endpoints
- **Swagger / OpenAPI Docs:** `http://localhost:8000/docs`
- **Fleet Overview:** `http://localhost:8000/api/v1/overview`
- **WebSocket Status Stream:** `ws://localhost:8000/api/v1/ws/status?replay_last=10`
- **Prometheus UI & Targets:** `http://localhost:9090/targets` (`uptime-monitor-api` + `uptime-monitor-worker`)

> Default host ports (`5435` TimescaleDB, `6381` Redis, `8000` API, `9090` Prometheus, `9100` Worker metrics) avoid conflicts with standard local services.

### 10-Second Live `LATENCY_ANOMALY` Demo
With `monitor-seed --with-history` loaded, the baseline latency for `sim-slow-latency` is ~20ms. Update it to a slow response and watch the worker open a deduplicated `LATENCY_ANOMALY` incident automatically:

```bash
# List endpoints to grab sim-slow-latency's ID
curl http://localhost:8000/api/v1/endpoints

# Point it at a 450ms delay (or call /api/v1/simulator/slow?delay_ms=450 directly)
curl -X PATCH http://localhost:8000/api/v1/endpoints/<ID> \
  -H "Content-Type: application/json" \
  -d '{"url":"http://api:8000/api/v1/simulator/slow?delay_ms=450"}'

# Trigger a check and inspect the deduplicated anomaly incident
curl -X POST http://localhost:8000/api/v1/endpoints/<ID>/check
curl "http://localhost:8000/api/v1/incidents?incident_type=LATENCY_ANOMALY"
```

## API Reference

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/health` | Liveness probe |
| `GET` | `/ready` | Readiness probe verifying live TimescaleDB extension + Redis |
| `GET` | `/metrics` | Prometheus text exposition metrics |
| `POST/GET` | `/api/v1/endpoints` | Register or list monitored HTTP endpoints |
| `GET/PATCH/DELETE` | `/api/v1/endpoints/{id}` | Inspect, update, or delete (cascades checks & incidents) |
| `POST` | `/api/v1/endpoints/{id}/check` | Trigger immediate probe with breaker/anomaly/incident evaluation |
| `POST` | `/api/v1/endpoints/check-all` | Trigger concurrent batch probe across all active endpoints |
| `GET` | `/api/v1/endpoints/{id}/metrics` | TimescaleDB `time_bucket` uptime & `p50`/`p95`/`p99` latency series |
| `GET` | `/api/v1/overview` | Fleet-wide uptime, open breakers, open incidents & `p95_latency_ms` |
| `GET` | `/api/v1/incidents` | Filterable list of deduplicated `DOWN` / `LATENCY_ANOMALY` incidents |
| `GET` | `/api/v1/incidents/{id}` | Incident detail including webhook `alert_deliveries` audit trail |
| `WS` | `/api/v1/ws/status` | Live snapshot + `?replay_last=` + Pub/Sub `check`/`incident` events |
| `GET` | `/api/v1/simulator/{healthy\|slow\|flaky\|down}` | Built-in demo targets (disable via `SIMULATOR_ENABLED=false`) |

## CLI Reference

| Command | Description |
| --- | --- |
| `monitor --help` | Unified parent CLI exposing `monitor seed` |
| `monitor-seed [--base-url URL] [--with-history] [--format table\|json]` | Idempotently seed 4 simulator demo targets + optional TimescaleDB baseline |
| `uptime-worker` | Start standalone interval-scheduled async poller worker & `:9100/metrics` |

## Local Development & Verification

```bash
uv sync --dev
cp .env.example .env

uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest --cov=src/uptime_monitor --cov-fail-under=80
```
