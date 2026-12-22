"""Liveness, readiness (TimescaleDB + Redis), and Prometheus `/metrics` routes."""

from __future__ import annotations

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from uptime_monitor.cache.redis import RedisManager, check_redis_ready
from uptime_monitor.db.session import DatabaseManager, check_timescaledb_ready
from uptime_monitor.metrics import render_prometheus_metrics

router = APIRouter(tags=["health"])


class HealthResponse(BaseModel):
    """Liveness response payload."""

    status: str
    service: str
    version: str


class ReadinessResponse(BaseModel):
    """Readiness probe payload reporting TimescaleDB and Redis status."""

    status: str
    timescaledb: str
    timescaledb_version: str | None = None
    redis: str
    details: dict[str, str] = {}


@router.get("/health", response_model=HealthResponse, summary="Liveness probe")
async def health(request: Request) -> HealthResponse:
    """Return service liveness metadata without hitting external dependencies."""
    settings = request.app.state.settings
    return HealthResponse(
        status="ok",
        service=settings.app_name,
        version=settings.app_version,
    )


@router.get("/ready", response_model=ReadinessResponse, summary="Readiness probe")
async def ready(request: Request) -> Response:
    """Verify live TimescaleDB extension readiness and Redis connectivity."""
    db_manager: DatabaseManager = request.app.state.db
    redis_manager: RedisManager = request.app.state.redis

    db_ok, tsdb_version, db_err = await check_timescaledb_ready(db_manager)
    redis_ok, redis_err = await check_redis_ready(redis_manager)

    details: dict[str, str] = {}
    if db_err:
        details["timescaledb"] = db_err
    if redis_err:
        details["redis"] = redis_err

    overall_ok = db_ok and redis_ok
    payload = ReadinessResponse(
        status="ready" if overall_ok else "degraded",
        timescaledb="ok" if db_ok else "error",
        timescaledb_version=tsdb_version,
        redis="ok" if redis_ok else "error",
        details=details,
    )
    return JSONResponse(
        status_code=200 if overall_ok else 503,
        content=payload.model_dump(),
    )


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    """Expose Prometheus metrics in text exposition format."""
    body, content_type = render_prometheus_metrics()
    return Response(content=body, media_type=content_type)
