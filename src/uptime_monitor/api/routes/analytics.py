"""TimescaleDB time-bucketed metrics and fleet overview routes."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from uptime_monitor.api.deps import get_db_session
from uptime_monitor.models.monitor import MonitoredEndpoint
from uptime_monitor.schemas.analytics import EndpointMetricsResponse, OverviewResponse
from uptime_monitor.services.analytics import get_endpoint_metrics, get_fleet_overview

router = APIRouter(prefix="/api/v1", tags=["Analytics"])


@router.get(
    "/endpoints/{endpoint_id}/metrics",
    response_model=EndpointMetricsResponse,
    summary="Get time-bucketed uptime and p50/p95/p99 latency metrics for an endpoint",
)
async def endpoint_metrics(
    endpoint_id: uuid.UUID,
    window_hours: int = Query(default=24, ge=1, le=720),
    bucket_minutes: int = Query(default=5, ge=1, le=1440),
    session: AsyncSession = Depends(get_db_session),
) -> EndpointMetricsResponse:
    """Query TimescaleDB `time_bucket` + `percentile_cont` series for one endpoint."""
    endpoint = await session.get(MonitoredEndpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")
    return await get_endpoint_metrics(
        session,
        endpoint=endpoint,
        window_hours=window_hours,
        bucket_minutes=bucket_minutes,
    )


@router.get(
    "/overview",
    response_model=OverviewResponse,
    summary="Get fleet-wide uptime, latency, breaker, and open incident overview",
)
async def fleet_overview(
    window_hours: int = Query(default=24, ge=1, le=720),
    session: AsyncSession = Depends(get_db_session),
) -> OverviewResponse:
    """Return aggregated health metrics and status snapshots across all monitored endpoints."""
    return await get_fleet_overview(session, window_hours=window_hours)
