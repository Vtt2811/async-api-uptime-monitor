"""Routes for inspecting deduplicated incidents and linked alert deliveries."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from uptime_monitor.api.deps import get_db_session
from uptime_monitor.models.monitor import Incident
from uptime_monitor.schemas.incidents import (
    AlertDeliveryResponse,
    IncidentDetailResponse,
    IncidentListResponse,
    IncidentResponse,
)

router = APIRouter(prefix="/api/v1/incidents", tags=["Incidents"])


@router.get("", response_model=IncidentListResponse, summary="List incidents")
async def list_incidents(
    endpoint_id: uuid.UUID | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    incident_type: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_db_session),
) -> IncidentListResponse:
    """List incidents ordered newest-first with optional endpoint/status/type filters."""
    filters = []
    if endpoint_id is not None:
        filters.append(Incident.endpoint_id == endpoint_id)
    if status_filter is not None:
        filters.append(Incident.status == status_filter.upper())
    if incident_type is not None:
        filters.append(Incident.incident_type == incident_type.upper())

    total = (await session.execute(select(func.count(Incident.id)).where(*filters))).scalar_one()
    rows = (
        (
            await session.execute(
                select(Incident)
                .where(*filters)
                .order_by(Incident.opened_at.desc())
                .limit(limit)
                .offset(offset)
            )
        )
        .scalars()
        .all()
    )
    return IncidentListResponse(
        items=[IncidentResponse.model_validate(r) for r in rows],
        total=int(total),
        limit=limit,
        offset=offset,
    )


@router.get(
    "/{incident_id}",
    response_model=IncidentDetailResponse,
    summary="Get incident detail with alert delivery history",
)
async def get_incident(
    incident_id: uuid.UUID,
    session: AsyncSession = Depends(get_db_session),
) -> IncidentDetailResponse:
    """Fetch a single incident along with its linked webhook alert deliveries."""
    stmt = (
        select(Incident)
        .where(Incident.id == incident_id)
        .options(selectinload(Incident.alert_deliveries))
    )
    incident = (await session.execute(stmt)).scalar_one_or_none()
    if incident is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Incident not found")
    deliveries = sorted(incident.alert_deliveries, key=lambda d: d.created_at)
    return IncidentDetailResponse(
        id=incident.id,
        endpoint_id=incident.endpoint_id,
        incident_type=incident.incident_type,
        status=incident.status,
        opened_at=incident.opened_at,
        resolved_at=incident.resolved_at,
        peak_latency_ms=incident.peak_latency_ms,
        baseline_latency_ms=incident.baseline_latency_ms,
        z_score=incident.z_score,
        failure_count=incident.failure_count,
        summary=incident.summary,
        alert_deliveries=[AlertDeliveryResponse.model_validate(d) for d in deliveries],
    )
