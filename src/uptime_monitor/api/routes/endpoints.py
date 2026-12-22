"""CRUD and manual probe trigger routes for monitored HTTP endpoints."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from uptime_monitor.alerts.webhook import WebhookAlertDispatcher
from uptime_monitor.api.deps import (
    get_alert_dispatcher,
    get_app_settings,
    get_db_session,
    get_event_publisher,
    get_poller,
)
from uptime_monitor.config import Settings
from uptime_monitor.models.monitor import CheckResult, MonitoredEndpoint
from uptime_monitor.poller.engine import AsyncPoller, ProbeOutcome
from uptime_monitor.schemas.endpoints import (
    BatchCheckResponse,
    CheckResultResponse,
    EndpointCreate,
    EndpointListResponse,
    EndpointResponse,
    EndpointUpdate,
)
from uptime_monitor.services.polling import execute_probe_batch
from uptime_monitor.streaming.publisher import CheckEventPublisher

router = APIRouter(prefix="/api/v1/endpoints", tags=["endpoints"])


def _to_check_response(row: CheckResult, outcome: ProbeOutcome) -> CheckResultResponse:
    return CheckResultResponse(
        id=row.id,
        endpoint_id=row.endpoint_id,
        endpoint_name=outcome.endpoint_name,
        checked_at=row.checked_at,
        status_code=row.status_code,
        latency_ms=row.latency_ms,
        is_up=row.is_up,
        attempt_count=row.attempt_count,
        skipped_by_circuit_breaker=outcome.skipped_by_circuit_breaker,
        error_type=row.error_type,
        error_message=row.error_message,
        circuit_state=row.circuit_state,
    )


@router.post(
    "",
    response_model=EndpointResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a monitored endpoint",
)
async def create_endpoint(
    body: EndpointCreate,
    session: AsyncSession = Depends(get_db_session),
) -> EndpointResponse:
    """Register a new HTTP endpoint target for monitoring."""
    endpoint = MonitoredEndpoint(
        name=body.name,
        url=body.url,
        method=body.method,
        interval_seconds=body.interval_seconds,
        timeout_seconds=body.timeout_seconds,
        expected_status=body.expected_status,
        is_active=body.is_active,
        headers_json=body.headers_json,
    )
    session.add(endpoint)
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Endpoint with name '{body.name}' already exists",
        ) from exc
    await session.refresh(endpoint)
    return EndpointResponse.model_validate(endpoint)


@router.get("", response_model=EndpointListResponse, summary="List monitored endpoints")
async def list_endpoints(
    is_active: bool | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_db_session),
) -> EndpointListResponse:
    """List registered endpoints ordered by creation time descending."""
    filters = []
    if is_active is not None:
        filters.append(MonitoredEndpoint.is_active == is_active)

    total = (
        await session.execute(select(func.count(MonitoredEndpoint.id)).where(*filters))
    ).scalar_one()
    rows = (
        (
            await session.execute(
                select(MonitoredEndpoint)
                .where(*filters)
                .order_by(MonitoredEndpoint.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
        )
        .scalars()
        .all()
    )
    return EndpointListResponse(
        items=[EndpointResponse.model_validate(r) for r in rows],
        total=int(total),
        limit=limit,
        offset=offset,
    )


@router.post(
    "/check-all",
    response_model=BatchCheckResponse,
    summary="Trigger concurrent probe batch across all active endpoints",
)
async def trigger_check_all(
    session: AsyncSession = Depends(get_db_session),
    poller: AsyncPoller = Depends(get_poller),
    publisher: CheckEventPublisher = Depends(get_event_publisher),
    settings: Settings = Depends(get_app_settings),
    alert_dispatcher: WebhookAlertDispatcher = Depends(get_alert_dispatcher),
) -> BatchCheckResponse:
    """Probe all active endpoints concurrently, persist results, and publish Redis events."""
    endpoints = (
        (
            await session.execute(
                select(MonitoredEndpoint)
                .where(MonitoredEndpoint.is_active.is_(True))
                .order_by(MonitoredEndpoint.name.asc())
            )
        )
        .scalars()
        .all()
    )
    persisted = await execute_probe_batch(
        session,
        endpoints,
        poller=poller,
        publisher=publisher,
        settings=settings,
        alert_dispatcher=alert_dispatcher,
    )
    results = [_to_check_response(row, outcome) for row, outcome in persisted]
    return BatchCheckResponse(
        total_checked=len(results),
        up_count=sum(1 for r in results if r.is_up),
        down_count=sum(1 for r in results if not r.is_up and not r.skipped_by_circuit_breaker),
        circuit_open_count=sum(1 for r in results if r.skipped_by_circuit_breaker),
        results=results,
    )


@router.get(
    "/{endpoint_id}",
    response_model=EndpointResponse,
    summary="Get endpoint details",
)
async def get_endpoint(
    endpoint_id: uuid.UUID,
    session: AsyncSession = Depends(get_db_session),
) -> EndpointResponse:
    """Fetch a single monitored endpoint by ID."""
    endpoint = await session.get(MonitoredEndpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")
    return EndpointResponse.model_validate(endpoint)


@router.patch(
    "/{endpoint_id}",
    response_model=EndpointResponse,
    summary="Update a monitored endpoint",
)
async def update_endpoint(
    endpoint_id: uuid.UUID,
    body: EndpointUpdate,
    session: AsyncSession = Depends(get_db_session),
) -> EndpointResponse:
    """Partially update a monitored endpoint's configuration."""
    endpoint = await session.get(MonitoredEndpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")

    updates = body.model_dump(exclude_unset=True)
    for field_name, value in updates.items():
        setattr(endpoint, field_name, value)

    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Endpoint with name '{body.name}' already exists",
        ) from exc
    await session.refresh(endpoint)
    return EndpointResponse.model_validate(endpoint)


@router.delete(
    "/{endpoint_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a monitored endpoint",
)
async def delete_endpoint(
    endpoint_id: uuid.UUID,
    session: AsyncSession = Depends(get_db_session),
) -> Response:
    """Delete a monitored endpoint and cascade its check results and incidents."""
    endpoint = await session.get(MonitoredEndpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")
    await session.delete(endpoint)
    await session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/{endpoint_id}/check",
    response_model=CheckResultResponse,
    summary="Trigger an immediate probe for a single endpoint",
)
async def trigger_single_check(
    endpoint_id: uuid.UUID,
    session: AsyncSession = Depends(get_db_session),
    poller: AsyncPoller = Depends(get_poller),
    publisher: CheckEventPublisher = Depends(get_event_publisher),
    settings: Settings = Depends(get_app_settings),
    alert_dispatcher: WebhookAlertDispatcher = Depends(get_alert_dispatcher),
) -> CheckResultResponse:
    """Execute an immediate probe, update breaker state, persist result, and emit Redis event."""
    endpoint = await session.get(MonitoredEndpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")
    persisted = await execute_probe_batch(
        session,
        [endpoint],
        poller=poller,
        publisher=publisher,
        settings=settings,
        alert_dispatcher=alert_dispatcher,
    )
    row, outcome = persisted[0]
    return _to_check_response(row, outcome)
