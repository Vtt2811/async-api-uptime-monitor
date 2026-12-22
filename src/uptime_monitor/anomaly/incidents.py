"""Deduplicated incident state machine for DOWN and LATENCY_ANOMALY lifecycles."""

from __future__ import annotations

import uuid
from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from uptime_monitor.alerts.webhook import AlertEventType, AlertPayload, WebhookAlertDispatcher
from uptime_monitor.anomaly.detector import evaluate_latency_anomaly
from uptime_monitor.config import Settings
from uptime_monitor.logging import get_logger
from uptime_monitor.metrics import ACTIVE_INCIDENTS
from uptime_monitor.models.monitor import AlertDelivery, CheckResult, Incident, MonitoredEndpoint
from uptime_monitor.poller.engine import ProbeOutcome
from uptime_monitor.streaming.publisher import CheckEventPublisher

logger = get_logger(__name__)

INCIDENT_TYPES: tuple[str, str] = ("DOWN", "LATENCY_ANOMALY")


async def refresh_active_incident_gauges(session: AsyncSession) -> None:
    """Refresh Prometheus `uptime_active_incidents` gauges from PostgreSQL."""
    counts = dict.fromkeys(INCIDENT_TYPES, 0)
    rows = (
        await session.execute(
            select(Incident.incident_type, func.count(Incident.id))
            .where(Incident.status == "OPEN")
            .group_by(Incident.incident_type)
        )
    ).all()
    for inc_type, count in rows:
        counts[str(inc_type)] = int(count)
    for inc_type, count in counts.items():
        ACTIVE_INCIDENTS.labels(incident_type=inc_type).set(count)


async def _find_open_incident(
    session: AsyncSession,
    endpoint_id: uuid.UUID,
    incident_type: str,
) -> Incident | None:
    stmt = (
        select(Incident)
        .where(
            Incident.endpoint_id == endpoint_id,
            Incident.incident_type == incident_type,
            Incident.status == "OPEN",
        )
        .order_by(Incident.opened_at.desc())
        .limit(1)
    )
    return (await session.execute(stmt)).scalar_one_or_none()


async def _dispatch_and_record_alert(
    session: AsyncSession,
    *,
    incident: Incident,
    endpoint: MonitoredEndpoint,
    event_type: AlertEventType,
    dispatcher: WebhookAlertDispatcher | None,
    publisher: CheckEventPublisher | None,
) -> AlertDelivery | None:
    occurred_at = incident.resolved_at if event_type == "RESOLVED" else incident.opened_at
    assert occurred_at is not None

    payload = AlertPayload(
        event_type=event_type,
        incident_id=str(incident.id),
        endpoint_id=str(endpoint.id),
        endpoint_name=endpoint.name,
        endpoint_url=endpoint.url,
        incident_type=incident.incident_type,
        summary=incident.summary,
        occurred_at=occurred_at,
        peak_latency_ms=incident.peak_latency_ms,
        baseline_latency_ms=incident.baseline_latency_ms,
        z_score=incident.z_score,
        failure_count=incident.failure_count,
    )

    delivery: AlertDelivery | None = None
    if dispatcher is not None:
        result = await dispatcher.send(payload)
        delivery = AlertDelivery(
            id=uuid.uuid4(),
            incident_id=incident.id,
            event_type=event_type,
            webhook_url=result.webhook_url,
            status=result.status,
            response_status_code=result.response_status_code,
            error_message=result.error_message,
        )
        session.add(delivery)

    if publisher is not None:
        await publisher.publish_event(
            {
                "event_type": f"incident_{event_type.lower()}",
                "incident_id": str(incident.id),
                "endpoint_id": str(endpoint.id),
                "endpoint_name": endpoint.name,
                "incident_type": incident.incident_type,
                "status": incident.status,
                "summary": incident.summary,
                "occurred_at": occurred_at.isoformat(),
                "peak_latency_ms": incident.peak_latency_ms,
                "baseline_latency_ms": incident.baseline_latency_ms,
                "z_score": incident.z_score,
                "failure_count": incident.failure_count,
            }
        )
    return delivery


async def _fetch_baseline_latencies(
    session: AsyncSession,
    *,
    endpoint_id: uuid.UUID,
    exclude_check_id: uuid.UUID,
    window_start_at: object,
    limit: int = 200,
) -> list[float]:
    stmt = (
        select(CheckResult.latency_ms)
        .where(
            CheckResult.endpoint_id == endpoint_id,
            CheckResult.is_up.is_(True),
            CheckResult.id != exclude_check_id,
            CheckResult.checked_at >= window_start_at,
        )
        .order_by(CheckResult.checked_at.desc())
        .limit(limit)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return [float(val) for val in rows]


async def evaluate_incidents_for_check(
    session: AsyncSession,
    *,
    endpoint: MonitoredEndpoint,
    check_row: CheckResult,
    outcome: ProbeOutcome,
    settings: Settings,
    alert_dispatcher: WebhookAlertDispatcher | None = None,
    publisher: CheckEventPublisher | None = None,
) -> list[tuple[Incident, AlertEventType]]:
    """Evaluate DOWN and LATENCY_ANOMALY incident transitions with strict deduplication.

    Returns list of `(incident, transition_event_type)` only for transitions that emitted alerts.
    """
    transitions: list[tuple[Incident, AlertEventType]] = []

    if not outcome.is_up:
        open_down = await _find_open_incident(session, endpoint.id, "DOWN")
        if open_down is not None:
            open_down.failure_count += 1
            open_down.summary = (
                f"{endpoint.name} remains down ({open_down.failure_count} failed checks): "
                f"{outcome.error_message or 'probe failed'}"
            )
            return transitions

        if endpoint.consecutive_failures >= settings.incident_down_failure_threshold:
            new_incident = Incident(
                id=uuid.uuid4(),
                endpoint_id=endpoint.id,
                incident_type="DOWN",
                status="OPEN",
                opened_at=outcome.checked_at,
                failure_count=endpoint.consecutive_failures,
                summary=(
                    f"{endpoint.name} is DOWN after {endpoint.consecutive_failures} consecutive "
                    f"failures: {outcome.error_message or 'probe failed'}"
                ),
            )
            session.add(new_incident)
            await session.flush()
            await _dispatch_and_record_alert(
                session,
                incident=new_incident,
                endpoint=endpoint,
                event_type="OPENED",
                dispatcher=alert_dispatcher,
                publisher=publisher,
            )
            transitions.append((new_incident, "OPENED"))
            logger.warning(
                "incident_opened",
                incident_id=str(new_incident.id),
                endpoint_name=endpoint.name,
                incident_type="DOWN",
                failure_count=new_incident.failure_count,
            )
        return transitions

    # Healthy probe (`is_up == True`): resolve any OPEN DOWN incident first.
    open_down = await _find_open_incident(session, endpoint.id, "DOWN")
    if open_down is not None:
        open_down.status = "RESOLVED"
        open_down.resolved_at = outcome.checked_at
        open_down.summary = (
            f"{endpoint.name} recovered (HTTP {outcome.status_code}, {outcome.latency_ms:.1f}ms)"
        )
        await _dispatch_and_record_alert(
            session,
            incident=open_down,
            endpoint=endpoint,
            event_type="RESOLVED",
            dispatcher=alert_dispatcher,
            publisher=publisher,
        )
        transitions.append((open_down, "RESOLVED"))
        logger.info(
            "incident_resolved",
            incident_id=str(open_down.id),
            endpoint_name=endpoint.name,
            incident_type="DOWN",
        )

    # Evaluate rolling baseline latency anomaly on healthy probes.
    window_start = outcome.checked_at - timedelta(minutes=settings.anomaly_window_minutes)
    baseline = await _fetch_baseline_latencies(
        session,
        endpoint_id=endpoint.id,
        exclude_check_id=check_row.id,
        window_start_at=window_start,
    )
    evaluation = evaluate_latency_anomaly(outcome.latency_ms, baseline, settings=settings)
    open_latency = await _find_open_incident(session, endpoint.id, "LATENCY_ANOMALY")

    if evaluation.is_anomaly:
        if open_latency is not None:
            open_latency.failure_count += 1
            if (
                open_latency.peak_latency_ms is None
                or outcome.latency_ms > open_latency.peak_latency_ms
            ):
                open_latency.peak_latency_ms = outcome.latency_ms
            if evaluation.z_score is not None and (
                open_latency.z_score is None or evaluation.z_score > open_latency.z_score
            ):
                open_latency.z_score = evaluation.z_score
            return transitions

        new_latency = Incident(
            id=uuid.uuid4(),
            endpoint_id=endpoint.id,
            incident_type="LATENCY_ANOMALY",
            status="OPEN",
            opened_at=outcome.checked_at,
            peak_latency_ms=outcome.latency_ms,
            baseline_latency_ms=evaluation.baseline_mean_ms,
            z_score=evaluation.z_score,
            failure_count=1,
            summary=(
                f"{endpoint.name} latency spike: {outcome.latency_ms:.1f}ms vs "
                f"{evaluation.baseline_mean_ms:.1f}ms baseline "
                f"({evaluation.multiplier}x, z={evaluation.z_score})"
            ),
        )
        session.add(new_latency)
        await session.flush()
        await _dispatch_and_record_alert(
            session,
            incident=new_latency,
            endpoint=endpoint,
            event_type="OPENED",
            dispatcher=alert_dispatcher,
            publisher=publisher,
        )
        transitions.append((new_latency, "OPENED"))
        logger.warning(
            "incident_opened",
            incident_id=str(new_latency.id),
            endpoint_name=endpoint.name,
            incident_type="LATENCY_ANOMALY",
            peak_latency_ms=outcome.latency_ms,
            baseline_latency_ms=evaluation.baseline_mean_ms,
            z_score=evaluation.z_score,
        )
    elif open_latency is not None:
        open_latency.status = "RESOLVED"
        open_latency.resolved_at = outcome.checked_at
        open_latency.summary = (
            f"{endpoint.name} latency returned to normal ({outcome.latency_ms:.1f}ms)"
        )
        await _dispatch_and_record_alert(
            session,
            incident=open_latency,
            endpoint=endpoint,
            event_type="RESOLVED",
            dispatcher=alert_dispatcher,
            publisher=publisher,
        )
        transitions.append((open_latency, "RESOLVED"))
        logger.info(
            "incident_resolved",
            incident_id=str(open_latency.id),
            endpoint_name=endpoint.name,
            incident_type="LATENCY_ANOMALY",
        )

    return transitions
