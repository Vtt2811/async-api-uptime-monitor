"""Service layer coordinating async probes, breaker updates, metrics, DB & Redis Streams."""

from __future__ import annotations

import uuid
from collections.abc import Sequence

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from uptime_monitor.alerts.webhook import WebhookAlertDispatcher
from uptime_monitor.anomaly.incidents import (
    evaluate_incidents_for_check,
    refresh_active_incident_gauges,
)
from uptime_monitor.config import Settings
from uptime_monitor.logging import get_logger
from uptime_monitor.metrics import (
    CIRCUIT_BREAKER_STATE,
    CIRCUIT_STATE_VALUES,
    PROBE_LATENCY_SECONDS,
    PROBE_TOTAL,
)
from uptime_monitor.models.monitor import CheckResult, MonitoredEndpoint
from uptime_monitor.poller.engine import AsyncPoller, ProbeOutcome, ProbeTarget
from uptime_monitor.streaming.publisher import CheckEventPublisher

logger = get_logger(__name__)


def build_poller(
    settings: Settings,
    *,
    client: httpx.AsyncClient,
) -> AsyncPoller:
    """Create a configured `AsyncPoller` using pooled HTTP client and Settings."""
    return AsyncPoller(
        client=client,
        max_concurrency=settings.poller_max_concurrency,
        max_retries=settings.poller_max_retries,
        retry_base_delay_seconds=settings.poller_retry_base_delay_seconds,
        retry_max_delay_seconds=settings.poller_retry_max_delay_seconds,
        cb_failure_threshold=settings.cb_failure_threshold,
        cb_recovery_timeout_seconds=settings.cb_recovery_timeout_seconds,
        cb_half_open_success_threshold=settings.cb_half_open_success_threshold,
    )


def _record_probe_metrics(outcome: ProbeOutcome) -> None:
    if outcome.skipped_by_circuit_breaker:
        outcome_label = "circuit_open"
    elif outcome.is_up:
        outcome_label = "up"
    else:
        outcome_label = outcome.error_type or "down"

    PROBE_TOTAL.labels(endpoint=outcome.endpoint_name, outcome=outcome_label).inc()
    if not outcome.skipped_by_circuit_breaker:
        PROBE_LATENCY_SECONDS.labels(endpoint=outcome.endpoint_name).observe(
            outcome.latency_ms / 1000.0
        )
    CIRCUIT_BREAKER_STATE.labels(endpoint=outcome.endpoint_name).set(
        CIRCUIT_STATE_VALUES.get(outcome.next_breaker.circuit_state, 0)
    )


async def execute_probe_batch(
    session: AsyncSession,
    endpoints: Sequence[MonitoredEndpoint],
    *,
    poller: AsyncPoller,
    publisher: CheckEventPublisher | None = None,
    settings: Settings | None = None,
    alert_dispatcher: WebhookAlertDispatcher | None = None,
) -> list[tuple[CheckResult, ProbeOutcome]]:
    """Run concurrent probes, persist CheckResults + breaker states, evaluate incidents & emit."""
    if not endpoints:
        return []

    targets = [ProbeTarget.from_orm(ep) for ep in endpoints]
    by_id = {ep.id: ep for ep in endpoints}
    outcomes = await poller.poll_batch(targets)

    persisted: list[tuple[CheckResult, ProbeOutcome]] = []
    for outcome in outcomes:
        ep = by_id[outcome.endpoint_id]
        ep.circuit_state = outcome.next_breaker.circuit_state
        ep.consecutive_failures = outcome.next_breaker.consecutive_failures
        ep.half_open_successes = outcome.next_breaker.half_open_successes
        ep.circuit_opened_at = outcome.next_breaker.circuit_opened_at
        ep.last_failure_at = outcome.next_breaker.last_failure_at
        ep.last_checked_at = outcome.checked_at

        row = CheckResult(
            id=uuid.uuid4(),
            checked_at=outcome.checked_at,
            endpoint_id=ep.id,
            status_code=outcome.status_code,
            latency_ms=outcome.latency_ms,
            is_up=outcome.is_up,
            error_type=outcome.error_type,
            error_message=outcome.error_message,
            attempt_count=outcome.attempts,
            circuit_state=outcome.next_breaker.circuit_state,
        )
        session.add(row)
        persisted.append((row, outcome))
        _record_probe_metrics(outcome)

        if outcome.previous_state != outcome.next_breaker.circuit_state:
            logger.warning(
                "circuit_breaker_transition",
                endpoint_id=str(ep.id),
                endpoint_name=ep.name,
                from_state=outcome.previous_state,
                to_state=outcome.next_breaker.circuit_state,
                consecutive_failures=outcome.next_breaker.consecutive_failures,
            )

    if settings is not None:
        await session.flush()
        for row, outcome in persisted:
            ep = by_id[outcome.endpoint_id]
            await evaluate_incidents_for_check(
                session,
                endpoint=ep,
                check_row=row,
                outcome=outcome,
                settings=settings,
                alert_dispatcher=alert_dispatcher,
                publisher=publisher,
            )
        await refresh_active_incident_gauges(session)

    await session.commit()

    if publisher is not None:
        for _row, outcome in persisted:
            await publisher.publish_check(outcome)

    logger.info("probe_batch_completed", endpoints_checked=len(persisted))
    return persisted
