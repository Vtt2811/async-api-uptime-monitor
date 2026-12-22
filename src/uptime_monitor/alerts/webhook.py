"""Async webhook alert dispatcher supporting generic JSON and Slack Block Kit payloads."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

import httpx

from uptime_monitor.logging import get_logger

AlertEventType = Literal["OPENED", "RESOLVED"]
AlertFormat = Literal["generic", "slack"]
SleepFn = Callable[[float], Awaitable[None]]

logger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class AlertPayload:
    """Structured incident notification passed to `WebhookAlertDispatcher`."""

    event_type: AlertEventType
    incident_id: str
    endpoint_id: str
    endpoint_name: str
    endpoint_url: str
    incident_type: str
    summary: str
    occurred_at: datetime
    peak_latency_ms: float | None = None
    baseline_latency_ms: float | None = None
    z_score: float | None = None
    failure_count: int = 1


@dataclass(frozen=True, slots=True)
class AlertDispatchResult:
    """Outcome of attempting a webhook delivery (never raises)."""

    status: Literal["SENT", "FAILED", "SKIPPED"]
    webhook_url: str | None
    response_status_code: int | None = None
    error_message: str | None = None


def format_alert_body(payload: AlertPayload, alert_format: AlertFormat) -> dict[str, Any]:
    """Serialize an `AlertPayload` as either generic JSON or Slack Block Kit JSON."""
    if alert_format == "slack":
        icon = ":rotating_light:" if payload.event_type == "OPENED" else ":white_check_mark:"
        header = f"{icon} [{payload.event_type}] {payload.incident_type} — {payload.endpoint_name}"
        metrics_parts = [f"*URL:* `{payload.endpoint_url}`", f"*Failures:* {payload.failure_count}"]
        if payload.peak_latency_ms is not None:
            metrics_parts.append(f"*Peak Latency:* {payload.peak_latency_ms:.1f}ms")
        if payload.baseline_latency_ms is not None:
            metrics_parts.append(f"*Baseline:* {payload.baseline_latency_ms:.1f}ms")
        if payload.z_score is not None:
            metrics_parts.append(f"*Z-Score:* {payload.z_score:.2f}")
        return {
            "text": f"{header}: {payload.summary}",
            "blocks": [
                {
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"*{header}*\n{payload.summary}"},
                },
                {
                    "type": "context",
                    "elements": [{"type": "mrkdwn", "text": " | ".join(metrics_parts)}],
                },
            ],
        }

    return {
        "event_type": payload.event_type,
        "incident_id": payload.incident_id,
        "endpoint_id": payload.endpoint_id,
        "endpoint_name": payload.endpoint_name,
        "endpoint_url": payload.endpoint_url,
        "incident_type": payload.incident_type,
        "summary": payload.summary,
        "occurred_at": payload.occurred_at.isoformat(),
        "peak_latency_ms": payload.peak_latency_ms,
        "baseline_latency_ms": payload.baseline_latency_ms,
        "z_score": payload.z_score,
        "failure_count": payload.failure_count,
    }


class WebhookAlertDispatcher:
    """Fail-open async webhook sender with bounded retries on transient 5xx/transport errors."""

    def __init__(
        self,
        *,
        webhook_url: str | None = None,
        alert_format: AlertFormat = "generic",
        timeout_seconds: float = 5.0,
        max_retries: int = 2,
        client: httpx.AsyncClient | None = None,
        sleep_fn: SleepFn = asyncio.sleep,
    ) -> None:
        self._webhook_url = webhook_url
        self._alert_format = alert_format
        self._timeout_seconds = timeout_seconds
        self._max_retries = max(0, max_retries)
        self._client = client
        self._sleep_fn = sleep_fn

    async def send(self, payload: AlertPayload) -> AlertDispatchResult:
        """Send an alert webhook or cleanly skip when unconfigured. Never raises."""
        if not self._webhook_url:
            logger.info(
                "alert_webhook_skipped_unconfigured",
                incident_id=payload.incident_id,
                event_type=payload.event_type,
            )
            return AlertDispatchResult(status="SKIPPED", webhook_url=None)

        body = format_alert_body(payload, self._alert_format)
        owns_client = self._client is None
        active_client = self._client or httpx.AsyncClient(timeout=self._timeout_seconds)
        last_status: int | None = None
        last_error: str | None = None

        try:
            for attempt in range(self._max_retries + 1):
                try:
                    response = await active_client.post(
                        self._webhook_url,
                        json=body,
                        timeout=self._timeout_seconds,
                    )
                    last_status = response.status_code
                    if 200 <= response.status_code < 300:
                        logger.info(
                            "alert_webhook_sent",
                            incident_id=payload.incident_id,
                            event_type=payload.event_type,
                            status_code=response.status_code,
                        )
                        return AlertDispatchResult(
                            status="SENT",
                            webhook_url=self._webhook_url,
                            response_status_code=response.status_code,
                        )
                    last_error = f"HTTP {response.status_code}"
                    # Fast-fail on 4xx client errors; retry only transient 5xx.
                    if response.status_code < 500:
                        break
                except httpx.HTTPError as exc:
                    last_status = None
                    last_error = str(exc) or type(exc).__name__

                if attempt < self._max_retries:
                    await self._sleep_fn(0.25 * (2**attempt))

            logger.warning(
                "alert_webhook_failed",
                incident_id=payload.incident_id,
                event_type=payload.event_type,
                status_code=last_status,
                error=last_error,
            )
            return AlertDispatchResult(
                status="FAILED",
                webhook_url=self._webhook_url,
                response_status_code=last_status,
                error_message=last_error,
            )
        finally:
            if owns_client:
                await active_client.aclose()
