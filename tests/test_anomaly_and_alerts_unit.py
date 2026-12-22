"""Unit tests for rolling latency anomaly detection and webhook alert dispatcher."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import httpx

from uptime_monitor.alerts import AlertPayload, WebhookAlertDispatcher, format_alert_body
from uptime_monitor.anomaly import evaluate_latency_anomaly
from uptime_monitor.config import Settings


def test_evaluate_latency_anomaly_edge_cases() -> None:
    """Verify min samples, min latency floor, std==0 fallback, z-score & multiplier triggers."""
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        anomaly_min_samples=5,
        anomaly_z_score_threshold=3.0,
        anomaly_multiplier_threshold=2.5,
        anomaly_min_latency_ms=100.0,
    )

    # Insufficient samples -> never flags
    insufficient = evaluate_latency_anomaly(500.0, [20.0, 20.0, 20.0], settings=settings)
    assert insufficient.is_anomaly is False
    assert insufficient.sample_count == 3

    # Micro-jitter (2ms -> 6ms) stays below min_latency_ms floor
    floor_blocked = evaluate_latency_anomaly(6.0, [2.0, 2.0, 2.0, 2.0, 2.0], settings=settings)
    assert floor_blocked.is_anomaly is False
    assert floor_blocked.baseline_mean_ms == 2.0
    assert floor_blocked.z_score is None  # std == 0 handled safely

    # std == 0 with spike above both floor and multiplier -> anomaly via multiplier rule
    flat_spike = evaluate_latency_anomaly(150.0, [50.0, 50.0, 50.0, 50.0, 50.0], settings=settings)
    assert flat_spike.is_anomaly is True
    assert flat_spike.z_score is None
    assert flat_spike.multiplier == 3.0

    # z-score breach even when multiplier < 2.5 (mean=100, std=2, value=110 -> z=5.0)
    z_spike = evaluate_latency_anomaly(110.0, [98.0, 100.0, 102.0, 98.0, 102.0], settings=settings)
    assert z_spike.is_anomaly is True
    assert z_spike.z_score is not None and z_spike.z_score >= 3.0

    # Normal sample stays clean
    normal = evaluate_latency_anomaly(58.0, [50.0, 52.0, 48.0, 51.0, 49.0], settings=settings)
    assert normal.is_anomaly is False


def _sample_payload(event_type: str = "OPENED") -> AlertPayload:
    return AlertPayload(
        event_type="OPENED" if event_type == "OPENED" else "RESOLVED",
        incident_id="inc-123",
        endpoint_id="ep-456",
        endpoint_name="payments-api",
        endpoint_url="https://pay.test/health",
        incident_type="LATENCY_ANOMALY",
        summary="Spike detected",
        occurred_at=datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC),
        peak_latency_ms=320.5,
        baseline_latency_ms=42.0,
        z_score=4.5,
        failure_count=2,
    )


async def test_webhook_dispatcher_formats_retries_and_fail_open() -> None:
    """Verify generic & Slack payloads, 503->200 retry, 400 fast-fail, 500 fail-open & skip."""
    payload = _sample_payload("OPENED")

    generic_body = format_alert_body(payload, "generic")
    assert generic_body["event_type"] == "OPENED"
    assert generic_body["endpoint_name"] == "payments-api"

    slack_body = format_alert_body(payload, "slack")
    assert "blocks" in slack_body
    assert "LATENCY_ANOMALY" in slack_body["text"]

    # Unconfigured webhook cleanly skips
    skipped = await WebhookAlertDispatcher(webhook_url=None).send(payload)
    assert skipped.status == "SKIPPED"
    assert skipped.webhook_url is None

    attempts: dict[str, int] = {"retry": 0, "bad": 0, "down": 0}
    delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        delays.append(seconds)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.lstrip("/")
        attempts[path] += 1
        sent = json.loads(request.content.decode("utf-8"))
        assert sent["event_type"] == "OPENED"
        if path == "retry":
            return httpx.Response(503) if attempts[path] == 1 else httpx.Response(200)
        if path == "bad":
            return httpx.Response(400)
        return httpx.Response(500)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        recovered = await WebhookAlertDispatcher(
            webhook_url="https://hooks.test/retry",
            max_retries=2,
            client=client,
            sleep_fn=fake_sleep,
        ).send(payload)
        assert recovered.status == "SENT"
        assert recovered.response_status_code == 200
        assert attempts["retry"] == 2

        fast_fail = await WebhookAlertDispatcher(
            webhook_url="https://hooks.test/bad",
            max_retries=2,
            client=client,
            sleep_fn=fake_sleep,
        ).send(payload)
        assert fast_fail.status == "FAILED"
        assert fast_fail.response_status_code == 400
        assert attempts["bad"] == 1

        down = await WebhookAlertDispatcher(
            webhook_url="https://hooks.test/down",
            max_retries=2,
            client=client,
            sleep_fn=fake_sleep,
        ).send(payload)
        assert down.status == "FAILED"
        assert down.response_status_code == 500
        assert attempts["down"] == 3
        assert len(delays) == 3
