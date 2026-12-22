"""Unit tests for structlog logging, /health, /ready, X-Request-ID, and Prometheus /metrics."""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from uptime_monitor.cache.redis import RedisManager, check_redis_ready
from uptime_monitor.config import Settings
from uptime_monitor.db.session import DatabaseManager, check_timescaledb_ready
from uptime_monitor.logging import configure_logging, get_logger, request_log_context
from uptime_monitor.main import create_app


def test_json_and_console_logging(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify structlog emits structured JSON logs with bound request_id context."""
    configure_logging("INFO", json_logs=True)
    log = get_logger("test")
    with request_log_context("req-abc-123", component="unit"):
        log.info("probe_event", latency_ms=42.5)
    out = capsys.readouterr().out.strip()
    parsed = json.loads(out)
    assert parsed["event"] == "probe_event"
    assert parsed["request_id"] == "req-abc-123"
    assert parsed["component"] == "unit"
    assert parsed["latency_ms"] == 42.5

    configure_logging("WARNING", json_logs=False)
    get_logger("test").warning("console_warn")
    assert "console_warn" in capsys.readouterr().out


async def test_health_request_id_and_prometheus_metrics(test_settings: Settings) -> None:
    """Verify /health echoes X-Request-ID and /metrics exposes Prometheus text exposition."""
    app = create_app(test_settings)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        resp = await client.get("/health", headers={"X-Request-ID": "trace-42"})
        assert resp.status_code == 200
        assert resp.headers["x-request-id"] == "trace-42"
        assert resp.json() == {
            "status": "ok",
            "service": "uptime-monitor",
            "version": "0.1.0",
        }

        auto_resp = await client.get("/health")
        assert auto_resp.status_code == 200
        assert len(auto_resp.headers["x-request-id"]) == 32

        metrics_resp = await client.get("/metrics")
        assert metrics_resp.status_code == 200
        assert "text/plain" in metrics_resp.headers["content-type"]
        body = metrics_resp.text
        assert "uptime_api_http_requests_total" in body
        assert "uptime_api_http_request_duration_seconds" in body
        assert "uptime_probe_total" in body
        assert "uptime_probe_latency_seconds" in body
        assert "uptime_circuit_breaker_state" in body
        assert "uptime_active_incidents" in body


async def test_ready_endpoint_ok_and_degraded(test_settings: Settings) -> None:
    """Verify /ready returns 200 when TimescaleDB + Redis are healthy, else 503."""
    app = create_app(test_settings)
    app.state.db = DatabaseManager(test_settings.database_url)
    app.state.redis = RedisManager(test_settings.redis_url)
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            with (
                patch(
                    "uptime_monitor.api.routes.health.check_timescaledb_ready",
                    new=AsyncMock(return_value=(True, "2.17.2", None)),
                ),
                patch(
                    "uptime_monitor.api.routes.health.check_redis_ready",
                    new=AsyncMock(return_value=(True, None)),
                ),
            ):
                ok_resp = await client.get("/ready")
                assert ok_resp.status_code == 200
                data = ok_resp.json()
                assert data["status"] == "ready"
                assert data["timescaledb"] == "ok"
                assert data["timescaledb_version"] == "2.17.2"
                assert data["redis"] == "ok"

            with (
                patch(
                    "uptime_monitor.api.routes.health.check_timescaledb_ready",
                    new=AsyncMock(return_value=(False, None, "db offline")),
                ),
                patch(
                    "uptime_monitor.api.routes.health.check_redis_ready",
                    new=AsyncMock(return_value=(True, None)),
                ),
            ):
                bad_resp = await client.get("/ready")
                assert bad_resp.status_code == 503
                bad_data = bad_resp.json()
                assert bad_data["status"] == "degraded"
                assert bad_data["details"]["timescaledb"] == "db offline"
    finally:
        await app.state.redis.close()
        await app.state.db.dispose()


async def test_readiness_helpers_handle_errors() -> None:
    """Verify TimescaleDB and Redis readiness helpers fail gracefully when unreachable."""
    db_mgr = DatabaseManager("postgresql+psycopg://bad:bad@127.0.0.1:1/none")
    redis_mgr = RedisManager("redis://127.0.0.1:1/0")
    try:
        db_ok, tsdb_ver, db_err = await check_timescaledb_ready(db_mgr)
        assert db_ok is False
        assert tsdb_ver is None
        assert db_err is not None

        redis_ok, redis_err = await check_redis_ready(redis_mgr)
        assert redis_ok is False
        assert redis_err is not None
    finally:
        await redis_mgr.close()
        await db_mgr.dispose()
