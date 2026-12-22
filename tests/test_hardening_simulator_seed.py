"""Tests for simulator endpoints, CORS, sanitized 500 handler, and idempotent `monitor-seed`."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy import func, select, text
from typer.testing import CliRunner

from uptime_monitor.api.routes.simulator import reset_flaky_counters
from uptime_monitor.cli.app import app as monitor_cli_app
from uptime_monitor.cli.seed import app as seed_cli_app
from uptime_monitor.config import Settings
from uptime_monitor.db import DatabaseManager
from uptime_monitor.main import create_app
from uptime_monitor.models.monitor import CheckResult, MonitoredEndpoint

DEFAULT_TEST_DB = (
    "postgresql+psycopg://monitor_user:monitor_dev_password_change_me@localhost:5435/uptime_monitor"
)
DEFAULT_TEST_REDIS = "redis://localhost:6381/0"


def _resolve_urls() -> tuple[str, str]:
    return (
        os.environ.get("TEST_DATABASE_URL", DEFAULT_TEST_DB),
        os.environ.get("TEST_REDIS_URL", DEFAULT_TEST_REDIS),
    )


async def _services_reachable(db_url: str, redis_url: str) -> bool:
    manager = DatabaseManager(db_url)
    redis_client = Redis.from_url(redis_url, decode_responses=True)
    try:
        async with manager.engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        await redis_client.ping()
        return True
    except Exception:
        return False
    finally:
        await redis_client.aclose()
        await manager.dispose()


async def test_simulator_endpoints_and_disabled_gate() -> None:
    """Verify healthy/slow/flaky/down simulator behavior and 404 gate when disabled."""
    reset_flaky_counters()
    enabled_app = create_app(Settings(_env_file=None, simulator_enabled=True))  # type: ignore[call-arg]
    transport = httpx.ASGITransport(app=enabled_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        assert (await client.get("/api/v1/simulator/healthy")).status_code == 200
        slow = await client.get("/api/v1/simulator/slow?delay_ms=15")
        assert slow.status_code == 200
        assert slow.json()["delay_ms"] == 15

        assert (await client.get("/api/v1/simulator/flaky?fail_every=2")).status_code == 200
        assert (await client.get("/api/v1/simulator/flaky?fail_every=2")).status_code == 503
        assert (await client.get("/api/v1/simulator/down")).status_code == 503

    disabled_app = create_app(Settings(_env_file=None, simulator_enabled=False))  # type: ignore[call-arg]
    d_transport = httpx.ASGITransport(app=disabled_app)
    async with httpx.AsyncClient(transport=d_transport, base_url="http://testserver") as client:
        assert (await client.get("/api/v1/simulator/healthy")).status_code == 404
        assert (await client.get("/api/v1/simulator/slow")).status_code == 404
        assert (await client.get("/api/v1/simulator/flaky")).status_code == 404
        assert (await client.get("/api/v1/simulator/down")).status_code == 404


async def test_cors_sanitized_500_and_openapi_tags() -> None:
    """Verify CORS exposes X-Request-ID, 500 leaks no tracebacks, and OpenAPI has 6 tags."""
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        cors_origins="https://ui.example.com",
    )
    app = create_app(settings)

    @app.get("/_boom")
    async def boom() -> None:
        raise RuntimeError("secret db credentials")

    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        preflight = await client.options(
            "/health",
            headers={
                "Origin": "https://ui.example.com",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert preflight.status_code == 200
        assert preflight.headers.get("access-control-allow-origin") == "https://ui.example.com"
        assert preflight.headers.get("access-control-allow-credentials") == "true"

        health = await client.get("/health", headers={"Origin": "https://ui.example.com"})
        assert "X-Request-ID" in health.headers.get("access-control-expose-headers", "")

        err = await client.get("/_boom", headers={"X-Request-ID": "req-500-safe"})
        assert err.status_code == 500
        assert err.headers.get("x-request-id") == "req-500-safe"
        assert err.json() == {"detail": "Internal server error", "request_id": "req-500-safe"}
        assert "secret db credentials" not in err.text
        assert "Traceback" not in err.text

        openapi = (await client.get("/openapi.json")).json()
        tag_names = {t["name"] for t in openapi["tags"]}
        assert tag_names == {
            "Health",
            "Endpoints",
            "Analytics",
            "Incidents",
            "WebSockets",
            "Simulator",
        }


def test_unified_monitor_cli_help() -> None:
    """Verify unified `monitor` CLI exposes `seed` subcommand."""
    runner = CliRunner()
    result = runner.invoke(monitor_cli_app, ["--help"])
    assert result.exit_code == 0
    assert "seed" in result.stdout


@pytest.mark.integration
def test_monitor_seed_cli_idempotent_with_history(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run `monitor-seed --with-history` twice against real TimescaleDB and assert 0 duplicates."""
    db_url, redis_url = _resolve_urls()
    if not asyncio.run(_services_reachable(db_url, redis_url)):
        pytest.skip("TimescaleDB or Redis not reachable")

    env = os.environ.copy()
    env["DATABASE_URL"] = db_url
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        check=True,
        env=env,
        capture_output=True,
        text=True,
    )

    monkeypatch.setenv("DATABASE_URL", db_url)
    runner = CliRunner()

    first = runner.invoke(seed_cli_app, ["--with-history", "--format", "json"])
    assert first.exit_code == 0, first.output
    d1 = json.loads(first.output)
    assert len(d1["endpoints"]) == 4

    second = runner.invoke(seed_cli_app, ["--with-history", "--format", "json"])
    assert second.exit_code == 0, second.output
    d2 = json.loads(second.output)
    assert d2["created"] == 0
    assert d2["existing"] == 4
    assert d2["history_rows_inserted"] == 0

    table_run = runner.invoke(seed_cli_app, ["--format", "table"])
    assert table_run.exit_code == 0, table_run.output
    assert "Seeded Demo Monitored Endpoints" in table_run.output

    async def _check_and_cleanup() -> None:
        mgr = DatabaseManager(db_url)
        try:
            async with mgr.session_factory() as session:
                names = [e["name"] for e in d1["endpoints"]]
                ep_rows = (
                    (
                        await session.execute(
                            select(MonitoredEndpoint).where(MonitoredEndpoint.name.in_(names))
                        )
                    )
                    .scalars()
                    .all()
                )
                assert len(ep_rows) == 4
                ep_ids = [ep.id for ep in ep_rows]
                check_cnt = (
                    await session.execute(
                        select(func.count(CheckResult.id)).where(
                            CheckResult.endpoint_id.in_(ep_ids)
                        )
                    )
                ).scalar_one()
                assert check_cnt >= 40
                for ep in ep_rows:
                    await session.delete(ep)
                await session.commit()
        finally:
            await mgr.dispose()

    asyncio.run(_check_and_cleanup())
