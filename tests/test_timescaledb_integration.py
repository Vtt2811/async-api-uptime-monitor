"""Real TimescaleDB + Redis integration test for Alembic migration, hypertable, and /ready."""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy import text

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


def _run_alembic(db_url: str, *args: str) -> None:
    env = os.environ.copy()
    env["DATABASE_URL"] = db_url
    subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        check=True,
        env=env,
        capture_output=True,
        text=True,
    )


@pytest.mark.integration
async def test_alembic_roundtrip_hypertable_time_bucket_and_ready() -> None:
    """Verify reversible migration, real hypertable, time_bucket query, and /ready."""
    db_url, redis_url = _resolve_urls()
    if not await _services_reachable(db_url, redis_url):
        pytest.skip("TimescaleDB or Redis not reachable")

    _run_alembic(db_url, "upgrade", "head")
    _run_alembic(db_url, "downgrade", "-1")
    _run_alembic(db_url, "upgrade", "head")

    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        database_url=db_url,
        redis_url=redis_url,
    )
    app = create_app(settings)

    async with app.router.lifespan_context(app):
        # 1. Confirm `check_results` is registered as a TimescaleDB hypertable.
        async with app.state.db.engine.connect() as conn:
            ht_res = await conn.execute(
                text(
                    "SELECT hypertable_name FROM timescaledb_information.hypertables "
                    "WHERE hypertable_name = 'check_results'"
                )
            )
            assert ht_res.scalar_one_or_none() == "check_results"

        # 2. Insert an endpoint + check_results rows and run a `time_bucket` query.
        endpoint_id = uuid.uuid4()
        now = datetime.now(tz=UTC)
        async with app.state.db.session_factory() as session:
            endpoint = MonitoredEndpoint(
                id=endpoint_id,
                name=f"tsdb-smoke-{endpoint_id.hex[:8]}",
                url="https://example.com/health",
            )
            session.add(endpoint)
            await session.flush()
            session.add_all(
                [
                    CheckResult(
                        id=uuid.uuid4(),
                        checked_at=now - timedelta(minutes=2),
                        endpoint_id=endpoint_id,
                        status_code=200,
                        latency_ms=40.0,
                        is_up=True,
                    ),
                    CheckResult(
                        id=uuid.uuid4(),
                        checked_at=now - timedelta(minutes=1),
                        endpoint_id=endpoint_id,
                        status_code=200,
                        latency_ms=80.0,
                        is_up=True,
                    ),
                ]
            )
            await session.commit()

            bucket_res = await session.execute(
                text(
                    "SELECT time_bucket('5 minutes', checked_at) AS bucket, "
                    "COUNT(*) AS total, AVG(latency_ms) AS avg_latency "
                    "FROM check_results WHERE endpoint_id = :eid "
                    "GROUP BY bucket ORDER BY bucket DESC"
                ),
                {"eid": endpoint_id},
            )
            rows = bucket_res.fetchall()
            assert len(rows) >= 1
            assert sum(int(r.total) for r in rows) == 2

            # Clean up test endpoint (cascades check_results)
            await session.delete(endpoint)
            await session.commit()

        # 3. Verify live /ready reports TimescaleDB version + Redis OK.
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp = await client.get("/ready")
            assert resp.status_code == 200
            payload = resp.json()
            assert payload["status"] == "ready"
            assert payload["timescaledb"] == "ok"
            assert payload["timescaledb_version"] is not None
            assert payload["redis"] == "ok"
