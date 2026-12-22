"""Real TimescaleDB + Redis integration tests for Endpoints CRUD, polling, breaker & Streams."""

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

from uptime_monitor.api.deps import get_poller
from uptime_monitor.config import Settings
from uptime_monitor.db import DatabaseManager
from uptime_monitor.main import create_app
from uptime_monitor.poller.engine import AsyncPoller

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


@pytest.mark.integration
async def test_endpoints_crud_check_triggers_breaker_and_redis_stream() -> None:
    """Verify full CRUD, TimescaleDB hypertable inserts, breaker persistence & Redis XADD."""
    db_url, redis_url = _resolve_urls()
    if not await _services_reachable(db_url, redis_url):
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

    stream_key = f"uptime:test:{uuid.uuid4().hex[:8]}"
    pubsub_channel = f"uptime:events:{uuid.uuid4().hex[:8]}"
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        database_url=db_url,
        redis_url=redis_url,
        redis_stream_key=stream_key,
        redis_pubsub_channel=pubsub_channel,
        cb_failure_threshold=2,
        cb_recovery_timeout_seconds=60.0,
        poller_max_retries=0,
    )
    app = create_app(settings)

    mode_state = {"flaky_status": 503}

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/healthy":
            return httpx.Response(200)
        return httpx.Response(mode_state["flaky_status"])

    created_ids: list[str] = []
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.MockTransport(mock_handler)) as mock_http,
    ):

        async def _noop_sleep(_seconds: float) -> None:
            return None

        test_poller = AsyncPoller(
            client=mock_http,
            max_concurrency=10,
            max_retries=0,
            cb_failure_threshold=2,
            cb_recovery_timeout_seconds=60.0,
            sleep_fn=_noop_sleep,
        )
        app.dependency_overrides[get_poller] = lambda: test_poller

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as api:
            suffix = uuid.uuid4().hex[:6]
            r1 = await api.post(
                "/api/v1/endpoints",
                json={"name": f"healthy-{suffix}", "url": "https://svc.test/healthy"},
            )
            assert r1.status_code == 201
            healthy_id = r1.json()["id"]
            created_ids.append(healthy_id)

            # Duplicate name rejected with 409
            dup = await api.post(
                "/api/v1/endpoints",
                json={"name": f"healthy-{suffix}", "url": "https://svc.test/healthy"},
            )
            assert dup.status_code == 409

            r2 = await api.post(
                "/api/v1/endpoints",
                json={"name": f"flaky-{suffix}", "url": "https://svc.test/flaky"},
            )
            assert r2.status_code == 201
            flaky_id = r2.json()["id"]
            created_ids.append(flaky_id)

            # List & Patch
            listed = await api.get("/api/v1/endpoints?is_active=true")
            assert listed.status_code == 200
            assert listed.json()["total"] >= 2

            patched = await api.patch(
                f"/api/v1/endpoints/{healthy_id}",
                json={"interval_seconds": 15},
            )
            assert patched.status_code == 200
            assert patched.json()["interval_seconds"] == 15

            missing = await api.get(f"/api/v1/endpoints/{uuid.uuid4()}")
            assert missing.status_code == 404

            # Check-all runs both concurrently (flaky fails #1)
            batch = await api.post("/api/v1/endpoints/check-all")
            assert batch.status_code == 200
            bdata = batch.json()
            assert bdata["up_count"] >= 1
            assert bdata["down_count"] >= 1

            # Failure #2 opens circuit breaker on flaky endpoint
            fail2 = await api.post(f"/api/v1/endpoints/{flaky_id}/check")
            assert fail2.status_code == 200
            assert fail2.json()["circuit_state"] == "OPEN"

            # Subsequent check is short-circuited without hitting HTTP
            skipped = await api.post(f"/api/v1/endpoints/{flaky_id}/check")
            assert skipped.status_code == 200
            assert skipped.json()["skipped_by_circuit_breaker"] is True
            assert skipped.json()["attempt_count"] == 0

            # Backdate circuit_opened_at past cooldown, recover on 200
            async with app.state.db.session_factory() as session:
                await session.execute(
                    text("UPDATE monitored_endpoints SET circuit_opened_at = :ts WHERE id = :eid"),
                    {
                        "ts": datetime.now(tz=UTC) - timedelta(seconds=120),
                        "eid": uuid.UUID(flaky_id),
                    },
                )
                await session.commit()

            mode_state["flaky_status"] = 200
            recovered = await api.post(f"/api/v1/endpoints/{flaky_id}/check")
            assert recovered.status_code == 200
            assert recovered.json()["is_up"] is True
            assert recovered.json()["circuit_state"] == "CLOSED"

            # Verify Redis Stream received XADD events
            stream_len = await app.state.redis.client.xlen(stream_key)
            assert stream_len >= 4
            entries = await app.state.redis.client.xrange(stream_key, count=2)
            assert entries[0][1]["event_type"] == "check_result"

            # Cleanup test stream & endpoints
            await app.state.redis.client.delete(stream_key)
            for eid in created_ids:
                del_resp = await api.delete(f"/api/v1/endpoints/{eid}")
                assert del_resp.status_code == 204
