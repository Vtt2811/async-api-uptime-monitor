"""Tests for standalone poller worker scheduler, WebSocket hub/stream, and Prometheus metrics."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis
from sqlalchemy import select, text

from uptime_monitor.config import Settings
from uptime_monitor.db import DatabaseManager
from uptime_monitor.main import create_app
from uptime_monitor.metrics import render_prometheus_metrics
from uptime_monitor.models.monitor import CheckResult, MonitoredEndpoint
from uptime_monitor.poller.engine import AsyncPoller
from uptime_monitor.streaming.publisher import CheckEventPublisher
from uptime_monitor.worker import run_scheduler_tick, run_worker_loop, select_due_endpoints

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


def _ensure_migrated(db_url: str) -> None:
    env = os.environ.copy()
    env["DATABASE_URL"] = db_url
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        check=True,
        env=env,
        capture_output=True,
        text=True,
    )


def test_prometheus_registry_exposes_all_core_metrics() -> None:
    """Verify Prometheus exposition payload includes all required monitor metrics."""
    payload, content_type = render_prometheus_metrics()
    text_body = payload.decode("utf-8")
    assert "text/plain" in content_type
    assert "uptime_probe_total" in text_body
    assert "uptime_probe_latency_seconds" in text_body
    assert "uptime_circuit_breaker_state" in text_body
    assert "uptime_active_incidents" in text_body


@pytest.mark.integration
async def test_worker_due_selector_tick_and_graceful_stop() -> None:
    """Verify select_due_endpoints, run_scheduler_tick persistence/XADD, and clean stop event."""
    db_url, redis_url = _resolve_urls()
    if not await _services_reachable(db_url, redis_url):
        pytest.skip("TimescaleDB or Redis not reachable")

    _ensure_migrated(db_url)
    stream_key = f"uptime:worker-test:{uuid.uuid4().hex[:8]}"
    channel = f"uptime:worker-ev:{uuid.uuid4().hex[:8]}"
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        database_url=db_url,
        redis_url=redis_url,
        redis_stream_key=stream_key,
        redis_pubsub_channel=channel,
        worker_batch_limit=50,
        worker_tick_interval_seconds=0.1,
    )

    db_manager = DatabaseManager(db_url)
    redis_client = Redis.from_url(redis_url, decode_responses=True)
    publisher = CheckEventPublisher(redis_client, stream_key=stream_key, pubsub_channel=channel)

    now = datetime.now(tz=UTC)
    suffix = uuid.uuid4().hex[:6]
    never_id = uuid.uuid4()
    overdue_id = uuid.uuid4()
    recent_id = uuid.uuid4()
    inactive_id = uuid.uuid4()

    try:
        async with db_manager.session_factory() as session:
            session.add_all(
                [
                    MonitoredEndpoint(
                        id=never_id,
                        name=f"w-never-{suffix}",
                        url="https://svc.test/never",
                        interval_seconds=10,
                        is_active=True,
                        last_checked_at=None,
                    ),
                    MonitoredEndpoint(
                        id=overdue_id,
                        name=f"w-overdue-{suffix}",
                        url="https://svc.test/overdue",
                        interval_seconds=10,
                        is_active=True,
                        last_checked_at=now - timedelta(seconds=30),
                    ),
                    MonitoredEndpoint(
                        id=recent_id,
                        name=f"w-recent-{suffix}",
                        url="https://svc.test/recent",
                        interval_seconds=60,
                        is_active=True,
                        last_checked_at=now - timedelta(seconds=5),
                    ),
                    MonitoredEndpoint(
                        id=inactive_id,
                        name=f"w-inactive-{suffix}",
                        url="https://svc.test/inactive",
                        interval_seconds=10,
                        is_active=False,
                        last_checked_at=None,
                    ),
                ]
            )
            await session.commit()

            due = await select_due_endpoints(session, now=now, limit=50)
            due_ids = {ep.id for ep in due}
            assert never_id in due_ids
            assert overdue_id in due_ids
            assert recent_id not in due_ids
            assert inactive_id not in due_ids

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _req: httpx.Response(200))
        ) as mock_http:
            poller = AsyncPoller(client=mock_http, max_retries=0)
            polled = await run_scheduler_tick(
                db_manager.session_factory,
                poller=poller,
                publisher=publisher,
                alert_dispatcher=None,
                settings=settings,
                now=now,
            )
            assert polled >= 2

        async with db_manager.session_factory() as session:
            checks = (
                (
                    await session.execute(
                        select(CheckResult).where(
                            CheckResult.endpoint_id.in_([never_id, overdue_id])
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert len(checks) == 2

        assert await redis_client.xlen(stream_key) >= 2

        # Verify worker loop exits cleanly when stop_event is already set
        stop_event = asyncio.Event()
        stop_event.set()
        await run_worker_loop(settings, stop_event=stop_event, start_metrics_server=False)
    finally:
        async with db_manager.session_factory() as session:
            await session.execute(
                text("DELETE FROM monitored_endpoints WHERE id IN (:a, :b, :c, :d)"),
                {"a": never_id, "b": overdue_id, "c": recent_id, "d": inactive_id},
            )
            await session.commit()
        await redis_client.delete(stream_key)
        await redis_client.aclose()
        await db_manager.dispose()


@pytest.mark.integration
def test_websocket_snapshot_replay_live_pubsub_and_filter() -> None:
    """Verify WS snapshot, stream replay, live Pub/Sub fan-out, filtering & clean disconnect."""
    db_url, redis_url = _resolve_urls()
    if not asyncio.run(_services_reachable(db_url, redis_url)):
        pytest.skip("TimescaleDB or Redis not reachable")

    _ensure_migrated(db_url)
    stream_key = f"uptime:ws-stream:{uuid.uuid4().hex[:8]}"
    channel = f"uptime:ws-events:{uuid.uuid4().hex[:8]}"
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        database_url=db_url,
        redis_url=redis_url,
        redis_stream_key=stream_key,
        redis_pubsub_channel=channel,
        ws_heartbeat_seconds=5.0,
    )
    app = create_app(settings)

    with TestClient(app) as client:
        suffix = uuid.uuid4().hex[:6]
        ep1 = client.post(
            "/api/v1/endpoints",
            json={"name": f"ws-ep1-{suffix}", "url": "https://svc.test/ep1"},
        ).json()
        ep2 = client.post(
            "/api/v1/endpoints",
            json={"name": f"ws-ep2-{suffix}", "url": "https://svc.test/ep2"},
        ).json()

        # Seed 2 stream entries so replay_last=2 can be verified
        seed_redis = client.portal.call(lambda: Redis.from_url(redis_url, decode_responses=True))
        client.portal.call(
            seed_redis.xadd,
            stream_key,
            {
                "event_type": "check_result",
                "endpoint_id": ep1["id"],
                "endpoint_name": ep1["name"],
                "latency_ms": "12.5",
                "is_up": "true",
            },
        )
        client.portal.call(
            seed_redis.xadd,
            stream_key,
            {
                "event_type": "check_result",
                "endpoint_id": ep2["id"],
                "endpoint_name": ep2["name"],
                "latency_ms": "22.5",
                "is_up": "true",
            },
        )

        try:
            with client.websocket_connect(
                f"/api/v1/ws/status?endpoint_id={ep1['id']}&replay_last=2"
            ) as ws:
                snapshot = ws.receive_json()
                assert snapshot["type"] == "snapshot"
                assert any(e["id"] == ep1["id"] for e in snapshot["endpoints"])
                assert all(e["id"] == ep1["id"] for e in snapshot["endpoints"])

                replayed = ws.receive_json()
                assert replayed["type"] == "check"
                assert replayed["replayed"] is True
                assert replayed["endpoint_id"] == ep1["id"]

                ws.send_text("ping")
                pong = ws.receive_json()
                assert pong["type"] == "pong"

                # Publish event for ep2 (should be filtered out) then ep1 (must arrive)
                import json

                client.portal.call(
                    seed_redis.publish,
                    channel,
                    json.dumps(
                        {
                            "event_type": "check_result",
                            "endpoint_id": ep2["id"],
                            "endpoint_name": ep2["name"],
                            "is_up": "true",
                            "latency_ms": "5.0",
                        }
                    ),
                )
                client.portal.call(
                    seed_redis.publish,
                    channel,
                    json.dumps(
                        {
                            "event_type": "check_result",
                            "endpoint_id": ep1["id"],
                            "endpoint_name": ep1["name"],
                            "is_up": "true",
                            "latency_ms": "9.9",
                        }
                    ),
                )

                live_msg = ws.receive_json()
                assert live_msg["type"] == "check"
                assert live_msg["endpoint_id"] == ep1["id"]
                assert live_msg["latency_ms"] == "9.9"

            assert app.state.ws_hub.subscriber_count == 0
        finally:
            client.portal.call(seed_redis.delete, stream_key)
            client.portal.call(seed_redis.aclose)
            client.delete(f"/api/v1/endpoints/{ep1['id']}")
            client.delete(f"/api/v1/endpoints/{ep2['id']}")
