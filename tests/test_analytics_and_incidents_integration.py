"""Real TimescaleDB + Redis tests for p50/p95/p99 analytics and deduplicated incidents."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy import text

from uptime_monitor.alerts import WebhookAlertDispatcher
from uptime_monitor.api.deps import get_alert_dispatcher, get_poller
from uptime_monitor.config import Settings
from uptime_monitor.db import DatabaseManager
from uptime_monitor.main import create_app
from uptime_monitor.models.monitor import CheckResult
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
async def test_analytics_percentiles_and_incident_deduplication() -> None:
    """Verify time_bucket metrics, fleet overview, DOWN & LATENCY_ANOMALY dedup + alerts."""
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
        incident_down_failure_threshold=2,
        cb_failure_threshold=10,  # Keep breaker closed so all 4 checks execute
        poller_max_retries=0,
        anomaly_min_samples=5,
        anomaly_min_latency_ms=100.0,
        anomaly_multiplier_threshold=2.5,
        anomaly_z_score_threshold=3.0,
        alert_webhook_url="https://hooks.test/alerts",
    )
    app = create_app(settings)

    target_behavior = {"status": 503, "delay_s": 0.0}
    delivered_alerts: list[dict[str, object]] = []

    async def probe_handler(_request: httpx.Request) -> httpx.Response:
        if target_behavior["delay_s"] > 0:
            await asyncio.sleep(target_behavior["delay_s"])
        return httpx.Response(target_behavior["status"])

    def webhook_handler(request: httpx.Request) -> httpx.Response:
        delivered_alerts.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200)

    created_ids: list[str] = []
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.MockTransport(probe_handler)) as probe_client,
        httpx.AsyncClient(transport=httpx.MockTransport(webhook_handler)) as hook_client,
    ):
        poller = AsyncPoller(
            client=probe_client,
            max_retries=0,
            cb_failure_threshold=10,
        )
        dispatcher = WebhookAlertDispatcher(
            webhook_url="https://hooks.test/alerts",
            alert_format="generic",
            client=hook_client,
        )
        app.dependency_overrides[get_poller] = lambda: poller
        app.dependency_overrides[get_alert_dispatcher] = lambda: dispatcher

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as api:
            suffix = uuid.uuid4().hex[:6]

            # 1. Endpoint with no history returns graceful zeros
            empty_ep = await api.post(
                "/api/v1/endpoints",
                json={"name": f"empty-{suffix}", "url": "https://svc.test/empty"},
            )
            assert empty_ep.status_code == 201
            empty_id = empty_ep.json()["id"]
            created_ids.append(empty_id)

            empty_metrics = await api.get(f"/api/v1/endpoints/{empty_id}/metrics")
            assert empty_metrics.status_code == 200
            assert empty_metrics.json()["total_checks"] == 0
            assert empty_metrics.json()["buckets"] == []

            assert (await api.get(f"/api/v1/endpoints/{uuid.uuid4()}/metrics")).status_code == 404

            # 2. Create target endpoint and prove DOWN deduplication across 4 failed checks
            ep_resp = await api.post(
                "/api/v1/endpoints",
                json={"name": f"dedup-{suffix}", "url": "https://svc.test/dedup"},
            )
            assert ep_resp.status_code == 201
            ep_id = ep_resp.json()["id"]
            created_ids.append(ep_id)

            for _ in range(4):
                chk = await api.post(f"/api/v1/endpoints/{ep_id}/check")
                assert chk.status_code == 200
                assert chk.json()["is_up"] is False

            down_list = await api.get(f"/api/v1/incidents?endpoint_id={ep_id}&incident_type=DOWN")
            assert down_list.status_code == 200
            assert down_list.json()["total"] == 1
            down_inc = down_list.json()["items"][0]
            assert down_inc["status"] == "OPEN"
            assert down_inc["failure_count"] == 4
            assert len([a for a in delivered_alerts if a["incident_type"] == "DOWN"]) == 1

            # Recovery resolves DOWN incident and sends 1 RESOLVED alert
            target_behavior["status"] = 200
            rec = await api.post(f"/api/v1/endpoints/{ep_id}/check")
            assert rec.status_code == 200
            assert rec.json()["is_up"] is True

            down_detail = await api.get(f"/api/v1/incidents/{down_inc['id']}")
            assert down_detail.status_code == 200
            dd = down_detail.json()
            assert dd["status"] == "RESOLVED"
            assert dd["resolved_at"] is not None
            assert [d["event_type"] for d in dd["alert_deliveries"]] == ["OPENED", "RESOLVED"]
            assert (await api.get(f"/api/v1/incidents/{uuid.uuid4()}")).status_code == 404

            # 3. Seed steady 20ms baseline checks across 2 buckets, then trigger LATENCY_ANOMALY
            now = datetime.now(tz=UTC)
            async with app.state.db.session_factory() as session:
                for idx in range(6):
                    session.add(
                        CheckResult(
                            id=uuid.uuid4(),
                            checked_at=now - timedelta(minutes=12 - idx * 2),
                            endpoint_id=uuid.UUID(ep_id),
                            status_code=200,
                            latency_ms=20.0 + idx,
                            is_up=True,
                        )
                    )
                await session.commit()

            # Trigger 2 slow checks (>100ms floor & >2.5x baseline) -> 1 OPEN LATENCY_ANOMALY
            target_behavior["delay_s"] = 0.14
            await api.post(f"/api/v1/endpoints/{ep_id}/check")
            await api.post(f"/api/v1/endpoints/{ep_id}/check")

            lat_list = await api.get(
                f"/api/v1/incidents?endpoint_id={ep_id}&incident_type=LATENCY_ANOMALY"
            )
            assert lat_list.json()["total"] == 1
            lat_inc = lat_list.json()["items"][0]
            assert lat_inc["status"] == "OPEN"
            assert lat_inc["failure_count"] == 2
            assert (
                len([a for a in delivered_alerts if a["incident_type"] == "LATENCY_ANOMALY"]) == 1
            )

            # Normal check resolves LATENCY_ANOMALY
            target_behavior["delay_s"] = 0.0
            await api.post(f"/api/v1/endpoints/{ep_id}/check")
            lat_detail = await api.get(f"/api/v1/incidents/{lat_inc['id']}")
            assert lat_detail.json()["status"] == "RESOLVED"
            assert len(lat_detail.json()["alert_deliveries"]) == 2

            # 4. Verify TimescaleDB time_bucket metrics & fleet overview
            metrics = await api.get(
                f"/api/v1/endpoints/{ep_id}/metrics?window_hours=1&bucket_minutes=5"
            )
            assert metrics.status_code == 200
            mdata = metrics.json()
            assert mdata["total_checks"] >= 14
            assert mdata["down_checks"] == 4
            assert len(mdata["buckets"]) >= 2
            assert mdata["p50_latency_ms"] is not None
            assert mdata["p95_latency_ms"] is not None
            assert mdata["p99_latency_ms"] is not None

            overview = await api.get("/api/v1/overview?window_hours=1")
            assert overview.status_code == 200
            odata = overview.json()
            assert odata["total_endpoints"] >= 2
            assert odata["p95_latency_ms"] is not None

            # Cleanup test data
            await app.state.redis.client.delete(stream_key)
            for eid in created_ids:
                assert (await api.delete(f"/api/v1/endpoints/{eid}")).status_code == 204
