"""FastAPI application factory for the High-Concurrency Async API Uptime & Anomaly Monitor."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from uptime_monitor.alerts.webhook import WebhookAlertDispatcher
from uptime_monitor.api.routes.analytics import router as analytics_router
from uptime_monitor.api.routes.endpoints import router as endpoints_router
from uptime_monitor.api.routes.health import router as health_router
from uptime_monitor.api.routes.incidents import router as incidents_router
from uptime_monitor.api.routes.ws import router as ws_router
from uptime_monitor.cache import RedisManager
from uptime_monitor.config import Settings, get_settings
from uptime_monitor.db import DatabaseManager
from uptime_monitor.logging import configure_logging, get_logger
from uptime_monitor.middleware import RequestContextMiddleware
from uptime_monitor.services.polling import build_poller
from uptime_monitor.streaming.hub import WebSocketHub
from uptime_monitor.streaming.publisher import CheckEventPublisher

logger = get_logger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build and configure the FastAPI application instance."""
    resolved = settings or get_settings()
    configure_logging(resolved.log_level, json_logs=resolved.log_json)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = resolved
        app.state.db = DatabaseManager(resolved.database_url)
        app.state.redis = RedisManager(resolved.redis_url)
        app.state.http_client = httpx.AsyncClient(
            limits=httpx.Limits(
                max_connections=max(20, resolved.poller_max_concurrency * 2),
                max_keepalive_connections=resolved.poller_max_concurrency,
            ),
            follow_redirects=False,
        )
        app.state.poller = build_poller(resolved, client=app.state.http_client)
        app.state.event_publisher = CheckEventPublisher(
            app.state.redis.client,
            stream_key=resolved.redis_stream_key,
            stream_maxlen=resolved.redis_stream_maxlen,
            pubsub_channel=resolved.redis_pubsub_channel,
        )
        app.state.alert_dispatcher = WebhookAlertDispatcher(
            webhook_url=resolved.alert_webhook_url,
            alert_format=resolved.alert_format,
            timeout_seconds=resolved.alert_timeout_seconds,
            max_retries=resolved.alert_max_retries,
            client=app.state.http_client,
        )
        app.state.ws_hub = WebSocketHub(
            app.state.redis.client,
            pubsub_channel=resolved.redis_pubsub_channel,
        )
        await app.state.ws_hub.start()
        logger.info(
            "uptime_monitor_starting",
            app_name=resolved.app_name,
            app_env=resolved.app_env,
            version=resolved.app_version,
            max_concurrency=resolved.poller_max_concurrency,
        )
        try:
            yield
        finally:
            await app.state.ws_hub.stop()
            await app.state.http_client.aclose()
            await app.state.redis.close()
            await app.state.db.dispose()
            logger.info("uptime_monitor_stopped", app_name=resolved.app_name)

    app = FastAPI(
        title="High-Concurrency Async API Uptime & Anomaly Monitor",
        version=resolved.app_version,
        description=(
            "Async uptime monitor backed by TimescaleDB hypertables, Redis Streams & Pub/Sub, "
            "circuit breakers, latency anomaly detection, WebSockets, and Prometheus metrics."
        ),
        lifespan=lifespan,
    )
    app.state.settings = resolved
    app.add_middleware(RequestContextMiddleware)
    app.include_router(health_router)
    app.include_router(endpoints_router)
    app.include_router(analytics_router)
    app.include_router(incidents_router)
    app.include_router(ws_router)
    return app


app = create_app()
