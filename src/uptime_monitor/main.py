"""FastAPI application factory for the High-Concurrency Async API Uptime & Anomaly Monitor."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from uptime_monitor.api.routes.health import router as health_router
from uptime_monitor.cache import RedisManager
from uptime_monitor.config import Settings, get_settings
from uptime_monitor.db import DatabaseManager
from uptime_monitor.logging import configure_logging, get_logger
from uptime_monitor.middleware import RequestContextMiddleware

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
        logger.info(
            "uptime_monitor_starting",
            app_name=resolved.app_name,
            app_env=resolved.app_env,
            version=resolved.app_version,
        )
        try:
            yield
        finally:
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
    return app


app = create_app()
