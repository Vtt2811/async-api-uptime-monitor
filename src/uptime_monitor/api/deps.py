"""FastAPI dependency providers."""

from __future__ import annotations

from collections.abc import AsyncIterator

from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncSession

from uptime_monitor.alerts.webhook import WebhookAlertDispatcher
from uptime_monitor.config import Settings
from uptime_monitor.db.session import DatabaseManager
from uptime_monitor.poller.engine import AsyncPoller
from uptime_monitor.streaming.publisher import CheckEventPublisher


def get_app_settings(request: Request) -> Settings:
    """Return runtime Settings stored on app.state."""
    return request.app.state.settings  # type: ignore[no-any-return]


async def get_db_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Yield an async SQLAlchemy session from the app's DatabaseManager."""
    db_manager: DatabaseManager = request.app.state.db
    async with db_manager.session_factory() as session:
        yield session


def get_poller(request: Request) -> AsyncPoller:
    """Return the shared pooled AsyncPoller instance."""
    return request.app.state.poller  # type: ignore[no-any-return]


def get_event_publisher(request: Request) -> CheckEventPublisher:
    """Return the Redis Streams/PubSub event publisher."""
    return request.app.state.event_publisher  # type: ignore[no-any-return]


def get_alert_dispatcher(request: Request) -> WebhookAlertDispatcher:
    """Return the shared webhook alert dispatcher."""
    return request.app.state.alert_dispatcher  # type: ignore[no-any-return]
