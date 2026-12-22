"""Interval-scheduled async poller worker with DB-backed Prometheus gauge sync."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import httpx
from prometheus_client import start_http_server
from sqlalchemy import or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from uptime_monitor.alerts.webhook import WebhookAlertDispatcher
from uptime_monitor.anomaly.incidents import refresh_active_incident_gauges
from uptime_monitor.cache.redis import RedisManager
from uptime_monitor.config import Settings
from uptime_monitor.db.session import DatabaseManager
from uptime_monitor.logging import get_logger
from uptime_monitor.metrics import CIRCUIT_BREAKER_STATE, CIRCUIT_STATE_VALUES, REGISTRY
from uptime_monitor.models.monitor import MonitoredEndpoint
from uptime_monitor.poller.engine import AsyncPoller
from uptime_monitor.services.polling import build_poller, execute_probe_batch
from uptime_monitor.streaming.publisher import CheckEventPublisher

logger = get_logger(__name__)


async def select_due_endpoints(
    session: AsyncSession,
    *,
    now: datetime,
    limit: int = 100,
) -> list[MonitoredEndpoint]:
    """Select active endpoints whose polling interval has elapsed, oldest-due first."""
    overdue_expr = MonitoredEndpoint.last_checked_at <= text(
        ":now_ts - make_interval(secs => monitored_endpoints.interval_seconds)"
    ).bindparams(now_ts=now)
    stmt = (
        select(MonitoredEndpoint)
        .where(
            MonitoredEndpoint.is_active.is_(True),
            or_(MonitoredEndpoint.last_checked_at.is_(None), overdue_expr),
        )
        .order_by(MonitoredEndpoint.last_checked_at.asc().nulls_first())
        .limit(max(1, limit))
    )
    return list((await session.execute(stmt)).scalars().all())


async def sync_db_gauges(session: AsyncSession) -> None:
    """Sync Prometheus breaker and active-incident gauges from TimescaleDB."""
    rows = (
        await session.execute(
            select(MonitoredEndpoint.name, MonitoredEndpoint.circuit_state).where(
                MonitoredEndpoint.is_active.is_(True)
            )
        )
    ).all()
    for name, state in rows:
        CIRCUIT_BREAKER_STATE.labels(endpoint=str(name)).set(
            CIRCUIT_STATE_VALUES.get(str(state).upper(), 0)
        )
    await refresh_active_incident_gauges(session)


async def run_scheduler_tick(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    poller: AsyncPoller,
    publisher: CheckEventPublisher | None,
    alert_dispatcher: WebhookAlertDispatcher | None,
    settings: Settings,
    now: datetime | None = None,
) -> int:
    """Run one scheduler tick polling all due active endpoints. Returns count polled."""
    effective_now = now or datetime.now(tz=UTC)
    async with session_factory() as session:
        due = await select_due_endpoints(
            session,
            now=effective_now,
            limit=settings.worker_batch_limit,
        )
        if not due:
            return 0

        await execute_probe_batch(
            session,
            due,
            poller=poller,
            publisher=publisher,
            settings=settings,
            alert_dispatcher=alert_dispatcher,
        )
        await sync_db_gauges(session)
        return len(due)


async def run_worker_loop(
    settings: Settings,
    *,
    stop_event: asyncio.Event | None = None,
    start_metrics_server: bool = True,
) -> None:
    """Run the standalone poller worker loop until `stop_event` is set."""
    active_stop = stop_event or asyncio.Event()
    if start_metrics_server:
        start_http_server(settings.worker_metrics_port, addr="0.0.0.0", registry=REGISTRY)

    db_manager = DatabaseManager(settings.database_url)
    redis_manager = RedisManager(settings.redis_url)
    http_client = httpx.AsyncClient(
        limits=httpx.Limits(
            max_connections=max(20, settings.poller_max_concurrency * 2),
            max_keepalive_connections=settings.poller_max_concurrency,
        ),
        follow_redirects=False,
    )
    poller = build_poller(settings, client=http_client)
    publisher = CheckEventPublisher(
        redis_manager.client,
        stream_key=settings.redis_stream_key,
        stream_maxlen=settings.redis_stream_maxlen,
        pubsub_channel=settings.redis_pubsub_channel,
    )
    dispatcher = WebhookAlertDispatcher(
        webhook_url=settings.alert_webhook_url,
        alert_format=settings.alert_format,
        timeout_seconds=settings.alert_timeout_seconds,
        max_retries=settings.alert_max_retries,
        client=http_client,
    )

    logger.info(
        "worker_started",
        tick_interval_seconds=settings.worker_tick_interval_seconds,
        batch_limit=settings.worker_batch_limit,
        metrics_port=settings.worker_metrics_port,
        max_concurrency=settings.poller_max_concurrency,
    )

    try:
        try:
            async with db_manager.session_factory() as session:
                await sync_db_gauges(session)
        except Exception as exc:
            logger.warning("worker_initial_gauge_sync_failed", error=str(exc))

        while not active_stop.is_set():
            try:
                polled_count = await run_scheduler_tick(
                    db_manager.session_factory,
                    poller=poller,
                    publisher=publisher,
                    alert_dispatcher=dispatcher,
                    settings=settings,
                )
                if polled_count > 0:
                    logger.info("worker_tick_completed", polled_count=polled_count)
            except Exception as exc:
                logger.error("worker_tick_failed", error=str(exc))

            try:
                await asyncio.wait_for(
                    active_stop.wait(),
                    timeout=settings.worker_tick_interval_seconds,
                )
            except TimeoutError:
                continue
    finally:
        await http_client.aclose()
        await redis_manager.close()
        await db_manager.dispose()
        logger.info("worker_stopped")
