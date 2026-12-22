"""Real-time WebSocket status stream backed by Redis Pub/Sub and Redis Streams replay."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect
from sqlalchemy import select

from uptime_monitor.db.session import DatabaseManager
from uptime_monitor.models.monitor import Incident, MonitoredEndpoint
from uptime_monitor.streaming.hub import WebSocketHub

router = APIRouter(tags=["WebSockets"])


async def _build_snapshot(
    db_manager: DatabaseManager,
    *,
    endpoint_id: uuid.UUID | None,
) -> dict[str, Any]:
    async with db_manager.session_factory() as session:
        ep_stmt = select(MonitoredEndpoint).order_by(MonitoredEndpoint.name.asc())
        inc_stmt = (
            select(Incident).where(Incident.status == "OPEN").order_by(Incident.opened_at.desc())
        )
        if endpoint_id is not None:
            ep_stmt = ep_stmt.where(MonitoredEndpoint.id == endpoint_id)
            inc_stmt = inc_stmt.where(Incident.endpoint_id == endpoint_id)

        endpoints = (await session.execute(ep_stmt)).scalars().all()
        incidents = (await session.execute(inc_stmt)).scalars().all()

    return {
        "type": "snapshot",
        "ts": datetime.now(tz=UTC).isoformat(),
        "endpoints": [
            {
                "id": str(ep.id),
                "name": ep.name,
                "url": ep.url,
                "is_active": ep.is_active,
                "circuit_state": ep.circuit_state,
                "consecutive_failures": ep.consecutive_failures,
                "last_checked_at": (
                    ep.last_checked_at.isoformat() if ep.last_checked_at is not None else None
                ),
            }
            for ep in endpoints
        ],
        "open_incidents": [
            {
                "id": str(inc.id),
                "endpoint_id": str(inc.endpoint_id),
                "incident_type": inc.incident_type,
                "status": inc.status,
                "opened_at": inc.opened_at.isoformat(),
                "failure_count": inc.failure_count,
                "summary": inc.summary,
            }
            for inc in incidents
        ],
    }


async def _replay_recent_checks(
    websocket: WebSocket,
    *,
    endpoint_id_str: str | None,
    count: int,
) -> None:
    if count <= 0:
        return
    redis_client = websocket.app.state.redis.client
    stream_key: str = websocket.app.state.settings.redis_stream_key
    try:
        entries = await redis_client.xrevrange(stream_key, count=count)
    except Exception:
        return

    for entry_id, fields in reversed(entries):
        if endpoint_id_str is not None and str(fields.get("endpoint_id", "")) != endpoint_id_str:
            continue
        frame: dict[str, Any] = {
            **fields,
            "type": "check",
            "stream_id": str(entry_id),
            "replayed": True,
        }
        await websocket.send_json(frame)


@router.websocket("/api/v1/ws/status")
async def websocket_status_stream(
    websocket: WebSocket,
    endpoint_id: uuid.UUID | None = Query(default=None),
    replay_last: int = Query(default=0, ge=0, le=50),
) -> None:
    """Stream initial DB snapshot, optional stream replay, and live Pub/Sub events."""
    await websocket.accept()
    hub: WebSocketHub = websocket.app.state.ws_hub
    db_manager: DatabaseManager = websocket.app.state.db
    heartbeat_seconds: float = websocket.app.state.settings.ws_heartbeat_seconds
    endpoint_id_str = str(endpoint_id) if endpoint_id is not None else None

    subscriber = hub.register(websocket, endpoint_id=endpoint_id_str)
    try:
        snapshot = await _build_snapshot(db_manager, endpoint_id=endpoint_id)
        await websocket.send_json(snapshot)

        if replay_last > 0:
            await _replay_recent_checks(
                websocket,
                endpoint_id_str=endpoint_id_str,
                count=replay_last,
            )

        while True:
            try:
                message = await asyncio.wait_for(
                    websocket.receive_text(),
                    timeout=heartbeat_seconds,
                )
            except TimeoutError:
                await websocket.send_json({"type": "ping", "ts": datetime.now(tz=UTC).isoformat()})
                continue

            if message.strip().lower() == "ping":
                await websocket.send_json({"type": "pong", "ts": datetime.now(tz=UTC).isoformat()})
    except WebSocketDisconnect:
        pass
    except Exception:
        with contextlib.suppress(Exception):
            await websocket.close()
    finally:
        hub.unregister(subscriber)
