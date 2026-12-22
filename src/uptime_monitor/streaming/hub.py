"""WebSocket subscriber registry with background Redis Pub/Sub fan-out listener."""

from __future__ import annotations

import asyncio
import contextlib
import json
from dataclasses import dataclass
from typing import Any

from fastapi import WebSocket
from redis.asyncio import Redis

from uptime_monitor.logging import get_logger

logger = get_logger(__name__)


@dataclass(eq=False)
class Subscriber:
    """Connected WebSocket client with optional endpoint_id filter."""

    websocket: WebSocket
    endpoint_id: str | None = None


def _normalize_frame(raw: dict[str, Any]) -> dict[str, Any]:
    event_type = str(raw.get("event_type", ""))
    if event_type == "check_result":
        msg_type = "check"
    elif event_type.startswith("incident_"):
        msg_type = "incident"
    else:
        msg_type = event_type or "event"
    return {**raw, "type": msg_type}


class WebSocketHub:
    """Manages active WebSocket clients and fans out Redis Pub/Sub events."""

    def __init__(self, redis_client: Redis, *, pubsub_channel: str = "uptime:events") -> None:
        self._redis = redis_client
        self._pubsub_channel = pubsub_channel
        self._subscribers: set[Subscriber] = set()
        self._listener_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    @property
    def subscriber_count(self) -> int:
        """Return current count of active WebSocket subscribers."""
        return len(self._subscribers)

    def register(self, websocket: WebSocket, endpoint_id: str | None = None) -> Subscriber:
        """Register an accepted WebSocket connection for broadcasts."""
        sub = Subscriber(websocket=websocket, endpoint_id=endpoint_id)
        self._subscribers.add(sub)
        return sub

    def unregister(self, subscriber: Subscriber) -> None:
        """Remove a WebSocket subscriber cleanly."""
        self._subscribers.discard(subscriber)

    async def broadcast(self, raw_payload: dict[str, Any]) -> None:
        """Broadcast a JSON event frame to matching subscribers, pruning dead sockets."""
        frame = _normalize_frame(raw_payload)
        event_ep_id = str(frame["endpoint_id"]) if frame.get("endpoint_id") is not None else None
        dead: list[Subscriber] = []

        for sub in list(self._subscribers):
            if sub.endpoint_id is not None and event_ep_id != sub.endpoint_id:
                continue
            try:
                await sub.websocket.send_json(frame)
            except Exception:
                dead.append(sub)

        for sub in dead:
            self._subscribers.discard(sub)

    async def _listen_loop(self) -> None:
        backoff = 0.25
        while not self._stop_event.is_set():
            pubsub = self._redis.pubsub()
            try:
                await pubsub.subscribe(self._pubsub_channel)
                backoff = 0.25
                logger.info("ws_hub_subscribed", channel=self._pubsub_channel)

                while not self._stop_event.is_set():
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=0.5,
                    )
                    if message is None:
                        continue
                    data = message.get("data")
                    if not isinstance(data, str):
                        continue
                    try:
                        parsed = json.loads(data)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(parsed, dict):
                        await self.broadcast(parsed)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.warning(
                    "ws_hub_pubsub_reconnecting",
                    channel=self._pubsub_channel,
                    backoff_seconds=backoff,
                    error=str(exc),
                )
                await asyncio.sleep(backoff)
                backoff = min(5.0, backoff * 2)
            finally:
                with contextlib.suppress(Exception):
                    await pubsub.unsubscribe(self._pubsub_channel)
                with contextlib.suppress(Exception):
                    await pubsub.aclose()

    async def start(self) -> None:
        """Start the background Redis Pub/Sub listener task."""
        if self._listener_task is not None and not self._listener_task.done():
            return
        self._stop_event.clear()
        self._listener_task = asyncio.create_task(self._listen_loop(), name="ws-hub-pubsub")

    async def stop(self) -> None:
        """Stop the background listener task cleanly without leaked warnings."""
        self._stop_event.set()
        if self._listener_task is not None:
            self._listener_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._listener_task
            self._listener_task = None
        self._subscribers.clear()
