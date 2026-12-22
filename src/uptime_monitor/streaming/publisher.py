"""Redis Streams (`XADD`) and Pub/Sub publisher for probe and incident events."""

from __future__ import annotations

import json
from typing import Any

from redis.asyncio import Redis

from uptime_monitor.logging import get_logger
from uptime_monitor.poller.engine import ProbeOutcome

logger = get_logger(__name__)


class CheckEventPublisher:
    """Publishes check results to Redis Streams (`XADD`) and Pub/Sub fan-out channel."""

    def __init__(
        self,
        redis_client: Redis,
        *,
        stream_key: str = "uptime:checks",
        stream_maxlen: int = 10_000,
        pubsub_channel: str = "uptime:events",
    ) -> None:
        self._redis = redis_client
        self._stream_key = stream_key
        self._stream_maxlen = stream_maxlen
        self._pubsub_channel = pubsub_channel

    def serialize_outcome(self, outcome: ProbeOutcome) -> dict[str, str]:
        """Convert a `ProbeOutcome` into flat string fields suitable for Redis `XADD`."""
        return {
            "event_type": "check_result",
            "endpoint_id": str(outcome.endpoint_id),
            "endpoint_name": outcome.endpoint_name,
            "checked_at": outcome.checked_at.isoformat(),
            "status_code": "" if outcome.status_code is None else str(outcome.status_code),
            "latency_ms": str(outcome.latency_ms),
            "is_up": "true" if outcome.is_up else "false",
            "attempts": str(outcome.attempts),
            "skipped_by_circuit_breaker": "true" if outcome.skipped_by_circuit_breaker else "false",
            "error_type": outcome.error_type or "",
            "error_message": outcome.error_message or "",
            "circuit_state": outcome.next_breaker.circuit_state,
        }

    async def publish_check(self, outcome: ProbeOutcome) -> str | None:
        """Append check event to Redis Stream and publish JSON payload to Pub/Sub."""
        fields = self.serialize_outcome(outcome)
        try:
            entry_id = await self._redis.xadd(
                self._stream_key,
                fields,  # type: ignore[arg-type]
                maxlen=self._stream_maxlen,
                approximate=True,
            )
            await self._redis.publish(self._pubsub_channel, json.dumps(fields))
            return str(entry_id)
        except Exception as exc:
            logger.warning(
                "redis_stream_publish_failed",
                stream_key=self._stream_key,
                endpoint_id=str(outcome.endpoint_id),
                error=str(exc),
            )
            return None

    async def publish_event(self, payload: dict[str, Any]) -> None:
        """Publish an arbitrary JSON event (e.g., incident open/resolve) to Pub/Sub."""
        try:
            await self._redis.publish(self._pubsub_channel, json.dumps(payload))
        except Exception as exc:
            logger.warning(
                "redis_pubsub_publish_failed",
                channel=self._pubsub_channel,
                error=str(exc),
            )
