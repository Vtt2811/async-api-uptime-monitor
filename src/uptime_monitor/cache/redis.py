"""Async Redis 7 client lifecycle and readiness check."""

from __future__ import annotations

from redis.asyncio import Redis


class RedisManager:
    """Owns the async Redis connection pool for Streams and Pub/Sub."""

    def __init__(self, redis_url: str) -> None:
        self.client: Redis = Redis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=3,
            socket_timeout=3,
        )

    async def close(self) -> None:
        """Close the Redis client connection pool."""
        await self.client.aclose()


async def check_redis_ready(redis_manager: RedisManager) -> tuple[bool, str | None]:
    """Ping Redis and return `(ok, error_message)`."""
    try:
        pong = await redis_manager.client.ping()
        return (True, None) if pong else (False, "unexpected ping response")
    except Exception as exc:
        return False, str(exc)
