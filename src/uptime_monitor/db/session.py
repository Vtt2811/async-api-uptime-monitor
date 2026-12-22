"""Async SQLAlchemy engine/session management and TimescaleDB readiness checks."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


class DatabaseManager:
    """Owns the async SQLAlchemy engine and session factory."""

    def __init__(self, database_url: str) -> None:
        self.engine: AsyncEngine = create_async_engine(
            database_url,
            pool_pre_ping=True,
            future=True,
        )
        self.session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
            self.engine,
            expire_on_commit=False,
            class_=AsyncSession,
        )

    async def dispose(self) -> None:
        """Close pooled database connections cleanly."""
        await self.engine.dispose()


async def check_timescaledb_ready(
    db_manager: DatabaseManager,
) -> tuple[bool, str | None, str | None]:
    """Verify PostgreSQL connectivity and that the `timescaledb` extension is installed.

    Returns `(ok, timescaledb_version, error_message)`.
    """
    try:
        async with db_manager.engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
            res = await conn.execute(
                text("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
            )
            version = res.scalar_one_or_none()
            if version is None:
                return False, None, "timescaledb extension not installed"
            return True, str(version), None
    except Exception as exc:
        return False, None, str(exc)
