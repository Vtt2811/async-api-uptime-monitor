"""Shared pytest fixtures with strict autouse environment isolation."""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Iterator

import pytest

from uptime_monitor.config import Settings, get_settings

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

STRIPPED_ENV_PREFIXES: tuple[str, ...] = (
    "APP_",
    "LOG_",
    "CORS_",
    "PROMETHEUS_",
    "SIMULATOR_",
    "POSTGRES_",
    "DATABASE_",
    "REDIS_",
    "POLLER_",
    "WORKER_",
    "WS_",
    "CB_",
    "CIRCUIT_BREAKER_",
    "ANOMALY_",
    "INCIDENT_",
    "ALERT_",
    "API_PORT",
)


@pytest.fixture(autouse=True)
def isolate_environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Strip all app/DB/Redis/Prometheus/poller env vars and clear settings cache."""
    for key in list(os.environ):
        if key.startswith(STRIPPED_ENV_PREFIXES):
            monkeypatch.delenv(key, raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def test_settings() -> Settings:
    """Return isolated Settings suitable for unit tests without reading `.env`."""
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        app_env="test",
        log_level="INFO",
        log_json=True,
    )
