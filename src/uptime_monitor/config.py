"""Typed application configuration backed by environment variables."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
AlertFormat = Literal["generic", "slack"]


class Settings(BaseSettings):
    """Runtime settings for the uptime monitor API, TimescaleDB, Redis, and poller."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
        populate_by_name=True,
    )

    # Application & observability
    app_name: str = Field(default="uptime-monitor", min_length=1)
    app_env: str = Field(default="local")
    app_version: str = Field(default="0.1.0")
    log_level: LogLevel = Field(default="INFO")
    log_json: bool = Field(default=True)
    cors_origins: str = Field(default="*")
    prometheus_enabled: bool = Field(default=True)
    simulator_enabled: bool = Field(default=True)

    # TimescaleDB (PostgreSQL 16 via psycopg3)
    database_url: str = Field(
        default=(
            "postgresql+psycopg://monitor_user:monitor_dev_password_change_me"
            "@localhost:5435/uptime_monitor"
        ),
        min_length=1,
    )

    # Redis 7 Streams & Pub/Sub
    redis_url: str = Field(default="redis://localhost:6381/0", min_length=1)
    redis_stream_key: str = Field(default="uptime:checks", min_length=1)
    redis_stream_maxlen: int = Field(default=10_000, ge=100)
    redis_pubsub_channel: str = Field(default="uptime:events", min_length=1)

    # Async poller, retries & circuit breaker
    poller_max_concurrency: int = Field(default=50, ge=1, le=500)
    poller_default_timeout_seconds: float = Field(default=5.0, gt=0.0, le=60.0)
    poller_max_retries: int = Field(default=2, ge=0, le=10)
    poller_retry_base_delay_seconds: float = Field(
        default=0.25,
        gt=0.0,
        le=30.0,
        validation_alias=AliasChoices(
            "POLLER_RETRY_BASE_DELAY_SECONDS", "POLLER_RETRY_BASE_SECONDS"
        ),
    )
    poller_retry_max_delay_seconds: float = Field(default=2.0, gt=0.0, le=60.0)
    poller_tick_seconds: float = Field(default=1.0, gt=0.0, le=60.0)
    cb_failure_threshold: int = Field(
        default=3,
        ge=1,
        le=50,
        validation_alias=AliasChoices("CB_FAILURE_THRESHOLD", "CIRCUIT_BREAKER_FAILURE_THRESHOLD"),
    )
    cb_recovery_timeout_seconds: float = Field(
        default=60.0,
        gt=0.0,
        le=3600.0,
        validation_alias=AliasChoices(
            "CB_RECOVERY_TIMEOUT_SECONDS", "CIRCUIT_BREAKER_RECOVERY_SECONDS"
        ),
    )
    cb_half_open_success_threshold: int = Field(default=1, ge=1, le=20)

    # Standalone async poller worker & WebSocket streaming
    worker_tick_interval_seconds: float = Field(default=1.0, gt=0.0, le=60.0)
    worker_batch_limit: int = Field(default=100, ge=1, le=1000)
    worker_metrics_port: int = Field(default=9100, ge=1024, le=65535)
    ws_heartbeat_seconds: float = Field(default=20.0, gt=0.5, le=300.0)

    # Anomaly detection, incidents & alerting
    anomaly_window_minutes: int = Field(default=60, ge=1, le=1440)
    anomaly_min_samples: int = Field(default=5, ge=2, le=1000)
    anomaly_z_score_threshold: float = Field(default=3.0, gt=0.0)
    anomaly_multiplier_threshold: float = Field(
        default=2.5,
        gt=1.0,
        validation_alias=AliasChoices("ANOMALY_LATENCY_MULTIPLIER", "ANOMALY_MULTIPLIER_THRESHOLD"),
    )
    anomaly_min_latency_ms: float = Field(default=100.0, ge=0.0)
    incident_down_failure_threshold: int = Field(default=2, ge=1, le=50)
    alert_webhook_url: str | None = Field(default=None)
    alert_format: AlertFormat = Field(default="generic")
    alert_timeout_seconds: float = Field(default=5.0, gt=0.0, le=60.0)
    alert_max_retries: int = Field(default=2, ge=0, le=10)

    @field_validator("alert_webhook_url", mode="before")
    @classmethod
    def _empty_str_to_none(cls, value: object) -> object:
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("alert_format", mode="before")
    @classmethod
    def _normalize_alert_format(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    def cors_origin_list(self) -> list[str]:
        """Parse comma-separated CORS origins into a clean list."""
        origins = [item.strip() for item in self.cors_origins.split(",") if item.strip()]
        return origins or ["*"]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance loaded from environment variables."""
    return Settings()
