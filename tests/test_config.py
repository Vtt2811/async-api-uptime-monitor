"""Unit tests for typed pydantic-settings configuration."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from uptime_monitor.config import Settings, get_settings


def test_default_settings_isolated() -> None:
    """Verify defaults load cleanly with isolated environment and port isolation."""
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    assert settings.app_name == "uptime-monitor"
    assert settings.log_level == "INFO"
    assert settings.log_json is True
    assert "5435" in settings.database_url
    assert "6381" in settings.redis_url
    assert settings.poller_max_concurrency == 50
    assert settings.cb_failure_threshold == 3
    assert settings.cb_recovery_timeout_seconds == 60.0
    assert settings.cb_half_open_success_threshold == 1
    assert settings.alert_webhook_url is None
    assert settings.cors_origin_list() == ["*"]


def test_env_overrides_and_normalizations(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify env vars override defaults and normalizers behave deterministically."""
    monkeypatch.setenv("APP_NAME", "custom-monitor")
    monkeypatch.setenv("LOG_LEVEL", "  debug ")
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "   ")
    monkeypatch.setenv("CORS_ORIGINS", "https://a.example.com, https://b.example.com ")
    monkeypatch.setenv("POLLER_MAX_CONCURRENCY", "120")

    get_settings.cache_clear()
    settings = get_settings()
    assert settings.app_name == "custom-monitor"
    assert settings.log_level == "DEBUG"
    assert settings.alert_webhook_url is None
    assert settings.cors_origin_list() == ["https://a.example.com", "https://b.example.com"]
    assert settings.poller_max_concurrency == 120


def test_invalid_settings_rejected() -> None:
    """Verify invalid bounds and enum values raise ValidationError."""
    with pytest.raises(ValidationError):
        Settings(_env_file=None, poller_max_concurrency=0)  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, log_level="VERBOSE")  # type: ignore[call-arg,arg-type]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, anomaly_multiplier_threshold=0.5)  # type: ignore[call-arg]
