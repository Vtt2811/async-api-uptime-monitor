"""Pydantic schemas for monitored endpoints and probe check results."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

HttpMethod = Literal["GET", "HEAD", "POST", "PUT", "OPTIONS"]


def _validate_http_url(url: str) -> str:
    cleaned = url.strip()
    if not (cleaned.startswith("http://") or cleaned.startswith("https://")):
        raise ValueError("url must start with 'http://' or 'https://'")
    return cleaned


class EndpointCreate(BaseModel):
    """Payload to register a new monitored HTTP endpoint."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "name": "payments-health",
                    "url": "http://api:8000/api/v1/simulator/healthy",
                    "method": "GET",
                    "interval_seconds": 15,
                    "timeout_seconds": 5.0,
                    "expected_status": 200,
                    "is_active": True,
                    "headers_json": {},
                }
            ]
        }
    )

    name: str = Field(min_length=1, max_length=120)
    url: str = Field(min_length=8, max_length=2048)
    method: HttpMethod = "GET"
    interval_seconds: int = Field(default=30, ge=5, le=86_400)
    timeout_seconds: float = Field(default=5.0, gt=0.1, le=60.0)
    expected_status: int = Field(default=200, ge=100, le=599)
    is_active: bool = True
    headers_json: dict[str, Any] = Field(default_factory=dict)

    @field_validator("url")
    @classmethod
    def _check_url(cls, value: str) -> str:
        return _validate_http_url(value)

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("name must not be blank")
        return cleaned


class EndpointUpdate(BaseModel):
    """Partial update payload for a monitored endpoint."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "interval_seconds": 30,
                    "is_active": True,
                    "timeout_seconds": 3.0,
                }
            ]
        }
    )

    name: str | None = Field(default=None, min_length=1, max_length=120)
    url: str | None = Field(default=None, min_length=8, max_length=2048)
    method: HttpMethod | None = None
    interval_seconds: int | None = Field(default=None, ge=5, le=86_400)
    timeout_seconds: float | None = Field(default=None, gt=0.1, le=60.0)
    expected_status: int | None = Field(default=None, ge=100, le=599)
    is_active: bool | None = None
    headers_json: dict[str, Any] | None = None

    @field_validator("url")
    @classmethod
    def _check_url(cls, value: str | None) -> str | None:
        return None if value is None else _validate_http_url(value)

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("name must not be blank")
        return cleaned


class EndpointResponse(BaseModel):
    """Serialized monitored endpoint with persisted circuit breaker state."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    url: str
    method: str
    interval_seconds: int
    timeout_seconds: float
    expected_status: int
    is_active: bool
    headers_json: dict[str, Any]
    circuit_state: str
    consecutive_failures: int
    half_open_successes: int
    circuit_opened_at: datetime | None
    last_failure_at: datetime | None
    last_checked_at: datetime | None
    created_at: datetime
    updated_at: datetime


class EndpointListResponse(BaseModel):
    """Paginated list of monitored endpoints."""

    items: list[EndpointResponse]
    total: int
    limit: int
    offset: int


class CheckResultResponse(BaseModel):
    """Serialized probe check result persisted in TimescaleDB."""

    id: uuid.UUID
    endpoint_id: uuid.UUID
    endpoint_name: str
    checked_at: datetime
    status_code: int | None
    latency_ms: float
    is_up: bool
    attempt_count: int
    skipped_by_circuit_breaker: bool
    error_type: str | None
    error_message: str | None
    circuit_state: str


class BatchCheckResponse(BaseModel):
    """Summary returned when triggering a concurrent batch check across endpoints."""

    total_checked: int
    up_count: int
    down_count: int
    circuit_open_count: int
    results: list[CheckResultResponse]
