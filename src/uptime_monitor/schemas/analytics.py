"""Pydantic schemas for TimescaleDB time-bucketed latency metrics and fleet overview."""

from __future__ import annotations

import uuid
from datetime import datetime

from pydantic import BaseModel


class MetricBucket(BaseModel):
    """Single TimescaleDB `time_bucket` aggregate slice."""

    bucket: datetime
    total_checks: int
    up_checks: int
    down_checks: int
    uptime_pct: float
    avg_latency_ms: float | None
    p50_latency_ms: float | None
    p95_latency_ms: float | None
    p99_latency_ms: float | None


class EndpointMetricsResponse(BaseModel):
    """Window KPIs and time-bucketed latency percentiles for a single endpoint."""

    endpoint_id: uuid.UUID
    endpoint_name: str
    window_hours: int
    bucket_minutes: int
    total_checks: int
    up_checks: int
    down_checks: int
    uptime_pct: float
    avg_latency_ms: float | None
    p50_latency_ms: float | None
    p95_latency_ms: float | None
    p99_latency_ms: float | None
    buckets: list[MetricBucket]


class EndpointStatusSummary(BaseModel):
    """Per-endpoint snapshot embedded in the fleet overview."""

    endpoint_id: uuid.UUID
    name: str
    url: str
    is_active: bool
    is_up: bool | None
    circuit_state: str
    consecutive_failures: int
    last_checked_at: datetime | None
    uptime_pct: float
    p95_latency_ms: float | None
    open_incidents: int


class OverviewResponse(BaseModel):
    """Fleet-wide uptime, latency percentile, breaker, and incident summary."""

    window_hours: int
    total_endpoints: int
    active_endpoints: int
    endpoints_up: int
    endpoints_down: int
    open_circuit_breakers: int
    open_incidents: int
    overall_uptime_pct: float
    p95_latency_ms: float | None
    endpoints: list[EndpointStatusSummary]
