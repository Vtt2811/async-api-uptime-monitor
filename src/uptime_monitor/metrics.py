"""Prometheus metrics registry and core HTTP / uptime monitor instrumentation."""

from __future__ import annotations

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

REGISTRY = CollectorRegistry(auto_describe=True)

HTTP_REQUESTS_TOTAL = Counter(
    "uptime_api_http_requests_total",
    "Total HTTP requests handled by the uptime monitor API.",
    labelnames=("method", "path", "status_code"),
    registry=REGISTRY,
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "uptime_api_http_request_duration_seconds",
    "HTTP request latency distribution in seconds.",
    labelnames=("method", "path"),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
    registry=REGISTRY,
)

PROBE_TOTAL = Counter(
    "uptime_probe_total",
    "Total outbound endpoint health probes executed.",
    labelnames=("endpoint", "outcome"),
    registry=REGISTRY,
)

PROBE_LATENCY_SECONDS = Histogram(
    "uptime_probe_latency_seconds",
    "Outbound endpoint probe latency in seconds.",
    labelnames=("endpoint",),
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
    registry=REGISTRY,
)

CIRCUIT_BREAKER_STATE = Gauge(
    "uptime_circuit_breaker_state",
    "Endpoint circuit breaker state (0=CLOSED, 1=HALF_OPEN, 2=OPEN).",
    labelnames=("endpoint",),
    registry=REGISTRY,
)

ACTIVE_INCIDENTS = Gauge(
    "uptime_active_incidents",
    "Number of currently open incidents by type.",
    labelnames=("incident_type",),
    registry=REGISTRY,
)

CIRCUIT_STATE_VALUES: dict[str, int] = {
    "CLOSED": 0,
    "HALF_OPEN": 1,
    "OPEN": 2,
}


def render_prometheus_metrics() -> tuple[bytes, str]:
    """Serialize all registered Prometheus metrics and return `(payload, content_type)`."""
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST
