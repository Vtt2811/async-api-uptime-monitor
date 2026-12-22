"""HTTP middleware for X-Request-ID correlation, structured logging, and Prometheus metrics."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from uptime_monitor.logging import generate_request_id, get_logger, request_log_context
from uptime_monitor.metrics import HTTP_REQUEST_DURATION_SECONDS, HTTP_REQUESTS_TOTAL

REQUEST_ID_HEADER = "X-Request-ID"
logger = get_logger(__name__)


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Attach correlation ID, log structured latency, and record Prometheus HTTP metrics."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        incoming_id = request.headers.get(REQUEST_ID_HEADER)
        resolved_id = (
            incoming_id.strip() if incoming_id and incoming_id.strip() else generate_request_id()
        )
        request.state.request_id = resolved_id

        started = time.perf_counter()
        with request_log_context(
            resolved_id,
            method=request.method,
            path=request.url.path,
        ):
            response = await call_next(request)
            elapsed = time.perf_counter() - started
            latency_ms = round(elapsed * 1000, 2)
            response.headers[REQUEST_ID_HEADER] = resolved_id

            route = request.scope.get("route")
            path_label = getattr(route, "path", request.url.path)
            if path_label != "/metrics":
                HTTP_REQUESTS_TOTAL.labels(
                    method=request.method,
                    path=path_label,
                    status_code=str(response.status_code),
                ).inc()
                HTTP_REQUEST_DURATION_SECONDS.labels(
                    method=request.method,
                    path=path_label,
                ).observe(elapsed)

            logger.info(
                "http_request_completed",
                status_code=response.status_code,
                latency_ms=latency_ms,
            )
            return response
