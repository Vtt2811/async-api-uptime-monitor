"""Built-in demo target simulator endpoints under `/api/v1/simulator`."""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse

router = APIRouter(prefix="/api/v1/simulator", tags=["Simulator"])

_flaky_counters: dict[int, int] = {}


def _require_simulator_enabled(request: Request) -> None:
    if not getattr(request.app.state.settings, "simulator_enabled", True):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Simulator endpoints are disabled",
        )


def reset_flaky_counters() -> None:
    """Reset in-memory flaky call counters (useful for deterministic unit tests)."""
    _flaky_counters.clear()


@router.get("/healthy", summary="Always returns 200 OK quickly")
async def simulator_healthy(request: Request) -> dict[str, str]:
    """Return a fast healthy 200 OK response."""
    _require_simulator_enabled(request)
    return {"status": "healthy"}


@router.get("/slow", summary="Responds 200 OK after a configurable delay (0..3000ms)")
async def simulator_slow(
    request: Request,
    delay_ms: int = Query(default=350, ge=0, le=3000),
) -> dict[str, int | str]:
    """Sleep for `delay_ms` (clamped 0..3000ms) to trigger latency anomaly demos."""
    _require_simulator_enabled(request)
    clamped = max(0, min(3000, delay_ms))
    await asyncio.sleep(clamped / 1000.0)
    return {"status": "slow_ok", "delay_ms": clamped}


@router.get("/flaky", summary="Alternates 200 OK and 503 Service Unavailable")
async def simulator_flaky(
    request: Request,
    fail_every: int = Query(default=2, ge=2, le=20),
) -> JSONResponse:
    """Return 503 every Nth call (otherwise 200) for retry/recovery demos."""
    _require_simulator_enabled(request)
    count = _flaky_counters.get(fail_every, 0) + 1
    _flaky_counters[fail_every] = count
    if count % fail_every == 0:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"status": "flaky_fail", "call_number": count, "fail_every": fail_every},
        )
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={"status": "flaky_ok", "call_number": count, "fail_every": fail_every},
    )


@router.get("/down", summary="Always returns 503 Service Unavailable")
async def simulator_down(request: Request) -> JSONResponse:
    """Always return HTTP 503 to demonstrate DOWN incidents and circuit breaker trips."""
    _require_simulator_enabled(request)
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"status": "down"},
    )
