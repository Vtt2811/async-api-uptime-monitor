"""High-concurrency async HTTP poller with semaphore limiting, jittered retries & breaker."""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx

from uptime_monitor.poller.circuit_breaker import (
    BreakerSnapshot,
    CircuitState,
    record_failure,
    record_success,
    should_allow_probe,
)

SleepFn = Callable[[float], Awaitable[None]]
JitterFn = Callable[[float, float], float]
ClockFn = Callable[[], datetime]


@dataclass(frozen=True, slots=True)
class ProbeTarget:
    """Lightweight immutable endpoint specification passed to `AsyncPoller`."""

    endpoint_id: uuid.UUID
    name: str
    url: str
    method: str = "GET"
    timeout_seconds: float = 5.0
    expected_status: int = 200
    headers: dict[str, str] = field(default_factory=dict)
    circuit_state: CircuitState = "CLOSED"
    consecutive_failures: int = 0
    half_open_successes: int = 0
    circuit_opened_at: datetime | None = None
    last_failure_at: datetime | None = None

    @classmethod
    def from_orm(cls, endpoint: Any) -> ProbeTarget:
        """Build a ProbeTarget from a `MonitoredEndpoint` ORM object."""
        raw_headers = endpoint.headers_json or {}
        headers = {str(k): str(v) for k, v in raw_headers.items()}
        state = str(endpoint.circuit_state).upper()
        typed_state: CircuitState = (
            state if state in ("CLOSED", "HALF_OPEN", "OPEN") else "CLOSED"  # type: ignore[assignment]
        )
        return cls(
            endpoint_id=endpoint.id,
            name=endpoint.name,
            url=endpoint.url,
            method=endpoint.method.upper(),
            timeout_seconds=float(endpoint.timeout_seconds),
            expected_status=int(endpoint.expected_status),
            headers=headers,
            circuit_state=typed_state,
            consecutive_failures=int(endpoint.consecutive_failures),
            half_open_successes=int(endpoint.half_open_successes),
            circuit_opened_at=endpoint.circuit_opened_at,
            last_failure_at=endpoint.last_failure_at,
        )


@dataclass(frozen=True, slots=True)
class ProbeOutcome:
    """Complete result of probing (or circuit-breaking) a single endpoint."""

    endpoint_id: uuid.UUID
    endpoint_name: str
    checked_at: datetime
    status_code: int | None
    latency_ms: float
    is_up: bool
    attempts: int
    skipped_by_circuit_breaker: bool
    error_type: str | None
    error_message: str | None
    previous_state: CircuitState
    next_breaker: BreakerSnapshot


def _default_now() -> datetime:
    return datetime.now(tz=UTC)


def compute_full_jitter_delay(
    attempt: int,
    *,
    base_delay_seconds: float,
    max_delay_seconds: float,
    jitter_fn: JitterFn = random.uniform,
) -> float:
    """Compute exponential backoff delay with full jitter: uniform(0, min(max, base * 2**n))."""
    cap = min(max_delay_seconds, base_delay_seconds * (2**attempt))
    return float(jitter_fn(0.0, cap))


class AsyncPoller:
    """Pooled async HTTP probe runner with bounded concurrency, retries, and circuit breakers."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        max_concurrency: int = 50,
        max_retries: int = 2,
        retry_base_delay_seconds: float = 0.25,
        retry_max_delay_seconds: float = 2.0,
        cb_failure_threshold: int = 3,
        cb_recovery_timeout_seconds: float = 60.0,
        cb_half_open_success_threshold: int = 1,
        sleep_fn: SleepFn = asyncio.sleep,
        jitter_fn: JitterFn = random.uniform,
        clock_fn: ClockFn = _default_now,
    ) -> None:
        self._client = client
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self._max_retries = max(0, max_retries)
        self._retry_base_delay = retry_base_delay_seconds
        self._retry_max_delay = retry_max_delay_seconds
        self._cb_failure_threshold = max(1, cb_failure_threshold)
        self._cb_recovery_timeout = cb_recovery_timeout_seconds
        self._cb_half_open_success_threshold = max(1, cb_half_open_success_threshold)
        self._sleep_fn = sleep_fn
        self._jitter_fn = jitter_fn
        self._clock_fn = clock_fn

    async def poll_one(self, target: ProbeTarget) -> ProbeOutcome:
        """Probe a single endpoint under the concurrency semaphore without raising."""
        async with self._semaphore:
            now = self._clock_fn()
            initial_snapshot = BreakerSnapshot(
                circuit_state=target.circuit_state,
                consecutive_failures=target.consecutive_failures,
                half_open_successes=target.half_open_successes,
                circuit_opened_at=target.circuit_opened_at,
                last_failure_at=target.last_failure_at,
            )

            decision = should_allow_probe(
                initial_snapshot.circuit_state,
                initial_snapshot.circuit_opened_at,
                now,
                self._cb_recovery_timeout,
            )
            if not decision.allow:
                return ProbeOutcome(
                    endpoint_id=target.endpoint_id,
                    endpoint_name=target.name,
                    checked_at=now,
                    status_code=None,
                    latency_ms=0.0,
                    is_up=False,
                    attempts=0,
                    skipped_by_circuit_breaker=True,
                    error_type="circuit_breaker_open",
                    error_message="circuit_breaker_open",
                    previous_state=initial_snapshot.circuit_state,
                    next_breaker=initial_snapshot,
                )

            working_snapshot = BreakerSnapshot(
                circuit_state=decision.next_state,
                consecutive_failures=initial_snapshot.consecutive_failures,
                half_open_successes=initial_snapshot.half_open_successes,
                circuit_opened_at=initial_snapshot.circuit_opened_at,
                last_failure_at=initial_snapshot.last_failure_at,
            )

            status_code: int | None = None
            error_type: str | None = None
            error_message: str | None = None
            is_up = False
            attempts = 0
            total_started = time.perf_counter()

            for attempt in range(self._max_retries + 1):
                attempts = attempt + 1
                retryable = False
                try:
                    response = await self._client.request(
                        target.method,
                        target.url,
                        headers=target.headers or None,
                        timeout=target.timeout_seconds,
                    )
                    status_code = response.status_code
                    if status_code == target.expected_status:
                        is_up = True
                        error_type = None
                        error_message = None
                        break
                    error_type = "status_mismatch"
                    error_message = (
                        f"Expected HTTP {target.expected_status}, received {status_code}"
                    )
                    # Only retry transient HTTP 5xx errors; never retry 4xx mismatches.
                    retryable = 500 <= status_code < 600
                except httpx.TimeoutException as exc:
                    status_code = None
                    error_type = "timeout"
                    error_message = str(exc) or "request timed out"
                    retryable = True
                except httpx.HTTPError as exc:
                    status_code = None
                    error_type = "transport_error"
                    error_message = str(exc) or type(exc).__name__
                    retryable = True
                except Exception as exc:  # Defensive per-endpoint isolation
                    status_code = None
                    error_type = "unexpected_error"
                    error_message = f"{type(exc).__name__}: {exc}"
                    retryable = False

                if retryable and attempt < self._max_retries:
                    delay = compute_full_jitter_delay(
                        attempt,
                        base_delay_seconds=self._retry_base_delay,
                        max_delay_seconds=self._retry_max_delay,
                        jitter_fn=self._jitter_fn,
                    )
                    await self._sleep_fn(delay)
                    continue
                break

            latency_ms = round((time.perf_counter() - total_started) * 1000.0, 2)
            completed_at = self._clock_fn()
            next_breaker = (
                record_success(
                    working_snapshot,
                    half_open_success_threshold=self._cb_half_open_success_threshold,
                )
                if is_up
                else record_failure(
                    working_snapshot,
                    now=completed_at,
                    failure_threshold=self._cb_failure_threshold,
                )
            )
            return ProbeOutcome(
                endpoint_id=target.endpoint_id,
                endpoint_name=target.name,
                checked_at=completed_at,
                status_code=status_code,
                latency_ms=latency_ms,
                is_up=is_up,
                attempts=attempts,
                skipped_by_circuit_breaker=False,
                error_type=error_type,
                error_message=error_message,
                previous_state=initial_snapshot.circuit_state,
                next_breaker=next_breaker,
            )

    async def poll_batch(self, targets: Sequence[ProbeTarget]) -> list[ProbeOutcome]:
        """Concurrently poll all targets respecting `max_concurrency`."""
        if not targets:
            return []
        tasks = [self.poll_one(target) for target in targets]
        return list(await asyncio.gather(*tasks, return_exceptions=False))
