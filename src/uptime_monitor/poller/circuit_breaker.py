"""Pure deterministic per-endpoint Circuit Breaker state machine."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

CircuitState = Literal["CLOSED", "HALF_OPEN", "OPEN"]


@dataclass(frozen=True, slots=True)
class BreakerSnapshot:
    """Immutable snapshot of an endpoint's circuit breaker state."""

    circuit_state: CircuitState
    consecutive_failures: int
    half_open_successes: int
    circuit_opened_at: datetime | None
    last_failure_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ProbeDecision:
    """Decision returned before executing an outbound HTTP probe."""

    allow: bool
    next_state: CircuitState


def should_allow_probe(
    state: str,
    opened_at: datetime | None,
    now: datetime,
    recovery_timeout_seconds: float,
) -> ProbeDecision:
    """Evaluate whether a probe may run given the current circuit breaker state.

    - `CLOSED`: allow immediately, remain `CLOSED`.
    - `HALF_OPEN`: allow immediately, remain `HALF_OPEN`.
    - `OPEN`: block until `now - opened_at >= recovery_timeout_seconds`, then allow as `HALF_OPEN`.
    """
    normalized = state.upper()
    if normalized == "OPEN":
        if opened_at is None:
            return ProbeDecision(allow=True, next_state="HALF_OPEN")
        elapsed = (now - opened_at).total_seconds()
        if elapsed >= recovery_timeout_seconds:
            return ProbeDecision(allow=True, next_state="HALF_OPEN")
        return ProbeDecision(allow=False, next_state="OPEN")
    if normalized == "HALF_OPEN":
        return ProbeDecision(allow=True, next_state="HALF_OPEN")
    return ProbeDecision(allow=True, next_state="CLOSED")


def record_success(
    snapshot: BreakerSnapshot,
    *,
    half_open_success_threshold: int = 1,
) -> BreakerSnapshot:
    """Advance breaker state after a successful probe."""
    if snapshot.circuit_state == "HALF_OPEN":
        successes = snapshot.half_open_successes + 1
        if successes >= max(1, half_open_success_threshold):
            return BreakerSnapshot(
                circuit_state="CLOSED",
                consecutive_failures=0,
                half_open_successes=0,
                circuit_opened_at=None,
                last_failure_at=snapshot.last_failure_at,
            )
        return BreakerSnapshot(
            circuit_state="HALF_OPEN",
            consecutive_failures=0,
            half_open_successes=successes,
            circuit_opened_at=snapshot.circuit_opened_at,
            last_failure_at=snapshot.last_failure_at,
        )

    return BreakerSnapshot(
        circuit_state="CLOSED",
        consecutive_failures=0,
        half_open_successes=0,
        circuit_opened_at=None,
        last_failure_at=snapshot.last_failure_at,
    )


def record_failure(
    snapshot: BreakerSnapshot,
    *,
    now: datetime,
    failure_threshold: int = 3,
) -> BreakerSnapshot:
    """Advance breaker state after a failed probe.

    If already `HALF_OPEN` or if `consecutive_failures >= failure_threshold`,
    transition to `OPEN` and stamp `circuit_opened_at = now`.
    """
    failures = snapshot.consecutive_failures + 1
    if snapshot.circuit_state == "HALF_OPEN" or failures >= max(1, failure_threshold):
        return BreakerSnapshot(
            circuit_state="OPEN",
            consecutive_failures=failures,
            half_open_successes=0,
            circuit_opened_at=now,
            last_failure_at=now,
        )

    return BreakerSnapshot(
        circuit_state="CLOSED",
        consecutive_failures=failures,
        half_open_successes=0,
        circuit_opened_at=snapshot.circuit_opened_at,
        last_failure_at=now,
    )
