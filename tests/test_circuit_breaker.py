"""Unit tests for the pure deterministic Circuit Breaker state machine."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from uptime_monitor.poller.circuit_breaker import (
    BreakerSnapshot,
    record_failure,
    record_success,
    should_allow_probe,
)


def test_circuit_breaker_full_lifecycle() -> None:
    """Verify CLOSED -> OPEN -> HALF_OPEN -> CLOSED and HALF_OPEN -> OPEN transitions."""
    t0 = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)
    snap = BreakerSnapshot(
        circuit_state="CLOSED",
        consecutive_failures=0,
        half_open_successes=0,
        circuit_opened_at=None,
    )

    assert should_allow_probe(snap.circuit_state, snap.circuit_opened_at, t0, 60.0).allow is True

    # Two failures keep CLOSED when threshold=3
    snap = record_failure(snap, now=t0, failure_threshold=3)
    assert snap.circuit_state == "CLOSED"
    assert snap.consecutive_failures == 1

    snap = record_failure(snap, now=t0 + timedelta(seconds=5), failure_threshold=3)
    assert snap.circuit_state == "CLOSED"
    assert snap.consecutive_failures == 2

    # Third failure opens the circuit
    open_time = t0 + timedelta(seconds=10)
    snap = record_failure(snap, now=open_time, failure_threshold=3)
    assert snap.circuit_state == "OPEN"
    assert snap.consecutive_failures == 3
    assert snap.circuit_opened_at == open_time

    # Before cooldown expires, probes are blocked
    blocked = should_allow_probe(
        snap.circuit_state,
        snap.circuit_opened_at,
        open_time + timedelta(seconds=59),
        60.0,
    )
    assert blocked.allow is False
    assert blocked.next_state == "OPEN"

    # Once cooldown expires, transition to HALF_OPEN
    half_open_decision = should_allow_probe(
        snap.circuit_state,
        snap.circuit_opened_at,
        open_time + timedelta(seconds=60),
        60.0,
    )
    assert half_open_decision.allow is True
    assert half_open_decision.next_state == "HALF_OPEN"

    half_open_snap = BreakerSnapshot(
        circuit_state="HALF_OPEN",
        consecutive_failures=snap.consecutive_failures,
        half_open_successes=0,
        circuit_opened_at=snap.circuit_opened_at,
    )

    # First success in HALF_OPEN with threshold=2 stays HALF_OPEN
    partial = record_success(half_open_snap, half_open_success_threshold=2)
    assert partial.circuit_state == "HALF_OPEN"
    assert partial.half_open_successes == 1

    # Failure in HALF_OPEN immediately re-opens circuit
    reopened = record_failure(partial, now=open_time + timedelta(seconds=65), failure_threshold=3)
    assert reopened.circuit_state == "OPEN"
    assert reopened.half_open_successes == 0
    assert reopened.circuit_opened_at == open_time + timedelta(seconds=65)

    # Second success closes circuit completely
    closed = record_success(partial, half_open_success_threshold=2)
    assert closed.circuit_state == "CLOSED"
    assert closed.consecutive_failures == 0
    assert closed.half_open_successes == 0
    assert closed.circuit_opened_at is None
