"""Unit tests for AsyncPoller concurrency, jittered retries, breaker short-circuit & isolation."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import httpx

from uptime_monitor.poller.engine import AsyncPoller, ProbeTarget, compute_full_jitter_delay


def test_compute_full_jitter_delay_bounds() -> None:
    """Verify full-jitter exponential backoff caps properly."""
    assert (
        compute_full_jitter_delay(
            0, base_delay_seconds=0.25, max_delay_seconds=2.0, jitter_fn=lambda lo, hi: hi
        )
        == 0.25
    )
    assert (
        compute_full_jitter_delay(
            2, base_delay_seconds=0.25, max_delay_seconds=2.0, jitter_fn=lambda lo, hi: hi
        )
        == 1.0
    )
    assert (
        compute_full_jitter_delay(
            10, base_delay_seconds=0.25, max_delay_seconds=2.0, jitter_fn=lambda lo, hi: hi
        )
        == 2.0
    )


async def test_poller_bounded_concurrency_and_batch_isolation() -> None:
    """Verify semaphore enforces max_concurrency and one crashing target never aborts batch."""
    active = 0
    peak = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        try:
            await asyncio.sleep(0.01)
            if request.url.path == "/boom":
                raise RuntimeError("unexpected handler boom")
            return httpx.Response(200)
        finally:
            active -= 1

    targets = [
        ProbeTarget(
            endpoint_id=uuid.uuid4(),
            name=f"svc-{i}",
            url="https://api.test/ok",
        )
        for i in range(19)
    ]
    targets.append(
        ProbeTarget(endpoint_id=uuid.uuid4(), name="svc-boom", url="https://api.test/boom")
    )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        poller = AsyncPoller(client=client, max_concurrency=5, max_retries=0)
        outcomes = await poller.poll_batch(targets)

    assert len(outcomes) == 20
    assert peak <= 5
    up_count = sum(1 for o in outcomes if o.is_up)
    assert up_count == 19
    boom = next(o for o in outcomes if o.endpoint_name == "svc-boom")
    assert boom.is_up is False
    assert boom.error_type == "unexpected_error"


async def test_poller_jittered_retries_and_no_4xx_retry() -> None:
    """Verify 5xx/timeout/transport errors retry with jitter while 404 mismatches do not."""
    calls: dict[str, int] = {"flaky": 0, "timeout": 0, "notfound": 0, "transport": 0}
    recorded_delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        recorded_delays.append(seconds)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.lstrip("/")
        calls[path] += 1
        if path == "flaky":
            return httpx.Response(503) if calls[path] < 3 else httpx.Response(200)
        if path == "timeout":
            raise httpx.ReadTimeout("timed out")
        if path == "transport":
            raise httpx.ConnectError("refused")
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        poller = AsyncPoller(
            client=client,
            max_retries=2,
            retry_base_delay_seconds=0.25,
            retry_max_delay_seconds=2.0,
            sleep_fn=fake_sleep,
            jitter_fn=lambda lo, hi: hi,  # Deterministic max-jitter for assertion
        )
        flaky = await poller.poll_one(
            ProbeTarget(endpoint_id=uuid.uuid4(), name="flaky", url="https://api.test/flaky")
        )
        timeout = await poller.poll_one(
            ProbeTarget(endpoint_id=uuid.uuid4(), name="timeout", url="https://api.test/timeout")
        )
        transport = await poller.poll_one(
            ProbeTarget(
                endpoint_id=uuid.uuid4(), name="transport", url="https://api.test/transport"
            )
        )
        notfound = await poller.poll_one(
            ProbeTarget(endpoint_id=uuid.uuid4(), name="notfound", url="https://api.test/notfound")
        )

    assert flaky.is_up is True
    assert flaky.attempts == 3
    assert calls["flaky"] == 3

    assert timeout.is_up is False
    assert timeout.attempts == 3
    assert timeout.error_type == "timeout"

    assert transport.is_up is False
    assert transport.attempts == 3
    assert transport.error_type == "transport_error"

    assert notfound.is_up is False
    assert notfound.attempts == 1
    assert notfound.status_code == 404
    assert notfound.error_type == "status_mismatch"
    assert calls["notfound"] == 1
    # 2 retries each for flaky, timeout, transport = 6 sleep calls (0.25, 0.5 each)
    assert recorded_delays == [0.25, 0.5, 0.25, 0.5, 0.25, 0.5]


async def test_poller_circuit_breaker_short_circuits_without_network() -> None:
    """Verify OPEN circuit breaker blocks network call until recovery cooldown elapses."""
    network_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal network_calls
        network_calls += 1
        return httpx.Response(200)

    now = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)
    open_target = ProbeTarget(
        endpoint_id=uuid.uuid4(),
        name="cb-open",
        url="https://api.test/health",
        circuit_state="OPEN",
        consecutive_failures=3,
        circuit_opened_at=now - timedelta(seconds=10),
    )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        poller = AsyncPoller(
            client=client,
            cb_recovery_timeout_seconds=60.0,
            clock_fn=lambda: now,
        )
        blocked = await poller.poll_one(open_target)
        assert blocked.skipped_by_circuit_breaker is True
        assert blocked.is_up is False
        assert blocked.attempts == 0
        assert blocked.error_message == "circuit_breaker_open"
        assert network_calls == 0

        # After cooldown elapses, probe runs in HALF_OPEN and closes circuit on 200
        poller_after = AsyncPoller(
            client=client,
            cb_recovery_timeout_seconds=60.0,
            clock_fn=lambda: now + timedelta(seconds=60),
        )
        recovered = await poller_after.poll_one(open_target)
        assert recovered.skipped_by_circuit_breaker is False
        assert recovered.is_up is True
        assert recovered.attempts == 1
        assert recovered.next_breaker.circuit_state == "CLOSED"
        assert network_calls == 1
