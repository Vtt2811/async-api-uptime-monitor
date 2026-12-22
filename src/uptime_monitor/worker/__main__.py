"""CLI / module entry point for the standalone async poller worker."""

from __future__ import annotations

import asyncio
import signal
import sys

from uptime_monitor.config import get_settings
from uptime_monitor.logging import configure_logging
from uptime_monitor.worker.scheduler import run_worker_loop


async def _run_with_signals() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, json_logs=settings.log_json)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # Windows selector loop fallback: install stdlib handler.
            signal.signal(sig, lambda _signum, _frame: stop_event.set())

    await run_worker_loop(settings, stop_event=stop_event, start_metrics_server=True)


def main() -> None:
    """Console script entry point (`uptime-worker` / `python -m uptime_monitor.worker`)."""
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(_run_with_signals())


if __name__ == "__main__":
    main()
