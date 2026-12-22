"""Idempotent Typer CLI (`monitor-seed`) for demo endpoints and baseline TimescaleDB history."""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import typer
from rich.console import Console
from rich.table import Table
from sqlalchemy import func, select

from uptime_monitor.config import get_settings
from uptime_monitor.db import DatabaseManager
from uptime_monitor.logging import configure_logging
from uptime_monitor.models.monitor import CheckResult, MonitoredEndpoint

app = typer.Typer(
    add_completion=False,
    help="Idempotently seed demo monitored endpoints and optional TimescaleDB baseline history.",
)

_DEMO_SPECS: tuple[tuple[str, str, int], ...] = (
    ("sim-healthy-api", "/healthy", 10),
    ("sim-slow-latency", "/slow?delay_ms=20", 15),
    ("sim-flaky-service", "/flaky?fail_every=3", 15),
    ("sim-down-target", "/down", 15),
)

_BASELINE_LATENCIES_MS: tuple[float, ...] = (
    16.2,
    18.5,
    15.8,
    21.0,
    19.4,
    24.1,
    17.6,
    20.3,
    22.8,
    19.0,
)


async def _run_seed(*, base_url: str, with_history: bool) -> dict[str, Any]:
    settings = get_settings()
    db_manager = DatabaseManager(settings.database_url)
    cleaned_base = base_url.rstrip("/")
    now = datetime.now(tz=UTC)

    created = 0
    existing = 0
    history_seeded = 0
    items: list[dict[str, Any]] = []

    try:
        async with db_manager.session_factory() as session:
            for name, path, interval_seconds in _DEMO_SPECS:
                url = f"{cleaned_base}{path}"
                stmt = select(MonitoredEndpoint).where(MonitoredEndpoint.name == name)
                endpoint = (await session.execute(stmt)).scalar_one_or_none()
                if endpoint is None:
                    endpoint = MonitoredEndpoint(
                        id=uuid.uuid4(),
                        name=name,
                        url=url,
                        method="GET",
                        interval_seconds=interval_seconds,
                        timeout_seconds=5.0,
                        expected_status=200,
                        is_active=True,
                    )
                    session.add(endpoint)
                    await session.flush()
                    ep_status = "created"
                    created += 1
                else:
                    ep_status = "existing"
                    existing += 1

                seeded_rows = 0
                if with_history:
                    count_stmt = select(func.count(CheckResult.id)).where(
                        CheckResult.endpoint_id == endpoint.id
                    )
                    row_count = int((await session.execute(count_stmt)).scalar_one() or 0)
                    if row_count == 0:
                        for idx, lat_ms in enumerate(_BASELINE_LATENCIES_MS):
                            minutes_ago = 30 - idx * 3
                            session.add(
                                CheckResult(
                                    id=uuid.uuid4(),
                                    checked_at=now - timedelta(minutes=minutes_ago),
                                    endpoint_id=endpoint.id,
                                    status_code=200,
                                    latency_ms=lat_ms,
                                    is_up=True,
                                    attempt_count=1,
                                    circuit_state="CLOSED",
                                )
                            )
                        seeded_rows = len(_BASELINE_LATENCIES_MS)
                        history_seeded += seeded_rows

                items.append(
                    {
                        "name": name,
                        "url": url,
                        "endpoint_id": str(endpoint.id),
                        "interval_seconds": interval_seconds,
                        "status": ep_status,
                        "history_rows_inserted": seeded_rows,
                    }
                )
            await session.commit()
    finally:
        await db_manager.dispose()

    return {
        "created": created,
        "existing": existing,
        "history_rows_inserted": history_seeded,
        "endpoints": items,
    }


def _render_table(result: dict[str, Any]) -> None:
    console = Console()
    table = Table(title="Seeded Demo Monitored Endpoints")
    table.add_column("Name", style="cyan")
    table.add_column("URL")
    table.add_column("Interval (s)", justify="right")
    table.add_column("Status", style="green")
    table.add_column("History Rows", justify="right")

    for ep in result["endpoints"]:
        table.add_row(
            ep["name"],
            ep["url"],
            str(ep["interval_seconds"]),
            ep["status"],
            str(ep["history_rows_inserted"]),
        )
    console.print(table)
    console.print(
        f"Created: {result['created']} | Existing: {result['existing']} | "
        f"History rows inserted: {result['history_rows_inserted']}"
    )


@app.command()
def seed(
    base_url: str = typer.Option(
        "http://api:8000/api/v1/simulator",
        "--base-url",
        help="Base URL for built-in simulator demo targets.",
    ),
    with_history: bool = typer.Option(
        False,
        "--with-history",
        help="Seed 10 baseline healthy checks (~15-25ms) for endpoints with zero history.",
    ),
    output_format: str = typer.Option(
        "table",
        "--format",
        help="Output format: 'table' or 'json'.",
    ),
) -> None:
    """Idempotently register demo endpoints and optional baseline TimescaleDB history."""
    normalized_fmt = output_format.strip().lower()
    if normalized_fmt not in ("table", "json"):
        raise typer.BadParameter("format must be 'table' or 'json'.")

    log_level = "CRITICAL" if normalized_fmt == "json" else get_settings().log_level
    configure_logging(log_level, json_logs=get_settings().log_json)

    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    result = asyncio.run(_run_seed(base_url=base_url, with_history=with_history))
    if normalized_fmt == "json":
        typer.echo(json.dumps(result, indent=2))
        return
    _render_table(result)


def main() -> None:
    """Console script entry point."""
    app()


if __name__ == "__main__":
    main()
