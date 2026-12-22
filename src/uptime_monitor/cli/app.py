"""Unified parent Typer CLI (`monitor`) exposing `monitor seed`."""

from __future__ import annotations

import typer

from uptime_monitor.cli.seed import seed

app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    help="Unified CLI for seeding and operating the Async API Uptime & Anomaly Monitor.",
)

app.command(name="seed")(seed)


def main() -> None:
    """Console script entry point."""
    app()


if __name__ == "__main__":
    main()
