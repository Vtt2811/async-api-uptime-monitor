"""Command-line entry points for uptime-monitor."""

from uptime_monitor.cli.app import app as cli_app
from uptime_monitor.cli.seed import app as seed_app

__all__ = ["cli_app", "seed_app"]
