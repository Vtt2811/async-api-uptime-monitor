"""Structured JSON logging via structlog with dynamic stdout proxy and request context."""

from __future__ import annotations

import logging
import sys
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, TextIO

import structlog


class _DynamicStdout:
    """Proxy resolving `sys.stdout` dynamically so CliRunner/pytest capture never breaks."""

    def write(self, message: str) -> int:
        stream: TextIO = sys.stdout
        return stream.write(message)

    def flush(self) -> None:
        sys.stdout.flush()


_LOG_LEVEL_MAP: dict[str, int] = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}


def configure_logging(level: str = "INFO", *, json_logs: bool = True) -> None:
    """Configure structlog and stdlib logging with JSON or console rendering."""
    resolved_level = _LOG_LEVEL_MAP.get(level.upper(), logging.INFO)
    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]
    renderer: structlog.types.Processor = (
        structlog.processors.JSONRenderer() if json_logs else structlog.dev.ConsoleRenderer()
    )
    structlog.configure(
        processors=[*shared_processors, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(resolved_level),
        logger_factory=structlog.PrintLoggerFactory(file=_DynamicStdout()),  # type: ignore[arg-type]
        cache_logger_on_first_use=False,
    )
    logging.basicConfig(level=resolved_level, format="%(message)s", stream=sys.stdout, force=True)


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    """Return a bound structlog logger instance."""
    return structlog.get_logger(name)  # type: ignore[no-any-return]


def generate_request_id() -> str:
    """Generate a new unique correlation ID."""
    return uuid.uuid4().hex


@contextmanager
def request_log_context(request_id: str, **extra: Any) -> Iterator[None]:
    """Bind request_id and optional metadata into structlog contextvars for a scope."""
    structlog.contextvars.bind_contextvars(request_id=request_id, **extra)
    try:
        yield
    finally:
        structlog.contextvars.unbind_contextvars("request_id", *extra.keys())
