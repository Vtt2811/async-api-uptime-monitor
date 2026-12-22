# syntax=docker/dockerfile:1

FROM python:3.12-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv

COPY --from=ghcr.io/astral-sh/uv:0.11.11 /uv /uvx /bin/

WORKDIR /app

COPY pyproject.toml uv.lock .python-version README.md ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
RUN uv sync --frozen --no-dev


FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

RUN groupadd --system --gid 10001 monitor \
    && useradd --system --uid 10001 --gid monitor --create-home --shell /sbin/nologin monitor

WORKDIR /app

COPY --from=builder --chown=monitor:monitor /app/.venv /app/.venv
COPY --from=builder --chown=monitor:monitor /app/src /app/src
COPY --chown=monitor:monitor alembic.ini ./
COPY --chown=monitor:monitor alembic ./alembic
COPY --chown=monitor:monitor pyproject.toml README.md ./

RUN mkdir -p /app/data && chown -R monitor:monitor /app/data

USER monitor

EXPOSE 8000

CMD ["uvicorn", "uptime_monitor.main:app", "--host", "0.0.0.0", "--port", "8000"]
