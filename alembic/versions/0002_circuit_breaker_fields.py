"""Add circuit_opened_at and half_open_successes columns to monitored_endpoints.

Revision ID: 0002_circuit_breaker_fields
Revises: 0001_initial_timescaledb
Create Date: 2026-12-22
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002_circuit_breaker_fields"
down_revision: str | None = "0001_initial_timescaledb"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "monitored_endpoints",
        sa.Column("half_open_successes", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "monitored_endpoints",
        sa.Column("circuit_opened_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("monitored_endpoints", "circuit_opened_at")
    op.drop_column("monitored_endpoints", "half_open_successes")
