"""Pydantic schemas for deduplicated incidents and webhook alert deliveries."""

from __future__ import annotations

import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict


class AlertDeliveryResponse(BaseModel):
    """Audit record for a webhook alert delivery attempt."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    incident_id: uuid.UUID
    event_type: str
    webhook_url: str | None
    status: str
    response_status_code: int | None
    error_message: str | None
    created_at: datetime


class IncidentResponse(BaseModel):
    """Summary representation of a deduplicated incident."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    endpoint_id: uuid.UUID
    incident_type: str
    status: str
    opened_at: datetime
    resolved_at: datetime | None
    peak_latency_ms: float | None
    baseline_latency_ms: float | None
    z_score: float | None
    failure_count: int
    summary: str


class IncidentDetailResponse(IncidentResponse):
    """Incident detail including linked alert delivery history."""

    alert_deliveries: list[AlertDeliveryResponse]


class IncidentListResponse(BaseModel):
    """Paginated list of incidents."""

    items: list[IncidentResponse]
    total: int
    limit: int
    offset: int
