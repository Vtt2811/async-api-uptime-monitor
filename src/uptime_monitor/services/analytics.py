"""TimescaleDB time_bucket and percentile_cont analytics queries."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from uptime_monitor.models.monitor import Incident, MonitoredEndpoint
from uptime_monitor.schemas.analytics import (
    EndpointMetricsResponse,
    EndpointStatusSummary,
    MetricBucket,
    OverviewResponse,
)


def _round_opt(value: object) -> float | None:
    if value is None:
        return None
    return round(float(str(value)), 2)


async def get_endpoint_metrics(
    session: AsyncSession,
    *,
    endpoint: MonitoredEndpoint,
    window_hours: int = 24,
    bucket_minutes: int = 5,
) -> EndpointMetricsResponse:
    """Compute window KPIs and TimescaleDB `time_bucket` latency percentiles for an endpoint."""
    since = datetime.now(tz=UTC) - timedelta(hours=window_hours)

    summary_sql = text(
        "SELECT "
        "  COUNT(*) AS total_checks, "
        "  COUNT(*) FILTER (WHERE is_up) AS up_checks, "
        "  COUNT(*) FILTER (WHERE NOT is_up) AS down_checks, "
        "  AVG(latency_ms) AS avg_latency_ms, "
        "  percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms) AS p50_latency_ms, "
        "  percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_latency_ms, "
        "  percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms) AS p99_latency_ms "
        "FROM check_results "
        "WHERE endpoint_id = :endpoint_id AND checked_at >= :since"
    )
    summary_row = (
        await session.execute(summary_sql, {"endpoint_id": endpoint.id, "since": since})
    ).one()

    total = int(summary_row.total_checks or 0)
    up = int(summary_row.up_checks or 0)
    down = int(summary_row.down_checks or 0)
    uptime_pct = round((up / total) * 100.0, 2) if total > 0 else 0.0

    buckets_sql = text(
        "SELECT "
        "  time_bucket(make_interval(mins => :bucket_minutes), checked_at) AS bucket, "
        "  COUNT(*) AS total_checks, "
        "  COUNT(*) FILTER (WHERE is_up) AS up_checks, "
        "  COUNT(*) FILTER (WHERE NOT is_up) AS down_checks, "
        "  AVG(latency_ms) AS avg_latency_ms, "
        "  percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms) AS p50_latency_ms, "
        "  percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_latency_ms, "
        "  percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms) AS p99_latency_ms "
        "FROM check_results "
        "WHERE endpoint_id = :endpoint_id AND checked_at >= :since "
        "GROUP BY bucket "
        "ORDER BY bucket ASC"
    )
    bucket_rows = (
        await session.execute(
            buckets_sql,
            {"endpoint_id": endpoint.id, "since": since, "bucket_minutes": bucket_minutes},
        )
    ).all()

    buckets = [
        MetricBucket(
            bucket=row.bucket,
            total_checks=int(row.total_checks),
            up_checks=int(row.up_checks),
            down_checks=int(row.down_checks),
            uptime_pct=round((int(row.up_checks) / int(row.total_checks)) * 100.0, 2)
            if int(row.total_checks) > 0
            else 0.0,
            avg_latency_ms=_round_opt(row.avg_latency_ms),
            p50_latency_ms=_round_opt(row.p50_latency_ms),
            p95_latency_ms=_round_opt(row.p95_latency_ms),
            p99_latency_ms=_round_opt(row.p99_latency_ms),
        )
        for row in bucket_rows
    ]

    return EndpointMetricsResponse(
        endpoint_id=endpoint.id,
        endpoint_name=endpoint.name,
        window_hours=window_hours,
        bucket_minutes=bucket_minutes,
        total_checks=total,
        up_checks=up,
        down_checks=down,
        uptime_pct=uptime_pct,
        avg_latency_ms=_round_opt(summary_row.avg_latency_ms),
        p50_latency_ms=_round_opt(summary_row.p50_latency_ms),
        p95_latency_ms=_round_opt(summary_row.p95_latency_ms),
        p99_latency_ms=_round_opt(summary_row.p99_latency_ms),
        buckets=buckets,
    )


async def get_fleet_overview(
    session: AsyncSession,
    *,
    window_hours: int = 24,
) -> OverviewResponse:
    """Compute fleet-wide uptime KPIs, breaker counts, open incidents & per-endpoint status."""
    since = datetime.now(tz=UTC) - timedelta(hours=window_hours)

    endpoints = (
        (await session.execute(select(MonitoredEndpoint).order_by(MonitoredEndpoint.name.asc())))
        .scalars()
        .all()
    )

    fleet_sql = text(
        "SELECT "
        "  COUNT(*) AS total_checks, "
        "  COUNT(*) FILTER (WHERE is_up) AS up_checks, "
        "  percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_latency_ms "
        "FROM check_results "
        "WHERE checked_at >= :since"
    )
    fleet_row = (await session.execute(fleet_sql, {"since": since})).one()
    fleet_total = int(fleet_row.total_checks or 0)
    fleet_up = int(fleet_row.up_checks or 0)
    overall_uptime_pct = round((fleet_up / fleet_total) * 100.0, 2) if fleet_total > 0 else 0.0

    per_ep_sql = text(
        "SELECT "
        "  endpoint_id, "
        "  COUNT(*) AS total_checks, "
        "  COUNT(*) FILTER (WHERE is_up) AS up_checks, "
        "  percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_latency_ms "
        "FROM check_results "
        "WHERE checked_at >= :since "
        "GROUP BY endpoint_id"
    )
    per_ep_map = {
        row.endpoint_id: row for row in (await session.execute(per_ep_sql, {"since": since})).all()
    }

    latest_sql = text(
        "SELECT DISTINCT ON (endpoint_id) endpoint_id, is_up "
        "FROM check_results "
        "ORDER BY endpoint_id, checked_at DESC"
    )
    latest_map = {
        row.endpoint_id: bool(row.is_up) for row in (await session.execute(latest_sql)).all()
    }

    open_inc_rows = (
        await session.execute(
            select(Incident.endpoint_id, func.count(Incident.id))
            .where(Incident.status == "OPEN")
            .group_by(Incident.endpoint_id)
        )
    ).all()
    open_inc_map = {row[0]: int(row[1]) for row in open_inc_rows}

    summaries: list[EndpointStatusSummary] = []
    endpoints_up = 0
    endpoints_down = 0
    for ep in endpoints:
        stats = per_ep_map.get(ep.id)
        ep_total = int(stats.total_checks) if stats is not None else 0
        ep_up_cnt = int(stats.up_checks) if stats is not None else 0
        ep_uptime = round((ep_up_cnt / ep_total) * 100.0, 2) if ep_total > 0 else 0.0
        latest_is_up = latest_map.get(ep.id)
        if latest_is_up is True:
            endpoints_up += 1
        elif latest_is_up is False:
            endpoints_down += 1

        summaries.append(
            EndpointStatusSummary(
                endpoint_id=ep.id,
                name=ep.name,
                url=ep.url,
                is_active=ep.is_active,
                is_up=latest_is_up,
                circuit_state=ep.circuit_state,
                consecutive_failures=ep.consecutive_failures,
                last_checked_at=ep.last_checked_at,
                uptime_pct=ep_uptime,
                p95_latency_ms=_round_opt(stats.p95_latency_ms) if stats is not None else None,
                open_incidents=open_inc_map.get(ep.id, 0),
            )
        )

    return OverviewResponse(
        window_hours=window_hours,
        total_endpoints=len(endpoints),
        active_endpoints=sum(1 for ep in endpoints if ep.is_active),
        endpoints_up=endpoints_up,
        endpoints_down=endpoints_down,
        open_circuit_breakers=sum(1 for ep in endpoints if ep.circuit_state == "OPEN"),
        open_incidents=sum(open_inc_map.values()),
        overall_uptime_pct=overall_uptime_pct,
        p95_latency_ms=_round_opt(fleet_row.p95_latency_ms),
        endpoints=summaries,
    )
