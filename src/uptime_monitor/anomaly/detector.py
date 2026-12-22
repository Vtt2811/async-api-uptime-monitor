"""Pure rolling-baseline latency anomaly detector using z-score + multiplier rules."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

from uptime_monitor.config import Settings


@dataclass(frozen=True, slots=True)
class AnomalyEvaluation:
    """Result of comparing a probe latency against recent successful baseline samples."""

    is_anomaly: bool
    baseline_mean_ms: float | None
    baseline_std_ms: float | None
    z_score: float | None
    multiplier: float | None
    sample_count: int


def evaluate_latency_anomaly(
    latency_ms: float,
    baseline_samples: Sequence[float],
    *,
    settings: Settings,
) -> AnomalyEvaluation:
    """Evaluate whether `latency_ms` represents a statistically significant spike.

    Rules:
    - Requires `len(baseline_samples) >= settings.anomaly_min_samples`.
    - Requires `latency_ms >= settings.anomaly_min_latency_ms` (floor against micro-jitter).
    - Computes population mean and standard deviation safely (handles `std == 0`).
    - Flags anomaly when `z_score >= settings.anomaly_z_score_threshold` OR
      `latency_ms >= mean * settings.anomaly_multiplier_threshold`.
    """
    sample_count = len(baseline_samples)
    if sample_count < settings.anomaly_min_samples:
        return AnomalyEvaluation(
            is_anomaly=False,
            baseline_mean_ms=None,
            baseline_std_ms=None,
            z_score=None,
            multiplier=None,
            sample_count=sample_count,
        )

    mean = sum(baseline_samples) / sample_count
    variance = sum((val - mean) ** 2 for val in baseline_samples) / sample_count
    std = math.sqrt(variance)

    multiplier = (latency_ms / mean) if mean > 0.0 else None
    z_score = ((latency_ms - mean) / std) if std > 0.0 else None

    if latency_ms < settings.anomaly_min_latency_ms:
        return AnomalyEvaluation(
            is_anomaly=False,
            baseline_mean_ms=round(mean, 2),
            baseline_std_ms=round(std, 2),
            z_score=round(z_score, 2) if z_score is not None else None,
            multiplier=round(multiplier, 2) if multiplier is not None else None,
            sample_count=sample_count,
        )

    z_breach = z_score is not None and z_score >= settings.anomaly_z_score_threshold
    mult_breach = mean > 0.0 and latency_ms >= mean * settings.anomaly_multiplier_threshold
    return AnomalyEvaluation(
        is_anomaly=z_breach or mult_breach,
        baseline_mean_ms=round(mean, 2),
        baseline_std_ms=round(std, 2),
        z_score=round(z_score, 2) if z_score is not None else None,
        multiplier=round(multiplier, 2) if multiplier is not None else None,
        sample_count=sample_count,
    )
