from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class FeatureConfig:
    alpha: float = 100.0
    # Exact click rate of the warm-up day (2014-10-21): clicks / impressions.
    p0: float = 718218 / 4122995
    feature_version: str = "v1"
    window_hours: int = 24


def smoothed_ctr(n: int, c: int, *, alpha: float, p0: float) -> float:
    if n == 0:
        return p0
    return (c + alpha * p0) / (n + alpha)
