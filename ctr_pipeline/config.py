from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class FeatureConfig:
    alpha: float = 100.0
    p0: float = (
        0.174198  # warmup-day CTR from data profile; override in production runs
    )
    feature_version: str = "v1"
    window_hours: int = 24


def smoothed_ctr(n: int, c: int, *, alpha: float, p0: float) -> float:
    if n == 0:
        return p0
    return (c + alpha * p0) / (n + alpha)
