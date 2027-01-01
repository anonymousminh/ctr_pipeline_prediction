from __future__ import annotations

import pytest

from ctr_pipeline.config import FeatureConfig
from ctr_pipeline.engine import ImpressionEvent, OutcomeEvent, PublisherFeatureEngine
from ctr_pipeline.publisher import MISSING_PUBLISHER_KEY, publisher_key

KEY = "site:golden"


def _imps(hour: int, count: int, prefix: str) -> list[ImpressionEvent]:
    return [
        ImpressionEvent(id=f"{prefix}-i-{hour}-{i}", hour_idx=hour, publisher_key=KEY)
        for i in range(count)
    ]


def _outs(hour: int, count: int, clicks: int, prefix: str) -> list[OutcomeEvent]:
    if clicks > count:
        raise ValueError("clicks cannot exceed count")
    events = []
    for i in range(count):
        c = 1 if i < clicks else 0
        events.append(
            OutcomeEvent(
                id=f"{prefix}-o-{hour}-{i}",
                hour_idx=hour,
                publisher_key=KEY,
                click=c,
            )
        )
    return events


def _replay_hour(
    engine: PublisherFeatureEngine,
    hour: int,
    n_imps: int,
    n_outcomes: int,
    clicks: int,
    *,
    capture_impression: bool = True,
    prefix: str = "r",
) -> tuple[int, float] | None:
    captured = None
    for ev in _imps(hour, n_imps, prefix):
        out = engine.on_impression(ev)
        if capture_impression and out is not None:
            captured = (out.pub_imps_24h_v1, out.pub_ctr_24h_v1)
    for ev in _outs(hour, n_outcomes, clicks, prefix):
        engine.on_outcome(ev)
    return captured


def test_duplicate_id_across_publishers_dropped() -> None:
    eng = PublisherFeatureEngine()
    assert eng.on_impression(ImpressionEvent("x", 1, "site:a")) is not None
    assert eng.on_impression(ImpressionEvent("x", 1, "site:b")) is None
    assert eng.metrics.duplicate == 1


def test_seen_ids_are_evicted_after_two_hours() -> None:
    eng = PublisherFeatureEngine()
    for hour in range(10):
        eng.on_impression(ImpressionEvent(f"id-{hour}", hour, KEY))
    assert sorted(eng._seen) == [8, 9]


def test_duplicate_impression_dropped() -> None:
    eng = PublisherFeatureEngine(FeatureConfig(alpha=10, p0=0.2))
    ev = ImpressionEvent(id="dup", hour_idx=1, publisher_key=KEY)
    assert eng.on_impression(ev) is not None
    assert eng.on_impression(ev) is None
    assert eng.metrics.duplicate == 1
    assert eng.metrics.features_emitted == 1


def test_late_outcome_rejected() -> None:
    eng = PublisherFeatureEngine()
    eng.on_impression(ImpressionEvent(id="a", hour_idx=10, publisher_key=KEY))
    eng.on_impression(ImpressionEvent(id="b", hour_idx=12, publisher_key=KEY))
    eng.on_outcome(OutcomeEvent(id="late", hour_idx=10, publisher_key=KEY, click=1))
    assert eng.metrics.late_outcome == 1
    assert eng.metrics.rejected >= 1


def test_gap_hour_no_stretch() -> None:
    eng = PublisherFeatureEngine(FeatureConfig(alpha=10, p0=0.2))
    _replay_hour(eng, 0, 0, 2, 1, capture_impression=False)
    _replay_hour(eng, 2, 0, 3, 0, capture_impression=False)
    out = eng.on_impression(ImpressionEvent(id="g", hour_idx=3, publisher_key=KEY))
    assert out is not None
    assert out.pub_imps_24h_v1 == 5
    assert out.pub_ctr_24h_v1 == pytest.approx((1 + 2) / (5 + 10))


def test_missing_publisher_key_policy() -> None:
    assert publisher_key("", "x") == MISSING_PUBLISHER_KEY
    assert publisher_key("85f751fd", "") == MISSING_PUBLISHER_KEY
    assert publisher_key("85f751fd", "ecad2386") == "app:ecad2386"
    assert publisher_key("f282abf9", None) == "site:f282abf9"


def test_bad_outcome_rejected() -> None:
    eng = PublisherFeatureEngine()
    eng.on_outcome(OutcomeEvent(id="x", hour_idx=1, publisher_key=KEY, click=2))
    assert eng.metrics.rejected == 1
    assert eng.metrics.outcomes_read == 0
