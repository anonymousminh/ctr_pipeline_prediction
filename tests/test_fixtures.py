"""Shared raw-row fixtures. The Python reference and Spark must both pass them."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import pytest

from ctr_pipeline.config import FeatureConfig
from ctr_pipeline.engine import PublisherFeatureEngine
from ctr_pipeline.replay import RejectCounts, replay

FIXTURES = sorted((Path(__file__).parent / "fixtures").glob("*.json"))
LEAK_HOUR = "14102101"


def run_python(rows: list[dict], config: FeatureConfig):
    rejects = RejectCounts()
    outputs = PublisherFeatureEngine(config).process(replay(rows, rejects))
    features = {o.id: (o.pub_imps_24h_v1, o.pub_ctr_24h_v1) for o in outputs}
    assert len(features) == len(outputs), "an id was emitted twice"
    return features, asdict(rejects)


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from ctr_pipeline.spark_features import get_spark

    session = get_spark("ctr-tests")
    yield session
    session.stop()


def run_spark(spark, rows: list[dict], config: FeatureConfig):
    from ctr_pipeline.spark_features import build_features, reject_counts

    columns = ["id", "hour", "click", "site_id", "app_id"]
    frame = spark.createDataFrame(
        [tuple(r[c] for c in columns) for r in rows],
        ", ".join(f"{c} string" for c in columns),
    )
    collected = build_features(frame, config).collect()
    features = {r.id: (r.pub_imps_24h_v1, r.pub_ctr_24h_v1) for r in collected}
    assert len(features) == len(collected), "an id was emitted twice"
    return features, reject_counts(frame)


@pytest.fixture(params=["python", "spark"])
def run(request):
    if request.param == "python":
        return run_python
    session = request.getfixturevalue("spark")
    return lambda rows, config: run_spark(session, rows, config)


def load(path: Path) -> tuple[dict, FeatureConfig]:
    case = json.loads(path.read_text())
    return case, FeatureConfig(**case["config"])


@pytest.mark.parametrize("path", FIXTURES, ids=lambda p: p.stem)
def test_fixture(run, path: Path) -> None:
    case, config = load(path)
    features, rejects = run(case["rows"], config)

    assert features.keys() == case["expected"].keys()
    for event_id, (n, c) in case["expected"].items():
        ctr = (c + config.alpha * config.p0) / (n + config.alpha)
        assert features[event_id][0] == n, event_id
        assert features[event_id][1] == pytest.approx(ctr, rel=0, abs=1e-9), event_id
    assert rejects == case["rejects"]


def test_golden_matches_the_numbers_in_the_spec(run) -> None:
    case, config = load(Path(__file__).parent / "fixtures" / "golden.json")
    features, _ = run(case["rows"], config)
    spec = {"a0": 0.2, "b0": 0.214286, "c0": 0.3, "d0": 0.294118, "e0": 0.166667}
    for event_id, ctr in spec.items():
        assert features[event_id][1] == pytest.approx(ctr, rel=0, abs=1e-6)


def test_flipping_clicks_changes_only_later_hours(run) -> None:
    case, config = load(Path(__file__).parent / "fixtures" / "leakage.json")
    flipped = [
        {**r, "click": "0" if r["click"] == "1" else "1"}
        if r["hour"] == LEAK_HOUR
        else r
        for r in case["rows"]
    ]
    before, _ = run(case["rows"], config)
    after, _ = run(flipped, config)

    for row in case["rows"]:
        if row["hour"] <= LEAK_HOUR:
            assert before[row["id"]] == after[row["id"]]
        else:
            assert before[row["id"]] != after[row["id"]]
