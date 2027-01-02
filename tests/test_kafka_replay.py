"""Kafka integration tests for replay ordering and feature parity."""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest

from ctr_pipeline.config import FeatureConfig
from ctr_pipeline.engine import PublisherFeatureEngine
from ctr_pipeline.kafka_io import create_replay_topic, publish_records, read_records
from ctr_pipeline.messages import (
    check_replay_order,
    decode_message,
    iter_records_from_hours,
    sequence_sha256,
    to_engine_message,
)
from ctr_pipeline.replay import RejectCounts, hour_messages
from ctr_pipeline.sources import iter_rows

FIXTURES = Path(__file__).parent / "fixtures"
DEV_SLICE = (
    Path(__file__).resolve().parents[1] / "data" / "processed" / "dev_slice.parquet"
)


def _run_fixture(
    rows: list[dict], config: FeatureConfig
) -> dict[str, tuple[int, float]]:
    rejects = RejectCounts()
    engine = PublisherFeatureEngine(config)
    outputs: dict[str, tuple[int, float]] = {}
    for batch in iter_rows(rows, rejects):
        for kind, event in hour_messages(batch):
            if kind == "IMPRESSION":
                out = engine.on_impression(event)
                if out is not None:
                    outputs[out.id] = (out.pub_imps_24h_v1, out.pub_ctr_24h_v1)
            else:
                engine.on_outcome(event)
    return outputs


def _run_kafka_fixture(
    topic: str, rows: list[dict], config: FeatureConfig
) -> dict[str, tuple[int, float]]:
    rejects = RejectCounts()
    records = list(iter_records_from_hours(iter_rows(rows, rejects)))
    create_replay_topic(topic)
    publish_records(topic, records)
    read_back = read_records(topic)
    assert sequence_sha256(read_back) == sequence_sha256(records)

    engine = PublisherFeatureEngine(config)
    outputs: dict[str, tuple[int, float]] = {}
    for record in read_back:
        payload = decode_message(record.value)
        kind, event = to_engine_message(payload)
        if kind == "IMPRESSION":
            out = engine.on_impression(event)
            if out is not None:
                outputs[out.id] = (out.pub_imps_24h_v1, out.pub_ctr_24h_v1)
        else:
            engine.on_outcome(event)
    return outputs


@pytest.mark.parametrize(
    "fixture_name",
    ["golden", "gap_hours", "duplicates", "publisher_keys", "bad_input", "leakage"],
)
def test_fixture_through_kafka_matches_reference(
    kafka_broker, fixture_name: str
) -> None:
    del kafka_broker
    case = json.loads((FIXTURES / f"{fixture_name}.json").read_text())
    config = FeatureConfig(**case["config"])
    topic = f"ctr.test.{uuid.uuid4().hex}.{fixture_name}"
    direct = _run_fixture(case["rows"], config)
    via_kafka = _run_kafka_fixture(topic, case["rows"], config)
    assert direct.keys() == via_kafka.keys()
    for event_id, expected in case["expected"].items():
        n, c = expected
        ctr = (c + config.alpha * config.p0) / (n + config.alpha)
        assert direct[event_id][0] == n
        assert via_kafka[event_id][0] == n
        assert direct[event_id][1] == pytest.approx(ctr, abs=1e-9)
        assert via_kafka[event_id][1] == pytest.approx(ctr, abs=1e-9)


def test_dev_replay_is_repeatable(kafka_broker) -> None:
    if not DEV_SLICE.is_file():
        pytest.skip(
            "data/processed/dev_slice.parquet missing (gitignored); "
            "see docs/m4_replay.json for local gate results"
        )
    del kafka_broker
    from scripts.replay_to_kafka import publish_dataset

    run_a = f"dev-{uuid.uuid4().hex}"
    run_b = f"dev-{uuid.uuid4().hex}"
    manifest_a = publish_dataset("dev", run_a)
    manifest_b = publish_dataset("dev", run_b)
    assert manifest_a["messages"] == manifest_b["messages"] == 252112
    assert (
        manifest_a["rejects"]
        == manifest_b["rejects"]
        == {
            "missing_id": 0,
            "bad_hour": 0,
            "bad_click": 0,
        }
    )
    assert manifest_a["sequence_sha256"] == manifest_b["sequence_sha256"]

    records_a = read_records(manifest_a["topic"])
    read_records(manifest_b["topic"])
    assert not check_replay_order(records_a)
    for record in records_a:
        data = decode_message(record.value)
        if data["type"] == "IMPRESSION":
            assert "click" not in data


def test_reused_run_id_fails(kafka_broker) -> None:
    del kafka_broker
    from scripts.replay_to_kafka import publish_dataset

    run_id = f"reuse-{uuid.uuid4().hex}"
    publish_dataset(
        "dev",
        run_id,
        rows=[
            {"id": "x", "hour": "14102100", "click": "0", "site_id": "s", "app_id": "a"}
        ],
    )
    with pytest.raises(SystemExit):
        publish_dataset(
            "dev",
            run_id,
            rows=[
                {
                    "id": "y",
                    "hour": "14102101",
                    "click": "1",
                    "site_id": "s",
                    "app_id": "a",
                }
            ],
        )


def test_no_broker_exits_nonzero(monkeypatch) -> None:
    import scripts.replay_to_kafka as replay_mod

    monkeypatch.setattr(replay_mod, "wait_for_broker", lambda timeout_seconds=30: False)
    with pytest.raises(SystemExit):
        replay_mod.publish_dataset("dev", f"missing-{uuid.uuid4().hex}")
