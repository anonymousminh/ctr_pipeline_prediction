from __future__ import annotations

from ctr_pipeline.engine import ImpressionEvent, OutcomeEvent
from ctr_pipeline.messages import (
    check_replay_order,
    decode_message,
    encode_impression,
    encode_outcome,
    records_from_hour,
    sequence_sha256,
    to_engine_message,
)
from ctr_pipeline.replay import ParsedRow


def test_round_trip_and_no_click_on_impressions() -> None:
    impression = ImpressionEvent("1", 10, "site:x")
    context = {
        "banner_pos": "1",
        "site_category": "c",
        "app_category": "a",
        "device_type": "1",
        "device_conn_type": "0",
    }
    record = encode_impression(impression, context)
    payload = decode_message(record.value)
    assert payload["type"] == "IMPRESSION"
    assert "click" not in payload
    assert payload["id"] == "1"
    kind, event = to_engine_message(payload)
    assert kind == "IMPRESSION"
    assert event.id == "1"

    outcome = OutcomeEvent("1", 10, "site:x", 1)
    outcome_record = encode_outcome(outcome)
    outcome_payload = decode_message(outcome_record.value)
    assert outcome_payload["click"] == 1


def test_sequence_hash_is_stable() -> None:
    parsed = [
        ParsedRow(
            ImpressionEvent("a", 1, "site:k"),
            OutcomeEvent("a", 1, "site:k", 0),
            dict.fromkeys(
                (
                    "banner_pos",
                    "site_category",
                    "app_category",
                    "device_type",
                    "device_conn_type",
                ),
                "",
            ),
        )
    ]
    first = records_from_hour(parsed)
    second = records_from_hour(parsed)
    assert sequence_sha256(first) == sequence_sha256(second)


def test_order_checker() -> None:
    imps = encode_impression(
        ImpressionEvent("a", 1, "k"),
        dict.fromkeys(
            (
                "banner_pos",
                "site_category",
                "app_category",
                "device_type",
                "device_conn_type",
            ),
            "",
        ),
    )
    outs = encode_outcome(OutcomeEvent("a", 1, "k", 1))
    assert not check_replay_order([imps, outs])
    assert check_replay_order([outs, imps])
