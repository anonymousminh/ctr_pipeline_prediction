"""Kafka message encoding for the replay stream."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Any, Literal

from ctr_pipeline.engine import ImpressionEvent, MessageKind, OutcomeEvent
from ctr_pipeline.replay import CONTEXT_FIELDS, ParsedRow, hour_messages

IMPRESSION_FIELDS = (
    "type",
    "id",
    "hour_idx",
    "publisher_key",
    *CONTEXT_FIELDS,
)
OUTCOME_FIELDS = ("type", "id", "hour_idx", "publisher_key", "click")


@dataclass(frozen=True, slots=True)
class KafkaRecord:
    key: str
    value: bytes


def _json_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, separators=(",", ":"), sort_keys=False).encode()


def encode_impression(
    impression: ImpressionEvent, context: dict[str, str]
) -> KafkaRecord:
    payload = {
        "type": "IMPRESSION",
        "id": impression.id,
        "hour_idx": impression.hour_idx,
        "publisher_key": impression.publisher_key,
        **{name: context.get(name, "") for name in CONTEXT_FIELDS},
    }
    ordered = {k: payload[k] for k in IMPRESSION_FIELDS}
    return KafkaRecord(impression.publisher_key, _json_bytes(ordered))


def encode_outcome(outcome: OutcomeEvent) -> KafkaRecord:
    payload = {
        "type": "OUTCOME",
        "id": outcome.id,
        "hour_idx": outcome.hour_idx,
        "publisher_key": outcome.publisher_key,
        "click": outcome.click,
    }
    ordered = {k: payload[k] for k in OUTCOME_FIELDS}
    return KafkaRecord(outcome.publisher_key, _json_bytes(ordered))


def records_from_hour(parsed: list[ParsedRow]) -> list[KafkaRecord]:
    by_id = {row.impression.id: row.context for row in parsed}
    records: list[KafkaRecord] = []
    for kind, event in hour_messages(parsed):
        if kind == "IMPRESSION":
            assert isinstance(event, ImpressionEvent)
            records.append(encode_impression(event, by_id[event.id]))
        else:
            assert isinstance(event, OutcomeEvent)
            records.append(encode_outcome(event))
    return records


def iter_records_from_hours(
    hours: Iterable[list[ParsedRow]],
) -> Iterator[KafkaRecord]:
    for parsed in hours:
        yield from records_from_hour(parsed)


def decode_message(value: bytes) -> dict[str, Any]:
    data = json.loads(value.decode())
    if not isinstance(data, dict):
        raise TypeError("message must be a JSON object")
    return data


def to_engine_message(
    data: dict[str, Any],
) -> tuple[MessageKind, ImpressionEvent | OutcomeEvent]:
    kind = data.get("type")
    if kind == "IMPRESSION":
        return "IMPRESSION", ImpressionEvent(
            str(data["id"]),
            int(data["hour_idx"]),
            str(data["publisher_key"]),
        )
    if kind == "OUTCOME":
        return "OUTCOME", OutcomeEvent(
            str(data["id"]),
            int(data["hour_idx"]),
            str(data["publisher_key"]),
            int(data["click"]),
        )
    raise ValueError(f"unknown message type {kind!r}")


def sequence_sha256(records: Iterable[KafkaRecord]) -> str:
    digest = hashlib.sha256()
    for record in records:
        digest.update(record.key.encode())
        digest.update(record.value)
    return digest.hexdigest()


def check_replay_order(records: Iterable[KafkaRecord]) -> list[str]:
    """Return human-readable order violations."""
    errors: list[str] = []
    last_hour: int | None = None
    phase: Literal["imps", "outs"] = "imps"
    current_hour: int | None = None

    for index, record in enumerate(records):
        data = decode_message(record.value)
        hour = int(data["hour_idx"])
        kind = data["type"]
        if last_hour is not None and hour < last_hour:
            errors.append(f"message {index}: hour {hour} after {last_hour}")
        if current_hour is None or hour != current_hour:
            current_hour = hour
            phase = "imps"
        if kind == "IMPRESSION":
            if phase == "outs":
                errors.append(
                    f"message {index}: impression after outcomes in hour {hour}"
                )
            if "click" in data:
                errors.append(f"message {index}: impression carries click")
        else:
            phase = "outs"
        last_hour = hour
    return errors
