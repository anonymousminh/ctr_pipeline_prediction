"""Turn raw Avazu rows into the ordered message stream of the time policy."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass

from ctr_pipeline.engine import ImpressionEvent, MessageKind, OutcomeEvent
from ctr_pipeline.publisher import publisher_key
from ctr_pipeline.time import HourParseError, hour_idx

Message = tuple[MessageKind, ImpressionEvent | OutcomeEvent]

CONTEXT_FIELDS = (
    "banner_pos",
    "site_category",
    "app_category",
    "device_type",
    "device_conn_type",
)


@dataclass(slots=True)
class ParsedRow:
    impression: ImpressionEvent
    outcome: OutcomeEvent | None
    context: dict[str, str]


@dataclass(slots=True)
class RejectCounts:
    missing_id: int = 0
    bad_hour: int = 0
    bad_click: int = 0


def row_context(row: Mapping[str, object]) -> dict[str, str]:
    return {name: str(row.get(name) or "") for name in CONTEXT_FIELDS}


def parse_row(row: Mapping[str, object], rejects: RejectCounts) -> ParsedRow | None:
    event_id = row.get("id")
    if event_id is None or not str(event_id).strip():
        rejects.missing_id += 1
        return None
    try:
        hour = hour_idx(str(row.get("hour") or ""))
    except HourParseError:
        rejects.bad_hour += 1
        return None

    key = publisher_key(row.get("site_id"), row.get("app_id"))
    impression = ImpressionEvent(str(event_id), hour, key)
    context = row_context(row)
    click = str(row.get("click"))
    if click not in ("0", "1"):
        rejects.bad_click += 1
        return ParsedRow(impression, None, context)
    return ParsedRow(
        impression, OutcomeEvent(str(event_id), hour, key, int(click)), context
    )


def hour_messages(parsed: list[ParsedRow]) -> Iterator[Message]:
    """All impressions of one hour, then all of its outcomes."""
    for row in parsed:
        yield "IMPRESSION", row.impression
    for row in parsed:
        if row.outcome is not None:
            yield "OUTCOME", row.outcome


def replay(
    rows: Iterable[Mapping[str, object]], rejects: RejectCounts
) -> Iterator[Message]:
    by_hour: dict[int, list[ParsedRow]] = {}
    for row in rows:
        parsed = parse_row(row, rejects)
        if parsed is not None:
            by_hour.setdefault(parsed.impression.hour_idx, []).append(parsed)
    for hour in sorted(by_hour):
        yield from hour_messages(by_hour[hour])
