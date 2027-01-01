"""Turn raw Avazu rows into the ordered message stream of the time policy."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass

from ctr_pipeline.engine import ImpressionEvent, MessageKind, OutcomeEvent
from ctr_pipeline.publisher import publisher_key
from ctr_pipeline.time import HourParseError, hour_idx

Message = tuple[MessageKind, ImpressionEvent | OutcomeEvent]
ParsedRow = tuple[ImpressionEvent, OutcomeEvent | None]


@dataclass(slots=True)
class RejectCounts:
    missing_id: int = 0
    bad_hour: int = 0
    bad_click: int = 0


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
    click = str(row.get("click"))
    if click not in ("0", "1"):
        rejects.bad_click += 1
        return impression, None
    return impression, OutcomeEvent(str(event_id), hour, key, int(click))


def hour_messages(parsed: list[ParsedRow]) -> Iterator[Message]:
    """All impressions of one hour, then all of its outcomes."""
    for impression, _ in parsed:
        yield "IMPRESSION", impression
    for _, outcome in parsed:
        if outcome is not None:
            yield "OUTCOME", outcome


def replay(
    rows: Iterable[Mapping[str, object]], rejects: RejectCounts
) -> Iterator[Message]:
    by_hour: dict[int, list[ParsedRow]] = {}
    for row in rows:
        parsed = parse_row(row, rejects)
        if parsed is not None:
            by_hour.setdefault(parsed[0].hour_idx, []).append(parsed)
    for hour in sorted(by_hour):
        yield from hour_messages(by_hour[hour])
