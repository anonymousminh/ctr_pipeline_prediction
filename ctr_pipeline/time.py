from __future__ import annotations

import re
from datetime import UTC, datetime

_EIGHT_DIGITS = re.compile(r"[0-9]{8}")


class HourParseError(ValueError):
    pass


def parse_hour(yymmddhh: str) -> str:
    if not yymmddhh or not _EIGHT_DIGITS.fullmatch(yymmddhh):
        raise HourParseError(f"invalid hour {yymmddhh!r}")
    try:
        datetime.strptime(yymmddhh, "%y%m%d%H")
    except ValueError as exc:
        raise HourParseError(f"invalid hour {yymmddhh!r}") from exc
    return yymmddhh


def hour_idx(yymmddhh: str) -> int:
    """Whole hours since Unix epoch, UTC (Avazu `hour` field)."""
    s = parse_hour(yymmddhh)
    dt = datetime.strptime(s, "%y%m%d%H").replace(tzinfo=UTC)
    return int(dt.timestamp() // 3600)
