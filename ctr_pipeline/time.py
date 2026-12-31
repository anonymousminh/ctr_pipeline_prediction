from __future__ import annotations

from datetime import UTC, datetime


class HourParseError(ValueError):
    pass


def parse_hour(yymmddhh: str) -> str:
    if not yymmddhh or len(yymmddhh) != 8 or not yymmddhh.isdigit():
        raise HourParseError(f"invalid hour {yymmddhh!r}")
    return yymmddhh


def hour_idx(yymmddhh: str) -> int:
    """Whole hours since Unix epoch, UTC (Avazu `hour` field)."""
    s = parse_hour(yymmddhh)
    dt = datetime.strptime(s, "%y%m%d%H").replace(tzinfo=UTC)
    return int(dt.timestamp() // 3600)
