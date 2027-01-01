from __future__ import annotations

import pytest

from ctr_pipeline.time import HourParseError, hour_idx, parse_hour


def test_hour_idx_avazu_example() -> None:
    assert parse_hour("14102100") == "14102100"
    a = hour_idx("14102100")
    b = hour_idx("14102101")
    assert b - a == 1


def test_parse_hour_rejects_bad() -> None:
    with pytest.raises(ValueError):
        parse_hour("141021")


@pytest.mark.parametrize("bad", ["", "abcdefgh", "14102124", "14139900", "1410210 "])
def test_every_invalid_hour_raises_the_same_error(bad: str) -> None:
    with pytest.raises(HourParseError):
        hour_idx(bad)
