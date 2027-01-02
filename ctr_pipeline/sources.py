"""Read Avazu Parquet inputs in stable chronological order."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from pathlib import Path

import duckdb

from ctr_pipeline.replay import ParsedRow, RejectCounts, parse_row

ROOT = Path(__file__).resolve().parents[1]
PROCESSED = ROOT / "data" / "processed"

BASE_COLUMNS = ("id", "click", "hour", "site_id", "app_id")
CONTEXT_COLUMNS = (
    "banner_pos",
    "site_category",
    "app_category",
    "device_type",
    "device_conn_type",
)
READ_COLUMNS = BASE_COLUMNS + CONTEXT_COLUMNS


def input_files(dataset: str) -> list[str]:
    """Paths in chronological order (one directory per day for the full dataset)."""
    if dataset == "dev":
        return [str(PROCESSED / "dev_slice.parquet")]
    return [str(p) for p in sorted((PROCESSED / "parquet").glob("day=*/*.parquet"))]


def _select_parquet(paths: list[str], columns: tuple[str, ...]) -> str:
    cols = ", ".join(columns)
    return f"SELECT {cols} FROM read_parquet({paths}) ORDER BY hour, id"


def iter_hour_batches(
    dataset: str, rejects: RejectCounts, *, columns: tuple[str, ...] = READ_COLUMNS
) -> Iterator[list[ParsedRow]]:
    """Yield parsed rows grouped by hour. Within an hour, order follows `hour, id`."""
    by_day: dict[str, list[str]] = {}
    for path in input_files(dataset):
        by_day.setdefault(str(Path(path).parent), []).append(path)
    con = duckdb.connect()
    try:
        for paths in by_day.values():
            cursor = con.cursor()
            cursor.execute(_select_parquet(paths, columns))
            current: list[ParsedRow] = []
            while batch := cursor.fetchmany(50_000):
                for values in batch:
                    row = dict(zip(columns, values, strict=True))
                    parsed = parse_row(row, rejects)
                    if parsed is None:
                        continue
                    if (
                        current
                        and parsed.impression.hour_idx != current[0].impression.hour_idx
                    ):
                        yield current
                        current = []
                    current.append(parsed)
            if current:
                yield current
    finally:
        con.close()


def iter_rows(
    rows: list[Mapping[str, object]], rejects: RejectCounts
) -> Iterator[list[ParsedRow]]:
    """Parse fixture rows and yield hour batches sorted by hour, id."""
    parsed_rows: list[ParsedRow] = []
    for row in rows:
        parsed = parse_row(row, rejects)
        if parsed is not None:
            parsed_rows.append(parsed)
    parsed_rows.sort(key=lambda r: (r.impression.hour_idx, r.impression.id))
    current: list[ParsedRow] = []
    for parsed in parsed_rows:
        if current and parsed.impression.hour_idx != current[0].impression.hour_idx:
            yield current
            current = []
        current.append(parsed)
    if current:
        yield current
