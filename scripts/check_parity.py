"""Compare Spark features with the Python reference. Exits nonzero on a mismatch.

dev:  every impression is compared by id.
full: every publisher-hour is compared, and Spark features must be constant
      within it. IDs are also checked one to one against the input.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Iterator
from dataclasses import asdict
from pathlib import Path

import duckdb

from ctr_pipeline.engine import PublisherFeatureEngine
from ctr_pipeline.replay import ParsedRow, RejectCounts, hour_messages, parse_row

ROOT = Path(__file__).resolve().parents[1]
PROCESSED = ROOT / "data/processed"
TOLERANCE = 1e-9
COLUMNS = ("id", "click", "hour", "site_id", "app_id")


def input_files(dataset: str) -> list[str]:
    """Input files in chronological order (one per day for the full data set)."""
    if dataset == "dev":
        return [str(PROCESSED / "dev_slice.parquet")]
    return [str(p) for p in sorted((PROCESSED / "parquet").glob("day=*/*.parquet"))]


def input_hours(con, dataset: str, rejects: RejectCounts) -> Iterator[list[ParsedRow]]:
    by_day: dict[str, list[str]] = {}
    for path in input_files(dataset):
        by_day.setdefault(str(Path(path).parent), []).append(path)
    for paths in by_day.values():
        cursor = con.cursor()
        cursor.execute(
            f"SELECT {', '.join(COLUMNS)} FROM read_parquet({paths}) ORDER BY hour"
        )
        current: list[ParsedRow] = []
        while batch := cursor.fetchmany(50_000):
            for values in batch:
                parsed = parse_row(dict(zip(COLUMNS, values, strict=True)), rejects)
                if parsed is None:
                    continue
                if current and parsed[0].hour_idx != current[0][0].hour_idx:
                    yield current
                    current = []
                current.append(parsed)
        if current:
            yield current


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", choices=("dev", "full"))
    dataset = parser.parse_args().dataset
    started = time.time()

    con = duckdb.connect()
    spark_files = f"read_parquet('{ROOT}/data/features/{dataset}/*/*.parquet')"
    source = f"read_parquet({input_files(dataset)})"

    def one(sql: str) -> int:
        return con.execute(sql).fetchone()[0]

    result = {
        "dataset": dataset,
        "tolerance": TOLERANCE,
        "input_rows": one(f"SELECT count(*) FROM {source}"),
        "spark_rows": one(f"SELECT count(*) FROM {spark_files}"),
        "spark_distinct_ids": one(f"SELECT count(DISTINCT id) FROM {spark_files}"),
        "ids_missing_from_spark": one(
            f"SELECT count(*) FROM (SELECT id FROM {source}) i "
            f"ANTI JOIN (SELECT id FROM {spark_files}) s USING (id)"
        ),
        "ids_only_in_spark": one(
            f"SELECT count(*) FROM (SELECT id FROM {spark_files}) s "
            f"ANTI JOIN (SELECT id FROM {source}) i USING (id)"
        ),
    }

    con.execute(
        "CREATE TEMP TABLE spark_hours AS SELECT hour_idx, publisher_key, "
        "count(*) AS rows, min(pub_imps_24h_v1) AS n_min, "
        "max(pub_imps_24h_v1) AS n_max, min(pub_ctr_24h_v1) AS ctr_min, "
        f"max(pub_ctr_24h_v1) AS ctr_max FROM {spark_files} GROUP BY ALL"
    )
    by_id = {}
    if dataset == "dev":
        by_id = {
            r[0]: r[1:]
            for r in con.execute(
                "SELECT id, publisher_key, hour_idx, pub_imps_24h_v1, pub_ctr_24h_v1 "
                f"FROM {spark_files}"
            ).fetchall()
        }

    engine = PublisherFeatureEngine()
    rejects = RejectCounts()
    mismatches: dict[str, int] = dict.fromkeys(
        ["key_hours", "rows_per_key_hour", "count", "ctr", "by_id"], 0
    )
    key_hours = compared_ids = 0
    max_ctr_diff = 0.0

    for parsed in input_hours(con, dataset, rejects):
        hour = parsed[0][0].hour_idx
        keys = {impression.id: impression.publisher_key for impression, _ in parsed}
        reference: dict[str, list] = {}
        for output in engine.process(hour_messages(parsed)):
            key = keys[output.id]
            value = (output.pub_imps_24h_v1, output.pub_ctr_24h_v1)
            entry = reference.setdefault(key, [value, 0])
            assert entry[0] == value, "reference varies within a publisher-hour"
            entry[1] += 1
            if dataset == "dev":
                compared_ids += 1
                other = by_id.pop(output.id, None)
                if (
                    other is None
                    or other[:3] != (key, hour, value[0])
                    or abs(other[3] - value[1]) > TOLERANCE
                ):
                    mismatches["by_id"] += 1

        spark = {
            r[0]: r[1:]
            for r in con.execute(
                "SELECT publisher_key, rows, n_min, n_max, ctr_min, ctr_max "
                "FROM spark_hours WHERE hour_idx = ?",
                [hour],
            ).fetchall()
        }
        key_hours += len(reference)
        mismatches["key_hours"] += len(reference.keys() ^ spark.keys())
        for key in reference.keys() & spark.keys():
            (n, ctr), count = reference[key]
            rows, n_min, n_max, ctr_min, ctr_max = spark[key]
            diff = max(abs(ctr - ctr_min), abs(ctr - ctr_max))
            max_ctr_diff = max(max_ctr_diff, diff)
            mismatches["rows_per_key_hour"] += rows != count
            mismatches["count"] += n_min != n or n_max != n
            mismatches["ctr"] += diff > TOLERANCE

    mismatches["by_id"] += len(by_id)
    spark_key_hours = one("SELECT count(*) FROM spark_hours")
    metrics = engine.metrics
    result |= {
        "reference_key_hours": key_hours,
        "spark_key_hours": spark_key_hours,
        "ids_compared_one_by_one": compared_ids,
        "max_ctr_difference": max_ctr_diff,
        "mismatches": mismatches,
        "reference_rejects": asdict(rejects),
        "reference_duplicates": metrics.duplicate,
        "reference_late_outcomes": metrics.late_outcome,
        "reference_features": metrics.features_emitted,
    }
    result["passed"] = (
        not any(mismatches.values())
        and not any(asdict(rejects).values())
        and metrics.duplicate == metrics.late_outcome == metrics.rejected == 0
        and result["input_rows"]
        == result["spark_rows"]
        == result["spark_distinct_ids"]
        == metrics.features_emitted
        and result["ids_missing_from_spark"] == result["ids_only_in_spark"] == 0
        and key_hours == spark_key_hours
    )
    result["seconds"] = round(time.time() - started)

    report = ROOT / f"docs/m3_parity_{dataset}.json"
    report.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
