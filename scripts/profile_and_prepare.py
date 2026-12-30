"""Stream Avazu train.gz: profile, write day-partitioned Parquet, build dev slice."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

RAW_GZ = Path("data/raw/train.gz")
PARQUET_DIR = Path("data/processed/parquet")
DEV_SLICE_PATH = Path("data/processed/dev_slice.parquet")
PROFILE_JSON = Path("docs/data_profile.json")
PROFILE_MD = Path("docs/data_profile.md")

# Oct 22–24 2014 (YYMMDD); dev rows also pass hash(id) % 100 == 0 (~1%).
DEV_DAYS = ("141022", "141023", "141024")
DEV_HASH_MOD = 100
DEV_HASH_REM = 0
DEV_FILTER = (
    f"CAST('0x' || substr(md5(id), 1, 8) AS BIGINT) % {DEV_HASH_MOD} = {DEV_HASH_REM}"
)

# Avazu fills site_* with these on in-app rows.
PLACEHOLDER_SITE_ID = "85f751fd"

COLUMNS = [
    "id",
    "click",
    "hour",
    "C1",
    "banner_pos",
    "site_id",
    "site_domain",
    "site_category",
    "app_id",
    "app_domain",
    "app_category",
    "device_id",
    "device_ip",
    "device_model",
    "device_type",
    "device_conn_type",
    "C14",
    "C15",
    "C16",
    "C17",
    "C18",
    "C19",
    "C20",
    "C21",
]

CAT_FIELDS = [
    "C1",
    "banner_pos",
    "site_id",
    "site_domain",
    "site_category",
    "app_id",
    "app_domain",
    "app_category",
    "device_model",
    "device_type",
    "device_conn_type",
    "C14",
    "C15",
    "C16",
    "C17",
    "C18",
    "C19",
    "C20",
    "C21",
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", type=Path, default=RAW_GZ)
    parser.add_argument("--skip-parquet", action="store_true")
    parser.add_argument("--skip-dev", action="store_true")
    args = parser.parse_args()

    raw = args.raw.resolve()
    if not raw.is_file():
        raise SystemExit(f"Missing {raw}")

    root = Path(__file__).resolve().parents[1]
    parquet_dir = (root / PARQUET_DIR).resolve()
    dev_path = (root / DEV_SLICE_PATH).resolve()
    profile_json = (root / PROFILE_JSON).resolve()
    profile_md = (root / PROFILE_MD).resolve()

    con = duckdb.connect()
    con.execute("PRAGMA threads=4")

    print("Loading train.gz into DuckDB (one full scan)...")
    other_cols = ", ".join(
        f'CAST("{c}" AS VARCHAR) AS "{c}"'
        for c in COLUMNS
        if c not in ("id", "click", "hour")
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE train AS
        SELECT
            CAST(id AS VARCHAR) AS id,
            CAST(click AS INTEGER) AS click,
            CAST(hour AS VARCHAR) AS hour,
            substr(CAST(hour AS VARCHAR), 1, 6) AS day,
            {other_cols}
        FROM read_csv(
            '{raw.as_posix()}',
            header=true,
            compression='gzip',
            all_varchar=true
        )
        """
    )

    print("Profiling...")
    row_count = con.execute("SELECT count(*) FROM train").fetchone()[0]
    click_sum = con.execute("SELECT coalesce(sum(click), 0) FROM train").fetchone()[0]
    distinct_id = con.execute("SELECT count(DISTINCT id) FROM train").fetchone()[0]
    distinct_hour = con.execute("SELECT count(DISTINCT hour) FROM train").fetchone()[0]
    hour_min, hour_max = con.execute(
        "SELECT min(hour), max(hour) FROM train"
    ).fetchone()

    by_hour = con.execute(
        """
        SELECT hour, count(*) AS n, sum(click) AS clicks,
               round(sum(click) * 1.0 / count(*), 6) AS ctr
        FROM train
        GROUP BY hour
        ORDER BY hour
        """
    ).fetchall()

    by_day = con.execute(
        """
        SELECT day, count(*) AS n, sum(click) AS clicks,
               round(sum(click) * 1.0 / count(*), 6) AS ctr
        FROM train
        GROUP BY day
        ORDER BY day
        """
    ).fetchall()

    missing = {}
    for col in dict.fromkeys(["id", "click", "hour", "site_category", *CAT_FIELDS]):
        row = con.execute(
            f"""
            SELECT
                sum(CASE WHEN "{col}" IS NULL THEN 1 ELSE 0 END),
                sum(CASE WHEN trim(cast("{col}" AS VARCHAR)) = '' THEN 1 ELSE 0 END)
            FROM train
            """
        ).fetchone()
        missing[col] = {"nulls": row[0], "empty_string": row[1]}

    cardinality = {}
    for col in CAT_FIELDS:
        cardinality[col] = con.execute(
            f'SELECT count(DISTINCT "{col}") FROM train'
        ).fetchone()[0]

    site_cat = con.execute(
        f"""
        SELECT site_category, count(*) AS n,
               round(100.0 * count(*) / {row_count}, 4) AS pct_rows,
               sum(click) AS clicks,
               round(sum(click) * 1.0 / count(*), 6) AS ctr
        FROM train
        GROUP BY site_category
        ORDER BY n DESC
        """
    ).fetchall()

    in_app = con.execute(
        f"""
        SELECT site_category, count(*) AS n
        FROM train
        WHERE site_id = '{PLACEHOLDER_SITE_ID}'
        GROUP BY site_category
        ORDER BY n DESC
        """
    ).fetchall()

    split_days = {
        "warmup": ("141021",),
        "train": ("141022", "141023", "141024", "141025", "141026", "141027"),
        "validation": ("141028",),
        "test": ("141029", "141030"),
    }
    split_counts = {}
    for name, days in split_days.items():
        in_list = ", ".join(f"'{d}'" for d in days)
        r = con.execute(
            f"""
            SELECT count(*), coalesce(sum(click), 0)
            FROM train WHERE day IN ({in_list})
            """
        ).fetchone()
        split_counts[name] = {"rows": r[0], "clicks": r[1]}

    profile = {
        "row_count": row_count,
        "distinct_id": distinct_id,
        "id_unique": distinct_id == row_count,
        "distinct_hour": distinct_hour,
        "hour_min": hour_min,
        "hour_max": hour_max,
        "overall_ctr": round(click_sum / row_count, 6) if row_count else None,
        "by_day": [
            {"day": d, "rows": n, "clicks": int(c), "ctr": float(ctr)}
            for d, n, c, ctr in by_day
        ],
        "by_hour_sample": [
            {"hour": h, "rows": n, "clicks": int(c), "ctr": float(ctr)}
            for h, n, c, ctr in by_hour[:5]
        ],
        "by_hour_tail": [
            {"hour": h, "rows": n, "clicks": int(c), "ctr": float(ctr)}
            for h, n, c, ctr in by_hour[-5:]
        ],
        "missing": missing,
        "cardinality": cardinality,
        "site_category_top": [
            {
                "site_category": sc,
                "rows": n,
                "pct_rows": float(pct),
                "clicks": int(c),
                "ctr": float(ctr),
            }
            for sc, n, pct, c, ctr in site_cat[:15]
        ],
        "site_category_count": len(site_cat),
        "split_counts": split_counts,
        "in_app_placeholder": {
            "site_id": PLACEHOLDER_SITE_ID,
            "by_site_category": [
                {
                    "site_category": sc,
                    "rows": n,
                    "pct_of_all_rows": round(100 * n / row_count, 2),
                }
                for sc, n in in_app
            ],
        },
        "dev_slice": {
            "days": list(DEV_DAYS),
            "hash": f"int(md5(id)[:8], 16) % {DEV_HASH_MOD} == {DEV_HASH_REM}",
        },
    }

    profile_json.parent.mkdir(parents=True, exist_ok=True)

    if not args.skip_parquet:
        print("Writing day-partitioned Parquet...")
        parquet_dir.mkdir(parents=True, exist_ok=True)
        feature_cols = ", ".join(
            f'"{c}"' for c in COLUMNS if c not in ("id", "click", "hour")
        )
        con.execute(
            f"""
            COPY (
                SELECT id, click, hour, day, {feature_cols}
                FROM train
            )
            TO '{parquet_dir.as_posix()}'
            (FORMAT PARQUET, PARTITION_BY (day), OVERWRITE_OR_IGNORE);
            """
        )
        print(f"Parquet written under {parquet_dir}")

    if not args.skip_dev:
        print("Building dev slice...")
        dev_path.parent.mkdir(parents=True, exist_ok=True)
        in_days = ", ".join(f"'{d}'" for d in DEV_DAYS)
        dev_rows = con.execute(
            f"""
            SELECT count(*) FROM train
            WHERE day IN ({in_days})
              AND {DEV_FILTER}
            """
        ).fetchone()[0]
        con.execute(
            f"""
            COPY (
                SELECT * FROM train
                WHERE day IN ({in_days})
                  AND {DEV_FILTER}
            )
            TO '{dev_path.as_posix()}'
            (FORMAT PARQUET);
            """
        )
        profile["dev_slice"]["rows"] = dev_rows
        print(f"Dev slice: {dev_rows:,} rows -> {dev_path}")

    profile_json.write_text(json.dumps(profile, indent=2) + "\n")
    write_markdown(profile, profile_md, site_cat)

    print("Done.")
    print(
        f"Rows: {row_count:,} | Hours: {distinct_hour} | ID unique: {profile['id_unique']}"
    )
    print(f"CTR: {profile['overall_ctr']:.4%}")
    con.close()


def write_markdown(profile: dict, path: Path, site_cat: list) -> None:
    lines = [
        "# Avazu `train` data profile",
        "",
        "Generated by `scripts/profile_and_prepare.py`. Raw file: `data/raw/train.gz` (not in git).",
        "",
        "## Summary",
        "",
        "| Metric | Value |",
        "|--------|-------|",
        f"| Rows | {profile['row_count']:,} |",
        f"| Distinct `id` | {profile['distinct_id']:,} |",
        f"| `id` unique | **{profile['id_unique']}** |",
        f"| Distinct `hour` | {profile['distinct_hour']} |",
        f"| `hour` range | `{profile['hour_min']}` … `{profile['hour_max']}` |",
        f"| Overall CTR | {profile['overall_ctr']:.4%} |",
        "",
        "## Chronological split (from [time_policy.md](time_policy.md))",
        "",
        "| Split | Rows | Clicks |",
        "|-------|------|--------|",
    ]
    for name, stats in profile["split_counts"].items():
        lines.append(f"| {name} | {stats['rows']:,} | {stats['clicks']:,} |")

    lines.extend(
        [
            "",
            "## Rows by day",
            "",
            "| Day (YYMMDD) | Rows | CTR |",
            "|--------------|------|-----|",
        ]
    )
    for d in profile["by_day"]:
        lines.append(f"| {d['day']} | {d['rows']:,} | {d['ctr']:.4%} |")

    lines.extend(
        [
            "",
            "## `site_category` distribution",
            "",
            f"Distinct values: **{profile['site_category_count']}**.",
            "",
            "| `site_category` | Rows | % of data | CTR |",
            "|-----------------|------|-----------|-----|",
        ]
    )
    for row in profile["site_category_top"]:
        lines.append(
            f"| `{row['site_category']}` | {row['rows']:,} | {row['pct_rows']:.2f}% | {row['ctr']:.4%} |"
        )

    dominant = site_cat[0][0] if site_cat else None
    dom_pct = float(site_cat[0][2]) if site_cat else 0
    lines.extend(
        [
            "",
            "## In-app placeholder",
            "",
            f"Rows with `site_id` = `{profile['in_app_placeholder']['site_id']}` "
            + "are in-app impressions, so their site fields are filler.",
            "",
            "| `site_category` on in-app rows | Rows | % of all data |",
            "|--------------------------------|------|---------------|",
            *[
                f"| `{r['site_category']}` | {r['rows']:,} | {r['pct_of_all_rows']:.2f}% |"
                for r in profile["in_app_placeholder"]["by_site_category"]
            ],
            "",
            "## Cardinality (selected categoricals)",
            "",
            "| Field | Distinct |",
            "|-------|----------|",
        ]
    )
    for col in [
        "site_category",
        "site_id",
        "app_category",
        "banner_pos",
        "device_type",
    ]:
        if col in profile["cardinality"]:
            lines.append(f"| `{col}` | {profile['cardinality'][col]:,} |")

    lines.extend(
        [
            "",
            "## Missing / empty",
            "",
            "| Field | Nulls | Empty string |",
            "|-------|-------|--------------|",
        ]
    )
    for col in ["id", "hour", "click", "site_category"]:
        m = profile["missing"][col]
        lines.append(f"| `{col}` | {m['nulls']:,} | {m['empty_string']:,} |")

    lines.extend(
        [
            "",
            "## Model fields (v1 baseline)",
            "",
            "Context: `hour`, `banner_pos`, `site_category`, `app_category`, `device_type`, `device_conn_type`.",
            "",
            "Engineered entity: `publisher_key`, see [time_policy.md](time_policy.md) (prior-24h counts and smoothed CTR).",
            "",
            "## Dev slice",
            "",
            f"- Days: {', '.join(profile['dev_slice']['days'])}",
            f"- Subsample: `{profile['dev_slice']['hash']}`",
        ]
    )
    if "rows" in profile["dev_slice"]:
        lines.append(
            f"- Rows written: **{profile['dev_slice']['rows']:,}** → `data/processed/dev_slice.parquet`"
        )

    if dominant and dom_pct > 50:
        lines.extend(
            [
                "",
                f"> **Note:** `{dominant}` accounts for {dom_pct:.1f}% of rows. Review whether a combined key is needed.",
            ]
        )

    path.write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
