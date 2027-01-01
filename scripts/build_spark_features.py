"""Build publisher features with Spark: the full data set, or the dev slice."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from ctr_pipeline.config import FeatureConfig
from ctr_pipeline.spark_features import build_features, get_spark, reject_counts

ROOT = Path(__file__).resolve().parents[1]
SOURCES = {
    "full": (ROOT / "data/processed/parquet", ROOT / "data/features/full"),
    "dev": (ROOT / "data/processed/dev_slice.parquet", ROOT / "data/features/dev"),
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", choices=SOURCES)
    source, target = SOURCES[parser.parse_args().dataset]

    started = time.time()
    spark = get_spark(driver_memory="8g", shuffle_partitions=200)
    rows = spark.read.parquet(str(source)).select(
        "id", "click", "hour", "site_id", "app_id"
    )
    rejects = reject_counts(rows)
    features = build_features(rows, FeatureConfig())
    features.write.mode("overwrite").partitionBy("day").parquet(str(target))
    spark.stop()

    seconds = round(time.time() - started)
    print(json.dumps({"rejects": rejects, "seconds": seconds, "output": str(target)}))


if __name__ == "__main__":
    main()
