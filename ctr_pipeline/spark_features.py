"""Batch version of the publisher features. Behavior follows docs/time_policy.md."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ctr_pipeline.config import FeatureConfig
from ctr_pipeline.publisher import IN_APP_SITE_ID, MISSING_PUBLISHER_KEY

# Spark 4.3 needs Java 17, 21 or 25. Used only when JAVA_HOME is not already set.
_HOMEBREW_JDK = Path("/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home")


def get_spark(
    app_name: str = "ctr-features",
    *,
    driver_memory: str = "2g",
    shuffle_partitions: int = 4,
) -> SparkSession:
    if "JAVA_HOME" not in os.environ and _HOMEBREW_JDK.is_dir():
        os.environ["JAVA_HOME"] = str(_HOMEBREW_JDK)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def _stripped(column: str) -> Column:
    value = F.coalesce(F.col(column), F.lit(""))
    return F.regexp_replace(value, r"^\s+|\s+$", "")


def _publisher_key() -> Column:
    site, app = _stripped("site_id"), _stripped("app_id")
    missing = F.lit(MISSING_PUBLISHER_KEY)
    return (
        F.when(site == "", missing)
        .when((site == IN_APP_SITE_ID) & (app == ""), missing)
        .when(site == IN_APP_SITE_ID, F.concat(F.lit("app:"), app))
        .otherwise(F.concat(F.lit("site:"), site))
    )


def _prepare(rows: DataFrame) -> DataFrame:
    """Add parsed columns and validity flags to raw (id, click, hour, ...) rows."""
    hour = F.col("hour").cast("string")
    timestamp = F.when(
        hour.rlike(r"\A[0-9]{8}\z"),
        F.try_to_timestamp(hour, F.lit("yyMMddHH")),
    )
    click = F.col("click").cast("string")
    return rows.select(
        F.col("id").cast("string").alias("id"),
        hour.alias("hour"),
        F.floor(timestamp.cast("long") / 3600).alias("hour_idx"),
        _publisher_key().alias("publisher_key"),
        F.when(click.isin("0", "1"), click.cast("int")).alias("click"),
        (_stripped("id") != "").alias("has_id"),
        F.monotonically_increasing_id().alias("_seq"),
    )


def reject_counts(rows: DataFrame) -> dict[str, int]:
    prepared = _prepare(rows)
    has_id, has_hour = F.col("has_id"), F.col("hour_idx").isNotNull()
    counts = prepared.agg(
        F.count_if(~has_id).alias("missing_id"),
        F.count_if(has_id & ~has_hour).alias("bad_hour"),
        F.count_if(has_id & has_hour & F.col("click").isNull()).alias("bad_click"),
    ).first()
    return counts.asDict()


def _first_per_id(frame: DataFrame) -> DataFrame:
    columns = ["hour", "hour_idx", "publisher_key", "click"]
    return (
        frame.groupBy("id")
        .agg(F.min_by(F.struct(*columns), F.struct("hour_idx", "_seq")).alias("first"))
        .select("id", "first.*")
    )


def build_features(rows: DataFrame, config: FeatureConfig) -> DataFrame:
    valid = _prepare(rows).where(F.col("has_id") & F.col("hour_idx").isNotNull())
    impressions = _first_per_id(valid).drop("click")
    outcomes = _first_per_id(valid.where(F.col("click").isNotNull()))

    by = ["publisher_key", "hour_idx"]
    # Every hour with an impression needs a row, even with no outcomes of its own.
    empty_hours = impressions.select(
        *by, F.lit(0).alias("imps"), F.lit(0).alias("clicks")
    )
    hourly = (
        outcomes.select(*by, F.lit(1).alias("imps"), F.col("click").alias("clicks"))
        .unionByName(empty_hours)
        .groupBy(*by)
        .agg(F.sum("imps").alias("imps"), F.sum("clicks").alias("clicks"))
    )

    # A range frame counts clock hours; a row frame would stretch across gaps.
    window = (
        Window.partitionBy("publisher_key")
        .orderBy("hour_idx")
        .rangeBetween(-config.window_hours, -1)
    )
    n = F.coalesce(F.sum("imps").over(window), F.lit(0))
    c = F.coalesce(F.sum("clicks").over(window), F.lit(0))
    ctr = F.when(n == 0, F.lit(config.p0)).otherwise(
        (c + F.lit(config.alpha) * F.lit(config.p0)) / (n + F.lit(config.alpha))
    )
    features = hourly.select(
        *by, n.alias("pub_imps_24h_v1"), ctr.alias("pub_ctr_24h_v1")
    )

    return impressions.join(features, by).select(
        "id",
        "hour",
        F.substring("hour", 1, 6).alias("day"),
        "hour_idx",
        "publisher_key",
        "pub_imps_24h_v1",
        "pub_ctr_24h_v1",
        F.lit(config.feature_version).alias("feature_version"),
    )
