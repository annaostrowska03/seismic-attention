"""Bluesky feature table: one row per earthquake of the study period (docs/bluesky_features.md).

Run (stack running; posts from scripts/spark_bsky_preprocess.py, USGS history from scripts/load_history.py):
    docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bsky_features.py

Reads   /curated/bsky/posts (in-period posts) and /history/usgs_history (earthquakes; latest version of
        every id, the same earthquakes as seismic.coverage_labels)
Writes  /curated/bsky/quake_features (Parquet) + external Hive table seismic.bsky_quake_features,
        data/processed/bsky_features_summary.json (control numbers, also printed as "SUMMARY {...}")
Options: --output file:///opt/app/data/processed/bsky/quake_features --no-hive   (local copy)
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/app/src")
from seismic_attention.bot_filter.history import verdict_history  # noqa: E402
from seismic_attention.bsky_features.places import place_regex, place_terms  # noqa: E402
from seismic_attention.bsky_features.quake_features import quake_features  # noqa: E402
from seismic_attention.config import PERIOD_END, PERIOD_START  # noqa: E402

POSTS = "hdfs://namenode:9000/curated/bsky/posts"
USGS = "hdfs://namenode:9000/history/usgs_history"
LABELS = "hdfs://namenode:9000/curated/coverage_labels"
OUTPUT = "/curated/bsky/quake_features"
TABLE = "seismic.bsky_quake_features"
SUMMARY = "/opt/app/data/processed/bsky_features_summary.json"
POST_COLUMNS = ["uri", "did", "text", "t_event", "indexed_ts", "in_period", "unrelated_candidate"]


def period_quakes(usgs):
    """Earthquakes with T0 in the study period, the latest version (``updated``) of every id."""
    latest = Window.partitionBy("id").orderBy(F.col("updated").desc_nulls_last())
    return (
        usgs.where((F.col("type") == "earthquake")
                   & (F.col("time") >= F.lit(PERIOD_START).cast("timestamp"))
                   & (F.col("time") < F.lit(PERIOD_END).cast("timestamp")))
        .withColumn("_rank", F.row_number().over(latest))
        .where("_rank = 1")
        .drop("_rank")
    )


def with_place_terms(spark, quakes):
    """Adds place_terms and place_regex, computed on the driver (about 15,000 earthquakes)."""
    rows = []
    for r in quakes.select("id", "place", "latitude", "longitude").collect():
        terms = place_terms(r["place"], r["latitude"], r["longitude"])
        rows.append((r["id"], terms, place_regex(terms)))
    names = spark.createDataFrame(rows, "id string, place_terms array<string>, place_regex string")
    return quakes.select("id", "time").join(names, "id")


def summary(spark, features, seconds, labels_path):
    totals = features.agg(
        F.count(F.lit(1)).alias("earthquakes"),
        F.sum(F.col("window_complete").cast("int")).alias("window_complete"),
        F.sum((F.col("t15_posts") > 0).cast("int")).alias("with_t15_posts"),
        F.sum((F.col("t15_posts_place") > 0).cast("int")).alias("with_t15_posts_place"),
        F.sum((F.size("place_terms") > 0).cast("int")).alias("with_place_terms"),
        F.sum("t15_posts_all").alias("sum_t15_posts_all"),
        F.sum("t15_posts").alias("sum_t15_posts"),
        F.max("t15_posts").alias("max_t15_posts"),
        F.expr("percentile_approx(t0_base_per_min, 0.5)").alias("median_t0_base_per_min"),
        F.expr("percentile_approx(t15_posts, 0.5)").alias("median_t15_posts"),
        F.expr("percentile_approx(t15_posts, 0.99)").alias("p99_t15_posts"),
    ).first().asDict()
    top = (
        features.orderBy(F.col("t15_posts").desc(), "id").limit(10)
        .select("id", F.date_format("t0", "yyyy-MM-dd HH:mm").alias("t0"), "t15_posts_all", "t15_posts",
                "t15_posts_place", F.round("t15_lift", 1).alias("t15_lift"))
        .collect()
    )
    result = {k: (round(v, 4) if isinstance(v, float) else v) for k, v in totals.items()}
    result["top_t15_posts"] = [r.asDict() for r in top]
    try:
        label_ids = spark.read.parquet(labels_path).select("id")
        result["ids_missing_in_coverage_labels"] = features.join(label_ids, "id", "left_anti").count()
        result["coverage_label_ids_missing_here"] = label_ids.join(features, "id", "left_anti").count()
    except Exception as error:  # the label table is not needed for the features
        result["coverage_labels"] = f"not read: {type(error).__name__}"
    result["seconds"] = round(seconds, 1)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--posts", default=POSTS)
    parser.add_argument("--usgs", default=USGS)
    parser.add_argument("--labels", default=LABELS, help="only to check that the ids match")
    parser.add_argument("--output", default=OUTPUT)
    parser.add_argument("--summary-file", default=SUMMARY)
    parser.add_argument("--no-hive", action="store_true", help="do not (re)create the Hive table")
    args = parser.parse_args()

    builder = SparkSession.builder.appName("bsky-quake-features").config("spark.sql.session.timeZone", "UTC")
    spark = (builder if args.no_hive else builder.enableHiveSupport()).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()

    posts = spark.read.parquet(args.posts).select(*POST_COLUMNS).where("in_period")
    verdicts = verdict_history(posts)
    quakes = with_place_terms(spark, period_quakes(spark.read.parquet(args.usgs)))
    features = quake_features(posts, quakes, verdicts)
    features.coalesce(1).write.mode("overwrite").parquet(args.output)

    saved = spark.read.parquet(args.output)
    if not args.no_hive:
        columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in saved.schema)
        spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
        spark.sql(f"CREATE EXTERNAL TABLE {TABLE} ({columns}) STORED AS PARQUET LOCATION '{args.output}' "
                  "TBLPROPERTIES ('comment' = 'Bluesky features per earthquake, docs/bluesky_features.md')")
        saved = spark.table(TABLE)

    result = summary(spark, saved, time.time() - started, args.labels)
    result["output"] = args.output
    result["hive_table"] = None if args.no_hive else TABLE
    Path(args.summary_file).parent.mkdir(parents=True, exist_ok=True)
    Path(args.summary_file).write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    print("SUMMARY " + json.dumps(result, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
