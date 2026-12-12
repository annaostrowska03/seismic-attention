"""Small CSV files behind the Bluesky figures of the MS3 report (drawn by scripts/bsky_report_figures.py).

Run (stack running, after scripts/spark_bsky_features.py):
    docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bsky_figure_data.py

Uses the definitions of the feature table (docs/bluesky_features.md): a human post is a post whose
author is not a bot at the start of the post's day and that has no exclusion term.
Writes to data/processed/figures/bsky/:
    daily_posts.csv     day, human, bot, unrelated                  (posts per day, 2024-2025)
    quake_minutes.csv   id, minute, human, all                      (minutes -60 ... 359 after T0)
    aomori_names.csv    term, script, posts, human_posts_total      (human posts of the first 15 min)
    quakes.csv          id, t0, mag, covered, aftershock, window_complete, t15_posts, t15_lift
"""
import csv
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/app/src")
from seismic_attention.bot_filter.history import verdict_history  # noqa: E402
from seismic_attention.bsky_features.places import place_regex  # noqa: E402
from seismic_attention.bsky_features.quake_features import label_posts  # noqa: E402

POSTS = "hdfs://namenode:9000/curated/bsky/posts"
FEATURES = "hdfs://namenode:9000/curated/bsky/quake_features"
LABELS = "hdfs://namenode:9000/curated/coverage_labels"
OUT = Path("/opt/app/data/processed/figures/bsky")
QUAKES = {"us6000rtdt": "Aomori M7.6", "us6000qw60": "Kamchatka M8.8"}
AOMORI = "us6000rtdt"
# names people could use for the Aomori earthquake (Japanese script / Latin script)
NAMES = [("青森", "ja"), ("東北", "ja"), ("北海道", "ja"), ("岩手", "ja"), ("八戸", "ja"), ("日本", "ja"),
         ("aomori", "latin"), ("tohoku", "latin"), ("hokkaido", "latin"), ("iwate", "latin"),
         ("hachinohe", "latin"), ("japan", "latin")]


def write(name, header, rows):
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / name, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)
    print(f"{name}: {len(rows)} rows")


def main():
    spark = (SparkSession.builder.appName("bsky-figure-data")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    posts = (spark.read.parquet(POSTS).where("in_period")
             .select("uri", "did", "text", "t_event", "indexed_ts", "in_period", "unrelated_candidate"))
    labelled = label_posts(posts, verdict_history(posts)).cache()

    kind = (F.when(F.col("is_bot"), "bot")
            .when(F.coalesce(F.col("unrelated_candidate"), F.lit(False)), "unrelated").otherwise("human"))
    daily = (labelled.withColumn("kind", kind)
             .groupBy(F.to_date("t_event").alias("day"))
             .pivot("kind", ["human", "bot", "unrelated"]).count()
             .fillna(0).orderBy("day"))
    write("daily_posts.csv", ["day", "human", "bot", "unrelated"],
          [(r["day"].isoformat(), r["human"], r["bot"], r["unrelated"]) for r in daily.collect()])

    features = spark.read.parquet(FEATURES)
    t0 = features.where(F.col("id").isin(list(QUAKES))).select("id", "t0")
    minute = F.floor((F.col("t_event").cast("double") - F.col("t0").cast("double")) / 60).cast("int")
    per_minute = (
        labelled.crossJoin(F.broadcast(t0))
        .where((F.col("t_event") >= F.col("t0") - F.expr("INTERVAL 60 MINUTES"))
               & (F.col("t_event") < F.col("t0") + F.expr("INTERVAL 360 MINUTES")))
        .groupBy("id", minute.alias("minute"))
        .agg(F.count(F.when(F.col("human"), 1)).alias("human"), F.count(F.lit(1)).alias("all"))
        .orderBy("id", "minute")
    )
    write("quake_minutes.csv", ["id", "name", "minute", "human", "all"],
          [(r["id"], QUAKES[r["id"]], r["minute"], r["human"], r["all"]) for r in per_minute.collect()])

    aomori_t0 = t0.where(F.col("id") == AOMORI)
    first15 = (
        labelled.where("human").crossJoin(F.broadcast(aomori_t0))
        .where((F.col("t_event") >= F.col("t0")) & (F.col("t_event") < F.col("t0") + F.expr("INTERVAL 15 MINUTES"))
               & (F.col("indexed_ts") <= F.col("t0") + F.expr("INTERVAL 15 MINUTES")))
        .select(F.lower("text").alias("text"))
        .cache()
    )
    total = first15.count()
    # matched as in the feature table: Latin names as whole words ("japan" not in "japanese"), Japanese anywhere
    counts = first15.agg(*[F.count(F.when(F.col("text").rlike(place_regex([term])), 1)).alias(f"n{i}")
                           for i, (term, _) in enumerate(NAMES)]).first()
    write("aomori_names.csv", ["term", "script", "posts", "human_posts_total"],
          [(term, script, counts[f"n{i}"], total) for i, (term, script) in enumerate(NAMES)])
    # check: the same posts as the feature table (t15_posts, t15_posts_place)
    row = features.where(F.col("id") == AOMORI).select("t15_posts", "t15_posts_place", "place_terms").first()
    named = first15.where(F.col("text").rlike(place_regex(row["place_terms"]))).count()
    print(f"CHECK aomori: human posts {total} vs t15_posts {row['t15_posts']}; "
          f"with a feature place name {named} vs t15_posts_place {row['t15_posts_place']}")

    # aftershock: a stronger or equal earthquake within 250 km in the 48 h before (seismic_attention.labels)
    labels = spark.read.parquet(LABELS).select("id", "mag", "covered", "aftershock")
    quakes = (features.join(labels, "id").orderBy("t0")
              .select("id", F.date_format("t0", "yyyy-MM-dd HH:mm:ss").alias("t0"), "mag", "covered",
                      "aftershock", "window_complete", "t15_posts", "t15_lift"))
    columns = ["id", "t0", "mag", "covered", "aftershock", "window_complete", "t15_posts", "t15_lift"]
    write("quakes.csv", columns, [tuple(r[c] for c in columns) for r in quakes.collect()])
    spark.stop()


if __name__ == "__main__":
    main()
