"""Export causal minute series, USGS catalog and place evidence for burst experiments."""
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
import spark_burst_data as data
from seismic_attention.bsky_features.quake_features import label_posts
from spark_bsky_features import period_quakes, with_place_terms

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data/processed/eval/burst_detection/inputs"
USGS = "hdfs://namenode:9000/history/usgs_history"


def place_matches(quakes, posts):
    """Sparse quake/author/minute evidence; no text or author IDs exported."""
    q = (quakes.withColumn("t0", F.col("time"))
         .withColumn("_hour", F.explode(F.sequence(
             F.floor(F.col("t0").cast("double") / 3600),
             F.floor((F.col("t0").cast("double") + 3600) / 3600))))
         .select("id", "t0", "_hour", "place_regex"))
    p = posts.where(F.col("did").isNotNull()).withColumn(
        "_hour", F.floor(F.col("t_available").cast("double") / 3600))
    return (q.join(p, "_hour")
            .where((F.col("t_event") >= F.col("t0"))
                   & (F.col("t_available") >= F.col("t0"))
                   & (F.col("t_available") < F.col("t0") + F.expr("INTERVAL 60 MINUTES"))
                   & F.coalesce(F.expr("lower(text) rlike place_regex"), F.lit(False)))
            .select("id", (F.floor(F.col("t_available").cast("double") / 60) + 1).cast("long").alias("minute_end"),
                    F.sha2("did", 256).alias("author"),
                    (~F.col("is_bot")).cast("int").alias("no_bots"),
                    F.col("human").cast("int").alias("human"))
            .dropDuplicates())


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--year", choices=(2024, 2025), type=int, required=True)
    ap.add_argument("--posts", default=data.POSTS)
    ap.add_argument("--usgs", default=USGS)
    ap.add_argument("--output", type=Path)
    args = ap.parse_args()
    start, end = "%d-01-01" % args.year, "%d-01-01" % (args.year + 1)
    out = (args.output or OUT / str(args.year)).resolve()
    out.mkdir(parents=True, exist_ok=False)
    spark = (SparkSession.builder.appName("burst-inputs-%d" % args.year)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        # Keep 2024 author history and delayed arrivals for 2025; no later
        # event cohort when exporting 2024.
        posts = data.prepare_posts(spark.read.parquet(args.posts), data.START, end).cache()
        checks = posts.agg(F.count("*").alias("n"), F.countDistinct("uri").alias("unique")).first()
        if not checks.n or checks.n != checks.unique:
            raise ValueError("Expected unique non-null URI in curated posts")
        verdicts = data.causal_verdict_history(posts)
        labelled = label_posts(posts, verdicts).cache()
        # The auxiliary 2024 audit columns are not needed in this export.
        counted = (labelled.withColumn("legacy_is_bot", F.col("is_bot"))
                   .withColumn("legacy_human", F.col("human")))
        counts = data.minute_counts(counted, start, end).select("minute", *data.SERIES).cache()
        totals = counts.agg(F.count("*").alias("minutes"),
                            *[F.sum(c).alias(c) for c in data.SERIES]).first().asDict()
        visible = data.visible_posts(labelled, start, end).cache()
        actual = visible.agg(F.count("*").alias("all"),
                             data.count_if(~F.col("is_bot"), "no_bots"),
                             data.count_if(F.col("human"), "human")).first().asDict()
        if any(totals[c] != actual[c] for c in data.SERIES):
            raise RuntimeError("Count conservation failed")
        # Previous-hour boundary events are available for assignment in 2025.
        q = period_quakes(spark.read.parquet(args.usgs)).where(
            (F.col("time") >= data.timestamp(start) - F.expr("INTERVAL 60 MINUTES"))
            & (F.col("time") < data.timestamp(end)) & (F.col("mag") >= 4.5)).cache()
        catalog = q.select("id", F.col("time").cast("double").alias("t0_seconds"), "mag").orderBy("t0_seconds", "id")
        # with_place_terms returns id,time,place_terms,place_regex using existing project matching.
        terms = with_place_terms(spark, q)
        # Empty/no-term regex must never match everything.
        terms = terms.where((F.size("place_terms") > 0) & F.col("place_regex").isNotNull()
                            & (F.length("place_regex") > 0))
        data.write_csv(counts, out / "minute_counts")
        data.write_csv(catalog, out / "quakes")
        data.write_csv(place_matches(terms, visible), out / "place_matches")
        summary = {"year": args.year, "totals": totals, "post_source": args.posts,
                   "quake_source": args.usgs, "catalog_rows": q.count(),
                   "availability": "max(t_event,indexed_ts)", "causal_event_day_verdict": True}
        (out / "manifest.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
