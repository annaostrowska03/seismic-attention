"""Prepare 2024 Bluesky availability-minute counts and a retrospective leakage audit.

Reads the existing *deduplicated* curated posts (not the quake/model table).
Does not modify Hive, HDFS, bot-filter rules, or replay. Spark 3.5 / Python 3.8.
"""
import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from seismic_attention.bot_filter import rules
from seismic_attention.bot_filter.history import verdict_history
from seismic_attention.bsky_features.quake_features import label_posts

START, END = "2024-01-01", "2025-01-01"
POSTS = "hdfs://namenode:9000/curated/bsky/posts"
OUT = ROOT / "data/processed/eval/burst_detection/2024"
SERIES = ("all", "no_bots", "human")
POST_COLUMNS = ("uri", "did", "text", "t_event", "indexed_ts", "in_period",
                "unrelated_candidate", "is_clean")
STAT_COLUMNS = ("n_posts", "active_days", "n_empty", "n_long", "n_long_repeated")


def timestamp(value):
    return F.to_timestamp(F.lit(value))


def prepare_posts(posts, start=START, end=END):
    """2024 event-time cohort; null index time is not evidence of availability."""
    return (
        posts.where(F.col("in_period") & (F.col("t_event") >= timestamp(start))
                    & (F.col("t_event") < timestamp(end)))
        .select(*POST_COLUMNS)
        .withColumn("t_available", F.when(F.col("indexed_ts").isNotNull(),
                                        F.greatest("t_event", "indexed_ts")))
        .withColumn("event_day", F.to_date("t_event"))
        .withColumn("available_day", F.to_date("t_available"))
    )


def causal_verdict_history(posts):
    """Daily verdicts *as of the event day's midnight*, using only known posts.

    Same rule inputs as rules.author_table, including distinct ORIGINAL event
    days and normalized text prefixes. A post contributes from its availability
    day onward, but never changes the snapshot used by an earlier day.
    Compute all snapshots in one set of Spark aggregations, not 366 rescans.
    """
    requested = (posts.where(F.col("did").isNotNull())
                 .select("did", F.col("event_day").alias("day")).distinct())
    p = (posts.where(F.col("did").isNotNull() & F.col("available_day").isNotNull())
         .select("did", "event_day", F.col("available_day").alias("day"),
                 rules.normalized_text(F.col("text")).alias("norm"))
         .withColumn("is_long", F.length("norm") >= rules.TEMPLATE_MIN_CHARS))

    daily = p.groupBy("did", "day").agg(
        F.count("*").alias("day_posts"),
        F.sum(F.when(F.length("norm") == 0, 1).otherwise(0)).alias("day_empty"),
        F.sum(F.when(F.col("is_long"), 1).otherwise(0)).alias("day_long"),
    )
    # Each original event date becomes a known active date only once: when
    # its first post is available. Counting availability days instead would
    # silently change the existing volume rule.
    active = (p.groupBy("did", "event_day").agg(F.min("day").alias("day"))
              .groupBy("did", "day").agg(F.count("*").alias("new_active_days")))
    per_prefix = Window.partitionBy("did", "prefix").orderBy("day").rowsBetween(
        Window.unboundedPreceding, 0)
    prefix = (p.where("is_long")
              .groupBy("did", "day", F.substring("norm", 1, rules.TEMPLATE_PREFIX_CHARS).alias("prefix"))
              .agg(F.count("*").alias("k"))
              .withColumn("upto", F.sum("k").over(per_prefix)))

    def repeated(c):
        return F.when(c >= 2, c).otherwise(F.lit(0))

    repeats = (prefix.withColumn("added", repeated(F.col("upto"))
                                 - repeated(F.col("upto") - F.col("k")))
               .groupBy("did", "day").agg(F.sum("added").alias("day_repeated")))

    timeline = requested.unionByName(daily.select("did", "day")).distinct()
    timeline = (timeline.join(daily, ["did", "day"], "left")
                .join(active, ["did", "day"], "left")
                .join(repeats, ["did", "day"], "left"))
    before = Window.partitionBy("did").orderBy("day").rowsBetween(Window.unboundedPreceding, -1)

    def known(column):
        return F.coalesce(F.sum(column).over(before), F.lit(0)).cast("long")

    stats = timeline.select(
        "did", "day", known("day_posts").alias("n_posts"),
        known("new_active_days").alias("active_days"),
        known("day_empty").alias("n_empty"), known("day_long").alias("n_long"),
        known("day_repeated").alias("n_long_repeated"),
    ).join(requested, ["did", "day"], "inner")
    return rules.add_verdicts(stats)


def compare_verdicts(causal, legacy):
    """Compare exactly the same author/day and rules; only the cutoff differs."""
    fields = STAT_COLUMNS + ("is_bot",)
    old = legacy.where(F.col("did").isNotNull()).select(
        "did", "day", *[F.col(c).alias("legacy_" + c) for c in fields])
    return causal.select("did", "day", *fields).join(old, ["did", "day"], "inner")


def labelled_posts(posts, causal, comparison):
    # Reuse the production definition of human and the original event-day
    # snapshot convention, even for a post which arrives on a later day.
    labelled = label_posts(posts, causal)
    old = comparison.select("did", "day", "legacy_is_bot")
    return (labelled.join(old, ["did", "day"], "left")
            .withColumn("legacy_is_bot", F.coalesce(F.col("legacy_is_bot"), F.lit(False)))
            .withColumn("legacy_human", ~F.col("legacy_is_bot")
                        & ~F.coalesce(F.col("unrelated_candidate"), F.lit(False))))


def visible_posts(posts, start=START, end=END):
    return posts.where((F.col("t_available") >= timestamp(start))
                       & (F.col("t_available") < timestamp(end)))


def count_if(condition, name):
    return F.count(F.when(condition, 1)).alias(name)


def minute_counts(labelled, start=START, end=END):
    """Dense UTC grid, [minute, minute+1). Only causal counts are exported."""
    spark = labelled.sparkSession
    grid = spark.range(1).select(F.explode(F.sequence(
        timestamp(start), timestamp(end) - F.expr("INTERVAL 1 MINUTE"),
        F.expr("INTERVAL 1 MINUTE"))).alias("minute"))
    visible = visible_posts(labelled, start, end)
    actual = (visible.groupBy(F.date_trunc("minute", "t_available").alias("minute"))
              .agg(F.count("*").alias("all"),
                   count_if(~F.col("is_bot"), "no_bots"),
                   count_if(F.col("human"), "human"),
                   count_if(F.col("legacy_human"), "legacy_human"),
                   count_if(~F.col("legacy_is_bot"), "legacy_no_bots")))
    retro = (visible.groupBy(F.date_trunc("minute", "t_event").alias("minute"))
             .agg(F.count("*").alias("event_time_all")))
    # Diagnostic event-time aggregation on SAME visible cohort, so differences
    # isolate timing rather than truncation at the end of 2024.
    return (grid.join(actual, "minute", "left").join(retro, "minute", "left")
            .fillna(0, list(SERIES) + ["legacy_human", "legacy_no_bots", "event_time_all"])
            .orderBy("minute"))


def audit_columns(start=START, end=END):
    seen = (F.col("t_available") >= timestamp(start)) & (F.col("t_available") < timestamp(end))
    lag_s = F.col("indexed_ts").cast("double") - F.col("t_event").cast("double")
    shifted = F.date_trunc("minute", "t_available") > F.date_trunc("minute", "t_event")
    changed = F.col("is_bot") != F.col("legacy_is_bot")
    return [
        F.count("*").alias("event_year_posts"),
        count_if(seen, "available_in_year"),
        count_if(F.col("indexed_ts").isNull(), "missing_index_time"),
        count_if(F.col("t_available") >= timestamp(end), "available_after_cutoff"),
        count_if(lag_s < 0, "client_time_after_index"),
        count_if(lag_s > 0, "indexed_after_event"),
        count_if(shifted, "shifted_minute"),
        count_if(F.col("available_day") > F.col("event_day"), "shifted_day"),
        count_if(seen & shifted, "shifted_minute_visible"),
        *[count_if(lag_s > n * 60, "lag_gt_%dm" % n) for n in (1, 5, 10, 15, 60, 1440)],
        count_if(seen & F.col("is_clean"), "timestamp_clean_visible"),
        count_if(seen & changed, "bot_verdict_changed_visible"),
        count_if(seen & F.col("legacy_is_bot") & ~F.col("is_bot"), "legacy_bot_only_visible"),
        count_if(seen & F.col("is_bot") & ~F.col("legacy_is_bot"), "causal_bot_only_visible"),
        count_if(seen & (F.col("human") != F.col("legacy_human")), "human_verdict_changed_visible"),
        count_if(seen & F.col("is_bot"), "causal_bot_posts"),
        count_if(seen & F.col("legacy_is_bot"), "legacy_bot_posts"),
        F.countDistinct(F.when(seen & changed, F.col("did"))).alias("authors_changed_visible"),
    ]


def verdict_audit(comparison):
    changed = F.col("is_bot") != F.col("legacy_is_bot")
    # Earlier-event posts that were still unavailable at the midnight cutoff.
    delta = F.col("legacy_n_posts") - F.col("n_posts")
    return comparison.agg(
        F.count("*").alias("author_days"),
        count_if(delta > 0, "author_days_with_unavailable_history"),
        F.coalesce(F.sum(delta), F.lit(0)).alias("sum_unavailable_history_over_author_days"),
        count_if(changed, "author_days_bot_changed"),
        count_if(F.col("legacy_is_bot") & ~F.col("is_bot"), "legacy_bot_only_author_days"),
        count_if(F.col("is_bot") & ~F.col("legacy_is_bot"), "causal_bot_only_author_days"),
        F.countDistinct(F.when(changed, F.col("did"))).alias("authors_bot_changed"),
    ).first().asDict()


def minute_audit(minutes):
    shifted = F.col("all") - F.col("event_time_all")
    return minutes.agg(
        F.count("*").alias("minutes"),
        *[F.sum(F.col(c)).alias("total_" + c) for c in SERIES],
        count_if(shifted != 0, "minutes_count_changed_due_to_clock"),
        F.sum(F.abs(shifted)).alias("clock_count_l1"),
        F.max(F.abs(shifted)).alias("clock_count_max_difference"),
        count_if(F.col("human") != F.col("legacy_human"), "minutes_human_changed_due_to_bot_cutoff"),
        count_if(F.col("no_bots") != F.col("legacy_no_bots"), "minutes_no_bots_changed_due_to_bot_cutoff"),
    ).first().asDict()


def write_csv(frame, path):
    # The CLI is run with local Spark on the container sharing the host volume.
    (frame.coalesce(1).write.mode("errorifexists").option("header", True)
     .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX").csv(path.as_uri()))


def run(spark, posts_path, out, start=START, end=END):
    out = Path(out).resolve()
    out.mkdir(parents=True, exist_ok=False)
    cached = []

    def cache(frame):
        cached.append(frame.cache())
        return cached[-1]

    try:
        posts = cache(prepare_posts(spark.read.parquet(posts_path), start, end))
        checks = posts.agg(F.count("*").alias("rows"), F.countDistinct("uri").alias("unique")).first()
        if not checks.rows or checks.rows != checks.unique:
            raise ValueError("Expected nonempty curated posts with unique, non-null uri")
        # Intentionally retrospective control only; never used in primary counts.
        legacy = verdict_history(posts)
        causal = cache(causal_verdict_history(posts))
        comparison = cache(compare_verdicts(causal, legacy))
        labelled = cache(labelled_posts(posts, causal, comparison))
        audit = labelled.agg(*audit_columns(start, end)).first().asDict()
        if audit["event_year_posts"] != checks.rows:
            raise RuntimeError("Unexpected multiplication or loss of posts in verdict joins")
        audit["index_lag_seconds_quantiles"] = labelled.select(
            (F.col("indexed_ts").cast("double") - F.col("t_event").cast("double")).alias("lag")
        ).approxQuantile("lag", [0.0, 0.5, 0.9, 0.95, 0.99, 0.999, 1.0], 0.0001)
        audit["index_lag_quantile_levels"] = [0.0, 0.5, 0.9, 0.95, 0.99, 0.999, 1.0]
        verdicts = verdict_audit(comparison)
        counts = cache(minute_counts(labelled, start, end))
        minute_stats = minute_audit(counts)
        if minute_stats["total_all"] != audit["available_in_year"]:
            raise RuntimeError("Availability-minute counts do not conserve visible posts")
        if not (minute_stats["total_human"] <= minute_stats["total_no_bots"] <= minute_stats["total_all"]):
            raise RuntimeError("Invalid nested series totals")
        write_csv(counts.select("minute", *SERIES), out / "minute_counts")
        write_csv(labelled.groupBy("event_day").agg(*audit_columns(start, end)).orderBy("event_day"),
                  out / "daily_index_audit")
        summary = {
            "period_start_utc": start, "period_end_utc_exclusive": end,
            "source": posts_path, "population": "curated unique in-period posts with t_event in 2024",
            "availability": "max(t_event,indexed_ts); missing indexed_ts excluded",
            "bot_cutoff": "start of event day; only earlier available posts; original event active days",
            "legacy_audit_only": True, "posts": audit, "verdicts": verdicts, "minutes": minute_stats,
        }
        (out / "audit_summary.json").write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n",
                                               encoding="utf-8")
        print(json.dumps(summary, indent=2))
    finally:
        for frame in reversed(cached):
            frame.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--posts", default=POSTS, help="existing curated posts Parquet (HDFS or file URI)")
    parser.add_argument("--output", type=Path, default=OUT, help="new local directory; never overwritten")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("burst-data-2024")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.posts, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
