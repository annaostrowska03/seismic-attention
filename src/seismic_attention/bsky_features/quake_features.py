"""Bluesky features of an earthquake, known at T0 and at T0+15 min (docs/bluesky_features.md).

One function for the batch table (all earthquakes of the period) and for the replay (an earthquake
whose T0+15 has passed on the simulated clock), so both give the same numbers.

Rules:
- Windows use the post's event time ``t_event`` and count only posts already visible then:
  ``indexed_ts <= t0`` for the t0_* columns, ``<= t0+15 min`` for t15_*, ``<= t0+60 min`` for eda_t60_*.
- A post of a person ("human") is a post whose author is not a bot at the start of the post's day
  (``verdicts``: did, day, is_bot; see bot_filter/history.py) and that has no exclusion term
  (``unrelated_candidate``). Likes and reposts are not used: they are counts from the download day.
- Only built-in Spark functions; posts and earthquakes are paired through hour buckets, so that no
  cross join is needed.

Inputs:
    posts:    uri, did, text, t_event, indexed_ts, unrelated_candidate
    quakes:   id, time (T0), place_terms (array<string>), place_regex (string, see places.place_regex)
    verdicts: did, day, is_bot
    all_quakes (optional, default quakes): id, time - the earthquakes counted in t15_concurrent_quakes
"""
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from seismic_attention.config import PERIOD_END, PERIOD_START

BASE_MIN = 24 * 60  # baseline window before T0
PRE_MIN = 60  # "already talking about earthquakes" window before T0
WINDOW_MIN = 15  # the model's window after T0
EDA_MIN = 60  # longer window, only for the exploratory analysis
CONCURRENT_MIN = 15  # other earthquakes within +- this many minutes

COUNT_COLUMNS = [
    "t0_posts_24h", "t0_posts_60m", "t15_posts_all", "t15_posts", "t15_authors", "t15_peak_per_min",
    "t15_posts_place", "t15_concurrent_quakes", "eda_t60_posts_all", "eda_t60_posts", "eda_t60_peak_per_min",
    "eda_t60_posts_place",
]
OUTPUT_COLUMNS = [
    "id", "t0", "window_complete", "t0_base_per_min", "t0_posts_60m", "t15_posts_all", "t15_posts", "t15_authors",
    "t15_lift", "t15_peak_per_min", "t15_peak_minute", "t15_posts_place", "t15_concurrent_quakes",
    "eda_t60_posts_all", "eda_t60_posts", "eda_t60_peak_per_min", "eda_t60_peak_minute", "eda_t60_posts_place",
    "place_terms",
]


def _minutes(n: int):
    return F.expr(f"INTERVAL {n} MINUTES")


def _seconds(column: str):
    return F.col(column).cast("double")  # epoch seconds, with the fraction


def label_posts(posts: DataFrame, verdicts: DataFrame) -> DataFrame:
    """Adds is_bot (verdict at the start of the post's day; unknown author: not a bot) and human."""
    v = verdicts.select("did", "day", F.col("is_bot").alias("_verdict"))
    return (
        posts.withColumn("day", F.to_date("t_event"))
        .join(v, ["did", "day"], "left")
        .withColumn("is_bot", F.coalesce(F.col("_verdict"), F.lit(False)))
        .withColumn("human", ~F.col("is_bot") & ~F.coalesce(F.col("unrelated_candidate"), F.lit(False)))
        .drop("_verdict")
    )


def _pairs(quakes: DataFrame, posts: DataFrame, start_min: int, end_min: int, visible_min: int) -> DataFrame:
    """(earthquake, post) pairs: t0+start <= t_event < t0+end and indexed_ts <= t0+visible.

    Every earthquake lists the hours its window touches; posts join on the hour of t_event.
    """
    first = F.floor((_seconds("t0") + start_min * 60) / 3600)
    last = F.floor((_seconds("t0") + end_min * 60) / 3600)
    q = quakes.withColumn("_hour", F.explode(F.sequence(first, last)))
    p = posts.withColumn("_hour", F.floor(_seconds("t_event") / 3600))
    return (
        q.join(p, "_hour")
        .where((F.col("t_event") >= F.col("t0") + _minutes(start_min))
               & (F.col("t_event") < F.col("t0") + _minutes(end_min))
               & (F.col("indexed_ts") <= F.col("t0") + _minutes(visible_min)))
        .drop("_hour")
    )


def _peak(pairs: DataFrame, condition, name: str) -> DataFrame:
    """Most human posts in one minute after T0 (minute 0 = the first minute) and the earliest such minute."""
    per_minute = (
        pairs.where(condition)
        .groupBy("id", "minute")
        .agg(F.count(F.lit(1)).alias("n"))
        .groupBy("id")
        .agg(F.max(F.struct(F.col("n"), (-F.col("minute")).alias("neg_minute"))).alias("top"))
    )
    return per_minute.select(
        "id",
        F.col("top.n").alias(f"{name}_peak_per_min"),
        (-F.col("top.neg_minute")).alias(f"{name}_peak_minute"),
    )


def _concurrent(quakes: DataFrame, all_quakes: DataFrame) -> DataFrame:
    """Other earthquakes with T0 within +-CONCURRENT_MIN minutes (15-minute buckets, no cross join)."""
    bucket = CONCURRENT_MIN * 60
    q = quakes.select("id", "t0").withColumn("_b", F.explode(F.sequence(
        F.floor((_seconds("t0") - bucket) / bucket), F.floor((_seconds("t0") + bucket) / bucket))))
    others = all_quakes.select(F.col("id").alias("other"), F.col("time").alias("t_other"))
    others = others.withColumn("_b", F.floor(_seconds("t_other") / bucket))
    return (
        q.join(others, "_b")
        .where((F.col("other") != F.col("id")) & (F.abs(_seconds("t_other") - _seconds("t0")) <= bucket))
        .groupBy("id")
        .agg(F.countDistinct("other").alias("t15_concurrent_quakes"))
    )


def quake_features(posts: DataFrame, quakes: DataFrame, verdicts: DataFrame,
                   all_quakes: Optional[DataFrame] = None,
                   period_start: str = PERIOD_START, period_end: str = PERIOD_END) -> DataFrame:
    """One row per earthquake of ``quakes`` with the columns OUTPUT_COLUMNS."""
    all_quakes = quakes if all_quakes is None else all_quakes
    q = quakes.select("id", F.col("time").alias("t0"), "place_terms", "place_regex")
    p = label_posts(posts, verdicts)

    # before T0: human posts visible at T0
    before = (
        _pairs(q.select("id", "t0"), p.where("human").select("t_event", "indexed_ts"), -BASE_MIN, 0, 0)
        .groupBy("id")
        .agg(F.count(F.lit(1)).alias("t0_posts_24h"),
             F.count(F.when(F.col("t_event") >= F.col("t0") - _minutes(PRE_MIN), 1)).alias("t0_posts_60m"))
    )

    # after T0: all posts visible at T0+60; the t15 columns keep those of the first 15 minutes visible at T0+15
    in15 = (F.col("t_event") < F.col("t0") + _minutes(WINDOW_MIN)) & (
        F.col("indexed_ts") <= F.col("t0") + _minutes(WINDOW_MIN))
    after = (
        _pairs(q, p.select("uri", "did", "text", "t_event", "indexed_ts", "human"), 0, EDA_MIN, EDA_MIN)
        .withColumn("minute", F.floor((_seconds("t_event") - _seconds("t0")) / 60).cast("int"))
        .withColumn("in15", in15)
        .withColumn("place", F.coalesce(F.expr("lower(text) rlike place_regex"), F.lit(False)))
    )
    human, place = F.col("human"), F.col("place")
    counts = after.groupBy("id").agg(
        F.count(F.when(F.col("in15"), 1)).alias("t15_posts_all"),
        F.count(F.when(F.col("in15") & human, 1)).alias("t15_posts"),
        F.countDistinct(F.when(F.col("in15") & human, F.col("did"))).alias("t15_authors"),
        F.count(F.when(F.col("in15") & human & place, 1)).alias("t15_posts_place"),
        F.count(F.lit(1)).alias("eda_t60_posts_all"),
        F.count(F.when(human, 1)).alias("eda_t60_posts"),
        F.count(F.when(human & place, 1)).alias("eda_t60_posts_place"),
    )

    start = F.lit(period_start).cast("timestamp")
    end = F.lit(period_end).cast("timestamp")
    base = F.col("t0_posts_24h") / F.lit(float(BASE_MIN))
    out = (
        q.join(before, "id", "left")
        .join(counts, "id", "left")
        .join(_peak(after, F.col("in15") & human, "t15"), "id", "left")
        .join(_peak(after, human, "eda_t60"), "id", "left")
        .join(_concurrent(q, all_quakes), "id", "left")
        .fillna(0, COUNT_COLUMNS)
        .withColumn("t0_base_per_min", base)
        .withColumn("t15_lift", F.when(base > 0, F.col("t15_posts") / (F.lit(float(WINDOW_MIN)) * base)))
        .withColumn("window_complete", (F.col("t0") - _minutes(BASE_MIN) >= start)
                    & (F.col("t0") + _minutes(WINDOW_MIN) <= end))
    )
    return out.select(*OUTPUT_COLUMNS)
