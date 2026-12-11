"""Bot verdicts "as of the start of a day", for every author and day in one Spark job.

The features of an earthquake must not use knowledge from later posts, and the replay rebuilds the
author table at every simulated midnight. So a post written on day D gets the verdict of the author
table built from the posts before D: ``rules.author_table(posts, until=D)``. Building 731 tables would
be slow; here the counts of every author grow day by day instead, and the rules of ``rules.py`` are
applied to the counts known at the start of each day.

Used by scripts/spark_bsky_features.py; docs/bluesky_features.md, section 2.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from seismic_attention.bot_filter.rules import (TEMPLATE_MIN_CHARS, TEMPLATE_PREFIX_CHARS, add_verdicts,
                                                normalized_text)


def _repeated(count):
    """Long posts a prefix adds to n_long_repeated: all of them once it occurs at least twice."""
    return F.when(count >= 2, count).otherwise(F.lit(0))


def verdict_history(posts: DataFrame) -> DataFrame:
    """One row per author and day on which the author posted (in-period posts, day of ``t_event``).

    The counts and the verdict are those of ``rules.author_table(posts, until=day)``: only posts of
    earlier days count. Columns: did, day, n_posts, active_days, n_empty, n_long, n_long_repeated,
    rule_volume, rule_template, rule_empty_feed, is_bot, bot_rules. ``posts`` needs did, text,
    t_event and in_period. An author's first day has no earlier posts, so the author is not a bot.
    """
    p = (
        posts.where(F.col("in_period"))
        .select("did", F.to_date("t_event").alias("day"), normalized_text(F.col("text")).alias("norm"))
        .withColumn("is_long", F.length("norm") >= TEMPLATE_MIN_CHARS)
    )
    daily = p.groupBy("did", "day").agg(
        F.count(F.lit(1)).alias("day_posts"),
        F.sum(F.when(F.length("norm") == 0, 1).otherwise(0)).alias("day_empty"),
        F.sum(F.when(F.col("is_long"), 1).otherwise(0)).alias("day_long"),
    )
    # n_long_repeated grows when a prefix reaches 2 posts (by 2) and with every later post (by 1)
    per_prefix = Window.partitionBy("did", "prefix").orderBy("day").rowsBetween(Window.unboundedPreceding, 0)
    repeated = (
        p.where("is_long")
        .groupBy("did", F.substring("norm", 1, TEMPLATE_PREFIX_CHARS).alias("prefix"), "day")
        .agg(F.count(F.lit(1)).alias("k"))
        .withColumn("upto", F.sum("k").over(per_prefix))
        .withColumn("added", _repeated(F.col("upto")) - _repeated(F.col("upto") - F.col("k")))
        .groupBy("did", "day")
        .agg(F.sum("added").alias("day_repeated"))
    )
    before = Window.partitionBy("did").orderBy("day").rowsBetween(Window.unboundedPreceding, -1)

    def known(column):
        return F.coalesce(F.sum(column).over(before), F.lit(0)).cast("long")

    stats = (
        daily.join(repeated, ["did", "day"], "left")
        .fillna(0, ["day_repeated"])
        .select(
            "did", "day",
            known("day_posts").alias("n_posts"),
            F.count(F.lit(1)).over(before).cast("long").alias("active_days"),
            known("day_empty").alias("n_empty"),
            known("day_long").alias("n_long"),
            known("day_repeated").alias("n_long_repeated"),
        )
    )
    return add_verdicts(stats)
