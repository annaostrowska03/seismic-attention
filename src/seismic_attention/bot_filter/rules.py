"""Rule-based bot filter for Bluesky authors, in Spark (rules and reasons: docs/bot_filter.md).

The rules work on authors. The batch layer computes them from all posts of an author and writes an
author table; the speed layer only looks authors up in that table.

- volume: at least 5 posts per active day and at least 30 active days;
- template: at least 20 posts with 30+ normalised characters, and at least half of them start with
  the same 20 normalised characters as another post of the author;
- empty_feed: at least 20 posts, at least 80% of them with empty text.

Shares are compared in whole numbers (e.g. 100 * n_empty >= 80 * n_posts), so a share exactly on
the threshold always counts. Must stay compatible with Python 3.8 (Spark containers) and use only
built-in Spark functions (no Python UDFs), so executors do not need this package.
"""
from __future__ import annotations

from datetime import datetime
from typing import Dict, Optional

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

VOLUME_MIN_POSTS_PER_DAY = 5
VOLUME_MIN_ACTIVE_DAYS = 30
TEMPLATE_MIN_CHARS = 30       # shorter posts ("地震", "Earthquake!") are not evidence of a template
TEMPLATE_PREFIX_CHARS = 20
TEMPLATE_MIN_POSTS = 20
TEMPLATE_MIN_PERCENT = 50
EMPTY_MIN_POSTS = 20
EMPTY_MIN_PERCENT = 80
RULES = ("volume", "template", "empty_feed")

# (?U) makes \s, \S and \d Unicode-aware, as in Python; Java regex is ASCII-only without it.
# Links: with a scheme, starting with "www.", or shortened like "nhk.or.jp/news/..." (Bluesky shows them so).
LINK_PATTERN = r"(?U)(?:https?://|www\.)\S+|\S+\.[a-z]{2,}/\S*"
MENTION_PATTERN = r"(?U)@\S+"
DIGITS_PATTERN = r"(?U)\d+"
SPACE_PATTERN = r"(?U)\s+"


def normalized_text(text: Column) -> Column:
    """Lower case; links -> u, @mentions -> @, digit runs -> 0, whitespace runs -> one space; trimmed."""
    t = F.lower(F.coalesce(text, F.lit("")))
    t = F.regexp_replace(t, LINK_PATTERN, "u")
    t = F.regexp_replace(t, MENTION_PATTERN, "@")
    t = F.regexp_replace(t, DIGITS_PATTERN, "0")
    return F.trim(F.regexp_replace(t, SPACE_PATTERN, " "))


def has_text(text: Column) -> Column:
    """False for a missing text or one made only of whitespace (image or link card only)."""
    return F.length(normalized_text(text)) > 0


def parse_until(value: str) -> str:
    """Checks a cut-off time (UTC) given as YYYY-MM-DD or YYYY-MM-DDTHH:MM[:SS]; returns it for Spark."""
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    raise ValueError(f"cut-off time must look like 2025-12-05 or 2025-12-05T14:00, got {value!r}")


def until_tag(until: str) -> str:
    """Folder name of a cut-off: '2025-12-05' or '2025-12-05T1430' (HDFS paths cannot contain ':')."""
    day, clock = parse_until(until).split(" ")
    return day if clock == "00:00:00" else f"{day}T{clock[:5].replace(':', '')}"


def posts_for_rules(posts: DataFrame, until: Optional[str] = None) -> DataFrame:
    """Posts of the study period; when ``until`` is given, only those before it (UTC, exclusive)."""
    out = posts.where(F.col("in_period"))
    if until:
        out = out.where(F.col("t_event") < F.to_timestamp(F.lit(parse_until(until))))
    return out


def author_stats(posts: DataFrame) -> DataFrame:
    """One row per author with the counts the rules use. ``posts`` needs did, text and t_event."""
    p = posts.select(
        "did",
        F.to_date("t_event").alias("day"),
        normalized_text(F.col("text")).alias("norm"),
    ).withColumn("is_long", F.length("norm") >= TEMPLATE_MIN_CHARS)
    counts = p.groupBy("did").agg(
        F.count(F.lit(1)).alias("n_posts"),
        F.countDistinct("day").alias("active_days"),
        F.sum(F.when(F.length("norm") == 0, 1).otherwise(0)).alias("n_empty"),
        F.sum(F.when(F.col("is_long"), 1).otherwise(0)).alias("n_long"),
    )
    # long posts whose beginning occurs at least twice for the same author
    repeated = (
        p.where("is_long")
        .groupBy("did", F.substring("norm", 1, TEMPLATE_PREFIX_CHARS).alias("prefix"))
        .count()
        .where(F.col("count") >= 2)
        .groupBy("did")
        .agg(F.sum("count").alias("n_long_repeated"))
    )
    return (
        counts.join(repeated, "did", "left")
        .withColumn("n_long_repeated", F.coalesce(F.col("n_long_repeated"), F.lit(0)).cast("long"))
        .withColumn("posts_per_active_day", F.round(F.col("n_posts") / F.col("active_days"), 2))
    )


def add_verdicts(stats: DataFrame) -> DataFrame:
    """Adds rule_volume, rule_template, rule_empty_feed, is_bot and bot_rules (e.g. "volume+template")."""
    n, days = F.col("n_posts"), F.col("active_days")
    volume = (days >= VOLUME_MIN_ACTIVE_DAYS) & (n >= VOLUME_MIN_POSTS_PER_DAY * days)
    template = (F.col("n_long") >= TEMPLATE_MIN_POSTS) & (
        100 * F.col("n_long_repeated") >= TEMPLATE_MIN_PERCENT * F.col("n_long"))
    empty_feed = (n >= EMPTY_MIN_POSTS) & (100 * F.col("n_empty") >= EMPTY_MIN_PERCENT * n)
    out = (
        stats.withColumn("rule_volume", volume)
        .withColumn("rule_template", template)
        .withColumn("rule_empty_feed", empty_feed)
        .withColumn("is_bot", F.col("rule_volume") | F.col("rule_template") | F.col("rule_empty_feed"))
    )
    names = F.concat_ws("+", *[F.when(F.col(f"rule_{rule}"), F.lit(rule)) for rule in RULES])
    return out.withColumn("bot_rules", F.when(F.col("is_bot"), names))


def author_table(posts: DataFrame, until: Optional[str] = None) -> DataFrame:
    """The batch view: statistics and verdict of every author, from posts before ``until``."""
    return add_verdicts(author_stats(posts_for_rules(posts, until)))


def label_posts(posts: DataFrame, authors: DataFrame) -> DataFrame:
    """Adds is_bot, bot_rules and has_text to posts. Authors missing from the table count as people.

    Works for a batch DataFrame and for a stream (stream-static join with the author table).
    """
    bots = authors.where("is_bot").select("did", "bot_rules")
    return (
        posts.join(F.broadcast(bots), "did", "left")
        .withColumn("is_bot", F.col("bot_rules").isNotNull())
        .withColumn("has_text", has_text(F.col("text")))
    )


def summarize(authors: DataFrame) -> Dict[str, int]:
    """Control numbers of an author table: authors and posts in total, flagged, and per rule."""
    aggs = [
        F.count(F.lit(1)).alias("authors"),
        F.sum("n_posts").alias("posts"),
        F.sum("n_empty").alias("empty_posts"),
        F.sum(F.when(F.col("is_bot"), 1).otherwise(0)).alias("bot_authors"),
        F.sum(F.when(F.col("is_bot"), F.col("n_posts")).otherwise(0)).alias("bot_posts"),
        F.sum(F.when(F.col("is_bot"), F.col("n_empty")).otherwise(0)).alias("bot_empty_posts"),
    ]
    for rule in RULES:
        flag = F.col(f"rule_{rule}")
        aggs.append(F.sum(F.when(flag, 1).otherwise(0)).alias(f"{rule}_authors"))
        aggs.append(F.sum(F.when(flag, F.col("n_posts")).otherwise(0)).alias(f"{rule}_posts"))
    row = authors.agg(*aggs).first()
    return {key: int(value or 0) for key, value in row.asDict().items()}
