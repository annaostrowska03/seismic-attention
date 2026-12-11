"""Features in the stream: the same ``quake_features`` as the batch table, called for an earthquake
as soon as the simulated clock passes T0+15 min (docs/bluesky_features.md, section 4).

A stream job keeps the posts it has seen (e.g. a Parquet folder that every micro-batch appends to) and,
after each micro-batch, calls ``features_at`` with the clock. The clock is the simulated time of the
replay controller; it must not run ahead of the posts, i.e. every post with ``indexed_ts <= clock`` has
already been seen. The eda_t60_* columns need posts up to T0+60 min, so the stream leaves them out.

Bot verdicts in the stream come from the author tables that the batch layer writes for every
simulated midnight (``spark_bot_filter.py --until DAY``); ``verdicts_from_tables`` turns them into
the (did, day, is_bot) rows that ``quake_features`` expects. They equal the batch verdict history
(tests/test_bot_history.py), so stream and batch give the same features
(tests/test_bsky_features_stream.py).
"""
from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from seismic_attention.bsky_features.quake_features import OUTPUT_COLUMNS, WINDOW_MIN, quake_features

MODEL_COLUMNS = [c for c in OUTPUT_COLUMNS if not c.startswith("eda_")]


def features_at(posts_seen: DataFrame, quakes: DataFrame, verdicts: DataFrame, clock: str,
                done: Iterable[str] = ()) -> DataFrame:
    """Features (MODEL_COLUMNS + emitted_at) of the earthquakes due at ``clock`` and not in ``done``.

    clock: simulated UTC time, "yyyy-MM-dd HH:mm:ss[.SSSSSS]". Due: T0 + 15 min <= clock. Only the
    earthquakes with T0 <= clock count as concurrent ones (the replay releases an earthquake at T0).
    """
    now = F.lit(clock).cast("timestamp")
    released = quakes.where(F.col("time") <= now)
    due = released.where(F.col("time") + F.expr(f"INTERVAL {WINDOW_MIN} MINUTES") <= now)
    done = list(done)
    if done:
        due = due.where(~F.col("id").isin(done))
    return (
        quake_features(posts_seen, due, verdicts, all_quakes=released)
        .select(*MODEL_COLUMNS)
        .withColumn("emitted_at", now)
    )


def verdicts_from_tables(tables: DataFrame) -> DataFrame:
    """Author tables read from the ``authors_until`` folder (partition column ``until`` = the day the
    table is valid for) -> did, day, is_bot."""
    return tables.select("did", F.to_date(F.col("until").cast("string")).alias("day"), "is_bot")
