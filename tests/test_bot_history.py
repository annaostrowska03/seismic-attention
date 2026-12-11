"""Tests of the per-day bot verdicts (src/seismic_attention/bot_filter/history.py).

The verdict history must equal the author table built with --until for every day, so the batch
features and the replay (which rebuilds the table every simulated midnight) label posts the same way.
Needs Java; run in the Spark container with: python scripts/run_spark_tests.py -k bot_history
Must stay compatible with Python 3.8 (Spark containers).
"""
import os
import shutil
from datetime import datetime, timedelta, timezone

import pytest

if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
    pytest.skip("Java not found - run Spark tests with: python scripts/run_spark_tests.py",
                allow_module_level=True)

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from seismic_attention.bot_filter import history, rules  # noqa: E402

DAY0 = datetime(2024, 3, 1, tzinfo=timezone.utc)
SCHEMA = "did string, text string, t_event timestamp, in_period boolean"
COLUMNS = ["n_posts", "active_days", "n_empty", "n_long", "n_long_repeated", "rule_volume", "rule_template",
           "rule_empty_feed", "is_bot", "bot_rules"]


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test-bot-history")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.jars.packages", "")
        .getOrCreate()
    )
    yield session
    session.stop()


def letters(i):
    return "".join("abcdefghij"[int(d)] for d in str(i))


def long_text(i, prefix=None):
    """A long post; posts with the same prefix share their first 20 normalised characters."""
    head = prefix if prefix is not None else letters(i)
    return f"{head} {'x' * 20} wrote a long post about the quake {letters(i)}"


def post(did, text, day, minute, in_period=True):
    return (did, text, DAY0 + timedelta(days=day, minutes=minute), in_period)


def example_posts():
    rows = []
    for day in range(33):  # volume: 5 posts a day, a bot from day 30 on
        rows += [post("volume", long_text(day * 5 + i), day, 60 * i) for i in range(5)]
    for day in range(23):  # template: one alert a day, the same beginning
        rows.append(post("template", f"Alert: M{day % 9}.{day % 7} at {day} km depth near {letters(day)}", day, 7))
    for day in range(23):  # empty feed: only images
        rows.append(post("empty", "" if day % 2 else "   ", day, 9))
    # prefix "aaaa" on days 1 and 3, prefix "bbbb" three times on day 2, other posts in between
    rows += [post("mixed", long_text(1, "aaaa"), 1, 0), post("mixed", long_text(2, "aaaa"), 3, 0)]
    rows += [post("mixed", long_text(i, "bbbb"), 2, i) for i in range(3)]
    rows += [post("mixed", long_text(10 + day), day, 30) for day in range(5)]
    rows += [post("mixed", "short one", 4, 40), post("mixed", long_text(99, "aaaa"), 4, 50, in_period=False)]
    rows.append(post("late", "first post at the end of a day", 5, 23 * 60 + 59))
    rows.append(post("late", "and one more just after midnight", 6, 0))
    return rows


def test_history_equals_the_author_table_of_each_day(spark):
    posts = spark.createDataFrame(example_posts(), SCHEMA)
    hist = {(r["did"], r["day"].isoformat()): r.asDict() for r in history.verdict_history(posts).collect()}

    for day in (0, 1, 2, 3, 4, 5, 6, 20, 21, 29, 30, 32):
        date = (DAY0 + timedelta(days=day)).date().isoformat()
        table = {r["did"]: r.asDict() for r in rules.author_table(posts, until=date).collect()}
        authors_of_the_day = [did for did, d in hist if d == date]
        assert authors_of_the_day, date
        for did in authors_of_the_day:
            got = {c: hist[(did, date)][c] for c in COLUMNS}
            if did in table:
                assert got == {c: table[did][c] for c in COLUMNS}, (did, date)
            else:  # no earlier post
                assert got["n_posts"] == 0 and not got["is_bot"] and got["bot_rules"] is None, (did, date)


def test_history_turns_bots_on_at_the_right_day(spark):
    posts = spark.createDataFrame(example_posts(), SCHEMA)
    hist = {(r["did"], (r["day"] - DAY0.date()).days): r for r in history.verdict_history(posts).collect()}

    assert not hist[("volume", 29)]["is_bot"] and hist[("volume", 30)]["bot_rules"] == "volume"
    assert not hist[("template", 19)]["is_bot"] and hist[("template", 20)]["bot_rules"] == "template"
    assert not hist[("empty", 19)]["is_bot"] and hist[("empty", 20)]["bot_rules"] == "empty_feed"
    # mixed: before day 3 "bbbb" counts 3; on day 4 "aaaa" counts 2 more; the out-of-period post never counts
    assert [hist[("mixed", d)]["n_long_repeated"] for d in range(5)] == [0, 0, 0, 3, 5]
    assert hist[("mixed", 4)]["n_long"] == 9
    assert hist[("late", 6)]["n_posts"] == 1 and hist[("late", 6)]["active_days"] == 1
