"""Tests of the Bluesky bot filter rules (docs/bot_filter.md), mostly at their thresholds.

Needs Java. Without it the module is skipped; run it in the Spark container instead:
    python scripts/run_spark_tests.py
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
from pyspark.sql import functions as F  # noqa: E402

from seismic_attention.bot_filter import rules  # noqa: E402

T0 = datetime(2024, 3, 1, 12, 0, tzinfo=timezone.utc)
SCHEMA = "did string, text string, t_event timestamp, in_period boolean"


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test-bot-filter")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        # ignore cluster defaults when run inside the Spark container
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.jars.packages", "")
        .getOrCreate()
    )
    yield session
    session.stop()


def letters(i):
    """A number written with letters: normalisation turns digits into 0, letters stay."""
    return "".join("abcdefghij"[int(d)] for d in str(i))


def distinct_text(i):
    """A long post whose first 20 normalised characters differ from those of any other i."""
    return f"{letters(i)} wrote a long and different post about the quake"


def template_text(i):
    """A long post of an alert bot: only numbers and the place change."""
    return f"Alert: M{i % 9}.{i % 7} at {i} km depth, near {letters(i)} town"


def posts(did, texts, days=None, start=T0, in_period=True):
    """Rows for one author; days[i] is the day offset of post i (default: all on the first day)."""
    days = days or [0] * len(texts)
    return [(did, text, start + timedelta(days=day, minutes=i), in_period)
            for i, (text, day) in enumerate(zip(texts, days))]


def verdicts(spark, rows, until=None):
    table = rules.author_table(spark.createDataFrame(rows, SCHEMA), until)
    return {r["did"]: r.asDict() for r in table.collect()}


def test_normalized_text(spark):
    cases = [
        ("Hello  World\n\tNOW", "hello world now"),
        ("See https://example.com/a?b=1 and www.nhk.or.jp/news now", "see u and u now"),
        ("nhk.or.jp/news/html/20... quake", "u quake"),
        ("@alice.bsky.social felt it", "@ felt it"),
        ("M7.6 at 23:15, depth 50km", "m0.0 at 0:0, depth 0km"),
        ("震度６強", "震度0強"),             # full-width digit
        ("地震　来た ", "地震 来た"),     # ideographic space
        ("e.g. the U.S. km/h", "e.g. the u.s. km/h"),  # no slash after a domain: not a link
        ("   ", ""),
        (None, ""),
    ]
    df = spark.createDataFrame([(t,) for t, _ in cases], "text string")
    got = [r["norm"] for r in df.select(rules.normalized_text(F.col("text")).alias("norm")).collect()]
    assert got == [expected for _, expected in cases]


def test_volume_rule_boundaries(spark):
    texts = [distinct_text(i) for i in range(300)]
    rows = (
        posts("exact", texts[:150], days=[i // 5 for i in range(150)])            # 30 days x 5
        + posts("few_days", texts[:290], days=[i // 10 for i in range(290)])      # 29 days x 10
        + posts("below_rate", texts[:149], days=[min(i // 5, 29) for i in range(149)])  # 149 posts / 30 days
    )
    v = verdicts(spark, rows)
    assert (v["exact"]["active_days"], v["exact"]["n_posts"]) == (30, 150)
    assert v["exact"]["rule_volume"] and v["exact"]["is_bot"]
    assert v["exact"]["bot_rules"] == "volume"
    assert v["few_days"]["active_days"] == 29 and not v["few_days"]["rule_volume"]
    assert v["below_rate"]["active_days"] == 30 and not v["below_rate"]["rule_volume"]
    assert not any(v[did]["rule_template"] or v[did]["rule_empty_feed"] for did in v)


def test_template_rule_boundaries(spark):
    rows = (
        posts("half", [template_text(i) for i in range(10)] + [distinct_text(i) for i in range(10)])
        + posts("below_half", [template_text(i) for i in range(9)] + [distinct_text(i) for i in range(11)])
        + posts("too_few", [template_text(i) for i in range(19)])
    )
    v = verdicts(spark, rows)
    assert (v["half"]["n_long"], v["half"]["n_long_repeated"]) == (20, 10)
    assert v["half"]["rule_template"] and v["half"]["bot_rules"] == "template"
    assert (v["below_half"]["n_long"], v["below_half"]["n_long_repeated"]) == (20, 9)
    assert not v["below_half"]["is_bot"] and v["below_half"]["bot_rules"] is None
    assert v["too_few"]["n_long_repeated"] == 19 and not v["too_few"]["is_bot"]


def test_template_ignores_short_posts(spark):
    # people write "Earthquake!" or "地震" many times; that is not a template
    rows = posts("short", ["Earthquake!"] * 40 + ["地震"] * 40)
    v = verdicts(spark, rows)
    assert (v["short"]["n_long"], v["short"]["is_bot"]) == (0, False)


def test_empty_feed_rule_boundaries(spark):
    empty = ["", "   ", "\n", None]
    rows = (
        posts("exact", [empty[i % 4] for i in range(16)] + [distinct_text(i) for i in range(4)])
        + posts("below", [empty[i % 4] for i in range(15)] + [distinct_text(i) for i in range(5)])
        + posts("too_few", [empty[i % 4] for i in range(19)])
    )
    v = verdicts(spark, rows)
    assert (v["exact"]["n_posts"], v["exact"]["n_empty"]) == (20, 16)
    assert v["exact"]["rule_empty_feed"] and v["exact"]["bot_rules"] == "empty_feed"
    assert v["below"]["n_empty"] == 15 and not v["below"]["is_bot"]
    assert v["too_few"]["n_empty"] == 19 and not v["too_few"]["is_bot"]


def test_several_rules_are_listed(spark):
    texts = [template_text(i) for i in range(150)]
    v = verdicts(spark, posts("alerts", texts, days=[i // 5 for i in range(150)]))
    assert v["alerts"]["bot_rules"] == "volume+template"


def test_author_table_uses_only_period_posts_before_until(spark):
    rows = (
        posts("late_bot", [template_text(i) for i in range(10)])
        + posts("late_bot", [template_text(i) for i in range(10, 25)], start=T0 + timedelta(days=10))
        + posts("outside", [template_text(i) for i in range(30)], in_period=False)
    )
    cut = (T0 + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M")    # exactly the first later post
    before = verdicts(spark, rows, until=cut)
    assert before["late_bot"]["n_posts"] == 10 and not before["late_bot"]["is_bot"]
    whole = verdicts(spark, rows)
    assert whole["late_bot"]["n_posts"] == 25 and whole["late_bot"]["is_bot"]
    assert "outside" not in whole


def test_parse_until():
    assert rules.parse_until("2025-12-05") == "2025-12-05 00:00:00"
    assert rules.parse_until("2025-12-05T14:30") == "2025-12-05 14:30:00"
    assert rules.parse_until("2025-12-05 14:30:15") == "2025-12-05 14:30:15"
    with pytest.raises(ValueError):
        rules.parse_until("05.12.2025")


def test_output_folder_name_of_a_cut_off():
    assert rules.until_tag("2025-12-05") == "2025-12-05"
    assert rules.until_tag("2025-12-05 00:00:00") == "2025-12-05"
    assert rules.until_tag("2025-12-05T14:30") == "2025-12-05T1430"    # HDFS paths cannot contain ':'


def test_label_posts(spark):
    authors = rules.author_table(spark.createDataFrame(
        posts("bot", [template_text(i) for i in range(20)]) + posts("person", [distinct_text(1)]), SCHEMA))
    new = spark.createDataFrame([
        ("bot", "Alert: M5.0 at 10 km depth, near x town"),
        ("person", "   "),
        ("newcomer", None),
        ("newcomer", "https://example.com/a"),
    ], "did string, text string")
    got = [(r["did"], r["is_bot"], r["bot_rules"], r["has_text"])
           for r in rules.label_posts(new, authors).orderBy("did", "has_text").collect()]
    assert got == [
        ("bot", True, "template", True),
        ("newcomer", False, None, False),
        ("newcomer", False, None, True),    # a link only is still text
        ("person", False, None, False),
    ]


def test_summarize(spark):
    rows = (
        posts("alerts", [template_text(i) for i in range(150)], days=[i // 5 for i in range(150)])
        + posts("feed", [None] * 20)
        + posts("person", [distinct_text(1), ""])
    )
    s = rules.summarize(rules.author_table(spark.createDataFrame(rows, SCHEMA)))
    assert s == {
        "authors": 3, "posts": 172, "empty_posts": 21,
        "bot_authors": 2, "bot_posts": 170, "bot_empty_posts": 20,
        "volume_authors": 1, "volume_posts": 150,
        "template_authors": 1, "template_posts": 150,
        "empty_feed_authors": 1, "empty_feed_posts": 20,
    }
