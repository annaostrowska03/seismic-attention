"""Tests of the Bluesky earthquake features (src/seismic_attention/bsky_features/quake_features.py).

Needs Java; run in the Spark container with: python scripts/run_spark_tests.py -k bsky_features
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

from seismic_attention.bsky_features import places  # noqa: E402
from seismic_attention.bsky_features.quake_features import quake_features  # noqa: E402

POSTS = "uri string, did string, text string, t_event timestamp, indexed_ts timestamp, unrelated_candidate boolean"
QUAKES = "id string, time timestamp, place_terms array<string>, place_regex string"
VERDICTS = "did string, day date, is_bot boolean"
QA = datetime(2024, 6, 10, 12, 0, 30, tzinfo=timezone.utc)
QE = datetime(2024, 7, 1, 0, 5, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test-bsky-features")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.jars.packages", "")
        .getOrCreate()
    )
    yield session
    session.stop()


def at(t0, minutes, indexed_after_s=5.0):
    """(t_event, indexed_ts): minutes after t0, indexed a few seconds later."""
    t = t0 + timedelta(minutes=minutes)
    return t, t + timedelta(seconds=indexed_after_s)


def post(uri, did, text, times, unrelated=False):
    return (uri, did, text, times[0], times[1], unrelated)


def quake(qid, t0, terms):
    return (qid, t0, terms, places.place_regex(terms))


def example(spark):
    late = 60 * 1.5  # indexed 1.5 min after the post
    posts = [
        # before QA
        post("p1", "h1", "earlier quake talk", at(QA, -23 * 60)),
        post("p2", "h2", "anyone else feel that?", at(QA, -30)),
        post("p3", "h1", "too early", at(QA, -25 * 60)),
        post("p4", "bot1", "M4.6 alert", at(QA, -10)),
        post("p5", "h3", "indexed after T0", at(QA, -5, 6 * 60)),
        post("p6", "h4", "quake champions match", at(QA, -20), unrelated=True),
        # after QA
        post("a1", "h1", "揺れた 青森", at(QA, 0.5)),
        post("a2", "h1", "Aomori quake!", at(QA, 1.2)),
        post("a3", "h2", "big quake", at(QA, 1.5)),
        post("a4", "h3", "aomoriya shop is fine", at(QA, 1.9)),
        post("a5", "bot1", "M7.6 alert near Aomori", at(QA, 2)),
        post("a6", "late_bot", None, at(QA, 3)),
        post("a7", "h4", "visible only after T0+15", at(QA, 14.9, 40)),
        post("a8", "h5", "exactly at T0+15", at(QA, 15)),
        post("a9", "h6", "tsunami of emails", at(QA, 4), unrelated=True),
        post("a10", "h6", "visible only after T0+60", at(QA, 59, late)),
        post("a11", "h7", "AOMORI again", at(QA, 30)),
        # around midnight before QE: the author is a person on June 30 and a bot from July 1
        post("e1", "late2", "before midnight", at(QE, -15)),
        post("e2", "late2", "after midnight", at(QE, 1)),
        post("e3", "h8", "first minute", at(QE, 0.2)),
    ]
    quakes = [
        quake("qa", QA, ["aomori", "青森"]),
        quake("qb", QA + timedelta(minutes=10), []),
        quake("qd", QA + timedelta(minutes=16), []),
        quake("qc", datetime(2024, 1, 1, 6, 0, tzinfo=timezone.utc), ["chile"]),
        quake("qe", QE, []),
    ]
    verdicts = [
        ("bot1", QA.date(), True),
        ("late_bot", QA.date(), False),
        ("late_bot", QA.date() + timedelta(days=1), True),
        ("late2", QE.date() - timedelta(days=1), False),
        ("late2", QE.date(), True),
    ]
    return (spark.createDataFrame(posts, POSTS), spark.createDataFrame(quakes, QUAKES),
            spark.createDataFrame(verdicts, VERDICTS))


@pytest.fixture(scope="module")
def features(spark):
    posts, quakes, verdicts = example(spark)
    return {r["id"]: r.asDict() for r in quake_features(posts, quakes, verdicts).collect()}


def test_before_t0_counts_visible_human_posts(features):
    qa = features["qa"]
    assert (qa["t0_posts_60m"], qa["t0_base_per_min"]) == (1, pytest.approx(2 / 1440))  # p2; p1 + p2


def test_first_15_minutes(features):
    qa = features["qa"]
    assert qa["t15_posts_all"] == 7  # a1-a6, a9
    assert qa["t15_posts"] == 5  # without the bot (a5) and the unrelated post (a9)
    assert qa["t15_authors"] == 4  # h1, h2, h3, late_bot (a bot only from the next day)
    assert (qa["t15_peak_per_min"], qa["t15_peak_minute"]) == (3, 1)
    assert qa["t15_posts_place"] == 2  # 青森 and "Aomori!", not "aomoriya"
    assert qa["t15_lift"] == pytest.approx(5 / (15 * 2 / 1440))
    assert qa["window_complete"] is True and qa["place_terms"] == ["aomori", "青森"]


def test_first_hour_for_the_exploratory_analysis(features):
    qa = features["qa"]
    assert (qa["eda_t60_posts_all"], qa["eda_t60_posts"], qa["eda_t60_posts_place"]) == (10, 8, 3)
    assert (qa["eda_t60_peak_per_min"], qa["eda_t60_peak_minute"]) == (3, 1)


def test_concurrent_quakes_and_quakes_without_posts(features):
    assert [features[q]["t15_concurrent_quakes"] for q in ("qa", "qb", "qd")] == [1, 2, 1]
    assert features["qb"]["t15_posts_place"] == 0  # no place names
    qc = features["qc"]
    assert qc["window_complete"] is False  # the 24 h before T0 start before the study period
    assert (qc["t15_posts"], qc["t15_peak_per_min"], qc["t15_peak_minute"], qc["t15_lift"]) == (0, 0, None, None)


def test_verdict_of_the_post_day_and_hour_buckets(features):
    qe = features["qe"]
    assert qe["t0_posts_60m"] == 1  # late2 was a person on June 30
    assert (qe["t15_posts_all"], qe["t15_posts"]) == (2, 1)  # and a bot on July 1
