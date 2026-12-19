"""Spark checks of availability time and exact causal bot-rule snapshots."""
import json
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession, functions as F

import spark_burst_data as data
from seismic_attention.bot_filter import rules
from seismic_attention.bot_filter.history import verdict_history

SCHEMA = ("uri string, did string, text string, t_event timestamp, indexed_ts timestamp, "
          "in_period boolean, unrelated_candidate boolean, is_clean boolean")
T0 = datetime(2024, 1, 1, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("test-burst-data")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.catalogImplementation", "in-memory")
         .config("spark.hadoop.fs.defaultFS", "file:///")
         .config("spark.jars.packages", "").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def post(uri, did, text, event, index=None, unrelated=False):
    return (uri, did, text, event, event if index is None else index, True, unrelated, True)


def sample(spark):
    day2, day3 = T0 + timedelta(days=1), T0 + timedelta(days=2)
    rows = [post("empty-%d" % i, "empty", "", T0 + timedelta(minutes=i),
                 day2 + timedelta(hours=1) if i == 19 else None) for i in range(20)]
    rows += [post("q2", "empty", "", day2), post("q3", "empty", "", day3)]
    rows += [post("template-%d" % i, "template",
                  "Earthquake automatic notification magnitude %d" % i,
                  T0 + timedelta(minutes=i), day2 + timedelta(hours=1) if i == 19 else None)
             for i in range(20)]
    rows += [post("t2", "template", "hello", day2), post("t3", "template", "hello", day3)]
    # Two distinct EVENT dates become available on the same UTC day.
    rows += [post("a1", "active", "x", T0, day2 + timedelta(minutes=2)),
             post("a2", "active", "y", day2 + timedelta(minutes=3)),
             post("a3", "active", "z", day3)]
    return data.prepare_posts(spark.createDataFrame(rows, SCHEMA))


def test_causal_verdicts_against_original_rule_at_exact_cutoff(spark):
    posts = sample(spark).cache()
    causal = data.causal_verdict_history(posts).cache()
    legacy = verdict_history(posts).cache()
    try:
        by_key = {(r.did, r.day.isoformat()): r.asDict() for r in causal.collect()}
        old = {(r.did, r.day.isoformat()): r.asDict() for r in legacy.collect()}
        fields = data.STAT_COLUMNS + ("is_bot", "rule_volume", "rule_template", "rule_empty_feed")
        # Ground truth uses existing rule implementation on the exact historical prefix.
        for day in ("2024-01-02", "2024-01-03"):
            cut = F.to_timestamp(F.lit(day))
            reference = rules.author_table(posts.where(F.col("t_available") < cut), until=day)
            known = {r.did: r.asDict() for r in reference.collect()}
            for (did, date), row in by_key.items():
                if date != day:
                    continue
                expected = known.get(did, {})
                for field in fields:
                    assert row[field] == expected.get(field, False if field.startswith("rule_") or field == "is_bot" else 0)
        assert old["empty", "2024-01-02"]["is_bot"]
        assert not by_key["empty", "2024-01-02"]["is_bot"]
        assert old["template", "2024-01-02"]["is_bot"]
        assert not by_key["template", "2024-01-02"]["is_bot"]
        assert by_key["empty", "2024-01-03"]["is_bot"]
        assert by_key["active", "2024-01-03"]["active_days"] == 2

        comparison = data.compare_verdicts(causal, legacy)
        audit = data.verdict_audit(comparison)
        assert audit["author_days_bot_changed"] == 2
        # The two changed verdicts label q2 and t2, not their later q3/t3.
        labels = data.labelled_posts(posts, causal, comparison)
        result = labels.agg(*data.audit_columns()).first().asDict()
        assert result["bot_verdict_changed_visible"] == 2
        assert result["legacy_bot_only_visible"] == 2
    finally:
        for frame in (legacy, causal, posts):
            frame.unpersist()


def test_availability_grid_filtering_and_cutoff(spark):
    t = T0
    rows = [
        post("late", "a", "felt", t + timedelta(seconds=1), t + timedelta(minutes=1)),
        post("future-client", "b", "felt", t + timedelta(minutes=2), t + timedelta(minutes=1)),
        post("unrelated", "c", "game", t + timedelta(minutes=2), unrelated=True),
        post("bot", "d", "alert", t + timedelta(minutes=2)),
        post("cutoff", "e", "felt", t + timedelta(minutes=3), t + timedelta(days=1)),
        ("unknown-index", "e", "felt", t + timedelta(minutes=3), None, True, False, False),
        post("next-year", "f", "felt", datetime(2025, 1, 1, tzinfo=timezone.utc)),
    ]
    posts = data.prepare_posts(spark.createDataFrame(rows, SCHEMA), "2024-01-01", "2024-01-02")
    # Use known verdicts to independently test the counting logic.
    labelled = (posts.withColumn("is_bot", F.col("did") == "d")
                .withColumn("human", ~F.col("is_bot") & ~F.col("unrelated_candidate"))
                .withColumn("legacy_is_bot", F.col("is_bot"))
                .withColumn("legacy_human", F.col("human")))
    minutes = data.minute_counts(labelled, "2024-01-01", "2024-01-02").collect()
    assert len(minutes) == 1440
    assert [(r["all"], r.no_bots, r.human) for r in minutes[:4]] == [
        (0, 0, 0), (1, 1, 1), (3, 2, 1), (0, 0, 0)]
    assert sum(r["all"] for r in minutes) == 4
    a = labelled.agg(*data.audit_columns("2024-01-01", "2024-01-02")).first()
    assert a.event_year_posts == 6 and a.available_in_year == 4
    assert a.missing_index_time == a.available_after_cutoff == a.client_time_after_index == 1
    assert a.shifted_minute_visible == 1 and a.shifted_day == 1


def test_preparation_cli_outputs_and_no_overwrite(spark, tmp_path):
    source = tmp_path / "posts"
    spark.createDataFrame([post("p", "a", "felt", T0)], SCHEMA).write.parquet(source.as_uri())
    out = tmp_path / "out"
    data.run(spark, source.as_uri(), out, "2024-01-01", "2024-01-02")
    summary = json.loads((out / "audit_summary.json").read_text())
    assert summary["minutes"]["minutes"] == 1440
    assert summary["minutes"]["total_all"] == summary["minutes"]["total_human"] == 1
    assert summary["verdicts"]["author_days_bot_changed"] == 0
    assert list((out / "minute_counts").glob("part-*.csv"))
    assert list((out / "daily_index_audit").glob("part-*.csv"))
    with pytest.raises(FileExistsError):
        data.run(spark, source.as_uri(), out, "2024-01-01", "2024-01-02")
