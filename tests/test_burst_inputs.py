"""Spark tests of the sparse, causal geographical evidence export."""
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession
from spark_burst_inputs import place_matches

T0 = datetime(2024, 6, 1, 0, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("test-burst-inputs")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.catalogImplementation", "in-memory")
         .config("spark.hadoop.fs.defaultFS", "file:///")
         .config("spark.jars.packages", "").getOrCreate())
    yield s
    s.stop()


def test_place_evidence_visibility_and_dedup(spark):
    q = spark.createDataFrame([("q",T0,"tokyo")],"id string,time timestamp,place_regex string")
    def t(minute):
        return T0+timedelta(minutes=minute)
    posts = spark.createDataFrame([
        ("d1","Tokyo quake",t(1),t(3),False,True),
        ("d1","Tokyo again",t(2),t(3),False,True), # same author + available minute
        ("d2","Tokyo alert",t(1),t(4),True,False),
        ("d3","Tokyo old",t(-5),t(5),False,True), # pre-event post
        ("d4","Tokyo late",t(1),t(60),False,True), # outside 60m
        ("d5","elsewhere",t(1),t(4),False,True),
    ],"did string,text string,t_event timestamp,t_available timestamp,is_bot boolean,human boolean")
    rows = sorted(place_matches(q,posts).collect(),key=lambda r:r.minute_end)
    assert len(rows)==2
    epoch=int(T0.timestamp()//60)
    assert [(r.minute_end,r.no_bots,r.human) for r in rows]==[(epoch+4,1,1),(epoch+5,0,0)]
    assert len(rows[0].author)==64 and rows[0].author!="d1"


def test_2025_counts_include_late_2024_events_but_exclude_before_and_after(spark):
    import spark_burst_data as data
    from pyspark.sql import functions as F
    from seismic_attention.bsky_features.quake_features import label_posts
    end = datetime(2025,1,1,tzinfo=timezone.utc)
    rows = [
        ("prior","a","test",end-timedelta(minutes=2),end-timedelta(minutes=1),True,False,True),
        ("late","a","test",end-timedelta(minutes=1),end,True,False,True),
        ("current","a","test",end,end,True,False,True),
        ("future","a","test",end+timedelta(days=365),end+timedelta(days=365),True,False,True),
    ]
    posts=data.prepare_posts(spark.createDataFrame(rows,
        "uri string,did string,text string,t_event timestamp,indexed_ts timestamp,"
        "in_period boolean,unrelated_candidate boolean,is_clean boolean"),"2024-01-01","2026-01-01")
    assert {r.uri for r in data.visible_posts(posts,"2025-01-01","2026-01-01").collect()}=={"late","current"}
    labelled=label_posts(posts,data.causal_verdict_history(posts))
    counted=(labelled.withColumn("legacy_human",F.col("human"))
             .withColumn("legacy_is_bot",F.col("is_bot")))
    grid=data.minute_counts(counted,"2025-01-01","2025-01-02")
    row=grid.first()
    assert row["all"]==row.no_bots==row.human==2
