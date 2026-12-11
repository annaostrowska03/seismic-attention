"""Stream vs batch for the Bluesky earthquake features (docs/bluesky_features.md, section 4).

Posts arrive as Parquet files in indexed_ts order and Spark Structured Streaming reads one file per
micro-batch. After each micro-batch the stream computes the features of the earthquakes whose T0+15
has passed (stream.features_at), with bot verdicts from daily author tables, as the replay does.
The batch table uses the verdict history. Both must give the same features for every earthquake.

Needs Java; run in the Spark container with: python scripts/run_spark_tests.py -k features_stream
Must stay compatible with Python 3.8 (Spark containers).
"""
import os
import random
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
from seismic_attention.bot_filter.history import verdict_history  # noqa: E402
from seismic_attention.bsky_features import places  # noqa: E402
from seismic_attention.bsky_features.quake_features import quake_features  # noqa: E402
from seismic_attention.bsky_features.stream import MODEL_COLUMNS, features_at, verdicts_from_tables  # noqa: E402

DAY1 = datetime(2024, 6, 9, tzinfo=timezone.utc)
POSTS = ("uri string, did string, text string, t_event timestamp, indexed_ts timestamp, in_period boolean, "
         "unrelated_candidate boolean")
QUAKES = "id string, time timestamp, place_terms array<string>, place_regex string"
TEXTS = ["地震だ 青森", "felt the quake in Aomori", "big earthquake", "earthquake in chile", "揺れた", "quake?",
         "tsunami warning", None]
FILES = 8


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("test-bsky-features-stream")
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


def make_posts(rng):
    rows = []

    def add(did, text, t_event, lag_s, unrelated=False):
        n = len(rows) + 1  # the microseconds keep indexed_ts unique
        rows.append((f"p{n}", did, text, t_event, t_event + timedelta(seconds=lag_s, microseconds=n), True,
                     unrelated))

    for _ in range(700):  # people; some posts are indexed late (10 min, 25 min, 2 h)
        add(f"h{rng.randrange(15)}", rng.choice(TEXTS), DAY1 + timedelta(seconds=rng.uniform(0, 3 * 86400)),
            rng.choice([1, 2, 5, 30, 90, 600, 1500, 7200]), unrelated=rng.random() < 0.05)
    for i in range(55):  # an alert bot: a bot from day 2 on (template rule)
        add("alert", f"Alert: M{i % 9}.{i % 7} at {i} km depth near town {i}",
            DAY1 + timedelta(minutes=40 * i + 7 * (i // 25)), 3)
    for i in range(42):  # an account posting only images: a bot from day 2 on (empty feed rule)
        add("images", "" if i % 2 else "  ", DAY1 + timedelta(minutes=61 * i + 13), 2)
    return rows


def make_quakes():
    aomori = places.place_terms("2025 Aomori Prefecture, Japan Earthquake", 41.0, 142.2)
    chile = places.place_terms("45 km W of Ovalle, Chile", -30.6, -71.7)
    spec = [("q1", 1, 0, 3, aomori), ("q2", 1, 5, 20, chile), ("q3", 1, 5, 31, []), ("q4", 1, 11, 59, aomori),
            ("q5", 1, 23, 50, aomori), ("q6", 2, 8, 0, chile), ("q7", 2, 23, 30, aomori)]
    return [(qid, DAY1 + timedelta(days=d, hours=h, minutes=m), terms, places.place_regex(terms))
            for qid, d, h, m, terms in spec]


def write_files(spark, rows, folder, staging):
    """The posts in indexed_ts order, FILES Parquet files with increasing modification times."""
    rows = sorted(rows, key=lambda r: r[4])
    size = -(-len(rows) // FILES)
    os.makedirs(folder)
    for k in range(FILES):
        out = os.path.join(staging, str(k))
        spark.createDataFrame(rows[k * size:(k + 1) * size], POSTS).coalesce(1).write.parquet(out)
        part = [f for f in os.listdir(out) if f.startswith("part-") and f.endswith(".parquet")][0]
        target = os.path.join(folder, f"posts_{k:03d}.parquet")
        shutil.move(os.path.join(out, part), target)
        os.utime(target, (1_700_000_000 + k, 1_700_000_000 + k))


def test_stream_gives_the_batch_features(spark, tmp_path):
    rows = make_posts(random.Random(5))
    posts = spark.createDataFrame(rows, POSTS)
    quakes = spark.createDataFrame(make_quakes(), QUAKES)
    batch = {r["id"]: r.asDict() for r in
             quake_features(posts, quakes, verdict_history(posts)).select(*MODEL_COLUMNS).collect()}

    # the batch layer of the replay: an author table for every (simulated) midnight
    for day in range(4):
        date = (DAY1 + timedelta(days=day)).date().isoformat()
        rules.author_table(posts, until=date).write.parquet(str(tmp_path / "authors_until" / f"until={date}"))
    verdicts = verdicts_from_tables(spark.read.parquet(str(tmp_path / "authors_until")))

    write_files(spark, rows, str(tmp_path / "in"), str(tmp_path / "staging"))
    seen_dir = str(tmp_path / "seen")
    done, emitted, batches = set(), [], []

    def handle(micro_batch, batch_id):
        micro_batch.write.mode("append").parquet(seen_dir)
        seen = spark.read.parquet(seen_dir)
        clock = seen.agg(F.date_format(F.max("indexed_ts"), "yyyy-MM-dd HH:mm:ss.SSSSSS")).first()[0]
        new = features_at(seen, quakes, verdicts, clock, done).collect()
        done.update(r["id"] for r in new)
        emitted.extend(new)
        batches.append(batch_id)

    query = (
        spark.readStream.schema(POSTS).option("maxFilesPerTrigger", 1).parquet(str(tmp_path / "in"))
        .writeStream.foreachBatch(handle).option("checkpointLocation", str(tmp_path / "checkpoint"))
        .trigger(availableNow=True).start()
    )
    query.awaitTermination(600)
    # the last tick of the controller: one hour after the last earthquake
    end = (max(q[1] for q in make_quakes()) + timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    emitted.extend(features_at(spark.read.parquet(seen_dir), quakes, verdicts, end, done).collect())

    assert len(batches) == FILES
    stream = {r["id"]: r.asDict() for r in emitted}
    assert len(emitted) == len(stream) == len(batch) == 7  # every earthquake once
    for qid, row in stream.items():
        assert row["emitted_at"] >= row["t0"] + timedelta(minutes=15)
        assert {c: row[c] for c in MODEL_COLUMNS} == batch[qid], qid
    # the example exercises what it should: bots or unrelated posts, place names, a quake nearby
    assert any(r["t15_posts"] < r["t15_posts_all"] for r in batch.values())
    assert any(r["t15_posts_place"] > 0 for r in batch.values())
    assert batch["q2"]["t15_concurrent_quakes"] == 1
