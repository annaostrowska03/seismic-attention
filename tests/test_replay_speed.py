"""Speed layer of the replay without Kafka: micro-batches of controller lines go straight to
SpeedLayer.process (docs/replay.md, section 3).

Checks: features equal to the batch function on the same posts; clock lines that arrive out of order do
not move the clock early; earthquakes before the start are not predicted; the batch model version is
chosen by valid_from; labels are learnt only when they arrive, also for earthquakes predicted before
the start (pending.json); every prediction keeps T0, T0+15 and when it came out; an earthquake computed
late still gets the bot verdicts of its whole baseline; copies of posts (in a file, or a file delivered
again) are counted and dropped, one post per uri is kept.

Needs Java; run in the Spark container with: python scripts/run_spark_tests.py -k replay_speed
Must stay compatible with Python 3.8 (Spark containers).
"""
import json
import os
import random
import shutil
import time
from datetime import date, datetime, timedelta

import pytest

if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
    pytest.skip("Java not found - run Spark tests with: python scripts/run_spark_tests.py",
                allow_module_level=True)

pytest.importorskip("pyspark")

os.environ["TZ"] = "UTC"  # as in spark_replay_stream.py: collected timestamps are naive local times
if hasattr(time, "tzset"):
    time.tzset()

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from seismic_attention.bsky_features.places import place_regex, place_terms  # noqa: E402
from seismic_attention.bsky_features.quake_features import quake_features  # noqa: E402
from seismic_attention.bsky_features.stream import MODEL_COLUMNS, verdicts_from_tables  # noqa: E402
from seismic_attention.config import PERIOD_END, PERIOD_START  # noqa: E402
from seismic_attention.ingest.keywords import load_keywords  # noqa: E402
from seismic_attention.preprocess.bluesky import add_flags  # noqa: E402
from seismic_attention.replay.controller import iso, utc_now, write_json  # noqa: E402
from seismic_attention.model import contract, online_model  # noqa: E402
from seismic_attention.replay.models import train_batch  # noqa: E402
from seismic_attention.replay.registry import HadoopFiles, Registry  # noqa: E402
from seismic_attention.replay.serving import JsonlSink  # noqa: E402
from seismic_attention.replay.speed import LINE_SCHEMA, SpeedLayer, verdict_days  # noqa: E402

START = datetime(2024, 6, 10)
QUAKES = [  # id, T0, place, latitude, longitude, magnitude
    ("q_old", START - timedelta(hours=3), "10 km E of Hachinohe, Japan", 40.5, 141.6, 5.0),
    ("q_pre", START - timedelta(minutes=10), "20 km S of Aomori, Japan", 40.6, 140.7, 5.5),
    ("q_a", START + timedelta(hours=2), "Aomori Prefecture, Japan", 41.0, 142.2, 6.8),
    ("q_b", START + timedelta(hours=2, minutes=5), "off the east coast of Honshu, Japan", 40.9, 143.0, 4.9),
]
TEXTS = ["地震だ 青森", "felt the quake in Aomori", "big earthquake", "揺れた", "quake?", "tsunami warning",
         "earthquake simulator game", ""]
HUMANS = [f"did:plc:human{i}" for i in range(25)]
BOT = "did:plc:alertbot"


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("test-replay-speed")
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
    """Raw post lines (as from the controller) with the time Bluesky indexed them."""
    posts = []
    for i in range(900):
        created = START + timedelta(minutes=rng.uniform(-25 * 60, 4 * 60))
        if i % 9 == 0:  # bursts right after the two big earthquakes
            created = START + timedelta(hours=2, minutes=rng.uniform(0, 30))
        lag = rng.choice([0.2, 0.5, 1, 2, 5, 30])  # minutes; some posts become visible late
        indexed = created + timedelta(minutes=lag)
        did = BOT if i % 11 == 0 else rng.choice(HUMANS)
        line = {"uri": f"at://post/{i}", "createdAt": iso(created), "indexedAt": iso(indexed),
                "text": rng.choice(TEXTS), "langs": ["ja"], "did": did, "author_created": None,
                "reply": False, "likes": 0, "reposts": 0}
        posts.append((indexed, json.dumps(line, ensure_ascii=False)))
    posts.append(posts[5])  # a copy of a post, as in the raw files
    posts.sort(key=lambda p: p[0])
    return posts


def quake_line(q):
    qid, t0, place, lat, lon, mag = q
    return json.dumps({"quake": {"id": qid, "time": iso(t0), "mag": mag, "latitude": lat, "longitude": lon,
                                 "depth_km": 10.0, "place": place}})


def files(posts, labels):
    """The controller's files: preload (posts up to the start, earthquakes q_old and q_pre), then 5-minute
    steps until START + 4 h, then the end line."""
    out, seq = [], 0

    def beat(clock, end=False):
        nonlocal seq
        line = json.dumps({"replay": {"seq": seq, "clock": iso(clock), "wall": iso(utc_now()),
                                      "end": end, "preload": seq == 0, "posts": 0, "quakes": 0, "labels": 0}})
        seq += 1
        return line

    preload = [p for t, p in posts if t <= START] + [quake_line(q) for q in QUAKES if q[1] <= START]
    out.append(preload + [beat(START)])
    clock = START
    while clock < START + timedelta(hours=4):
        nxt = clock + timedelta(minutes=5)
        lines = [p for t, p in posts if clock < t <= nxt]
        lines += [quake_line(q) for q in QUAKES if clock < q[1] <= nxt]
        lines += [json.dumps({"label": lab}) for t, lab in labels if clock < t <= nxt]
        out.append(lines + [beat(nxt)])
        clock = nxt
    out.append([beat(clock, end=True)])
    return out


def verdict_tables(spark, root):
    """Author tables of the batch layer: the alert bot is a bot from the start day on."""
    for day in (START - timedelta(days=2), START - timedelta(days=1), START):
        rows = [(d, d == BOT and day >= START) for d in HUMANS + [BOT]]
        (spark.createDataFrame(rows, "did string, is_bot boolean").coalesce(1).write.mode("overwrite")
         .parquet(f"{root}/until={day:%Y-%m-%d}"))


def test_speed_layer_matches_batch(spark, tmp_path):
    rng = random.Random(11)
    replay = tmp_path / "replay"
    authors = f"file://{tmp_path}/authors_until"
    verdict_tables(spark, authors)
    write_json(replay / "state.json", {"start": iso(START), "clock": iso(START + timedelta(hours=5))})

    registry = Registry(f"file://{tmp_path}/models", HadoopFiles(spark))  # as hdfs:///models/coverage
    rows = contract.synthetic_rows(400, seed=1)
    fmt, first, info = train_batch(spark, rows[:200])
    registry.register("batch", first, fmt, iso(START), info)
    fmt, second, info = train_batch(spark, rows)
    registry.register("batch", second, fmt, iso(START + timedelta(hours=2, minutes=10)), info)
    registry.register("online", online_model.create_model(), "pickle", iso(START), {"learned": 0})
    old_x = online_model.features({"mag": 5.0, "t15_posts": 3, "t15_posts_place": 1})
    write_json(replay / "input" / "pending.json", {"q_old": old_x})

    labels = [(START + timedelta(minutes=30), {"id": "q_old", "t0": iso(QUAKES[0][1]),
                                               "known_at": iso(START + timedelta(minutes=30)), "covered": True,
                                               "aftershock": False}),
              (START + timedelta(hours=3), {"id": "q_pre", "t0": iso(QUAKES[1][1]),
                                            "known_at": iso(START + timedelta(hours=3)), "covered": False,
                                            "aftershock": False}),
              (START + timedelta(hours=3), {"id": "q_unknown", "t0": iso(START),
                                            "known_at": iso(START + timedelta(hours=3)), "covered": True}),
              # q_b, 5 minutes after the M6.8 q_a and 70 km from it: an aftershock, predicted but not learnt
              (START + timedelta(hours=3, minutes=30), {"id": "q_b", "t0": iso(QUAKES[3][1]),
                                                        "known_at": iso(START + timedelta(hours=3, minutes=30)),
                                                        "covered": True, "aftershock": True})]
    posts = make_posts(rng)
    batches = files(posts, labels)

    features_path = f"file://{tmp_path}/stream_features"
    layer = SpeedLayer(spark, replay, authors, registry,
                       prediction_sinks=[JsonlSink(replay / "out" / "predictions.jsonl")],
                       feature_path=features_path)

    def feed(lines, batch_id):
        layer.process(spark.createDataFrame([(line,) for line in lines], "line string"), batch_id)

    feed(batches[0], 0)  # preload
    assert layer.clock == START
    # file 2 arrives before file 1: the clock waits for file 1
    feed(batches[2], 1)
    assert layer.clock == START
    feed(batches[1], 2)
    assert layer.clock == START + timedelta(minutes=10)
    feed([p for _, p in posts[:50]], 99)  # NiFi delivers the start of a file again: every line a repeat,
    # some of them already gone from memory (older than clock - 25 h)
    for i, lines in enumerate(batches[3:], start=3):
        feed(lines, i)
    assert layer.ended and layer.clock == START + timedelta(hours=4)

    # --- features equal to the batch function on the same posts
    parsed = spark.createDataFrame([(p,) for _, p in posts], "line string").select(
        F.from_json("line", LINE_SCHEMA).alias("m")).select("m.*")
    flagged = add_flags(parsed.withColumn("file_date", F.lit(None).cast("string"))
                        .withColumn("n_copies", F.lit(1).cast("long")), PERIOD_START, PERIOD_END,
                        exclude_terms=load_keywords().exclude_terms)
    batch_posts = (flagged.where("in_period").dropDuplicates(["uri"])
                   .select("uri", "did", "text", "t_event", "indexed_ts", "unrelated_candidate"))
    quakes = spark.createDataFrame(
        [(q[0], q[1], place_terms(q[2], q[3], q[4]), place_regex(place_terms(q[2], q[3], q[4]))) for q in QUAKES],
        "id string, time timestamp, place_terms array<string>, place_regex string")
    verdicts = verdicts_from_tables(spark.read.option("basePath", authors).parquet(authors))
    expected = {r["id"]: r.asDict() for r in
                quake_features(batch_posts, quakes, verdicts).select(*MODEL_COLUMNS).collect()}
    stream = {r["id"]: r.asDict() for r in spark.read.parquet(features_path).select(*MODEL_COLUMNS).collect()}
    assert sorted(stream) == ["q_a", "q_b", "q_pre"]  # q_old was due before the start
    for qid, row in stream.items():
        assert row == expected[qid], qid
    assert stream["q_a"]["t15_posts"] > 0 and stream["q_a"]["t15_concurrent_quakes"] == 1

    # --- explicit deduplication: arrived = repeats + kept, one post per uri
    released = [json.loads(line)["uri"] for lines in batches for line in lines if '"uri"' in line]
    assert len(released) - len(set(released)) == 1  # the copy of posts[5]; posts indexed after the end never come
    dedup = layer.summary()["post_lines"]
    assert dedup["arrived"] == len(released) + 50 and dedup["repeats"] == 1 + 50
    assert dedup["kept"] == len(set(released))
    assert dedup["kept_in_period"] == batch_posts.where(F.col("uri").isin(sorted(set(released)))).count()

    # --- predictions
    predictions = {p["id"]: p for p in map(json.loads,
                                           (replay / "out" / "predictions.jsonl").read_text().splitlines())}
    assert sorted(predictions) == ["q_a", "q_b", "q_pre"]
    a, pre = predictions["q_a"], predictions["q_pre"]
    assert a["t0"] == iso(QUAKES[2][1]) and a["t_features"] == iso(QUAKES[2][1] + timedelta(minutes=15))
    assert a["emitted_sim"] == iso(START + timedelta(hours=5))  # the controller's clock (state.json)
    assert a["latency_sim_min"] == pytest.approx(5 * 60 - 135)
    assert a["latency_real_s"] is not None and a["latency_real_s"] >= 0
    assert pre["batch_version"] == 1 and a["batch_version"] == 2  # chosen by valid_from at T0+15
    assert 0 < a["p_batch"] < 1 and 0 < a["p_online"] < 1
    assert pre["online_learned"] == 0 and a["online_learned"] == 1  # q_old's label came at START+30 min
    assert layer.online_learned == 2  # q_old and q_pre; q_unknown has no inputs; q_b is an aftershock
    assert [r["valid_from"] for r in registry.versions("online")] == [iso(START)]  # no new day yet
    assert layer.counts["learned"] == 2 and layer.counts["labels_without_inputs"] == 1
    assert layer.counts["labels_of_aftershocks_not_learnt"] == 1 and "q_b" not in layer.x_for_label
    assert "q_b" in predictions  # an aftershock is still predicted
    assert layer.summary()["counts"]["predictions"] == 3


def test_verdict_days_cover_the_baseline_of_a_late_earthquake():
    """A stream that lags behind computes an earthquake long after its T0 + 15. Its 24-hour baseline can
    then start before clock - 25 h, and the posts there still need the verdicts of their own day (the
    first DAG run with models missed the verdicts of 6.12 for an earthquake at 23:55 on 7.12)."""
    t0 = datetime(2025, 12, 7, 23, 55)
    three_days = [date(2025, 12, 6), date(2025, 12, 7), date(2025, 12, 8)]
    assert verdict_days([t0], t0 + timedelta(minutes=15)) == three_days  # on time
    assert verdict_days([t0], t0 + timedelta(hours=2)) == three_days  # late: clock - 25 h is on 7.12
    assert verdict_days([], datetime(2025, 12, 8, 12)) == [date(2025, 12, 7), date(2025, 12, 8)]
