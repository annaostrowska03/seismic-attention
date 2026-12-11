"""Batch layer of the replay (docs/replay.md, section 4), run by Airflow before the replay and at every
simulated midnight. Dates come from data/processed/replay/state.json (written by the controller's reset).

    spark-submit /opt/app/scripts/spark_replay_batch.py init
    spark-submit /opt/app/scripts/spark_replay_batch.py day --day 2025-12-06

init:
  - empties the HDFS outputs of an earlier run (predictions, stream features, checkpoint)
  - input of the controller (data/processed/replay/input): posts indexed from 26 h before the start to
    the end (posts.tsv, from the curated table), earthquakes (quakes.jsonl, the same earthquakes and
    place data as the feature table), labels that become known during the replay (labels.jsonl)
  - author tables until=<day> for the start day and the 2 days before (the stream's first baselines)
  - batch model v1: trained on the labels known at the start (T0 + 48 h <= start)
  - online model v1: test-then-train over 2024-01-01 .. start with labels 48 h late (warm start), and the
    inputs of the earthquakes whose labels arrive only during the replay (pending.json)
day: the author table until=<day> and a new batch model trained on the labels known at <day> 00:00.
Both print one "SUMMARY {...}" line and write it to data/processed/replay/out/.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

os.environ["TZ"] = "UTC"  # collected Spark timestamps become naive datetimes in this time zone
if hasattr(time, "tzset"):  # not on Windows
    time.tzset()

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))  # /opt/app/src in the containers
sys.path.insert(0, str(ROOT / "scripts"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from seismic_attention.bot_filter import rules  # noqa: E402
from seismic_attention.replay.controller import iso, parse_time, read_json, write_json  # noqa: E402
from seismic_attention.replay.models import (BatchLogistic, OnlineLogistic, model_input,  # noqa: E402
                                             prequential, scores)
from seismic_attention.replay.registry import Registry  # noqa: E402
from spark_bsky_features import period_quakes  # noqa: E402

HDFS = "hdfs://namenode:9000"
POSTS = f"{HDFS}/curated/bsky/posts"
USGS = f"{HDFS}/history/usgs_history"
LABELS = f"{HDFS}/curated/coverage_labels"
FEATURES = f"{HDFS}/curated/bsky/quake_features"
AUTHORS_UNTIL = f"{HDFS}/curated/bsky/authors_until"
PREDICTIONS = f"{HDFS}/serving/replay/predictions"
STREAM_FEATURES = f"{HDFS}/replay/stream_features"
CHECKPOINT = f"{HDFS}/checkpoints/replay_stream"
REPLAY = ROOT / "data" / "processed" / "replay"
LABEL_DELAY = timedelta(hours=48)
WINDOW = timedelta(minutes=15)
PRELOAD = timedelta(hours=26)
QUAKES_BEFORE = timedelta(hours=2)
MODEL_COLUMNS = ["t15_posts", "t15_lift", "t15_posts_place", "t0_posts_60m", "t15_concurrent_quakes"]


def session(name):
    return (SparkSession.builder.appName(name).config("spark.sql.session.timeZone", "UTC").getOrCreate())


def _fs(spark, path):
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jvm_path.getFileSystem(spark._jsc.hadoopConfiguration()), jvm_path


def exists(spark, path):
    fs, p = _fs(spark, path)
    return fs.exists(p)


def delete(spark, path):
    fs, p = _fs(spark, path)
    return fs.delete(p, True) if fs.exists(p) else False


def author_tables(spark, days, rebuild=False):
    """Author table of the bot filter as known at the start of each day (= spark_bot_filter.py --until)."""
    posts = spark.read.parquet(POSTS)
    done = {}
    for day in days:
        path = f"{AUTHORS_UNTIL}/until={day.isoformat()}"
        if exists(spark, path) and not rebuild:
            done[day.isoformat()] = "kept"
            continue
        started = time.time()
        rules.author_table(posts, until=day.isoformat()).coalesce(1).write.mode("overwrite").parquet(path)
        done[day.isoformat()] = f"written in {time.time() - started:.0f} s"
    return done


def labelled_quakes(spark):
    """Every earthquake with its T0+15 features, magnitude and label (None = unknown): dicts by T0."""
    quakes = period_quakes(spark.read.parquet(USGS)).select("id", "mag")
    labels = spark.read.parquet(LABELS).select("id", "covered")
    rows = (spark.read.parquet(FEATURES).select("id", "t0", *MODEL_COLUMNS)
            .join(quakes, "id").join(labels, "id", "left").orderBy("t0", "id").collect())
    return [r.asDict() for r in rows]


def train_batch(rows, known_by):
    """Placeholder batch model on all labels known at ``known_by`` (T0 + 48 h <= known_by)."""
    train = [r for r in rows if r["covered"] is not None and r["t0"] + LABEL_DELAY <= known_by]
    started = time.time()
    xs, ys = [model_input(r) for r in train], [int(r["covered"]) for r in train]
    model = BatchLogistic().fit(xs, ys)
    info = {"labels_known_by": iso(known_by), "n_train": len(train),
            "last_t0": iso(max(r["t0"] for r in train)), "iterations": model.iterations,
            "train_scores": scores([model.predict_proba(x) for x in xs], ys),
            "seconds": round(time.time() - started, 1)}
    return model, info


def warm_start(rows, start):
    """Online placeholder after test-then-train over the history before ``start`` (labels 48 h late)."""
    quakes = [(r["id"], r["t0"] + WINDOW, model_input(r), None if r["covered"] is None else int(r["covered"]),
               r["t0"] + LABEL_DELAY) for r in rows]
    model = OnlineLogistic()
    predictions, pending = prequential(quakes, model, until=start)
    labelled = [(p, y) for _, p, y in predictions if y is not None]
    t0 = {r["id"]: r["t0"] for r in rows}
    recent = [(p, y) for qid, p, y in predictions if y is not None and t0[qid] >= start - timedelta(days=90)]
    info = {"test_then_train_until": iso(start), "predicted": len(predictions), "learned": model.n,
            "pending_labels": len(pending),
            "prequential_all": scores([p for p, _ in labelled], [y for _, y in labelled]),
            "prequential_last_90_days": scores([p for p, _ in recent], [y for _, y in recent])}
    waiting = set(pending)
    inputs = {r["id"]: model_input(r) for r in rows if r["id"] in waiting}
    return model, info, inputs


def export_input(spark, start, end, rows, folder):
    """posts.tsv, quakes.jsonl and labels.jsonl for the controller."""
    folder.mkdir(parents=True, exist_ok=True)
    low, high = start - PRELOAD, end
    stamp = F.date_format("indexed_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    raw = F.to_json(F.struct(
        "uri", F.col("created_at_raw").alias("createdAt"), F.col("indexed_at_raw").alias("indexedAt"), "text",
        "langs", "did", F.col("author_created_raw").alias("author_created"), "reply", "likes", "reposts"))
    posts = (spark.read.parquet(POSTS)
             .where((F.col("indexed_ts") > F.lit(iso(low)).cast("timestamp"))
                    & (F.col("indexed_ts") <= F.lit(iso(high)).cast("timestamp")))
             .orderBy("indexed_ts", "uri").select(stamp.alias("t"), raw.alias("line")).collect())
    with open(folder / "posts.tsv", "w", encoding="utf-8", newline="\n") as f:
        for r in posts:
            f.write(f"{r['t']}\t{r['line']}\n")

    quakes = (period_quakes(spark.read.parquet(USGS))
              .where((F.col("time") >= F.lit(iso(start - QUAKES_BEFORE)).cast("timestamp"))
                     & (F.col("time") <= F.lit(iso(end)).cast("timestamp")))
              .orderBy("time", "id")
              .select("id", F.date_format("time", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("time"), "mag",
                      "latitude", "longitude", "depth_km", "place").collect())
    with open(folder / "quakes.jsonl", "w", encoding="utf-8", newline="\n") as f:
        for r in quakes:
            f.write(json.dumps(r.asDict(), ensure_ascii=False) + "\n")

    labels = [r for r in rows if r["covered"] is not None and start < r["t0"] + LABEL_DELAY <= end]
    with open(folder / "labels.jsonl", "w", encoding="utf-8", newline="\n") as f:
        for r in labels:
            f.write(json.dumps({"id": r["id"], "t0": iso(r["t0"]), "known_at": iso(r["t0"] + LABEL_DELAY),
                                "covered": bool(r["covered"])}) + "\n")
    return {"posts": len(posts), "quakes": len(quakes), "labels": len(labels)}


def report(name, summary):
    print("SUMMARY " + json.dumps(summary, sort_keys=True, default=str))
    write_json(REPLAY / "out" / f"{name}.json", summary)


def init(spark, state):
    start, end = parse_time(state["start"]), parse_time(state["end"])
    started = time.time()
    cleared = {path: delete(spark, path) for path in (PREDICTIONS, STREAM_FEATURES, CHECKPOINT)}
    rows = labelled_quakes(spark)
    exported = export_input(spark, start, end, rows, REPLAY / "input")
    tables = author_tables(spark, [(start - timedelta(days=k)).date() for k in (2, 1, 0)])
    registry = Registry(REPLAY / "registry")
    batch, batch_info = train_batch(rows, start)
    batch_version = registry.register("batch", batch.to_dict(), iso(start), batch_info)
    online, online_info, pending = warm_start(rows, start)
    online_version = registry.register("online", online.to_dict(), iso(start), online_info)
    write_json(REPLAY / "input" / "pending.json", pending)
    report("batch_init", {"start": iso(start), "end": iso(end), "cleared_hdfs": cleared, "input": exported,
                          "author_tables": tables, "batch_version": batch_version, "batch": batch_info,
                          "online_version": online_version, "online": online_info,
                          "seconds": round(time.time() - started)})


def day(spark, state, day_text, rebuild=False):
    midnight = datetime.strptime(day_text, "%Y-%m-%d")
    start, end = parse_time(state["start"]), parse_time(state["end"])
    if not start <= midnight < end:
        raise SystemExit(f"--day {day_text} is outside the replay {state['start']} .. {state['end']}")
    started = time.time()
    tables = author_tables(spark, [midnight.date()], rebuild=rebuild)
    model, info = train_batch(labelled_quakes(spark), midnight)
    version = Registry(REPLAY / "registry").register("batch", model.to_dict(), iso(midnight), info)
    report(f"batch_{day_text}", {"day": day_text, "author_tables": tables, "batch_version": version,
                                 "batch": info, "seconds": round(time.time() - started)})


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    one = sub.add_parser("day")
    one.add_argument("--day", required=True, help="the simulated midnight, YYYY-MM-DD")
    one.add_argument("--rebuild", action="store_true", help="rebuild the author table even if it exists")
    args = ap.parse_args()
    state = read_json(REPLAY / "state.json")
    if state is None:
        raise SystemExit(f"{REPLAY / 'state.json'} not found: run 'replay_controller.py reset' first")
    spark = session(f"replay-batch-{args.command}")
    spark.sparkContext.setLogLevel("WARN")
    if args.command == "init":
        init(spark, state)
    else:
        day(spark, state, args.day, args.rebuild)
    spark.stop()


if __name__ == "__main__":
    main()
