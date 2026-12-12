"""Batch layer of the replay (docs/replay.md, section 4), run by Airflow before the replay and at every
simulated midnight. Dates come from data/processed/replay/state.json (written by the controller's reset).

    spark-submit /opt/app/scripts/spark_replay_batch.py init
    spark-submit /opt/app/scripts/spark_replay_batch.py day --day 2025-12-06

init:
  - empties the HDFS outputs of an earlier run (predictions, stream features, checkpoint, model registry)
  - input of the controller (data/processed/replay/input): posts indexed from 26 h before the start to
    the end (posts.tsv: the raw lines of /raw/bsky as NiFi stored them, copies included; the stream drops
    the copies), earthquakes (quakes.jsonl, the same earthquakes and place data as the feature table),
    labels that become known during the replay (labels.jsonl)
  - author tables until=<day> for the start day and the 2 days before (the stream's first baselines)
  - batch model v1 (src/seismic_attention/model/batch_model.py): trained on the labels known at the start
    (T0 + 48 h <= start), saved to the registry hdfs:///models/coverage/batch
  - online model v1 (model/online_model.py, River): test-then-train over 2024-01-01 .. start with labels
    48 h late (warm start), saved to hdfs:///models/coverage/online, and the inputs of the earthquakes whose
    labels arrive only during the replay (pending.json)
day: the author table until=<day> and a new batch model version trained on the labels known at <day> 00:00.
Both models learn only from independent earthquakes, as in MS2: an aftershock (coverage_labels: a stronger or
equal earthquake within 250 km in the 48 h before) looks covered because the articles about the main shock
name the same place. Aftershocks are still predicted; their labels go out with the flag (labels.jsonl), which
depends only on earlier earthquakes, so it is known with the label at T0 + 48 h.
Both print one "SUMMARY {...}" line and write it to data/processed/replay/out/.
The models run on the driver (this container) or, for Spark ML, in the JVM of the executors: no Python model
code goes to the Spark workers, which have no numpy.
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
from seismic_attention.model import contract, online_model  # noqa: E402
from seismic_attention.replay.controller import iso, parse_time, read_json, write_json  # noqa: E402
from seismic_attention.replay.models import predict_batch, prequential, scores, train_batch  # noqa: E402
from seismic_attention.replay.registry import HadoopFiles, Registry  # noqa: E402
from spark_bsky_features import period_quakes  # noqa: E402

HDFS = "hdfs://namenode:9000"
POSTS = f"{HDFS}/curated/bsky/posts"
RAW_POSTS = f"{HDFS}/raw/bsky"  # the daily files of the Bluesky flow: date=<day>/<day>.jsonl
USGS = f"{HDFS}/history/usgs_history"
LABELS = f"{HDFS}/curated/coverage_labels"
FEATURES = f"{HDFS}/curated/bsky/quake_features"
AUTHORS_UNTIL = f"{HDFS}/curated/bsky/authors_until"
PREDICTIONS = f"{HDFS}/serving/replay/predictions"
STREAM_FEATURES = f"{HDFS}/replay/stream_features"
CHECKPOINT = f"{HDFS}/checkpoints/replay_stream"
MODELS = f"{HDFS}/models/coverage"  # model registry: batch/ and online/ (replay/registry.py)
REPLAY = ROOT / "data" / "processed" / "replay"
AFTERSHOCK = "aftershock"  # column of coverage_labels (labels.py); the models do not learn from aftershocks
LABEL_DELAY = timedelta(hours=48)
WINDOW = timedelta(minutes=15)
PRELOAD = timedelta(hours=26)
QUAKES_BEFORE = timedelta(hours=2)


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
    """Every earthquake of the feature table as the models get it (contract.model_row: USGS and Bluesky
    columns known at T0+15), with ``t0``, ``covered`` (1.0 / 0.0, None = unknown) and ``aftershock`` (the
    flag of coverage_labels): dicts by T0."""
    quakes = period_quakes(spark.read.parquet(USGS)).select("id", "time", "mag", "latitude", "longitude",
                                                           "depth_km", "place")
    labels = spark.read.parquet(LABELS).select("id", "covered", AFTERSHOCK)
    rows = (spark.read.parquet(FEATURES).select("id", "t0", *contract.BLUESKY_COLUMNS)
            .join(quakes, "id").join(labels, "id", "left").orderBy("t0", "id").collect())
    out = []
    for r in rows:
        data = r.asDict()
        row = contract.model_row(data, data)
        row["t0"] = data["t0"]
        row[contract.LABEL] = None if data["covered"] is None else float(data["covered"])
        row[AFTERSHOCK] = data[AFTERSHOCK]
        out.append(row)
    return out


def learnt_label(row):
    """The label a model learns from: None without a label and for an aftershock (predicted, never learnt)."""
    if row[contract.LABEL] is None or row[AFTERSHOCK]:
        return None
    return int(row[contract.LABEL])


def train_new_batch(spark, rows, known_by):
    """batch_model.py trained on the labels of the independent earthquakes known at ``known_by``
    (T0 + 48 h <= known_by)."""
    known = [r for r in rows if r[contract.LABEL] is not None and r["t0"] + LABEL_DELAY <= known_by]
    train = [r for r in known if learnt_label(r) is not None]
    started = time.time()
    fmt, model, info = train_batch(spark, train)
    ps = predict_batch(spark, fmt, model, info["columns"], train)
    info.update({"labels_known_by": iso(known_by), "last_t0": iso(max(r["t0"] for r in train)),
                 "aftershocks_left_out": len(known) - len(train),
                 "train_scores": scores([ps[r["id"]] for r in train], [int(r[contract.LABEL]) for r in train]),
                 "seconds": round(time.time() - started, 1)})
    return fmt, model, info


def warm_start(rows, start):
    """online_model.py after test-then-train over the history before ``start`` (labels 48 h late, only those
    of independent earthquakes: an aftershock is predicted, its label is not learnt and not pending)."""
    inputs = {r["id"]: online_model.features(r) for r in rows}
    quakes = [(r["id"], r["t0"] + WINDOW, inputs[r["id"]], learnt_label(r), r["t0"] + LABEL_DELAY) for r in rows]
    model = online_model.create_model()
    started = time.time()
    predictions, pending, learned = prequential(quakes, model, until=start)
    labelled = [(p, y) for _, p, y in predictions if y is not None]
    t0 = {r["id"]: r["t0"] for r in rows}
    left_out = {r["id"] for r in rows if r[contract.LABEL] is not None and r[AFTERSHOCK]}
    recent = [(p, y) for qid, p, y in predictions if y is not None and t0[qid] >= start - timedelta(days=90)]
    info = {"model": type(model).__name__, "test_then_train_until": iso(start), "predicted": len(predictions),
            "learned": learned, "pending_labels": len(pending),
            "aftershocks_not_learnt": sum(1 for qid, _, _ in predictions if qid in left_out),
            "seconds": round(time.time() - started, 1),
            "prequential_all": scores([p for p, _ in labelled], [y for _, y in labelled]),
            "prequential_last_90_days": scores([p for p, _ in recent], [y for _, y in recent])}
    return model, info, {qid: inputs[qid] for qid in pending}


def export_input(spark, start, end, rows, folder):
    """posts.tsv (raw lines, copies included), quakes.jsonl and labels.jsonl for the controller."""
    folder.mkdir(parents=True, exist_ok=True)
    low, high = start - PRELOAD, end
    stamp = F.date_format("indexed_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    # the lines as NiFi stored them, unchanged; released at their indexedAt, parsed as in the batch job
    posts = (spark.read.option("recursiveFileLookup", "true").option("pathGlobFilter", "*.jsonl").text(RAW_POSTS)
             .select(F.col("value").alias("line"), F.input_file_name().alias("file"),
                     F.get_json_object("value", "$.uri").alias("uri"),
                     F.to_timestamp(F.get_json_object("value", "$.indexedAt")).alias("indexed_ts"))
             .where(F.col("uri").isNotNull()
                    & (F.col("indexed_ts") > F.lit(iso(low)).cast("timestamp"))
                    & (F.col("indexed_ts") <= F.lit(iso(high)).cast("timestamp")))
             .orderBy("indexed_ts", "uri", "file").select(stamp.alias("t"), "uri", "line").collect())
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

    # every label, also of aftershocks (the checks score both); the flag tells the speed layer not to learn it
    labels = [r for r in rows if r["covered"] is not None and start < r["t0"] + LABEL_DELAY <= end]
    with open(folder / "labels.jsonl", "w", encoding="utf-8", newline="\n") as f:
        for r in labels:
            f.write(json.dumps({"id": r["id"], "t0": iso(r["t0"]), "known_at": iso(r["t0"] + LABEL_DELAY),
                                "covered": bool(r["covered"]), AFTERSHOCK: bool(r[AFTERSHOCK])}) + "\n")
    return {"post_lines": len(posts), "posts": len({r["uri"] for r in posts}), "quakes": len(quakes),
            "labels": len(labels), "labels_of_aftershocks": sum(1 for r in labels if r[AFTERSHOCK])}


def report(name, summary):
    print("SUMMARY " + json.dumps(summary, sort_keys=True, default=str))
    write_json(REPLAY / "out" / f"{name}.json", summary)


def init(spark, state):
    start, end = parse_time(state["start"]), parse_time(state["end"])
    started = time.time()
    cleared = {path: delete(spark, path) for path in (PREDICTIONS, STREAM_FEATURES, CHECKPOINT, MODELS)}
    rows = labelled_quakes(spark)
    exported = export_input(spark, start, end, rows, REPLAY / "input")
    tables = author_tables(spark, [(start - timedelta(days=k)).date() for k in (2, 1, 0)])
    registry = Registry(MODELS, HadoopFiles(spark))
    fmt, batch, batch_info = train_new_batch(spark, rows, start)
    batch_version = registry.register("batch", batch, fmt, iso(start), batch_info)
    online, online_info, pending = warm_start(rows, start)
    online_version = registry.register("online", online, "pickle", iso(start), online_info)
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
    fmt, model, info = train_new_batch(spark, labelled_quakes(spark), midnight)
    version = Registry(MODELS, HadoopFiles(spark)).register("batch", model, fmt, iso(midnight), info)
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
