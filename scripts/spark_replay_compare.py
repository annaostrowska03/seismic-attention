"""Checks after a replay run (docs/replay.md, section 7): stream vs batch, delays, model scores.

    spark-submit /opt/app/scripts/spark_replay_compare.py        # last task of the Airflow DAG

1. Stream vs batch: the features the stream computed (hdfs:///replay/stream_features) against the batch
   table (hdfs:///curated/bsky/quake_features), column by column, for every earthquake of the replay.
2. Completeness: earthquakes whose T0+15 lies in [start, end] vs earthquakes the stream predicted.
3. Delays of the predictions: simulated minutes after T0+15 (``latency_sim_min``) and real seconds
   (``latency_real_s``): median, 90th percentile, maximum.
4. Scores of the two placeholder models on the replay's earthquakes whose label is known (also those
   known only after the end): both predicted at T0+15, long before their label.
5. Hive table seismic.replay_predictions over hdfs:///serving/replay/predictions.
6. Posts: the raw lines that arrived in the stream, the repeats it dropped and the posts it kept, against
   the posts of the batch table indexed in the same hours.
Writes data/processed/replay/out/compare.json and compare.txt and prints "SUMMARY {...}".
"""
import json
import os
import sys
import time
from datetime import timedelta
from pathlib import Path

os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from seismic_attention.bsky_features.stream import MODEL_COLUMNS  # noqa: E402
from seismic_attention.replay.controller import parse_time, read_json, write_json  # noqa: E402
from seismic_attention.replay.models import scores  # noqa: E402
from seismic_attention.replay.registry import HadoopFiles, Registry  # noqa: E402

HDFS = "hdfs://namenode:9000"
FEATURES = f"{HDFS}/curated/bsky/quake_features"
POSTS = f"{HDFS}/curated/bsky/posts"
LABELS = f"{HDFS}/curated/coverage_labels"
STREAM_FEATURES = f"{HDFS}/replay/stream_features"
PREDICTIONS = f"{HDFS}/serving/replay/predictions"
MODELS = f"{HDFS}/models/coverage"
TABLE = "seismic.replay_predictions"
REPLAY = ROOT / "data" / "processed" / "replay"
WINDOW = timedelta(minutes=15)


def spread(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    pick = lambda q: values[min(len(values) - 1, int(q * len(values)))]  # noqa: E731
    return {"n": len(values), "median": round(pick(0.5), 3), "p90": round(pick(0.9), 3),
            "max": round(values[-1], 3), "min": round(values[0], 3)}


def compare_features(spark, start, end):
    columns = [c for c in MODEL_COLUMNS if c != "id"]
    stream = spark.read.parquet(STREAM_FEATURES)
    duplicates = stream.groupBy("id").count().where("count > 1").count()
    expected = (spark.read.parquet(FEATURES)
                .where((F.col("t0") + F.expr("INTERVAL 15 MINUTES") >= F.lit(start).cast("timestamp"))
                       & (F.col("t0") + F.expr("INTERVAL 15 MINUTES") <= F.lit(end).cast("timestamp")))
                .select(*MODEL_COLUMNS))
    s = stream.select(*[F.col(c).alias(f"s_{c}") if c != "id" else F.col(c) for c in MODEL_COLUMNS])
    joined = expected.join(s, "id", "full_outer").cache()
    only_batch = joined.where(F.col("s_t0").isNull()).select("id").collect()
    only_stream = joined.where(F.col("t0").isNull()).select("id").collect()
    both = joined.where(F.col("t0").isNotNull() & F.col("s_t0").isNotNull())
    same = {c: F.col(c).eqNullSafe(F.col(f"s_{c}")) if c != "place_terms" else
            F.coalesce(F.array_sort(F.col(c)), F.array()).eqNullSafe(F.coalesce(F.array_sort(F.col(f"s_{c}")),
                                                                               F.array()))
            for c in columns}
    per_column = both.agg(*[F.sum((~same[c]).cast("int")).alias(c) for c in columns]).first().asDict()
    all_same = F.lit(True)
    for c in columns:
        all_same = all_same & same[c]
    differing = both.where(~all_same).select("id").limit(20).collect()
    result = {"expected": expected.count(), "stream": stream.count(), "compared": both.count(),
              "equal_rows": both.where(all_same).count(), "differences_per_column": per_column,
              "differing_ids": [r["id"] for r in differing], "duplicate_ids_in_stream": duplicates,
              "missing_in_stream": [r["id"] for r in only_batch][:50], "only_in_stream": [r["id"] for r in only_stream]}
    joined.unpersist()
    return result


def compare_posts(spark, low, high, counts):
    """The stream's deduplication against the batch table: posts indexed in (low, high], one row per uri."""
    table = (spark.read.parquet(POSTS)
             .where((F.col("indexed_ts") > F.lit(low).cast("timestamp"))
                    & (F.col("indexed_ts") <= F.lit(high).cast("timestamp")))
             .agg(F.count(F.lit(1)).alias("posts"), F.sum(F.col("in_period").cast("int")).alias("in_period"))
             .first())
    arrived, repeats = counts.get("post_lines", 0), counts.get("post_repeats", 0)
    return {"arrived": arrived, "repeats": repeats, "kept": arrived - repeats,
            "kept_in_period": counts.get("posts", 0), "batch_table": table["posts"],
            "batch_table_in_period": table["in_period"] or 0}


def model_scores(spark, predictions):
    """Both models against the labels: on the independent earthquakes (the models learn only from those, as
    the evaluation scores them: docs/model_evaluation.md) and, next to it, on all labelled earthquakes."""
    labels = (spark.read.parquet(LABELS).select("id", "covered", "aftershock")
              .where(F.col("covered").isNotNull()))
    rows = predictions.join(labels, "id").select("id", "p_batch", "p_online", "covered", "aftershock").collect()

    def scored(subset):
        ys = [int(r["covered"]) for r in subset]
        return {"labelled": len(subset),
                "batch": scores([r["p_batch"] for r in subset if r["p_batch"] is not None],
                                [y for r, y in zip(subset, ys) if r["p_batch"] is not None]),
                "online": scores([r["p_online"] for r in subset], ys)}

    independent = scored([r for r in rows if not r["aftershock"]])
    return dict(independent, aftershocks=sum(1 for r in rows if r["aftershock"]), all_labelled=scored(rows))


def main():
    state = read_json(REPLAY / "state.json")
    if state is None:
        raise SystemExit("no replay state: run the replay first")
    start, end = parse_time(state["start"]), parse_time(state["end"])
    spark = (SparkSession.builder.appName("replay-compare").config("spark.sql.session.timeZone", "UTC")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()
    features = compare_features(spark, start.strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S"))
    predictions = spark.read.parquet(PREDICTIONS).cache()
    delays = predictions.select("latency_sim_min", "latency_real_s").collect()
    stream_summary = read_json(REPLAY / "out" / "stream_summary.json", {}) or {}
    result = {
        "replay": {"start": state["start"], "end": state["end"], "speed": state["speed"],
                   "step_min": state["step_min"], "released": state["released"]},
        "features_stream_vs_batch": features,
        "predictions": predictions.count(),
        "latency_sim_min": spread([r["latency_sim_min"] for r in delays]),
        "latency_real_s": spread([r["latency_real_s"] for r in delays]),
        "models": model_scores(spark, predictions),
        "stream": {k: stream_summary.get(k) for k in ("counts", "online_learned_total", "stopped_by")},
    }
    low = start - timedelta(hours=state.get("preload_hours", 26))
    result["posts"] = compare_posts(spark, low.strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S"),
                                    stream_summary.get("counts") or {})
    registry = Registry(MODELS, HadoopFiles(spark))
    for name in ("batch", "online"):
        records = registry.versions(name)
        result[f"{name}_versions"] = len(records)
        result[f"{name}_registry"] = [{k: r[k] for k in ("version", "valid_from", "format", "path")} for r in records]
    columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in predictions.schema)
    spark.sql("CREATE DATABASE IF NOT EXISTS seismic")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    spark.sql(f"CREATE EXTERNAL TABLE {TABLE} ({columns}) STORED AS PARQUET LOCATION '{PREDICTIONS}' "
              "TBLPROPERTIES ('comment' = 'Predictions of the replay, docs/replay.md')")
    result["hive_table"] = {"name": TABLE, "rows": spark.table(TABLE).count()}
    result["seconds"] = round(time.time() - started)
    write_json(REPLAY / "out" / "compare.json", result)
    f = result["features_stream_vs_batch"]
    lines = [
        f"Replay {state['start']} .. {state['end']} (speed {state['speed']}x, {state['step_min']} min per file)",
        f"released: {json.dumps(state['released'])}",
        f"features: {f['equal_rows']} of {f['compared']} earthquakes equal in all columns "
        f"(expected {f['expected']}, from the stream {f['stream']}, missing {len(f['missing_in_stream'])}, "
        f"extra {len(f['only_in_stream'])}, duplicates {f['duplicate_ids_in_stream']})",
        f"differences per column: {json.dumps(f['differences_per_column'])}",
        "posts in the stream: arrived {arrived} lines, repeats {repeats}, kept {kept} (in the period {kept_in_period}); "
        "the batch table has {batch_table} posts indexed in these hours (in the period {batch_table_in_period})"
        .format(**result["posts"]),
        f"predictions: {result['predictions']} (Hive {TABLE}: {result['hive_table']['rows']} rows)",
        f"delay, simulated minutes after T0+15: {json.dumps(result['latency_sim_min'])}",
        f"delay, real seconds: {json.dumps(result['latency_real_s'])}",
        f"models on the {result['models']['labelled']} independent labelled earthquakes (the models learn only "
        f"from those; {result['models']['aftershocks']} aftershocks left out):",
        f"  batch model: {json.dumps(result['models']['batch'])}",
        f"  online model: {json.dumps(result['models']['online'])}",
        f"models on all {result['models']['all_labelled']['labelled']} labelled earthquakes (aftershocks too):",
        f"  batch model: {json.dumps(result['models']['all_labelled']['batch'])}",
        f"  online model: {json.dumps(result['models']['all_labelled']['online'])}",
        f"registry: {result['batch_versions']} batch versions, {result['online_versions']} online versions",
    ]
    (REPLAY / "out" / "compare.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    print("SUMMARY " + json.dumps(result, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
