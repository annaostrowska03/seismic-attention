"""Speed layer of the replay: Spark Structured Streaming on the Kafka topic "replay" (docs/replay.md, section 3).

Started by Airflow (task start_stream, through ``replay_controller.py start-stream``) in the Airflow
container, after the batch layer's init. It ends by itself after the controller's last line
("end": true), or when data/processed/replay/out/stop exists.

    spark-submit --conf spark.cores.max=1 /opt/app/scripts/spark_replay_stream.py

Reads   Kafka topic "replay" (from NiFi); state in data/processed/replay;
        models hdfs:///models/coverage/{batch,online} and author tables
        hdfs:///curated/bsky/authors_until/until=<day> (both written by the batch layer)
Writes  predictions  hdfs:///serving/replay/predictions + data/processed/replay/out/predictions.jsonl
        online model hdfs:///models/coverage/online (once a simulated day)
        features     hdfs:///replay/stream_features (stream-vs-batch comparison)
        status       data/processed/replay/out/stream_status.json (after every micro-batch),
                     data/processed/replay/out/stream_summary.json (at the end)
"""
import argparse
import os
import sys
import time
import traceback
from pathlib import Path

os.environ["TZ"] = "UTC"  # collected Spark timestamps become naive datetimes in this time zone
if hasattr(time, "tzset"):
    time.tzset()

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from seismic_attention.replay.controller import STATUS, STOP, iso, utc_now, write_json  # noqa: E402
from seismic_attention.replay.registry import HadoopFiles, Registry  # noqa: E402
from seismic_attention.replay.serving import JsonlSink, ParquetSink  # noqa: E402
from seismic_attention.replay.speed import SpeedLayer  # noqa: E402

HDFS = "hdfs://namenode:9000"
AUTHORS_UNTIL = f"{HDFS}/curated/bsky/authors_until"
PREDICTIONS = f"{HDFS}/serving/replay/predictions"
STREAM_FEATURES = f"{HDFS}/replay/stream_features"
CHECKPOINT = f"{HDFS}/checkpoints/replay_stream"
MODELS = f"{HDFS}/models/coverage"
REPLAY = ROOT / "data" / "processed" / "replay"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="replay")
    ap.add_argument("--checkpoint", default=CHECKPOINT)
    ap.add_argument("--trigger", default="1 second", help="micro-batch interval")
    ap.add_argument("--max-offsets", type=int, default=20000, help="Kafka lines per micro-batch at most")
    args = ap.parse_args()
    out = REPLAY / "out"

    def status(**fields):
        write_json(out / STATUS, dict(fields, pid=os.getpid(), updated=iso(utc_now())))

    status(status="starting")
    spark = (SparkSession.builder.appName("replay-stream")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    layer = SpeedLayer(spark, REPLAY, AUTHORS_UNTIL, Registry(MODELS, HadoopFiles(spark)),
                       prediction_sinks=[ParquetSink(spark, PREDICTIONS), JsonlSink(out / "predictions.jsonl")],
                       feature_path=STREAM_FEATURES)
    finished = {"done": False}

    def each_batch(lines, batch_id):
        layer.process(lines, batch_id)
        status(status="running", batch_id=batch_id, summary=layer.summary())
        finished["done"] = layer.ended  # set only after the whole micro-batch is handled

    lines = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.bootstrap)
             .option("subscribe", args.topic)
             .option("startingOffsets", "earliest")
             .option("kafka.isolation.level", "read_committed")  # NiFi publishes each file in a transaction
             .option("maxOffsetsPerTrigger", args.max_offsets)
             .option("failOnDataLoss", "false")
             .load()
             .select(F.col("value").cast("string").alias("line")))
    query = (lines.writeStream.foreachBatch(each_batch)
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime=args.trigger)
             .start())
    status(status="running", batch_id=None, summary=layer.summary())
    reason = "query ended"
    try:
        while query.isActive:
            if finished["done"]:
                reason = "end line"
                break
            if (out / STOP).exists():
                reason = "stop file"
                break
            query.awaitTermination(2)
        query.stop()
    except Exception:
        status(status="failed", error=traceback.format_exc()[-3000:], summary=layer.summary())
        raise
    summary = dict(layer.summary(), stopped_by=reason)
    write_json(out / "stream_summary.json", summary)
    status(status="finished", summary=summary)
    spark.stop()


if __name__ == "__main__":
    main()
