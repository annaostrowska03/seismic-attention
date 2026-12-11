"""Serving layer of the replay: where predictions go (docs/replay.md, section 5).

One prediction per earthquake, written by the speed layer as soon as its features are known (T0+15).
Every prediction keeps the time of the event (``t0``, ``t_features`` = T0+15) and the time it really came
out: ``emitted_sim`` on the simulated clock and ``emitted_wall`` in real time, so the delay of the
pipeline can be measured (``latency_sim_min``, ``latency_real_s``).

Now:   ParquetSink -> HDFS /serving/replay/predictions (Hive table seismic.replay_predictions) and
       JsonlSink   -> data/processed/replay/out/predictions.jsonl (quick checks, tests)
Later: a Cassandra sink with the same ``write(rows)`` (Norbert, #23; planned table in docs/replay.md).
"""
import json
from datetime import date, datetime
from pathlib import Path
from typing import Iterable, Mapping

PREDICTION_SCHEMA = (
    "id string, t0 timestamp, t_features timestamp, emitted_sim timestamp, emitted_wall timestamp, "
    "latency_sim_min double, latency_real_s double, mag double, t15_posts bigint, t15_lift double, "
    "t15_posts_place bigint, t0_posts_60m bigint, t15_concurrent_quakes bigint, "
    "p_batch double, batch_version int, p_online double, online_learned bigint"
)
PREDICTION_FIELDS = [part.strip().split(" ")[0] for part in PREDICTION_SCHEMA.split(",")]


def _plain(value):
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ" if value.microsecond else "%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, date):
        return value.isoformat()
    return value


class JsonlSink:
    """Appends rows as JSON lines to a local file."""

    def __init__(self, path: Path):
        self.path = Path(path)

    def write(self, rows: Iterable[Mapping]) -> None:
        rows = list(rows)
        if not rows:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8", newline="\n") as f:
            for row in rows:
                f.write(json.dumps({k: _plain(v) for k, v in row.items()}, ensure_ascii=False) + "\n")


class ParquetSink:
    """Appends rows (dicts with PREDICTION_FIELDS) to a Parquet folder, e.g. on HDFS."""

    def __init__(self, spark, path: str, schema: str = PREDICTION_SCHEMA):
        self.spark, self.path, self.schema = spark, path, schema
        self.fields = [part.strip().split(" ")[0] for part in schema.split(",")]

    def write(self, rows: Iterable[Mapping]) -> None:
        rows = [tuple(row.get(f) for f in self.fields) for row in rows]
        if rows:
            self.spark.createDataFrame(rows, self.schema).coalesce(1).write.mode("append").parquet(self.path)


class CassandraSink:
    """Planned for the serving layer in Cassandra (Norbert, #23): same ``write(rows)``; table
    ``predictions`` with partition key ``day`` (of t0) and clustering columns ``t0, id``."""

    def write(self, rows: Iterable[Mapping]) -> None:
        raise NotImplementedError("Cassandra is not part of the stack yet (docs/replay.md, section 5)")
