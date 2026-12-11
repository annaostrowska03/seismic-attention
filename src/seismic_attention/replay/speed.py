"""Speed layer of the replay (docs/replay.md, section 3): what the stream job does with every
micro-batch of lines from the Kafka topic "replay" (line types: see controller.py).

1. Posts get the same parsing and flags as in the batch layer (RAW_SCHEMA, add_flags). The layer keeps
   the posts of the last 25 hours in memory (all that an earthquake's windows need), one per uri: the
   copies of a post are the same in every column used.
2. Earthquakes (with their place names, places.place_terms as in the batch table) and labels are kept
   on the driver.
3. The clock: "replay" lines are numbered; the clock is the newest one whose predecessors have all
   arrived, so no post indexed before the clock can still be on its way.
4. An earthquake whose T0 + 15 min has passed gets its features (bsky_features.stream.features_at, the
   same function as the batch table; bot verdicts from the daily author tables) and two predictions:
   the batch model valid at T0+15 (registry) and the online model.
5. Labels that have arrived (T0 + 48 h) are learnt by the online model: test-then-train. Predictions and
   labels are handled in time order.
"""
import time
from bisect import bisect_left
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from seismic_attention.bsky_features.places import place_regex, place_terms
from seismic_attention.bsky_features.quake_features import BASE_MIN, WINDOW_MIN
from seismic_attention.bsky_features.stream import features_at, verdicts_from_tables
from seismic_attention.config import PERIOD_END, PERIOD_START
from seismic_attention.ingest.keywords import load_keywords
from seismic_attention.preprocess.bluesky import RAW_SCHEMA, add_flags
from seismic_attention.replay.controller import STATE, iso, parse_time, read_json, utc_now
from seismic_attention.replay.models import OnlineLogistic, load_model, model_input
from seismic_attention.replay.registry import Registry

QUAKE_TYPE = T.StructType([
    T.StructField("id", T.StringType()), T.StructField("time", T.StringType()),
    T.StructField("mag", T.DoubleType()), T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()), T.StructField("depth_km", T.DoubleType()),
    T.StructField("place", T.StringType()),
])
LABEL_TYPE = T.StructType([
    T.StructField("id", T.StringType()), T.StructField("t0", T.StringType()),
    T.StructField("known_at", T.StringType()), T.StructField("covered", T.BooleanType()),
])
REPLAY_TYPE = T.StructType([
    T.StructField("seq", T.LongType()), T.StructField("clock", T.StringType()),
    T.StructField("wall", T.StringType()), T.StructField("end", T.BooleanType()),
    T.StructField("preload", T.BooleanType()), T.StructField("posts", T.LongType()),
    T.StructField("quakes", T.LongType()), T.StructField("labels", T.LongType()),
])
LINE_SCHEMA = T.StructType(
    [f for f in RAW_SCHEMA.fields if f.name != "_corrupt_record"]
    + [T.StructField("quake", QUAKE_TYPE), T.StructField("label", LABEL_TYPE), T.StructField("replay", REPLAY_TYPE)]
)
POST_SCHEMA = ("uri string, did string, text string, t_event timestamp, indexed_ts timestamp, "
               "unrelated_candidate boolean")
QUAKE_SCHEMA = "id string, time timestamp, place_terms array<string>, place_regex string"
WINDOW = timedelta(minutes=WINDOW_MIN)
KEEP = timedelta(minutes=BASE_MIN + 60)  # posts older than clock - 25 h are not needed any more


class SpeedLayer:
    """State and logic of the stream job; ``process`` is its foreachBatch function."""

    def __init__(self, spark, root: Path, verdicts_path: str, registry: Registry,
                 prediction_sinks: Iterable = (), feature_path: Optional[str] = None,
                 now: Callable[[], datetime] = utc_now):
        if time.localtime().tm_gmtoff != 0:  # collected Spark timestamps are naive local times
            raise RuntimeError("the speed layer needs TZ=UTC (spark_replay_stream.py sets it)")
        self.spark, self.root, self.verdicts_path = spark, Path(root), verdicts_path.rstrip("/")
        self.registry, self.sinks, self.feature_path, self._now = registry, list(prediction_sinks), feature_path, now
        state = read_json(self.root / STATE)
        if state is None:
            raise FileNotFoundError(f"{self.root / STATE} not found: run the controller's reset first")
        self.start = parse_time(state["start"])
        self.exclude_terms = load_keywords().exclude_terms
        self.posts: Dict[str, tuple] = {}  # uri -> POST_SCHEMA row
        self.quakes: Dict[str, Dict] = {}
        self.beats: Dict[int, Dict] = {}  # arrived, waiting for their predecessors
        self.next_seq = 0
        self.clock: Optional[datetime] = None
        self.beat_clocks: List[datetime] = []  # applied clock lines, in order ...
        self.beat_walls: List[datetime] = []  # ... and the real time each was written
        self.ended = False
        self.labels: List[Dict] = []  # arrived, not learnt yet
        self.x_for_label: Dict[str, Dict[str, float]] = {}
        self.done = set()
        self.counts = Counter()
        self.latencies: List[float] = []
        self._batch_models: Dict[int, object] = {}
        self._verdicts = (None, None)
        record = registry.latest("online")
        self.online = load_model(registry.load("online", record["version"])["model"]) if record else OnlineLogistic()
        self._snapshot_day = self.start.date()
        pending = read_json(self.root / "input" / "pending.json", {}) or {}
        self.x_for_label.update(pending)  # inputs of earthquakes predicted before the start, label still to come

    # ------------------------------------------------------------------ input

    def process(self, lines: DataFrame, batch_id: int) -> None:
        """foreachBatch: ``lines`` has one column ``line`` (the Kafka value as a string)."""
        parsed = lines.select(F.from_json("line", LINE_SCHEMA).alias("m")).select("m.*").persist()
        try:
            new_posts = self._parse_posts(parsed)
            events = parsed.where(F.col("uri").isNull()).select("quake", "label", "replay").collect()
        finally:
            parsed.unpersist()
        for row in new_posts:
            self.posts.setdefault(row["uri"], tuple(row))
        self.counts["posts"] += len(new_posts)
        for event in events:
            if event["quake"] is not None:
                self._add_quake(event["quake"].asDict())
            elif event["label"] is not None:
                self.labels.append(event["label"].asDict())
                self.counts["labels"] += 1
            elif event["replay"] is not None:
                beat = event["replay"].asDict()
                self.beats[beat["seq"]] = beat
        self.counts["batches"] += 1
        if self._move_clock():
            self._run()

    def _parse_posts(self, parsed: DataFrame) -> List:
        raw = (parsed.where(F.col("uri").isNotNull()).drop("quake", "label", "replay")
               .withColumn("file_date", F.lit(None).cast("string"))
               .withColumn("n_copies", F.lit(1).cast("long")))
        flagged = add_flags(raw, PERIOD_START, PERIOD_END, exclude_terms=self.exclude_terms)
        return (flagged.where("in_period")
                .select("uri", "did", "text", "t_event", "indexed_ts", "unrelated_candidate").collect())

    def _add_quake(self, quake: Dict) -> None:
        terms = place_terms(quake["place"], quake["latitude"], quake["longitude"])
        t0 = parse_time(quake["time"])
        self.quakes[quake["id"]] = {"id": quake["id"], "time": t0, "mag": quake["mag"],
                                    "place_terms": terms, "place_regex": place_regex(terms)}
        if t0 + WINDOW < self.start:  # features known before the start: history, not predicted here
            self.done.add(quake["id"])
        self.counts["quakes"] += 1

    def _move_clock(self) -> bool:
        moved = False
        while self.next_seq in self.beats:
            beat = self.beats.pop(self.next_seq)
            self.next_seq += 1
            clock = parse_time(beat["clock"])
            self.beat_clocks.append(clock)
            self.beat_walls.append(parse_time(beat["wall"]))
            if self.clock is None or clock > self.clock:
                self.clock = clock
            moved = True
            self.ended = self.ended or bool(beat["end"])
        return moved

    # ------------------------------------------------------------------ features and predictions

    def _run(self) -> None:
        clock = self.clock
        due = sorted((q for q in self.quakes.values() if q["id"] not in self.done and q["time"] + WINDOW <= clock),
                     key=lambda q: (q["time"], q["id"]))
        features = self._features() if due else {}
        events = [(q["time"] + WINDOW, 1, q["id"]) for q in due]
        events += [(parse_time(label["known_at"]), 0, label) for label in self.labels
                   if parse_time(label["known_at"]) <= clock]
        events.sort(key=lambda e: (e[0], e[1]))  # at equal times the label first: it is known then
        state = read_json(self.root / STATE, {}) or {}
        emitted_sim = parse_time(state["clock"]) if state.get("clock") else clock
        emitted_wall = self._now()
        predictions = []
        for moment, kind, item in events:
            if kind == 0:
                self._learn(item)
            elif item in features:
                predictions.append(self._predict(features[item], moment, emitted_sim, emitted_wall))
            else:
                self.counts["due_without_features"] += 1
        self.labels = [label for label in self.labels if parse_time(label["known_at"]) > clock]
        self.done.update(q["id"] for q in due)
        for sink in self.sinks:
            sink.write(predictions)
        self.counts["predictions"] += len(predictions)
        if clock.date() > self._snapshot_day:  # one online snapshot per simulated day, for the registry
            self.registry.register("online", self.online.to_dict(), iso(clock),
                                   {"learned": self.online.n, "snapshot": "daily, by the speed layer"})
            self._snapshot_day = clock.date()
        cutoff = clock - KEEP
        self.posts = {uri: row for uri, row in self.posts.items() if row[3] >= cutoff}

    def _features(self) -> Dict[str, Dict]:
        clock = self.clock
        released = [q for q in self.quakes.values() if q["time"] <= clock]
        quakes = self.spark.createDataFrame(  # aware datetimes: PySpark reads naive ones as local time
            [(q["id"], q["time"].replace(tzinfo=timezone.utc), q["place_terms"], q["place_regex"])
             for q in released], QUAKE_SCHEMA)
        posts = self.spark.createDataFrame(list(self.posts.values()), POST_SCHEMA, verifySchema=False)
        done = [q["id"] for q in released if q["id"] in self.done]
        rows = features_at(posts, quakes, self._verdict_table(), clock.strftime("%Y-%m-%d %H:%M:%S"), done=done)
        rows = rows.cache()
        try:
            if self.feature_path:
                rows.coalesce(1).write.mode("append").parquet(self.feature_path)
            return {r["id"]: r.asDict() for r in rows.collect()}
        finally:
            rows.unpersist()

    def _verdict_table(self) -> DataFrame:
        """Bot verdicts of the days whose posts are in memory: author tables until=<day> of the batch layer."""
        first, last = (self.clock - KEEP).date(), self.clock.date()
        days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
        paths = [f"{self.verdicts_path}/until={d.isoformat()}" for d in days]
        found = tuple(p for p in paths if self._exists(p))
        self.counts["missing_verdict_days"] = len(paths) - len(found)
        if self._verdicts[0] != found:
            if self._verdicts[1] is not None:
                self._verdicts[1].unpersist()
            if found:
                tables = self.spark.read.option("basePath", self.verdicts_path).parquet(*found)
                table = verdicts_from_tables(tables).cache()
            else:
                table = self.spark.createDataFrame([], "did string, day date, is_bot boolean")
            self._verdicts = (found, table)
        return self._verdicts[1]

    def _exists(self, path: str) -> bool:
        jvm_path = self.spark._jvm.org.apache.hadoop.fs.Path(path)
        return jvm_path.getFileSystem(self.spark._jsc.hadoopConfiguration()).exists(jvm_path)

    def _predict(self, row: Dict, t_features: datetime, emitted_sim: datetime, emitted_wall: datetime) -> Dict:
        quake = self.quakes[row["id"]]
        x = model_input(dict(row, mag=quake["mag"]))
        self.x_for_label[row["id"]] = x
        record = self.registry.latest("batch", at=iso(t_features))
        p_batch = version = None
        if record is not None:
            version = record["version"]
            if version not in self._batch_models:
                self._batch_models[version] = load_model(self.registry.load("batch", version)["model"])
            p_batch = self._batch_models[version].predict_proba(x)
        # real time when the clock line that made the earthquake due was written
        released = self.beat_walls[min(bisect_left(self.beat_clocks, t_features), len(self.beat_walls) - 1)]
        latency_real = (emitted_wall - released).total_seconds()
        self.latencies.append(latency_real)
        return {
            "id": row["id"], "t0": quake["time"], "t_features": t_features,
            "emitted_sim": emitted_sim, "emitted_wall": emitted_wall,
            "latency_sim_min": round((emitted_sim - t_features).total_seconds() / 60, 3),
            "latency_real_s": round(latency_real, 3), "mag": quake["mag"],
            "t15_posts": row["t15_posts"], "t15_lift": row["t15_lift"], "t15_posts_place": row["t15_posts_place"],
            "t0_posts_60m": row["t0_posts_60m"], "t15_concurrent_quakes": row["t15_concurrent_quakes"],
            "p_batch": p_batch, "batch_version": version,
            "p_online": self.online.predict_proba_one(x), "online_learned": self.online.n,
        }

    def _learn(self, label: Dict) -> None:
        x = self.x_for_label.pop(label["id"], None)
        if x is None or label["covered"] is None:
            self.counts["labels_without_inputs"] += 1
            return
        self.online.learn_one(x, int(label["covered"]))
        self.counts["learned"] += 1

    # ------------------------------------------------------------------ reporting

    def summary(self) -> Dict:
        lat = sorted(self.latencies)
        return {
            "clock": iso(self.clock) if self.clock else None, "ended": self.ended,
            "counts": dict(self.counts), "posts_in_memory": len(self.posts), "quakes_known": len(self.quakes),
            "quakes_done": len(self.done), "online_learned_total": self.online.n,
            "latency_real_s": ({"median": lat[len(lat) // 2], "max": lat[-1],
                                "p90": lat[min(len(lat) - 1, int(0.9 * len(lat)))]} if lat else None),
            "updated": iso(self._now()), "time": time.time(),
        }
