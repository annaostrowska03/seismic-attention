"""Speed layer of the replay (docs/replay.md, section 3): what the stream job does with every
micro-batch of lines from the Kafka topic "replay" (line types: see controller.py).

1. Posts arrive as the raw lines of the daily files, copies included, and get the same parsing and flags
   as in the batch layer (RAW_SCHEMA, add_flags). The first copy of a post (uri) is kept, later ones are
   counted and dropped: arrived = repeats + kept. The layer keeps the posts of the last 25 hours in memory
   (all that an earthquake's windows need).
2. Earthquakes (with their place names, places.place_terms as in the batch table) and labels are kept
   on the driver.
3. The clock: "replay" lines are numbered; the clock is the newest one whose predecessors have all
   arrived, so no post indexed before the clock can still be on its way.
4. An earthquake whose T0 + 15 min has passed gets its features (bsky_features.stream.features_at, the
   same function as the batch table; bot verdicts from the daily author tables) and two predictions:
   the batch model valid at T0+15 (registry on HDFS, written by the batch layer; model/batch_model.py)
   and the online model (River, model/online_model.py). Both get the row of model/contract.py.
5. Labels that have arrived (T0 + 48 h) are learnt by the online model: test-then-train. Predictions and
   labels are handled in time order. Once a simulated day the online model is saved to the registry.
   The label of an aftershock (flag ``aftershock`` of coverage_labels) is not learnt, as in the batch layer:
   it looks covered because the articles about the main shock name the same place.
"""
import time
from bisect import bisect_left
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Set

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
from seismic_attention.model import contract, online_model
from seismic_attention.replay.models import learn_online, predict_batch, predict_online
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
    T.StructField("aftershock", T.BooleanType()),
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
POST_COLUMNS = ["uri", "did", "text", "t_event", "indexed_ts", "unrelated_candidate"]  # = POST_SCHEMA
QUAKE_SCHEMA = "id string, time timestamp, place_terms array<string>, place_regex string"
WINDOW = timedelta(minutes=WINDOW_MIN)
KEEP = timedelta(minutes=BASE_MIN + 60)  # posts older than clock - 25 h are not needed any more


def verdict_days(t0s: Iterable[datetime], clock: datetime) -> List[date]:
    """Days whose bot verdicts (author tables until=<day>) the features of these earthquakes need: from the
    day where the earliest 24-hour baseline starts to the clock's day. Not only from clock - 25 h: when the
    stream lags behind, an earthquake becomes due long after its T0 + 15, and its baseline can start a day
    before clock - 25 h."""
    first = min([t - timedelta(minutes=BASE_MIN) for t in t0s] + [clock - KEEP]).date()
    return [first + timedelta(days=i) for i in range((clock.date() - first).days + 1)]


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
        self.seen_uris: Set[str] = set()  # every post that arrived, also after it left memory: copies are dropped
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
        record = registry.latest("online")  # the warm-started model of the batch layer (init)
        self.online = registry.load(record) if record else online_model.create_model()
        self.online_learned = record["info"].get("learned", 0) if record else 0
        self._snapshot_day = self.start.date()
        pending = read_json(self.root / "input" / "pending.json", {}) or {}
        self.x_for_label.update(pending)  # inputs of earthquakes predicted before the start, label still to come
        self._preload_batch_model()
        # Optional MS3 burst add-on; normal prediction replay is unchanged.
        self.bursts = None
        if (self.root / "input" / "enable_bursts").exists():
            from seismic_attention.replay.bursts import ReplayBursts
            self.bursts = ReplayBursts.from_replay(self.root, state)

    # ------------------------------------------------------------------ input

    def process(self, lines: DataFrame, batch_id: int) -> None:
        """foreachBatch: ``lines`` has one column ``line`` (the Kafka value as a string)."""
        parsed = lines.select(F.from_json("line", LINE_SCHEMA).alias("m")).select("m.*").persist()
        try:
            new_posts = self._parse_posts(parsed)
            events = parsed.where(F.col("uri").isNull()).select("quake", "label", "replay").collect()
        finally:
            parsed.unpersist()
        self._keep_posts(new_posts)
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
        moved = self._move_clock()
        if self.bursts is not None:
            self.bursts.advance(self.clock, self.quakes)
        if moved:
            self._run()

    def _parse_posts(self, parsed: DataFrame) -> List:
        raw = (parsed.where(F.col("uri").isNotNull()).drop("quake", "label", "replay")
               .withColumn("file_date", F.lit(None).cast("string"))
               .withColumn("n_copies", F.lit(1).cast("long")))
        flagged = add_flags(raw, PERIOD_START, PERIOD_END, exclude_terms=self.exclude_terms)
        return flagged.select(*POST_COLUMNS, "in_period").collect()  # in the order of the lines

    def _keep_posts(self, rows: List) -> None:
        """Explicit deduplication. The raw files hold copies of posts (31% of the posts have at least one, all
        equal in every field: docs/replay.md, section 8), and NiFi may deliver a file twice. The first copy of a uri
        is kept, a later one is a repeat: post_lines = post_repeats + kept. The batch table keeps one copy
        per uri too (preprocess.bluesky.deduplicate)."""
        for row in rows:
            self.counts["post_lines"] += 1
            if row["uri"] in self.seen_uris:
                self.counts["post_repeats"] += 1
                continue
            self.seen_uris.add(row["uri"])
            if row["in_period"]:
                self.posts[row["uri"]] = tuple(row[c] for c in POST_COLUMNS)
                if self.bursts is not None:
                    self.bursts.ingest(self.posts[row["uri"]])
                self.counts["posts"] += 1
            else:
                self.counts["posts_outside_period"] += 1

    def _add_quake(self, quake: Dict) -> None:
        terms = place_terms(quake["place"], quake["latitude"], quake["longitude"])
        t0 = parse_time(quake["time"])
        self.quakes[quake["id"]] = dict(quake, time=t0, place_terms=terms, place_regex=place_regex(terms))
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
        self._preload_batch_model()
        clock = self.clock
        due = sorted((q for q in self.quakes.values() if q["id"] not in self.done and q["time"] + WINDOW <= clock),
                     key=lambda q: (q["time"], q["id"]))
        features = self._features([q["time"] for q in due]) if due else {}
        events = [(q["time"] + WINDOW, 1, q["id"]) for q in due]
        events += [(parse_time(label["known_at"]), 0, label) for label in self.labels
                   if parse_time(label["known_at"]) <= clock]
        events.sort(key=lambda e: (e[0], e[1]))  # at equal times the label first: it is known then
        state = read_json(self.root / STATE, {}) or {}
        emitted_sim = parse_time(state["clock"]) if state.get("clock") else clock
        rows = {q["id"]: contract.model_row(self.quakes[q["id"]], features[q["id"]]) for q in due if q["id"] in features}
        batch = self._batch_predictions([(rows[q["id"]], q["time"] + WINDOW) for q in due if q["id"] in rows])
        emitted_wall = self._now()
        predictions = []
        for moment, kind, item in events:
            if kind == 0:
                self._learn(item)
            elif item in rows:
                predictions.append(self._predict(features[item], rows[item], batch.get(item, (None, None)),
                                                 moment, emitted_sim, emitted_wall))
            else:
                self.counts["due_without_features"] += 1
        self.labels = [label for label in self.labels if parse_time(label["known_at"]) > clock]
        self.done.update(q["id"] for q in due)
        for sink in self.sinks:
            sink.write(predictions)
        self.counts["predictions"] += len(predictions)
        if clock.date() > self._snapshot_day:  # one online snapshot per simulated day, for the registry
            self.registry.register("online", self.online, "pickle", iso(clock),
                                   {"learned": self.online_learned, "snapshot": "daily, by the speed layer"})
            self._snapshot_day = clock.date()
        cutoff = clock - KEEP
        self.posts = {uri: row for uri, row in self.posts.items() if row[3] >= cutoff}

    def _features(self, due_t0s: List[datetime]) -> Dict[str, Dict]:
        clock = self.clock
        released = [q for q in self.quakes.values() if q["time"] <= clock]
        quakes = self.spark.createDataFrame(  # aware datetimes: PySpark reads naive ones as local time
            [(q["id"], q["time"].replace(tzinfo=timezone.utc), q["place_terms"], q["place_regex"])
             for q in released], QUAKE_SCHEMA)
        posts = self.spark.createDataFrame(list(self.posts.values()), POST_SCHEMA, verifySchema=False)
        done = [q["id"] for q in released if q["id"] in self.done]
        rows = features_at(posts, quakes, self._verdict_table(due_t0s), clock.strftime("%Y-%m-%d %H:%M:%S"),
                           done=done)
        rows = rows.cache()
        try:
            if self.feature_path:
                rows.coalesce(1).write.mode("append").parquet(self.feature_path)
            return {r["id"]: r.asDict() for r in rows.collect()}
        finally:
            rows.unpersist()

    def _verdict_table(self, due_t0s: List[datetime]) -> DataFrame:
        """Bot verdicts that the features of the due earthquakes need: author tables until=<day> of the batch
        layer, for the days of verdict_days."""
        days = verdict_days(due_t0s, self.clock)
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

    def _preload_batch_model(self) -> None:
        """Load the newest batch model as soon as the batch layer has registered it, and predict one made-up
        earthquake with it: loading a Spark ML model and its first transform run a few small Spark jobs
        (seconds), which should not delay a real prediction. Which version a prediction uses is still
        decided by valid_from (_batch_predictions)."""
        record = self.registry.latest("batch")
        if record is None or record["version"] in self._batch_models:
            return
        model = self.registry.load(record)
        warm_up = contract.without(contract.synthetic_rows(1))
        predict_batch(self.spark, record["format"], model, record["info"]["columns"], warm_up)
        self._batch_models[record["version"]] = model
        self.counts["batch_models_loaded"] += 1

    def _batch_predictions(self, due) -> Dict[str, tuple]:
        """(model row, T0+15) of the due earthquakes -> {id: (p_batch, version)}, with the batch version
        valid at each one's T0+15. One Spark job per version (Spark ML runs on the executors, in the JVM)."""
        if not due:
            return {}
        records = self.registry.versions("batch")
        groups: Dict[int, tuple] = {}
        for row, moment in due:
            record = self.registry.latest("batch", at=iso(moment), records=records)
            if record is not None:
                groups.setdefault(record["version"], (record, []))[1].append(row)
        out = {}
        for version, (record, rows) in groups.items():
            if version not in self._batch_models:
                self._batch_models[version] = self.registry.load(record)
            ps = predict_batch(self.spark, record["format"], self._batch_models[version], record["info"]["columns"],
                               rows)
            out.update((qid, (p, version)) for qid, p in ps.items())
        return out

    def _predict(self, row: Dict, model_row: Dict, batch: tuple, t_features: datetime, emitted_sim: datetime,
                 emitted_wall: datetime) -> Dict:
        quake = self.quakes[row["id"]]
        x = online_model.features(model_row)
        self.x_for_label[row["id"]] = x
        p_batch, version = batch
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
            "p_online": predict_online(self.online, x), "online_learned": self.online_learned,
        }

    def _learn(self, label: Dict) -> None:
        x = self.x_for_label.pop(label["id"], None)
        if label.get("aftershock"):  # predicted, never learnt (spark_replay_batch.py: neither by the batch model)
            self.counts["labels_of_aftershocks_not_learnt"] += 1
            return
        if x is None or label["covered"] is None:
            self.counts["labels_without_inputs"] += 1
            return
        learn_online(self.online, x, label["covered"])
        self.online_learned += 1
        self.counts["learned"] += 1

    # ------------------------------------------------------------------ reporting

    def summary(self) -> Dict:
        lat = sorted(self.latencies)
        return {
            "clock": iso(self.clock) if self.clock else None, "ended": self.ended,
            "counts": dict(self.counts), "posts_in_memory": len(self.posts), "quakes_known": len(self.quakes),
            "post_lines": {"arrived": self.counts["post_lines"], "repeats": self.counts["post_repeats"],
                           "kept": self.counts["post_lines"] - self.counts["post_repeats"],
                           "kept_in_period": self.counts["posts"]},
            "quakes_done": len(self.done), "online_learned_total": self.online_learned,
            "latency_real_s": ({"median": lat[len(lat) // 2], "max": lat[-1],
                                "p90": lat[min(len(lat) - 1, int(0.9 * len(lat)))]} if lat else None),
            "updated": iso(self._now()), "time": time.time(),
        }
