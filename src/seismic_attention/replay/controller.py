"""Replay controller: a simulated clock that releases data in the order, and at the time, a live
system would have received it (docs/replay.md, section 2). Pure Python (also the Spark image's 3.8).

Input, prepared by ``spark_replay_batch.py init`` in ``<root>/input``:
    posts.tsv      "<indexed time>\\t<post as a raw JSON line>": when Bluesky indexed the post
    quakes.jsonl   USGS earthquakes: id, time (= T0), mag, latitude, longitude, depth_km, place
    labels.jsonl   coverage labels: id, t0, known_at (= T0 + 48 h), covered, aftershock

Every step (default 5 simulated minutes) writes one file to ``<root>/inbox`` for NiFi with
    - the posts indexed in (previous clock, clock]          raw JSON lines, unchanged
    - {"quake": {...}} for earthquakes with T0 in (previous clock, clock]
    - {"label": {...}} for labels known in (previous clock, clock]
    - last, {"replay": {"seq": n, "clock": ..., "wall": ...}}: everything up to ``clock`` is here.
NiFi sends each line to the Kafka topic ``replay`` (one partition, so the order is kept).

``preload`` releases the 26 hours before the start at once (the stream needs the 24 hours before an
earthquake for its baseline); ``advance`` moves the clock, by default 1 simulated hour per 10 seconds;
``finish`` writes a last line with "end": true. The state is kept in ``<root>/state.json``, so that
Airflow can run every simulated day as its own task.
"""
import json
import os
import shutil
import time
from bisect import bisect_right
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence, Tuple

STATE = "state.json"
STATUS = "stream_status.json"  # in <root>/out, written by the stream job
STOP = "stop"  # in <root>/out: asks the stream job to stop
PRELOAD_HOURS = 26  # baseline (24 h before T0) + the 15 minutes after it + margin
PRELOAD_QUAKE_MIN = 60  # the preload also releases earthquakes with T0 this many minutes before the start
DEFAULT_SPEED = 360  # simulated seconds per real second: 1 hour = 10 seconds
DEFAULT_STEP_MIN = 5


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def parse_time(value: str) -> datetime:
    """'2025-12-05', '2025-12-05T14:15', '2025-12-05 14:15:09', '...09.123456789Z', '...+01:00' -> naive UTC."""
    text = value.strip().replace(" ", "T")
    if len(text) == 10:
        text += "T00:00:00"
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    head, dot, rest = text.partition(".")
    if dot:  # Python 3.8 wants 3 or 6 digits after the dot: keep microseconds
        digits = len(rest) - len(rest.lstrip("0123456789"))
        text = f"{head}.{(rest[:digits] + '000000')[:6]}{rest[digits:]}"
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is not None:
        moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
    return moment


def iso(moment: datetime) -> str:
    """Naive UTC -> '2025-12-05T14:15:09Z' (with microseconds only if there are any)."""
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ" if moment.microsecond else "%Y-%m-%dT%H:%M:%SZ")


def write_json(path: Path, data) -> None:
    """Write JSON atomically (other processes read these files while they change)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def read_json(path: Path, default=None):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default


def read_status(root: Path) -> Dict:
    return read_json(Path(root) / "out" / STATUS, {}) or {}


def new_state(start: datetime, days: int, speed: float = DEFAULT_SPEED, step_min: int = DEFAULT_STEP_MIN) -> Dict:
    return {
        "start": iso(start), "end": iso(start + timedelta(days=days)), "days": days,
        "speed": speed, "step_min": step_min, "preload_hours": PRELOAD_HOURS,
        "clock": None, "wall": None, "seq": 0, "created": iso(utc_now()),
        "released": {"files": 0, "posts": 0, "quakes": 0, "labels": 0},
    }


def reset_files(root: Path, keep_input: bool = False) -> None:
    """Remove what a previous run left under ``root`` (inbox, out, registry, state; input too unless
    ``keep_input``). Only a folder named "replay" is accepted, so a wrong path cannot delete other data."""
    root = Path(root)
    if root.name != "replay":
        raise ValueError(f"refusing to reset {root}: the replay folder must be named 'replay'")
    for sub in ("inbox", "tmp", "out", "registry") + (() if keep_input else ("input",)):
        shutil.rmtree(root / sub, ignore_errors=True)
    (root / STATE).unlink(missing_ok=True)
    for sub in ("input", "inbox", "tmp", "out", "registry"):
        (root / sub).mkdir(parents=True, exist_ok=True)


def read_posts(path: Path) -> List[Tuple[datetime, str]]:
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\r\n")
            if line:
                stamp, _, raw = line.partition("\t")
                rows.append((parse_time(stamp), raw))
    rows.sort(key=lambda row: row[0])  # stable: equal times keep the file order
    return rows


def read_events(path: Path, time_key: str) -> List[Tuple[datetime, Dict]]:
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                event = json.loads(line)
                rows.append((parse_time(event[time_key]), event))
    rows.sort(key=lambda row: row[0])
    return rows


def between(rows: Sequence[Tuple[datetime, object]], low: datetime, high: datetime) -> List:
    """Rows with low < time <= high (rows sorted by time)."""
    times = [t for t, _ in rows]
    return [item for _, item in rows[bisect_right(times, low):bisect_right(times, high)]]


class Controller:
    """The simulated clock of one replay run (state in ``<root>/state.json``)."""

    def __init__(self, root: Path, sleep: Callable[[float], None] = time.sleep,
                 monotonic: Callable[[], float] = time.monotonic, now: Callable[[], datetime] = utc_now):
        self.root = Path(root)
        self.state = read_json(self.root / STATE)
        if self.state is None:
            raise FileNotFoundError(f"{self.root / STATE} not found: run 'reset' first")
        self._sleep, self._monotonic, self._now = sleep, monotonic, now
        self._input = None

    @classmethod
    def create(cls, root: Path, start: datetime, days: int, speed: float = DEFAULT_SPEED,
               step_min: int = DEFAULT_STEP_MIN, **kwargs) -> "Controller":
        write_json(Path(root) / STATE, new_state(start, days, speed, step_min))
        return cls(root, **kwargs)

    @property
    def clock(self) -> Optional[datetime]:
        return parse_time(self.state["clock"]) if self.state["clock"] else None

    def _data(self):
        if self._input is None:
            folder = self.root / "input"
            self._input = (read_posts(folder / "posts.tsv"), read_events(folder / "quakes.jsonl", "time"),
                           read_events(folder / "labels.jsonl", "known_at"))
        return self._input

    def lines(self, low: datetime, high: datetime, quakes_from: Optional[datetime] = None,
              with_labels: bool = True) -> Tuple[List[str], Dict[str, int]]:
        """The lines of the step (low, high]: posts, then earthquakes, then labels."""
        posts, quakes, labels = self._data()
        post_lines = between(posts, low, high)
        quake_lines = [json.dumps({"quake": q}, ensure_ascii=False)
                       for q in between(quakes, quakes_from or low, high)]
        label_lines = ([json.dumps({"label": lab}) for lab in between(labels, low, high)]
                       if with_labels else [])
        counts = {"posts": len(post_lines), "quakes": len(quake_lines), "labels": len(label_lines)}
        return post_lines + quake_lines + label_lines, counts

    def _write(self, lines: List[str], counts: Dict[str, int], clock: datetime,
               end: bool = False, preload: bool = False) -> Path:
        seq = self.state["seq"]
        beat = {"seq": seq, "clock": iso(clock), "wall": iso(self._now()), "end": end, "preload": preload}
        beat.update(counts)
        inbox, scratch = self.root / "inbox", self.root / "tmp"
        inbox.mkdir(parents=True, exist_ok=True)
        scratch.mkdir(parents=True, exist_ok=True)
        path = inbox / f"{seq:06d}.jsonl"
        # written next to the inbox, then moved in at once (same disk): NiFi never sees half a file
        tmp = scratch / f"{path.name}.tmp"
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            for line in lines:
                f.write(line + "\n")
            f.write(json.dumps({"replay": beat}) + "\n")
        os.replace(tmp, path)
        self.state.update(seq=seq + 1, clock=beat["clock"], wall=beat["wall"])
        self.state["released"]["files"] += 1
        for key, value in counts.items():
            self.state["released"][key] += value
        write_json(self.root / STATE, self.state)
        return path

    def preload(self) -> Path:
        """Release the hours before the start at once; the clock is then at the start."""
        if self.state["clock"] is not None:
            raise RuntimeError(f"already started, clock at {self.state['clock']}")
        start = parse_time(self.state["start"])
        lines, counts = self.lines(start - timedelta(hours=self.state["preload_hours"]), start,
                                   quakes_from=start - timedelta(minutes=PRELOAD_QUAKE_MIN), with_labels=False)
        return self._write(lines, counts, start, preload=True)

    def advance(self, until: datetime) -> int:
        """Move the clock in steps to ``until`` (at most the end). Each step's file is written when its
        simulated time has passed at the state's speed (speed 0 = no waiting). Returns the files written."""
        clock = self.clock
        if clock is None:
            raise RuntimeError("run 'preload' first")
        until = min(until, parse_time(self.state["end"]))
        step = timedelta(minutes=self.state["step_min"])
        speed = float(self.state["speed"] or 0)
        real_start, sim_start, written = self._monotonic(), clock, 0
        while clock < until:
            following = min(clock + step, until)
            if speed > 0:
                wait = real_start + (following - sim_start).total_seconds() / speed - self._monotonic()
                if wait > 0:
                    self._sleep(wait)
            lines, counts = self.lines(clock, following)
            self._write(lines, counts, following)
            clock, written = following, written + 1
        return written

    def finish(self) -> Path:
        """The last line: the stream job ends after it."""
        if self.clock is None:
            raise RuntimeError("nothing was released")
        return self._write([], {"posts": 0, "quakes": 0, "labels": 0}, self.clock, end=True)
