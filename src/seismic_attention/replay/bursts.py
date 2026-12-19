"""Opt-in replay adapter for the frozen human/Poisson detector."""
import csv
import json
import os
import pickle
import re
from dataclasses import asdict
from datetime import datetime, timedelta
from pathlib import Path

from seismic_attention.burst_detection import BurstDetector, Config, Quake, attribute
from seismic_attention.replay.controller import iso, parse_time, read_json
from seismic_attention.replay.serving import JsonlSink

CONFIG = Config("poisson", 5, 3, 240, 120, 2, 3)
EPOCH = datetime(1970, 1, 1)
STUDY_START = datetime(2024, 1, 1)
STUDY_END = datetime(2026, 1, 1)
VERSION = 1
MARKER = "enable_bursts"


def seconds(dt):
    return (dt - EPOCH).total_seconds()


def tick(dt):
    return int(seconds(dt) // 60)


def time_at(i):
    return EPOCH + timedelta(minutes=i)


def csv_rows(directory):
    files = sorted(Path(directory).glob("part-*.csv"))
    if not files:
        raise FileNotFoundError("Missing Spark CSV export: " + str(directory))
    for file in files:
        with file.open(encoding="utf-8", newline="") as stream:
            yield from csv.DictReader(stream)


def historical_counts(base, stop):
    """Read only the chronological prefix; minute end <= stop."""
    expected = tick(STUDY_START) + 1
    for year in (2024, 2025):
        if expected > stop:
            break
        for row in csv_rows(Path(base) / "inputs" / str(year) / "minute_counts"):
            i = tick(parse_time(row["minute"])) + 1
            if i > stop:
                break
            if i != expected:
                raise ValueError("Incomplete or unordered historical minute grid")
            yield i, int(row["human"])
            expected += 1
    if expected != stop + 1:
        raise ValueError("Historical warm-start prefix incomplete")


class BotSnapshots:
    """Same causal event-day bot decisions as spark_burst_inputs."""
    def __init__(self, base):
        folder = Path(base) / "replay_verdicts"
        manifest = read_json(folder / "manifest.json")
        if not manifest or manifest.get("start") != "2024-01-01" or manifest.get("end") != "2026-01-01":
            raise ValueError("Missing complete causal replay verdict export")
        self.bots = {(r["day"], r["did"]) for r in csv_rows(folder / "bots")}
        if len(self.bots) != manifest["bot_author_days"]:
            raise ValueError("Causal bot snapshot count mismatch")

    def human(self, event, did, unrelated):
        return not unrelated and (event.date().isoformat(), did) not in self.bots


def _write_pickle(path, value):
    tmp = path.with_suffix(".tmp")
    with tmp.open("wb") as stream:
        pickle.dump(value, stream, protocol=4)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)


def _jsonl_snapshot(path, records):
    # Existing JsonlSink writes the temporary file; atomic rename turns
    # updates into a full idempotent snapshot rather than appended duplicates.
    tmp = path.with_suffix(".tmp")
    tmp.write_text("", encoding="utf-8")
    JsonlSink(tmp).write(records)
    os.replace(tmp, path)


class ReplayBursts:
    def __init__(self, out, start, warm_cutoff, prefix, bots, run_id):
        self.out, self.bots = Path(out), bots
        self.out.mkdir(parents=True, exist_ok=True)
        self.path = self.out / "burst_state.pkl"
        self.start = tick(start)
        self.run_id = run_id
        if self.path.exists():
            with self.path.open("rb") as stream:
                self.state = pickle.load(stream)  # trusted local replay state only
            if (self.state["version"], self.state["run_id"], self.state["start"],
                    self.state["detector"].config) != (VERSION, run_id, self.start, CONFIG):
                raise ValueError("Burst snapshot does not match replay run/config")
        else:
            detector = BurstDetector(CONFIG)
            last = tick(STUDY_START)
            for i, count in prefix:
                if i != last + 1:
                    raise ValueError("Warm start must be contiguous")
                detector.step(i, count)
                last = i
            if last != warm_cutoff:
                raise ValueError("Wrong warm-start cutoff")
            self.state = dict(version=VERSION, run_id=run_id, start=self.start,
                              detector=detector, last=last, pending={}, recent={},
                              records={}, minutes={}, quakes={})
        self.initial_last = self.state["last"]
        self.dirty = False
        self.needs_publish = False
        self._commit()

    @classmethod
    def from_replay(cls, root, state):
        root = Path(root)
        base = root.parent / "eval" / "burst_detection"
        start = parse_time(state["start"])
        if not STUDY_START <= start < STUDY_END:
            raise ValueError("Replay outside burst study period")
        # Use the historical prefix only to 25h before replay start,
        # inside the controller's 26h preload: covers boundary/future-client posts.
        cutoff = max(tick(STUDY_START), tick(start - timedelta(hours=25)))
        return cls(root / "out", start, cutoff, historical_counts(base, cutoff),
                   BotSnapshots(base), state.get("created", state["start"]))

    def ingest(self, row):
        # Called only for accepted unique in-period rows. The controller
        # can deliver later heartbeat batches before earlier ones.
        uri, did, text, event, indexed, unrelated = row
        if indexed is None or event is None:
            return
        i = tick(max(event, indexed)) + 1
        if i <= self.initial_last:
            return  # warm prefix or restored/replayed prefix
        if i <= self.state["last"]:
            raise RuntimeError("New post arrived after its minute was finalized: " + uri)
        if self.bots.human(event, did, unrelated):
            self.state["pending"].setdefault(i, {})[uri] = (did, text or "", seconds(event))
            self.dirty = True

    def _record(self, b, emitted, quakes):
        before = 60 * b.detected_at
        q = [Quake(k, seconds(v["time"])) for k, v in quakes.items()
             if before-3600 <= seconds(v["time"]) < 60*b.start and (v.get("mag") or 0) >= 4.5]
        evidence = {}
        for candidate in q:
            pattern = quakes[candidate.id].get("place_regex")
            if not pattern:
                continue
            # Existing places.place_regex uses Java (?U); Python is Unicode by default.
            regex = re.compile(pattern.replace("(?U)", "", 1))
            evidence[candidate.id] = len({did for i, rows in self.state["recent"].items()
                if b.start-CONFIG.window+1 <= i <= b.detected_at
                for did, text, event in rows.values()
                if did and event >= candidate.t0 and regex.search(text.lower())})
        a = attribute(b, q, evidence)
        return dict(**asdict(b), **asdict(a), evidence=evidence, id=str(b.detected_at),
                    series="human", method="poisson", emitted_sim=iso(emitted),
                    emission_delay_min=(seconds(emitted)-before)/60)

    def advance(self, clock, quakes):
        target = min(tick(clock), tick(STUDY_END)) if clock is not None else self.state["last"]
        if target <= self.state["last"]:
            if self.needs_publish:
                self._commit()
                self.needs_publish = False
                self.dirty = False
            elif self.dirty:
                _write_pickle(self.path, self.state)
                self.dirty = False
            return
        s = self.state
        # Keep only candidate quakes from confirmed simulated times.
        s["quakes"].update((k, v) for k, v in quakes.items()
                           if v["time"] <= clock and (v.get("mag") or 0) >= 4.5)
        for i in range(s["last"]+1, target+1):
            rows = s["pending"].pop(i, {})
            s["recent"][i] = rows
            for old in list(s["recent"]):
                if old < i-CONFIG.window-CONFIG.confirm:
                    del s["recent"][old]
            update = s["detector"].step(i, len(rows))
            s["minutes"][i] = len(rows)
            if i > self.start:
                if update.started:
                    b = update.started
                    s["records"][str(b.detected_at)] = self._record(b, clock, s["quakes"])
                if update.ended:
                    b = update.ended
                    if str(b.detected_at) in s["records"]:
                        s["records"][str(b.detected_at)].update(asdict(b))
            active = s["detector"].open_burst()
            # Preserve the tail of a pre-start burst without inventing a new alarm.
            if i == self.start and active:
                s["records"][str(active.detected_at)] = dict(
                    **asdict(active), id=str(active.detected_at), status="warm_start",
                    earthquake_id=None, candidates=[], delay_minutes=None,
                    evidence={}, series="human", method="poisson")
            if active and str(active.detected_at) in s["records"]:
                s["records"][str(active.detected_at)].update(asdict(active))
            s["last"] = i
        self.needs_publish = True
        self._commit()
        self.needs_publish = False
        self.dirty = False

    def reactions(self):
        rows = []
        for qid, q in sorted(self.state["quakes"].items(), key=lambda item: (item[1]["time"], item[0])):
            t0 = seconds(q["time"])
            if t0 < 60*self.start:
                continue
            matches = [r for r in self.state["records"].values() if r.get("earthquake_id") == qid]
            ambiguous = any(qid in r.get("candidates", ()) and r["status"] == "ambiguous"
                            for r in self.state["records"].values())
            ongoing = any(60*r["start"] <= t0 < 60*(r["end"] if r["end"] is not None else r["observed_until"])
                          for r in self.state["records"].values())
            delay = min((r["delay_minutes"] for r in matches), default=None)
            complete = self.state["last"]*60 >= t0+3600
            status = ("assigned" if delay is not None else "pending" if not complete else
                      "ambiguous" if ambiguous else "ongoing" if ongoing else "not_assigned")
            rows.append(dict(id=qid, t0=iso(q["time"]), delay_minutes=delay, status=status,
                             followup_complete=complete, ambiguous=ambiguous, ongoing=ongoing))
        return rows

    def _commit(self):
        # Single authoritative atomically replaced state. Derived snapshots
        # may be regenerated from it on restart, never appended.
        _write_pickle(self.path, self.state)
        _jsonl_snapshot(self.out / "bursts.jsonl", self.state["records"].values())
        _jsonl_snapshot(self.out / "burst_reactions.jsonl", self.reactions())
        _jsonl_snapshot(self.out / "burst_minutes.jsonl",
                        (dict(minute_end=i, human=n) for i, n in self.state["minutes"].items()))
