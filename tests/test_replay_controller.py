"""Replay controller: time parsing, files for NiFi, preload, steps, pacing, state (docs/replay.md)."""
import json
from datetime import datetime, timedelta

import pytest

from seismic_attention.replay.controller import (Controller, between, iso, parse_time, read_json,
                                                 reset_files)

START = datetime(2025, 12, 5)


def test_parse_time_formats():
    assert parse_time("2025-12-05") == START
    assert parse_time("2025-12-05T14:15") == datetime(2025, 12, 5, 14, 15)
    assert parse_time("2025-12-05 14:15:09") == datetime(2025, 12, 5, 14, 15, 9)
    assert parse_time("2025-12-05T14:15:09.1Z") == datetime(2025, 12, 5, 14, 15, 9, 100000)
    assert parse_time("2025-12-05T14:15:09.123456789Z") == datetime(2025, 12, 5, 14, 15, 9, 123456)
    assert parse_time("2025-12-05T15:15:09+01:00") == datetime(2025, 12, 5, 14, 15, 9)
    assert iso(datetime(2025, 12, 5, 14, 15, 9)) == "2025-12-05T14:15:09Z"
    assert iso(datetime(2025, 12, 5, 14, 15, 9, 500)) == "2025-12-05T14:15:09.000500Z"
    assert parse_time(iso(datetime(2025, 12, 5, 1, 2, 3, 4))) == datetime(2025, 12, 5, 1, 2, 3, 4)


def test_between_is_open_on_the_left():
    rows = [(START + timedelta(minutes=m), m) for m in (0, 5, 5, 7, 10)]
    assert between(rows, START, START + timedelta(minutes=5)) == [5, 5]
    assert between(rows, START + timedelta(minutes=5), START + timedelta(minutes=10)) == [7, 10]


def post(minutes, uri):
    stamp = iso(START + timedelta(minutes=minutes))
    return f"{stamp}\t" + json.dumps({"uri": uri, "indexedAt": stamp, "text": "地震"}, ensure_ascii=False)


@pytest.fixture
def replay(tmp_path):
    root = tmp_path / "replay"
    reset_files(root)
    posts = [post(-26 * 60 - 1, "too_early"), post(-60, "pre1"), post(0, "pre_at_start"),
             post(3, "a"), post(5, "b"), post(6, "c"), post(24 * 60 + 1, "after_end")]
    (root / "input" / "posts.tsv").write_text("\n".join(posts) + "\n", encoding="utf-8")
    quakes = [{"id": "q_old", "time": iso(START - timedelta(hours=3))},
              {"id": "q_pre", "time": iso(START - timedelta(minutes=20))},
              {"id": "q1", "time": iso(START + timedelta(minutes=4))}]
    (root / "input" / "quakes.jsonl").write_text("\n".join(json.dumps(q) for q in quakes) + "\n")
    labels = [{"id": "q_lab", "known_at": iso(START + timedelta(minutes=8)), "covered": True}]
    (root / "input" / "labels.jsonl").write_text("\n".join(json.dumps(x) for x in labels) + "\n")
    return root


def read_file(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_reset_refuses_other_folders(tmp_path):
    with pytest.raises(ValueError):
        reset_files(tmp_path / "processed")


def test_preload_steps_and_end(replay):
    sleeps = []
    controller = Controller.create(replay, START, days=1, speed=0, step_min=5, sleep=sleeps.append)
    first = controller.preload()
    lines = read_file(first)
    # the 26 hours before the start, the earthquakes of the last hour (not q_old), no labels
    assert [x.get("uri") for x in lines[:-1] if "uri" in x] == ["pre1", "pre_at_start"]
    assert [x["quake"]["id"] for x in lines if "quake" in x] == ["q_pre"]
    assert lines[-1]["replay"]["seq"] == 0 and lines[-1]["replay"]["preload"] is True
    assert lines[-1]["replay"]["clock"] == "2025-12-05T00:00:00Z"
    with pytest.raises(RuntimeError):
        controller.preload()

    assert controller.advance(START + timedelta(minutes=12)) == 3  # (0,5], (5,10], (10,12]
    files = sorted((replay / "inbox").glob("*.jsonl"))
    assert [f.name for f in files] == ["000000.jsonl", "000001.jsonl", "000002.jsonl", "000003.jsonl"]
    step1, step2, step3 = (read_file(f) for f in files[1:])
    assert [x.get("uri") for x in step1 if "uri" in x] == ["a", "b"]
    assert [x["quake"]["id"] for x in step1 if "quake" in x] == ["q1"]
    assert [x.get("uri") for x in step2 if "uri" in x] == ["c"]
    assert [x["label"]["id"] for x in step2 if "label" in x] == ["q_lab"]
    assert step2[-1]["replay"] == dict(step2[-1]["replay"], seq=2, clock="2025-12-05T00:10:00Z",
                                       posts=1, quakes=0, labels=1)
    assert step3[-1]["replay"]["clock"] == "2025-12-05T00:12:00Z"
    assert sleeps == []  # speed 0: no waiting
    assert not list((replay / "inbox").glob(".*"))  # no temporary files in the inbox
    assert not list((replay / "tmp").iterdir())  # and none left behind

    state = read_json(replay / "state.json")
    assert state["clock"] == "2025-12-05T00:12:00Z" and state["seq"] == 4
    assert state["released"] == {"files": 4, "posts": 5, "quakes": 2, "labels": 1}

    # a new process (the next Airflow task) continues from the state; the end is a limit
    again = Controller(replay, sleep=sleeps.append)
    assert again.advance(START + timedelta(days=3)) > 0
    assert again.clock == START + timedelta(days=1)
    last = read_file(again.finish())
    assert last == [{"replay": dict(last[0]["replay"], end=True, posts=0)}]
    released = "".join(f.read_text(encoding="utf-8") for f in (replay / "inbox").glob("*.jsonl"))
    assert "after_end" not in released and "too_early" not in released and "q_old" not in released


def test_advance_waits_for_simulated_time(replay):
    now = [0.0]
    sleeps = []

    def sleep(seconds):
        sleeps.append(round(seconds, 6))
        now[0] += seconds

    controller = Controller.create(replay, START, days=1, speed=360, step_min=5, sleep=sleep,
                                   monotonic=lambda: now[0])
    controller.preload()
    controller.advance(START + timedelta(minutes=15))
    # 5 simulated minutes at 360x = 300 / 360 s before each step's file
    assert sleeps == [pytest.approx(300 / 360)] * 3
    assert now[0] == pytest.approx(15 * 60 / 360)
