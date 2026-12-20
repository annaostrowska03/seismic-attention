"""Integration of frozen detector, replay minute clock, persistence and output."""
import csv
import json
from datetime import timedelta

from seismic_attention.replay.bursts import (ReplayBursts, STUDY_START, tick, time_at,
                                              seconds, CONFIG)
from seismic_attention.replay.controller import iso, write_json
from seismic_attention.burst_detection import BurstDetector
from compare_burst_replay import compare


class Bots:
    def human(self, event, did, unrelated):
        return did != "bot" and not unrelated


def read(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_burst_replay_clock_retries_and_history_parity(tmp_path):
    start = STUDY_START + timedelta(minutes=300)
    first, st = tick(STUDY_START), tick(start)
    out = tmp_path / "replay/out"
    layer = ReplayBursts(out, start, first, [], Bots(), "run1")
    qtime = start + timedelta(minutes=1)
    q = {"q": dict(time=qtime, mag=5.1, place_regex="(?U)tokyo")}
    # Future rows arrive before the intermediate heartbeat; count only
    # after availability and never count old created time retrospectively.
    future = ("future","h","Tokyo",qtime,qtime+timedelta(minutes=10),False)
    layer.ingest(future)
    layer.advance(start,{})
    # 12 unique posts, duplicate in the same pending interval.
    event = qtime + timedelta(seconds=5)
    for i in range(12):
        row = (str(i),"h"+str(i),"Tokyo",event,event,False)
        layer.ingest(row)
        layer.ingest(row)
    layer.ingest(("bot","bot","Tokyo",event,event,False))
    layer.ingest(("game","h","Tokyo",event,event,True))
    # index timestamp exactly on a boundary -> next minute, client future too
    layer.ingest(("boundary","h","Tokyo",event,qtime+timedelta(minutes=1),False))
    layer.ingest(("future-client","h","Tokyo",qtime+timedelta(minutes=2),event,False))
    layer.advance(start+timedelta(minutes=2),q)
    # Retry the same clock (no duplicate rows).
    layer.advance(start+timedelta(minutes=2),q)
    # Restore a snapshot including pending future input.
    layer = ReplayBursts(out,start,first,[],Bots(),"run1")
    layer.ingest(future)
    layer.advance(start+timedelta(minutes=20),q)
    observed = read(out/"burst_minutes.jsonl")
    assert len(observed)==320 and len({r["minute_end"] for r in observed})==320
    counts={r["minute_end"]:r["human"] for r in observed}
    assert counts[st+2]==12 and counts[st+3]==1 and counts[st+4]==1 and counts[st+12]==1
    assert sum(counts.values())==15
    alarms=read(out/"bursts.jsonl")
    assert len(alarms)==1 and alarms[0]["earthquake_id"]=="q"
    assert alarms[0]["delay_minutes"]==2
    assert alarms[0]["emission_delay_min"]>=0
    assert read(out/"burst_reactions.jsonl")[0]["status"]=="assigned"

    # Independent full minute-by-minute historical reference.
    direct=BurstDetector(CONFIG)
    closed=[]
    for i in range(first+1,st+21):
        u=direct.step(i,counts[i])
        if u.ended:
            closed.append(u.ended)
    assert len(closed)==1 and closed[0].detected_at==alarms[0]["detected_at"]

    # Exercise the actual parity checker, with separate expected files.
    base=tmp_path/"base"
    for folder in ("minute_counts","quakes","place_matches"):
        (base/"inputs/2024"/folder).mkdir(parents=True)
    with (base/"inputs/2024/minute_counts/part-0.csv").open("w") as f:
        w=csv.writer(f);w.writerow(["minute","human"])
        for i in range(first+1,st+21):
            w.writerow([iso(time_at(i-1)),counts[i]])
    (base/"inputs/2024/quakes/part-0.csv").write_text("id,t0_seconds,mag\nq,%s,5.1\n"%seconds(qtime))
    (base/"inputs/2024/place_matches/part-0.csv").write_text("id,minute_end,author,no_bots,human\n")
    write_json(tmp_path/"replay/state.json",{"start":iso(start)})
    assert compare(base,tmp_path/"replay")


def test_warm_prefix_and_no_clock_advance(tmp_path):
    first=tick(STUDY_START)
    start=STUDY_START+timedelta(minutes=300)
    st=tick(start)
    prefix=[(i,0) for i in range(first+1,st-4)]
    layer=ReplayBursts(tmp_path,start,st-5,prefix,Bots(),"run")
    row=("x","human","quake",start,start,False)
    layer.ingest(row)
    layer.advance(None,{})  # pending input persisted before first heartbeat
    layer=ReplayBursts(tmp_path,start,st-5,[],Bots(),"run")
    layer.advance(start,{})
    assert sum(r["human"] for r in read(tmp_path/"burst_minutes.jsonl"))==0
    layer.advance(start+timedelta(minutes=1),{})
    assert sum(r["human"] for r in read(tmp_path/"burst_minutes.jsonl"))==1


def test_snapshot_publish_retry(tmp_path, monkeypatch):
    import pytest
    import seismic_attention.replay.bursts as module
    start = STUDY_START + timedelta(minutes=300)
    first = tick(STUDY_START)
    layer = ReplayBursts(tmp_path, start, first, [], Bots(), "retry")
    layer.advance(start,{})
    target = start + timedelta(minutes=5)
    layer.ingest(("one","human","quake",start,start,False))
    original = module._jsonl_snapshot
    with monkeypatch.context() as m:
        def fail(*args):
            raise OSError("simulated failure after state commit")
        m.setattr(module, "_jsonl_snapshot", fail)
        with pytest.raises(OSError):
            layer.advance(target,{})
    assert module._jsonl_snapshot is original
    layer.advance(target,{})
    rows = read(tmp_path/"burst_minutes.jsonl")
    assert len(rows)==305 and sum(r["human"] for r in rows)==1
    assert len({r["minute_end"] for r in rows})==305
