"""Exact logical parity check against historical minute counts and evidence."""
import argparse
import json
from dataclasses import asdict
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from seismic_attention.burst_detection import BurstDetector, Quake, attribute
from seismic_attention.replay.bursts import CONFIG, csv_rows, historical_counts, tick, seconds
from seismic_attention.replay.controller import parse_time, read_json, write_json


def jsonl(path):
    with path.open() as f:
        return [json.loads(line) for line in f if line.strip()]


def compare(base, replay):
    s = read_json(replay / "state.json")
    start = tick(parse_time(s["start"]))
    tally = jsonl(replay / "out/burst_minutes.jsonl")
    if not tally:
        raise ValueError("No processed minute records")
    actual_counts = {r["minute_end"]: r["human"] for r in tally}
    stop = max(actual_counts)
    if s.get("clock") and stop != tick(parse_time(s["clock"])):
        raise ValueError("Replay has not processed all confirmed minutes")
    if len(actual_counts) != len(tally) or sorted(actual_counts) != list(range(min(actual_counts),stop+1)):
        raise ValueError("Duplicate or missing replay minutes")
    # Require the agreed warm boundary, not just a convenient subset.
    if min(actual_counts) != max(tick(parse_time("2024-01-01")), start-25*60)+1:
        raise ValueError("Unexpected replay warm boundary")
    detector = BurstDetector(CONFIG)
    expected, mismatches = {}, []
    for i, count in historical_counts(base, stop):
        if i in actual_counts and actual_counts[i] != count:
            mismatches.append((i, count, actual_counts[i]))
        u = detector.step(i, count)
        if u.ended and u.ended.detected_at > start:
            expected[str(u.ended.detected_at)] = u.ended
    active = detector.open_burst()
    if active and active.detected_at > start:
        expected[str(active.detected_at)] = active
    records = [r for r in jsonl(replay / "out/bursts.jsonl") if r["status"] != "warm_start"]
    actual = {r["id"]:r for r in records}
    ids = set(expected) ^ set(actual)
    field_mismatches = [k for k in set(expected)&set(actual)
                        if any(actual[k][f] != v for f,v in asdict(expected[k]).items())]
    # Compare point-in-time geographical assignment too, using historical
    # matched-author export (only the known support minutes).
    quakes, evidence = {}, {}
    for year in (2024,2025):
        folder = base / "inputs" / str(year)
        if not (folder/"quakes").exists():
            continue
        for r in csv_rows(folder/"quakes"):
            t0=float(r["t0_seconds"])
            if (start-60)*60 < t0 <= stop*60:
                quakes[r["id"]] = Quake(r["id"],t0)
        for r in csv_rows(folder/"place_matches"):
            if r["id"] in quakes and int(r["human"]):
                evidence.setdefault(r["id"],[]).append((int(r["minute_end"]),r["author"]))
    assignment = []
    for k in set(expected)&set(actual):
        b=expected[k]
        supports={qid:len({author for t,author in evidence.get(qid,())
                           if b.start-CONFIG.window+1 <= t <= b.detected_at})
                  for qid,q in quakes.items() if 60*(b.detected_at-60)<=q.t0<60*b.start}
        a=attribute(b,quakes.values(),supports)
        if (a.status!=actual[k]["status"] or a.earthquake_id!=actual[k]["earthquake_id"]
                or list(a.candidates)!=actual[k]["candidates"]
                or a.delay_minutes!=actual[k]["delay_minutes"]):
            assignment.append(k)
    result=dict(minutes=len(tally), count_mismatches=len(mismatches),
                first_count_mismatches=mismatches[:10], expected_alarms=len(expected),
                replay_alarms=len(records), duplicate_alarms=len(records)-len(actual),
                alarm_id_mismatches=sorted(ids), burst_field_mismatches=sorted(field_mismatches),
                attribution_mismatches=sorted(assignment))
    result["ok"]=not (mismatches or ids or field_mismatches or assignment or len(records)!=len(actual))
    write_json(replay/"out/burst_compare.json", result)
    print(json.dumps(result,indent=2))
    return result["ok"]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--base",type=Path,default=ROOT/"data/processed/eval/burst_detection")
    p.add_argument("--replay",type=Path,default=ROOT/"data/processed/replay")
    a=p.parse_args()
    raise SystemExit(0 if compare(a.base,a.replay) else 1)


if __name__=="__main__":
    main()
