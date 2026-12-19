"""Chronological burst experiments: select on 2024, frozen evaluation on 2025."""
import argparse
from bisect import bisect_left
from dataclasses import asdict
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from seismic_attention.burst_detection import (METHODS, SERIES, BurstMachine,
                                               Config, Quake, ScoreEngine, attribute)
from burst_eda import read_spark_csv, validate_counts

BASE = ROOT / "data/processed/eval/burst_detection"
GRID = {
    "sta_lta": (3, 5, 8, 12, 16),
    "poisson": (3, 5, 8, 12, 20, 35),
    "nb": (1.5, 2.5, 3.5, 4.5, 6, 8),
    "ewma": (3, 5, 8, 12, 20),
}
WINDOWS = (5, 10)
WARMUP = 1440
GUARD = 60
VERSION = 1


def tick(date):
    return int(pd.Timestamp(date, tz="UTC").timestamp() // 60)


def year_inputs(root, year):
    p = root / str(year)
    manifest = json.loads((p / "manifest.json").read_text())
    if manifest["year"] != year:
        raise ValueError("Wrong input year")
    counts = validate_counts(read_spark_csv(p / "minute_counts"),
                             "%d-01-01" % year, "%d-01-01" % (year + 1))
    for s in SERIES:
        if int(counts[s].sum()) != manifest["totals"][s]:
            raise ValueError("Manifest count mismatch: " + s)
    q = read_spark_csv(p / "quakes")
    if len(q) != manifest["catalog_rows"] or q.id.duplicated().any() or not np.isfinite(q.t0_seconds).all():
        raise ValueError("Invalid quake catalog")
    quakes = [Quake(str(r.id), float(r.t0_seconds), float(r.mag)) for r in q.itertuples()]
    matches = read_spark_csv(p / "place_matches")
    return counts, quakes, matches


def scores_for(x, first, width):
    """Use exactly the production scorer; compute each threshold-free stream once."""
    engine = ScoreEngine(width)
    scores = np.zeros((len(METHODS), len(x)))
    eligible = np.zeros(len(x), dtype=bool)
    for i, count in enumerate(x):
        score = engine.step(first + i, count)
        if score is not None:
            eligible[i] = score.eligible
            scores[:, i] = (score.sta_lta, score.poisson, score.nb, score.ewma)
    return scores, eligible


def run_machine(x, first, score, eligible, config):
    """Equivalent to stepping every minute, skipping only provably idle minutes."""
    state = BurstMachine(config)
    high = np.flatnonzero(eligible & (score >= config.threshold))
    out, i = [], 0
    while i < len(x):
        if state.active is None and not state.pending:
            j = np.searchsorted(high, i)
            if j == len(high):
                break
            nxt = int(high[j])
            if nxt != i:
                state.last = None  # intervening ticks cannot change an idle state
            i = nxt
        update = state.step(first + i, int(x[i]), float(score[i]), bool(eligible[i]))
        if update.ended is not None:
            out.append(update.ended)
        i += 1
    if state.open_burst() is not None:
        out.append(state.open_burst())
    return out


def control_mask(first, n, quakes, lo, hi):
    """Retrospective control exposure, not ground-truth negative labels."""
    times = np.arange(first, first + n)
    mask = (times >= lo + GUARD) & (times < hi - GUARD)
    # First day of dataset is history only; 2025 uses preceding 2024 history.
    mask &= times >= first + WARMUP
    for q in quakes:
        a = int(np.ceil(q.t0 / 60 - GUARD)) - first
        b = int(np.floor(q.t0 / 60 + GUARD)) + 1 - first
        if b > 0 and a < n:
            mask[max(0, a):min(n, b)] = False
    return mask


def alarm_rate(bursts, mask, first):
    n = sum(0 <= b.detected_at - first < len(mask) and mask[b.detected_at - first] for b in bursts)
    exposure = float(mask.sum()) / 1440
    if exposure <= 0:
        raise ValueError("No control exposure")
    return int(n), exposure, n / exposure


class Evidence:
    def __init__(self, matches):
        self.by_id = {}
        for r in matches.itertuples():
            self.by_id.setdefault(str(r.id), []).append(
                (int(r.minute_end), str(r.author), int(r.no_bots), int(r.human)))

    def count(self, qid, start, end, series):
        # Distinct authors over the whole eligible support (not sum by minute).
        return len({a for t, a, nb, h in self.by_id.get(qid, ())
                    if start <= t <= end and (series == "all" or (nb if series == "no_bots" else h))})


def real_results(bursts, quakes, evidence, series, config, lo, hi):
    quakes = sorted(quakes, key=lambda q: q.t0)
    times = [q.t0 for q in quakes]
    records, assigned, ambiguous, ongoing = [], {}, set(), set()
    for b in bursts:
        if not lo <= b.detected_at < hi:
            continue
        candidates = quakes[bisect_left(times, 60*(b.detected_at-60)):
                            bisect_left(times, 60*b.start)]
        support = {q.id: evidence.count(q.id, b.start-config.window+1, b.detected_at, series)
                   for q in candidates}
        a = attribute(b, candidates, support)
        record = dict(**asdict(b), **asdict(a), evidence=json.dumps(support))
        record["candidates"] = json.dumps(a.candidates)
        records.append(record)
        if a.earthquake_id is not None:
            assigned.setdefault(a.earthquake_id, []).append(a.delay_minutes)
        elif a.status == "ambiguous":
            ambiguous.update(a.candidates)
        end = b.end if b.end is not None else b.observed_until
        for q in quakes[bisect_left(times, 60*b.start):bisect_left(times, 60*end)]:
            ongoing.add(q.id)
    # Also mark events occurring during a burst already confirmed before this
    # period. Do not assign those events retroactively.
    for b in bursts:
        if b.detected_at >= lo:
            continue
        end = b.end if b.end is not None else b.observed_until
        if end >= lo:
            ongoing.update(q.id for q in quakes[bisect_left(times, 60*lo):
                                                bisect_left(times, 60*end)])
    qrows = []
    for q in quakes:
        # Fixed complete 60-minute follow-up; no end-boundary censor bias.
        if not (60*lo <= q.t0 < 60*(hi-60)):
            continue
        delay = min(assigned.get(q.id, [float("inf")]))
        observed = np.isfinite(delay)
        qrows.append(dict(id=q.id, t0=q.t0, mag=q.mag,
                          delay_minutes=delay if observed else None,
                          detected_15=bool(observed and delay <= 15),
                          detected_60=bool(observed and delay <= 60),
                          ambiguous=q.id in ambiguous, ongoing=q.id in ongoing,
                          status="assigned" if observed else
                          "ambiguous" if q.id in ambiguous else "ongoing" if q.id in ongoing else "not_assigned"))
    if not qrows:
        raise ValueError("No earthquake opportunities in scoring period")
    delays = [r["delay_minutes"] for r in qrows if r["detected_60"]]
    result = dict(quakes=len(qrows), fraction_15=float(np.mean([r["detected_15"] for r in qrows])),
                  fraction_60=float(np.mean([r["detected_60"] for r in qrows])),
                  median_delay=float(np.median(delays)) if delays else None,
                  p25_delay=float(np.quantile(delays,.25)) if delays else None,
                  p75_delay=float(np.quantile(delays,.75)) if delays else None,
                  ambiguous_alarms=sum(r["status"] == "ambiguous" for r in records),
                  unmatched_alarms=sum(r["status"] == "unmatched" for r in records),
                  alarms=len(records))
    return result, records, qrows


def injection_plan(mask, first, seed=42, n=80):
    """Same synthetic added counts for every series, far from catalog events."""
    rng = np.random.default_rng(seed)
    candidates = np.flatnonzero(mask)[::15].copy()
    rng.shuffle(candidates)
    chosen = []
    for i in candidates:
        if i+20 >= len(mask) or not mask[i:i+20].all():
            continue
        if any(abs(int(i)-j) < 360 for j in chosen):
            continue
        chosen.append(int(i))
        if len(chosen) == n:
            break
    if len(chosen) < n:
        raise ValueError("Insufficient control exposure for requested synthetic injections")
    out = []
    for j, i in enumerate(sorted(chosen)):
        size = (8, 20, 50, 100)[j % 4]
        width = (5, 10)[(j // 4) % 2]
        weights = np.arange(1, width+1, dtype=float)
        # Alternate a rising profile with a flat profile per amplitude/window.
        if (j // 8) % 2:
            weights[:] = 1
        counts = rng.multinomial(size, weights/weights.sum())
        out.append(dict(start=first+i, duration=width, added=size, counts=counts.tolist()))
    return out


def inject(x, first, plan):
    x = x.copy()
    for p in plan:
        i = p["start"] - first
        x[i:i+p["duration"]] += np.array(p["counts"], dtype=x.dtype)
    return x


def injection_results(original, inserted, plan):
    def delay(bursts, s):
        return min((b.detected_at-s+1 for b in bursts
                    if s <= b.start and b.detected_at <= s+14), default=None)
    rows = []
    for p in plan:
        before, after = delay(original, p["start"]), delay(inserted, p["start"])
        rows.append(dict(start=p["start"], added=p["added"], duration=p["duration"],
                         baseline_alarm=before is not None, detected=after is not None,
                         baseline_delay=before, injected_delay=after,
                         new_detection=after is not None and before is None))
    observed = [r["injected_delay"] for r in rows if r["new_detection"]]
    return dict(synthetic_recall=float(np.mean([r["detected"] for r in rows])),
                synthetic_new_recall=float(np.mean([r["new_detection"] for r in rows])),
                synthetic_background_match=float(np.mean([r["baseline_alarm"] for r in rows])),
                synthetic_median_delay=float(np.median(observed)) if observed else None), rows


def preference(row, target):
    # A matched-budget comparison takes precedence over recall. Outside the
    # ±30% band fall back explicitly to closest rate.
    rate = row["control_rate"]
    comparable = 0.7*target <= rate <= 1.3*target
    return (not comparable, 0 if comparable else abs(rate-target),
            -row["synthetic_new_recall"], -row["fraction_15"],
            abs(rate-target), row["window"], row["method"])


def scored_config(x, first, original, synthetic, config, series, quakes, ev, mask, plan, lo, hi):
    m = METHODS.index(config.method)
    real = run_machine(x, first, original[0][m], original[1], config)
    sx, ss = synthetic
    inserted = run_machine(sx, first, ss[0][m], ss[1], config)
    n, exposure, rate = alarm_rate(real, mask, first)
    metrics, alarms, reactions = real_results(real, quakes, ev, series, config, lo, hi)
    injection, trials = injection_results(real, inserted, plan)
    row = dict(series=series, **asdict(config), control_alarms=n, control_days=exposure,
               control_rate=rate, **metrics, **injection)
    return row, alarms, reactions, trials


def select(counts, quakes, evidence, first, target, n_injections):
    lo, split, hi = tick("2024-01-01")+WARMUP, tick("2024-07-01"), tick("2025-01-01")
    h1 = control_mask(first, len(counts), quakes, lo, split)
    h2 = control_mask(first, len(counts), quakes, split, hi)
    plan = injection_plan(h2, first, seed=42, n=n_injections)
    calibration, results, detail = [], [], {}
    for series in SERIES:
        x = counts[series].to_numpy(dtype=np.int64)
        sx = inject(x, first, plan)
        for width in WINDOWS:
            print("select", series, width, flush=True)
            original = scores_for(x, first, width)
            synthetic = (sx, scores_for(sx, first, width))
            for m, method in enumerate(METHODS):
                options = []

                def calibrate(threshold):
                    c = Config(method, width, threshold)
                    cut = split-first
                    alarms = run_machine(x[:cut], first, original[0][m, :cut], original[1][:cut], c)
                    n, days, rate = alarm_rate(alarms, h1, first)
                    r = dict(series=series, **asdict(c), control_alarms=n, control_days=days, control_rate=rate)
                    calibration.append(r)
                    options.append((abs(rate-target), rate, -threshold, c))

                for threshold in GRID[method]:
                    calibrate(threshold)
                # One or two H1-only refinements around the control budget.
                # This isn't a monotonicity assumption: every proposed point
                # is actually evaluated with the common state machine.
                lower = [r for r in options if r[1] <= target]
                upper = [r for r in options if r[1] > target]
                if lower and upper:
                    a = min(lower,key=lambda r:r[0])[-1].threshold
                    b = min(upper,key=lambda r:r[0])[-1].threshold
                    for fraction in (1/3,2/3):
                        calibrate(a+fraction*(b-a))
                elif not lower:
                    calibrate(max(GRID[method])*2)
                elif not upper:
                    calibrate(max(1.5 if method=="sta_lta" else .25,min(GRID[method])/2))
                c = min(options, key=lambda a: a[:3])[-1]
                row, a, q, t = scored_config(x, first, original, synthetic, c, series, quakes,
                                              evidence, h2, plan, split, hi)
                row["budget_matched"] = 0.7*target <= row["control_rate"] <= 1.3*target
                results.append(row)
                detail[(series, method, width)] = (a, q, t)
    finalists = [min((r for r in results if r["series"] == s and r["method"] == m),
                     key=lambda r: preference(r, target)) for s in SERIES for m in METHODS]
    # The primary scientific question is human reaction; other series and
    # methods remain fixed comparative baselines in the final year.
    primary = min((r for r in finalists if r["series"] == "human"), key=lambda r: preference(r, target))
    return calibration, results, finalists, primary, detail, plan


def evaluate(counts, quakes, evidence, first, frozen, n_injections):
    lo, hi = tick("2025-01-01"), tick("2026-01-01")
    mask = control_mask(first, len(counts), quakes, lo, hi)
    plan = injection_plan(mask, first, seed=43, n=n_injections)
    results, details = [], {}
    for series in SERIES:
        x = counts[series].to_numpy(dtype=np.int64)
        sx = inject(x, first, plan)
        for width in WINDOWS:
            configs = [Config(**r["config"]) for r in frozen["finalists"]
                       if r["series"] == series and r["config"]["window"] == width]
            if not configs:
                continue
            if any(c.long_minutes != 240 or c.half_life != 120 for c in configs):
                raise ValueError("Unsupported frozen baseline settings")
            print("evaluate", series, width, flush=True)
            original = scores_for(x, first, width)
            synthetic = (sx, scores_for(sx, first, width))
            for c in configs:
                row, a, q, t = scored_config(x, first, original, synthetic, c, series,
                                              quakes, evidence, mask, plan, lo, hi)
                row["budget_matched"] = 0.7*frozen["target"] <= row["control_rate"] <= 1.3*frozen["target"]
                results.append(row)
                details[(series, c.method, width)] = (a, q, t)
    return results, details, plan


def write_details(out, rows, details):
    albums = [[], [], []]
    for r in rows:
        key = (r["series"], r["method"], r["window"])
        for album, items in zip(albums, details[key]):
            album.extend(dict(series=key[0], method=key[1], window=key[2], **item) for item in items)
    for name, records in zip(("bursts", "reactions", "injections"), albums):
        pd.DataFrame(records).to_csv(out / (name+".csv"), index=False)


def plots(out, rows, details, title, target):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    df = pd.DataFrame(rows)
    colors = dict(sta_lta="#4774a6", poisson="#db913a", nb="#2a9974", ewma="#9968b5")

    def save(fig, name):
        fig.tight_layout()
        fig.savefig(out / (name+".png"), dpi=160)
        plt.close(fig)

    fig, axes = plt.subplots(1, 3, figsize=(13, 4), sharey=True)
    for s, ax in zip(SERIES, axes):
        for r in df[df.series == s].itertuples():
            ax.scatter(r.control_rate, r.synthetic_new_recall, label=r.method, color=colors[r.method])
            ax.annotate(r.method, (r.control_rate, r.synthetic_new_recall), fontsize=8)
        ax.axvspan(0.7*target, 1.3*target, color="grey", alpha=.13)
        ax.set(title=s, xlabel="Control alarms / equivalent day", ylim=(-.03,1.03))
    axes[0].set_ylabel("New injected-burst detection fraction")
    fig.suptitle(title)
    save(fig, "01_control_budget")

    fig, axes = plt.subplots(1, 3, figsize=(13, 4), sharey=True)
    for s, ax in zip(SERIES, axes):
        for r in df[df.series == s].itertuples():
            trials = pd.DataFrame(details[(s,r.method,r.window)][2])
            p = trials.groupby("added").new_detection.mean()
            ax.plot(p.index,p.values,marker="o",label=r.method,color=colors[r.method])
        ax.set(title=s,xlabel="Added posts",ylim=(-.03,1.03))
    axes[0].set_ylabel("New detection fraction")
    axes[-1].legend()
    save(fig,"02_injected_bursts")

    fig, axes = plt.subplots(1,3,figsize=(13,4),sharey=True)
    for s, ax in zip(SERIES,axes):
        for r in df[df.series==s].itertuples():
            q=pd.DataFrame(details[(s,r.method,r.window)][1])
            delays=q.delay_minutes.dropna().sort_values().to_numpy()
            ax.step(np.r_[0,delays,60],np.r_[0,np.arange(1,len(delays)+1)/len(q),len(delays)/len(q)],
                    where="post",label=r.method,color=colors[r.method])
        ax.axvline(15,color="grey",linestyle="--")
        ax.set(title=s,xlabel="Minutes after T0",xlim=(0,60),ylim=(0,1))
    axes[0].set_ylabel("Fraction of earthquakes assigned")
    axes[-1].legend()
    save(fig,"03_reaction_delay")

    fig, axes=plt.subplots(1,3,figsize=(13,4),sharey=True)
    for s,ax in zip(SERIES,axes):
        d=df[df.series==s]
        x=np.arange(len(d))
        ax.bar(x-.18,d.fraction_15,.36,label="15 min",color="#4774a6")
        ax.bar(x+.18,d.fraction_60,.36,label="60 min",color="#2a9974")
        ax.set(title=s,xticks=x,xticklabels=d.method,ylim=(0,1))
        ax.tick_params(axis="x",rotation=25)
    axes[0].set_ylabel("Share of earthquakes assigned")
    axes[-1].legend()
    save(fig,"04_real_reactions")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("stage",choices=("select","evaluate"))
    ap.add_argument("--input-root",type=Path,default=BASE/"inputs")
    ap.add_argument("--output",type=Path)
    ap.add_argument("--frozen",type=Path,default=BASE/"selection-2024/frozen.json")
    ap.add_argument("--target-alarms",type=float,default=1.0)
    ap.add_argument("--injections",type=int,default=80)
    args=ap.parse_args()
    if not np.isfinite(args.target_alarms) or args.target_alarms<=0 or args.injections<8:
        ap.error("Positive budget and at least 8 injections required")
    out=args.output or BASE/("selection-2024" if args.stage=="select" else "final-2025")
    out.mkdir(parents=True,exist_ok=False)
    c,q,m=year_inputs(args.input_root,2024)
    first=tick("2024-01-01")+1
    if args.stage=="select":
        # Verify the existing EDA series if present; never overwrite it.
        old=BASE/"2024/minute_counts"
        if old.exists() and not c.equals(validate_counts(read_spark_csv(old))):
            raise ValueError("2024 series differs from previous EDA")
        cal,results,finalists,primary,detail,plan=select(c,q,Evidence(m),first,args.target_alarms,args.injections)
        pd.DataFrame(cal).to_csv(out/"calibration_h1.csv",index=False)
        pd.DataFrame(results).to_csv(out/"validation_h2.csv",index=False)
        config_keys=tuple(asdict(Config("nb",5,3)))
        frozen=dict(version=VERSION,selected_on=2024,target=args.target_alarms,injections=args.injections,
                    primary=dict(series=primary["series"],config={k:primary[k] for k in config_keys}),
                    finalists=[dict(series=r["series"],config={k:r[k] for k in config_keys}) for r in finalists])
        (out/"frozen.json").write_text(json.dumps(frozen,indent=2)+"\n")
        rows=finalists
        target=args.target_alarms
    else:
        frozen=json.loads(args.frozen.read_text())
        if frozen["version"]!=VERSION or frozen["selected_on"]!=2024:
            raise ValueError("Expected frozen 2024 configuration")
        expected={(s,m) for s in SERIES for m in METHODS}
        actual={(r["series"],r["config"]["method"]) for r in frozen["finalists"]}
        if actual!=expected or len(frozen["finalists"])!=len(expected) or frozen["primary"] not in frozen["finalists"]:
            raise ValueError("Invalid frozen finalists")
        c2,q2,m2=year_inputs(args.input_root,2025)
        c=pd.concat([c,c2])
        q=list({r.id:r for r in q+q2}.values())
        m=pd.concat([m,m2],ignore_index=True)
        target=frozen["target"]
        rows,detail,plan=evaluate(c,q,Evidence(m),first,frozen,frozen["injections"])
        (out/"frozen_used.json").write_text(json.dumps(frozen,indent=2)+"\n")
    pd.DataFrame(rows).to_csv(out/"results.csv",index=False)
    (out/"injection_plan.json").write_text(json.dumps(plan,indent=2)+"\n")
    write_details(out,rows,detail)
    plots(out,rows,detail,args.stage+" — matched control budget",target)
    print(pd.DataFrame(rows)[["series","method","window","threshold","control_rate",
                              "synthetic_new_recall","fraction_15","fraction_60","median_delay"]].to_string(index=False))
    print("PRIMARY (selected on 2024):",frozen["primary"])


if __name__=="__main__":
    main()
