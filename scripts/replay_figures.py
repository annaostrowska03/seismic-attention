"""Figure of the replay for the MS3 report and presentation: how long after the 15-minute window each
earthquake got its prediction (docs/replay.md, section 7). Reads the predictions of the last replay run.

    python scripts/replay_figures.py                    # -> docs/report/figures/ms3_replay/
    python scripts/replay_figures.py --predictions data/processed/replay/out/predictions.jsonl --out some/folder

Figure (PNG, 200 dpi):
    replay_prediction_delay.png     real seconds from the end of the window (T0+15) to the prediction
"""
import argparse
import json
import re
import statistics
from datetime import datetime, timedelta
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
PREDICTIONS = ROOT / "data" / "processed" / "replay" / "out" / "predictions.jsonl"
STATE = ROOT / "data" / "processed" / "replay" / "state.json"
QUAKES = ROOT / "data" / "processed" / "replay" / "input" / "quakes.jsonl"
OUT = ROOT / "docs" / "report" / "figures" / "ms3_replay"

# the same style as scripts/bsky_report_figures.py (reference palette of the dataviz method, light mode)
SERIES_1 = "#257de0"
SURFACE, INK, INK_2 = "#ffffff", "#191919", "#666666"
GRID, AXIS = "#e7e7e7", "#c2c2c2"
DPI = 200

plt.rcParams.update({
    "font.family": ["Segoe UI", "DejaVu Sans"], "font.size": 9,
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": AXIS, "axes.linewidth": 0.75, "axes.labelcolor": INK_2, "text.color": INK,
    "xtick.color": INK_2, "ytick.color": INK_2, "xtick.major.size": 0, "ytick.major.size": 0,
    "xtick.minor.size": 0, "ytick.minor.size": 0,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.75, "grid.linestyle": "-",
    "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False,
})


def parse(value):
    return datetime.strptime(value[:19], "%Y-%m-%dT%H:%M:%S")


def read_predictions(path):
    rows = [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]
    for row in rows:
        row["t_features"] = parse(row["t_features"])
    return sorted(rows, key=lambda r: r["t_features"])


def place_of(quakes_path, quake_id):
    """USGS place of an earthquake; named events ('2025 Aomori Prefecture, Japan Earthquake') shortened."""
    if quakes_path.exists():
        for line in quakes_path.read_text(encoding="utf-8").splitlines():
            if line.strip() and json.loads(line)["id"] == quake_id:
                place = json.loads(line).get("place") or ""
                return re.sub(r"^\d{4} (.*?)(,[^,]*)? Earthquake$", r"\1", place)
    return quake_id


def prediction_delay(rows, state, out, quakes_path):
    times = [r["t_features"] for r in rows]
    delays = [r["latency_real_s"] for r in rows]
    median = statistics.median(delays)
    median_sim = statistics.median(r["latency_sim_min"] for r in rows)
    speed = state.get("speed", 360)
    first, last = parse(state["start"]), parse(state["end"])
    days = (last - first).days

    fig, ax = plt.subplots(figsize=(6.4, 3.3))
    fig.subplots_adjust(left=0.09, right=0.84, top=0.8, bottom=0.27)
    ax.plot(times, delays, "o", ms=5, color=SERIES_1, mec=SURFACE, mew=1.0, alpha=0.9, zorder=3)
    ax.axhline(median, color=INK_2, lw=0.9, ls=(0, (4, 3)), zorder=2)
    ax.annotate(f"median {median:.1f} s", (1.0, median), xycoords=("axes fraction", "data"), xytext=(6, 0),
                textcoords="offset points", ha="left", va="center", fontsize=8, color=INK)
    largest = max(rows, key=lambda r: r["mag"])
    ax.annotate(f"{place_of(quakes_path, largest['id'])} M{largest['mag']:.1f}",
                (largest["t_features"], largest["latency_real_s"]), xytext=(-8, 50), textcoords="offset points",
                ha="right", va="bottom", fontsize=8, color=INK,
                arrowprops={"arrowstyle": "-", "color": INK_2, "lw": 0.75, "shrinkA": 0, "shrinkB": 4})

    ax.set_xlim(first, last)
    ax.set_ylim(0, max(delays) * 1.25)
    ax.yaxis.set_major_locator(MaxNLocator(integer=True, nbins=6))
    ax.xaxis.set_major_locator(mdates.DayLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%d %b"))
    ax.set_ylabel("seconds after T0+15 (real time)")
    for label in ax.get_xticklabels():
        label.set_ha("left")

    sim_hour = 3600 / speed
    fig.text(0.01, 0.985, f"Each earthquake gets its prediction about {median:.0f} seconds after its 15-minute window",
             ha="left", va="top", fontsize=11, fontweight="bold", color=INK)
    last_day = last - timedelta(days=1)
    period = f"{first:%d %b %Y}" if days == 1 else f"{first:%d}–{last_day:%d %b %Y}"
    fig.text(0.01, 0.915, f"Replay of {period} through NiFi → Kafka → "
             f"Spark Structured Streaming, one dot per earthquake (n = {len(rows)})",
             ha="left", va="top", fontsize=8.5, color=INK_2)
    fig.text(0.01, 0.02, "Delay: real time from the controller's clock line that closed the window to the written "
             "prediction. The first predictions\nafter the start are slower (Spark warms up). "
             f"At 1 simulated hour = {sim_hour:.0f} s the median is {median_sim:.0f} minutes on the simulated clock;\n"
             "a live system would add only the real seconds.",
             ha="left", va="bottom", fontsize=7.5, color=INK_2)
    out.mkdir(parents=True, exist_ok=True)
    fig.savefig(out / "replay_prediction_delay.png", dpi=DPI)
    plt.close(fig)
    print(out / "replay_prediction_delay.png", f"n={len(rows)} median={median:.2f}s")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--predictions", type=Path, default=PREDICTIONS)
    ap.add_argument("--state", type=Path, default=STATE)
    ap.add_argument("--quakes", type=Path, default=QUAKES, help="input of the controller (names of the places)")
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()
    state = json.loads(args.state.read_text(encoding="utf-8"))
    prediction_delay(read_predictions(args.predictions), state, args.out, args.quakes)


if __name__ == "__main__":
    main()
