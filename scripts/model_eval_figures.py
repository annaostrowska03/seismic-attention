"""Figures of the model evaluation for the MS3 report (docs/model_evaluation.md), from the outputs of
scripts/run_model_eval.py. Host Python with matplotlib.

    python scripts/model_eval_figures.py [--results data/processed/eval/models/results.json]
                                         [--all-quakes data/processed/eval/models_all/results.json]
                                         [--out docs/report/figures/ms3_models]

From the default run (independent earthquakes, as in MS2):
model_scenarios.png     ROC AUC on 2025 per scenario (inputs): batch and online model, the logistic reference
                        that knows the location, and the magnitude and location references
model_drift.png         ROC AUC per month of 2025 (frozen / retrained batch, online) and the Bluesky baseline
                        per month of 2024-2025 (data drift)
model_by_magnitude.png  ROC AUC per magnitude class (main case, with the logistic reference)
model_bluesky_gain.png  what Bluesky adds (difference of ROC AUC, paired, 95% interval) in the subsets of
                        magnitude and distance to the named place; and posts of people vs all posts
From the run on all earthquakes (--quakes all), if it exists:
model_aftershocks.png   the logistic reference with and without Bluesky on independent earthquakes and on
                        aftershocks: why the aftershocks are left out
"""
import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.transforms import blended_transform_factory  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "data" / "processed" / "eval" / "models" / "results.json"
RESULTS_ALL = ROOT / "data" / "processed" / "eval" / "models_all" / "results.json"
OUT = ROOT / "docs" / "report" / "figures" / "ms3_models"

# reference palette of the report figures (categorical slots 1-3 in fixed order), neutral grey for references
RETRAINED, ONLINE, FROZEN = "#257de0", "#f47230", "#00b894"
REFERENCE, TEXT, TEXT_2, GRID = "#8a8a8a", "#191919", "#666666", "#e6e6e6"
MAIN = "usgs_t0_t15"
SCENARIOS = [("usgs", "USGS columns only\n(the placeholders use\nonly the magnitude)"), ("usgs_t0", "+ Bluesky before T0"),
             ("usgs_t0_t15", "+ Bluesky 15 min\nafter T0 (main)"), ("all_posts", "same, posts counted\nwithout the bot filter")]
ONLINE_NAME = "online:test-then-train"


def style(ax):
    ax.set_facecolor("white")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#b0b0b0")
    ax.tick_params(colors=TEXT_2, labelsize=8.5)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def quakes(result):
    """How the titles name the scored earthquakes."""
    return "independent earthquakes" if result["settings"].get("quakes") == "independent" else "earthquakes"


def value(result, series, subset, metric="roc_auc"):
    point = result["scores"]["series"].get(series, {}).get(subset, {})
    ci = point.get(metric + "_ci") or {}
    return point.get(metric), ci.get("low"), ci.get("high")


def scenarios_figure(result, out):
    fig, ax = plt.subplots(figsize=(7.2, 4.9), dpi=200)
    style(ax)
    ys = list(range(len(SCENARIOS)))[::-1]
    top = len(SCENARIOS) + 0.1
    rows = (("batch:retrained", RETRAINED, "o", "batch model (placeholder), retrained monthly"),
            (ONLINE_NAME, ONLINE, "o", "online model (placeholder, River)"),
            ("logistic:retrained", REFERENCE, "s", "reference: logistic regression that knows the location"))
    for offset, (series, color, marker, label) in zip((0.22, 0.0, -0.22), rows):
        for y, (scenario, _) in zip(ys, SCENARIOS):
            v, low, high = value(result, f"{series}:{scenario}", "all")
            if v is None:
                continue
            ax.errorbar(v, y + offset, xerr=[[v - low], [high - v]], fmt=marker, color=color, markersize=6,
                        elinewidth=2, capsize=0, label=label if scenario == "usgs" else None, zorder=3)
            ax.text(high + 0.006, y + offset, f"{v:.2f}", va="center", fontsize=8, color=TEXT)
    # the reference lines are named inside the plot, above the first row
    for name, label, dash, side in (("magnitude:retrained", "magnitude alone", (4, 2), "left"),
                                    ("location:retrained", "location alone (10° cell)", (1, 1.5), "right")):
        v, _, _ = value(result, name, "all")
        if v is not None:
            ax.axvline(v, color=REFERENCE, linewidth=1.2, dashes=dash, zorder=1)
            ax.text(v + (0.004 if side == "left" else -0.004), top - 0.08, f"{label}: {v:.2f}",
                    ha=side, va="top", fontsize=7.5, color=TEXT_2)
    ax.axvline(0.5, color=REFERENCE, linewidth=0.8, zorder=1)
    ax.set_yticks(ys)
    ax.set_yticklabels([label for _, label in SCENARIOS], fontsize=8.5, color=TEXT)
    ax.set_ylim(-0.5, top)
    ax.set_xlim(0.47, 0.95)
    ax.set_xlabel("ROC AUC on 2025 (0.5 = no skill); line = 95% interval, bootstrap of days", fontsize=8.5,
                  color=TEXT_2)
    n = result["scores"]["n"]
    ax.set_title(f"What each group of inputs adds ({n:,} {quakes(result)} of 2025)", fontsize=10, color=TEXT,
                 loc="left")
    fig.legend(*ax.get_legend_handles_labels(), loc="lower center", ncol=2, fontsize=8, frameon=False)
    fig.tight_layout(rect=(0, 0.09, 1, 1))
    fig.savefig(out / "model_scenarios.png", facecolor="white")
    plt.close(fig)


def drift_figure(result, out):
    fig, (top, bottom) = plt.subplots(2, 1, figsize=(7.2, 5.4), dpi=200, gridspec_kw={"height_ratios": [3, 2]})
    style(top)
    months = sorted(k for k in result["scores"]["series"][f"batch:retrained:{MAIN}"] if k[:2] == "20")
    xs = list(range(len(months)))
    # frozen is drawn last and dashed: it lies almost on the retrained line, and that is the result
    for series, color, label, dash, z in ((f"batch:retrained:{MAIN}", RETRAINED, "batch, retrained every month", None, 3),
                                          (f"{ONLINE_NAME}:{MAIN}", ONLINE, "online, test-then-train", None, 3),
                                          (f"batch:frozen:{MAIN}", FROZEN, "batch, trained once on 2024 (frozen)",
                                           (3, 2), 4)):
        values = [value(result, series, m)[0] for m in months]
        line, = top.plot(xs, values, color=color, linewidth=2, marker="o", markersize=4.5, label=label, zorder=z)
        if dash:
            line.set_dashes(dash)
    top.set_xticks(xs)
    names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    top.set_xticklabels([names[int(m[5:]) - 1] for m in months], fontsize=8.5)
    top.set_ylabel("ROC AUC", fontsize=8.5, color=TEXT_2)
    top.grid(axis="y", color=GRID, linewidth=0.8)
    top.grid(axis="x", visible=False)
    counts = [result["scores"]["series"][f"batch:retrained:{MAIN}"][m]["n"] for m in months]
    low = min(v for s in (f"batch:frozen:{MAIN}", f"batch:retrained:{MAIN}", f"{ONLINE_NAME}:{MAIN}")
              for v in [value(result, s, m)[0] for m in months] if v is not None)
    top.set_ylim(min(0.5, low - 0.03), 1.0)
    for x, n in zip(xs, counts):
        top.text(x, 0.995, f"n={n}", ha="center", va="top", fontsize=6.5, color=TEXT_2)
    top.set_title(f"Drift: ROC AUC per month of 2025 (main case, {quakes(result)})", fontsize=10, color=TEXT,
                  loc="left")
    top.legend(loc="upper right", bbox_to_anchor=(1.0, 0.93), fontsize=8, frameon=False, ncol=1)

    style(bottom)
    inputs = [m for m in result["monthly_inputs"] if m["median_t0_base_per_min"] is not None]
    bx = list(range(len(inputs)))
    bottom.bar(bx, [m["median_t0_base_per_min"] for m in inputs], width=0.75,
               color=[RETRAINED if m["month"] >= "2025" else "#9dc8f7" for m in inputs])
    bottom.set_xticks(bx[::3])
    bottom.set_xticklabels([m["month"] for m in inputs][::3], fontsize=7.5, rotation=0)
    bottom.set_ylabel("posts of people\nper minute", fontsize=8.5, color=TEXT_2)
    bottom.grid(axis="y", color=GRID, linewidth=0.8)
    bottom.grid(axis="x", visible=False)
    bottom.set_title("Input drift: median t0_base_per_min (posts of people per minute before T0); dark = 2025",
                     fontsize=8.5, color=TEXT, loc="left")
    fig.tight_layout()
    fig.savefig(out / "model_drift.png", facecolor="white")
    plt.close(fig)


def magnitude_figure(result, out):
    bins = ["M4.5-4.9", "M5.0-5.9", "M6.0+"]
    fig, ax = plt.subplots(figsize=(7.2, 3.6), dpi=200)
    style(ax)
    ax.grid(axis="x", visible=False)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    series = ((f"batch:retrained:{MAIN}", RETRAINED, "o", "batch model (placeholder), retrained"),
              (f"{ONLINE_NAME}:{MAIN}", ONLINE, "o", "online model (placeholder)"),
              (f"logistic:retrained:{MAIN}", REFERENCE, "s", "reference: logistic regression that knows the location"))
    for k, (name, color, marker, label) in enumerate(series):
        for i, b in enumerate(bins):
            v, low, high = value(result, name, b)
            if v is None:
                continue
            x = i + (k - 1) * 0.22
            ax.errorbar(x, v, yerr=[[v - low], [high - v]], fmt=marker, color=color, markersize=6, elinewidth=2,
                        capsize=0, label=label if i == 0 else None, zorder=3)
            ax.text(x + 0.05, v, f"{v:.2f}", va="center", fontsize=7.5, color=TEXT)
    point = result["scores"]["series"][f"batch:retrained:{MAIN}"]
    ax.set_xticks(range(len(bins)))
    ax.set_xticklabels([f"{b}\n{point[b]['n']} earthquakes, {100 * point[b]['covered_share']:.0f}% covered"
                        for b in bins], fontsize=8.5, color=TEXT)
    ax.axhline(0.5, color=REFERENCE, linewidth=0.8)
    ax.set_ylim(0.3, 1.0)
    ax.set_ylabel("ROC AUC (95% interval)", fontsize=8.5, color=TEXT_2)
    ax.set_title(f"By magnitude (2025, main case, {quakes(result)})", fontsize=10, color=TEXT, loc="left")
    ax.legend(loc="lower left", fontsize=8, frameon=False)
    fig.tight_layout()
    fig.savefig(out / "model_by_magnitude.png", facecolor="white")
    plt.close(fig)


GAIN_SUBSETS = [("all", "all"), ("M4.5-4.9", "M4.5-4.9"), ("M5.0-5.9", "M5.0-5.9"), ("M6.0+", "M6.0+"),
                ("near (<=100 km)", "named place\n<= 100 km"), ("far (>100 km)", "named place\n> 100 km"),
                ("no named place", "no named place\n(region, sea)")]


def comparison(result, a, b, subset):
    for c in result["scores"]["comparisons"] + result["scores"].get("subset_comparisons", []):
        if c["a"] == a and c["b"] == b and c.get("subset", "all") == subset:
            return c
    return None


def gain_panel(ax, result, pairs, title):
    """Paired differences of ROC AUC (a minus b) per subset, one row per subset, one marker per pair."""
    style(ax)
    ys = list(range(len(GAIN_SUBSETS)))[::-1]
    offsets = [0.27, 0.09, -0.09, -0.27][:len(pairs)]
    for offset, (a, b, color, marker, filled, label) in zip(offsets, pairs):
        for y, (subset, _) in zip(ys, GAIN_SUBSETS):
            c = comparison(result, a, b, subset)
            if c is None or c["roc_auc"] is None:
                continue
            v, low, high = c["roc_auc"], c["roc_auc_ci"]["low"], c["roc_auc_ci"]["high"]
            ax.errorbar(v, y + offset, xerr=[[v - low], [high - v]], fmt=marker, color=color, markersize=5,
                        markerfacecolor=color if filled else "white", markeredgewidth=1.4, elinewidth=1.6,
                        capsize=0, label=label if subset == "all" else None, zorder=3)
    ax.axvline(0.0, color=TEXT_2, linewidth=0.9, zorder=1)
    ax.axhline(len(GAIN_SUBSETS) - 1.5, color=GRID, linewidth=0.8)
    ax.axhline(len(GAIN_SUBSETS) - 4.5, color=GRID, linewidth=0.8)
    ax.set_yticks(ys)
    ax.set_ylim(-0.6, len(GAIN_SUBSETS) - 0.4)
    ax.set_title(title, fontsize=9, color=TEXT, loc="left")
    ax.set_xlabel("difference of ROC AUC (95% interval)", fontsize=8, color=TEXT_2)


def gain_figure(result, out):
    point = result["scores"]["series"][f"logistic:retrained:{MAIN}"]
    labels = [f"{label} ({point[s]['n']:,})" if s in point else label for s, label in GAIN_SUBSETS]
    fig, (left, right) = plt.subplots(1, 2, figsize=(7.6, 4.9), dpi=200, sharey=True,
                                      gridspec_kw={"width_ratios": [3, 2]})
    models = ((f"batch:retrained", RETRAINED, "o", True, "batch model (placeholder), retrained"),
              (ONLINE_NAME, ONLINE, "o", True, "online model (placeholder)"),
              ("logistic:retrained", REFERENCE, "s", True, "reference: logistic regression with the location"),
              ("logistic_full:retrained", REFERENCE, "s", False, "same + depth and distance (check)"))
    gain_panel(left, result, [(f"{m}:{MAIN}", f"{m}:usgs", color, marker, filled, label)
                              for m, color, marker, filled, label in models],
               "Bluesky at T0+15 minus USGS only")
    gain_panel(right, result, [(f"{m}:{MAIN}", f"{m}:all_posts", color, marker, filled, label)
                               for m, color, marker, filled, label in models[:3]],
               "people minus all posts (bot filter)")
    left.set_yticklabels(labels, fontsize=8, color=TEXT)
    n = result["scores"]["n"]
    fig.suptitle(f"What Bluesky adds on the {n:,} {quakes(result)} of 2025 (n per row)", fontsize=10,
                 color=TEXT, x=0.01, y=0.985, ha="left")
    fig.legend(*left.get_legend_handles_labels(), loc="lower center", ncol=2, fontsize=7.5, frameon=False)
    fig.tight_layout(rect=(0, 0.1, 1, 1))
    fig.subplots_adjust(top=0.89)  # tight_layout leaves too much room above the panel titles
    fig.savefig(out / "model_bluesky_gain.png", facecolor="white")
    plt.close(fig)


def aftershocks_figure(result_all, out):
    """Logistic reference with and without Bluesky (models trained on all earthquakes) on the independent
    earthquakes and on the aftershocks: the gain of +0.04 came almost only from the aftershocks."""
    groups = [("all", "all labelled\nearthquakes"), ("independent", "independent\nearthquakes"),
              ("aftershock", "aftershocks")]
    fig, ax = plt.subplots(figsize=(7.2, 3.5), dpi=200)
    style(ax)
    ys = list(range(len(groups)))[::-1]
    for offset, (scenario, color, marker, label) in zip((0.14, -0.14), (
            ("usgs", REFERENCE, "s", "logistic reference, USGS only (with the location)"),
            (MAIN, RETRAINED, "o", "same + Bluesky at T0+15"))):
        for y, (group, _) in zip(ys, groups):
            v, low, high = value(result_all, f"logistic:retrained:{scenario}", group)
            if v is None:
                continue
            ax.errorbar(v, y + offset, xerr=[[v - low], [high - v]], fmt=marker, color=color, markersize=6,
                        elinewidth=2, capsize=0, label=label if group == "all" else None, zorder=3)
            ax.text(high + 0.004, y + offset, f"{v:.3f}", va="center", fontsize=7.5, color=TEXT)
    outside = blended_transform_factory(ax.transAxes, ax.transData)  # x in axes units, right of the plot
    for y, (group, _) in zip(ys, groups):
        c = comparison(result_all, f"logistic:retrained:{MAIN}", "logistic:retrained:usgs", group)
        if c and c["roc_auc"] is not None:
            ax.text(1.03, y, f"{c['roc_auc']:+.3f}\n[{c['roc_auc_ci']['low']:+.3f}, {c['roc_auc_ci']['high']:+.3f}]",
                    va="center", ha="left", fontsize=7.5, color=TEXT, transform=outside, clip_on=False)
    point = result_all["scores"]["series"][f"logistic:retrained:{MAIN}"]
    ax.set_yticks(ys)
    ax.set_yticklabels([f"{label}\n{point[g]['n']:,}, {100 * point[g]['covered_share']:.0f}% covered"
                        for g, label in groups], fontsize=8, color=TEXT)
    ax.set_ylim(-0.6, len(groups) - 0.4)
    ax.set_xlim(0.76, 0.93)
    ax.text(1.03, len(groups) - 0.5, "difference", ha="left", va="center", fontsize=7.5, color=TEXT_2,
            transform=outside, clip_on=False)
    ax.set_xlabel("ROC AUC on 2025 (95% interval); models trained on all earthquakes (--quakes all);\n"
                  "difference = with Bluesky minus USGS only, paired bootstrap of days", fontsize=8, color=TEXT_2)
    ax.set_title("Why the aftershocks are left out: the gain from Bluesky is on the aftershocks", fontsize=10,
                 color=TEXT, loc="left")
    fig.legend(*ax.get_legend_handles_labels(), loc="lower center", ncol=2, fontsize=7.5, frameon=False)
    fig.tight_layout(rect=(0, 0.08, 0.83, 1))
    fig.savefig(out / "model_aftershocks.png", facecolor="white")
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--results", type=Path, default=RESULTS)
    ap.add_argument("--all-quakes", type=Path, default=RESULTS_ALL)
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()
    result = json.loads(args.results.read_text(encoding="utf-8"))
    args.out.mkdir(parents=True, exist_ok=True)
    scenarios_figure(result, args.out)
    drift_figure(result, args.out)
    magnitude_figure(result, args.out)
    gain_figure(result, args.out)
    if args.all_quakes.exists():
        aftershocks_figure(json.loads(args.all_quakes.read_text(encoding="utf-8")), args.out)
    print(f"written: {', '.join(p.name for p in sorted(args.out.glob('model_*.png')))} in {args.out}")


if __name__ == "__main__":
    main()
