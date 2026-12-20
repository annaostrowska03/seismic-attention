"""USGS and GDELT figures of the MS3 report, drawn from the CSV files of scripts/spark_coverage_eda.py.

    python scripts/coverage_eda_figures.py                      # -> docs/report/figures/ms3_coverage/
    python scripts/coverage_eda_figures.py --out some/folder

Figures (PNG, 200 dpi):
    coverage_by_month.png           covered share per month, independent earthquakes vs. all labelled ones
    coverage_by_mag_place.png       covered share of independent earthquakes by magnitude and by distance
                                    to the place named by USGS
"""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data" / "processed" / "eda_coverage"
OUT = ROOT / "docs" / "report" / "figures" / "ms3_coverage"

# the same style as scripts/bsky_report_figures.py (reference palette of the dataviz method, light mode)
SERIES_1, SERIES_2 = "#257de0", "#f47230"
SURFACE, INK, INK_2 = "#ffffff", "#191919", "#666666"
GRID, AXIS, BAND = "#e7e7e7", "#c2c2c2", "#f0f0f0"
LINE = 1.5  # 2 px
DPI = 200

plt.rcParams.update({
    "font.family": ["Segoe UI", "DejaVu Sans"],
    "font.size": 9, "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": AXIS, "axes.linewidth": 0.75, "axes.labelcolor": INK_2, "text.color": INK,
    "xtick.color": INK_2, "ytick.color": INK_2, "xtick.major.size": 0, "ytick.major.size": 0,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.75, "grid.linestyle": "-",
    "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False,
    "legend.frameon": False, "legend.fontsize": 8.5, "lines.solid_capstyle": "round",
    "lines.solid_joinstyle": "round",
})


def titles(fig, title, subtitle):
    fig.text(0.01, 0.985, title, ha="left", va="top", fontsize=11, fontweight="bold", color=INK)
    fig.text(0.01, 0.915, subtitle, ha="left", va="top", fontsize=8.5, color=INK_2)


def save(fig, out, name):
    out.mkdir(parents=True, exist_ok=True)
    fig.savefig(out / name, dpi=DPI)
    plt.close(fig)
    print(out / name)


def by_month(data, out):
    df = pd.read_csv(data / "coverage_by_month.csv")
    x = list(range(len(df)))
    fig, ax = plt.subplots(figsize=(7.2, 3.3))
    fig.subplots_adjust(left=0.08, right=0.84, top=0.80, bottom=0.14)
    titles(fig, "Aftershocks make the covered share look higher",
           "Covered share per month (GDELT article within 48 h and 250 km), labelled earthquakes, 2024-2025")
    gap = df.index[df["month"] == "2025-06"][0]
    ax.axvspan(gap - 0.5, gap + 0.5, color=BAND, zorder=0)
    ax.text(gap, 3, "GDELT gap:\n376 of 553\nwithout label", ha="center", va="bottom", fontsize=7.5, color=INK_2)
    ax.plot(x, df["pct_all"], color=SERIES_2, lw=LINE, marker="o", ms=3.5, label="all labelled")
    ax.plot(x, df["pct_independent"], color=SERIES_1, lw=LINE, marker="o", ms=3.5,
            label="independent (no aftershocks)")
    ax.text(x[-1] + 0.5, df["pct_all"].iloc[-1] + 1.5, "all labelled", va="bottom", fontsize=8.5, color=INK)
    ax.text(x[-1] + 0.5, df["pct_independent"].iloc[-1] - 1.5, "independent", va="top", fontsize=8.5, color=INK)
    july = df.index[df["month"] == "2025-07"][0]
    ax.annotate("Kamchatka M8.8:\n890 aftershocks in July", xy=(july, df["pct_all"][july]),
                xytext=(july + 0.6, 90), fontsize=7.5, color=INK_2,
                arrowprops={"arrowstyle": "-", "color": AXIS, "lw": 0.75})
    ax.set_xticks(x[::3])
    ax.set_xticklabels(df["month"][::3])
    ax.set_xlim(-0.6, len(df) - 0.4)
    ax.set_ylim(0, 100)
    ax.set_ylabel("covered, %")
    ax.legend(loc="upper left", ncol=1)
    save(fig, out, "coverage_by_month.png")


def bars(ax, labels, pct, n, title):
    y = list(range(len(labels)))[::-1]
    ax.barh(y, pct, height=0.62, color=SERIES_1)
    for yi, p, k in zip(y, pct, n):
        ax.text(p + 1.5, yi, f"{p:.0f}%  (n = {k:,})", va="center", fontsize=7.5, color=INK)
    ax.set_yticks(y)
    ax.set_yticklabels(labels)
    ax.set_xlim(0, 125)
    ax.set_xticks([0, 25, 50, 75, 100])
    ax.set_xlabel("covered, %")
    ax.grid(axis="y", visible=False)
    ax.set_title(title, loc="left", fontsize=9, color=INK)


def by_mag_place(data, out):
    mag = pd.read_csv(data / "coverage_by_mag.csv")
    place = pd.read_csv(data / "coverage_by_place_distance.csv")
    mag_labels = {4.5: "M4.5-4.9", 5.0: "M5.0-5.9", 6.0: "M6.0-6.9", 7.0: "M7+"}
    place_labels = {-1.0: "region only", 0.0: "0-10 km", 10.0: "10-25 km", 25.0: "25-50 km",
                    50.0: "50-100 km", 100.0: "100-200 km", 200.0: "200 km +"}
    fig, (left, right) = plt.subplots(1, 2, figsize=(7.2, 3.1), gridspec_kw={"width_ratios": [1, 1.25]})
    fig.subplots_adjust(left=0.12, right=0.98, top=0.76, bottom=0.15, wspace=0.55)
    titles(fig, "The place matters more than the magnitude",
           "Covered share of the independent labelled earthquakes, 2024-2025 (9,137)")
    bars(left, [mag_labels[v] for v in mag["mag_bin"]], mag["pct_independent"], mag["independent"],
         "by magnitude")
    bars(right, [place_labels[v] for v in place["place_dist_bin_km"]], place["pct_independent"],
         place["independent"], "by distance to the place named by USGS")
    save(fig, out, "coverage_by_mag_place.png")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, default=DATA)
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args()
    by_month(args.data, args.out)
    by_mag_place(args.data, args.out)


if __name__ == "__main__":
    main()
