"""Bluesky figures of the MS3 report, drawn from the CSV files of scripts/spark_bsky_figure_data.py.

    python scripts/bsky_report_figures.py                      # -> docs/report/figures/ms3_bluesky/
    python scripts/bsky_report_figures.py --out some/folder

Figures (PNG, 200 dpi):
    bsky_aomori_vs_kamchatka.png        human posts per minute after the two largest earthquakes
    bsky_daily_people_vs_bots.png       posts per day of people and of bots, 2024-2025
    bsky_reaction_by_magnitude.png      t15_lift by magnitude, independent earthquakes covered by the media or not
    bsky_aomori_place_names.png         names of the place in the first 15 minutes after Aomori
"""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.patches import FancyBboxPatch, Rectangle  # noqa: E402
from matplotlib.ticker import FixedLocator, FuncFormatter, NullLocator  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data" / "processed" / "figures" / "bsky"
OUT = ROOT / "docs" / "report" / "figures" / "ms3_bluesky"

# reference palette of the dataviz method (light mode): categorical slots 1-2, surface and inks
SERIES_1, SERIES_2 = "#257de0", "#f47230"
SURFACE, INK, INK_2 = "#ffffff", "#191919", "#666666"
GRID, AXIS = "#e7e7e7", "#c2c2c2"
LINE = 1.5  # 2 px
DPI = 200

plt.rcParams.update({
    "font.family": ["Segoe UI", "Yu Gothic", "DejaVu Sans"],  # Yu Gothic for the Japanese names
    "font.size": 9, "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": AXIS, "axes.linewidth": 0.75, "axes.labelcolor": INK_2, "text.color": INK,
    "xtick.color": INK_2, "ytick.color": INK_2, "xtick.major.size": 0, "ytick.major.size": 0,
    "xtick.minor.size": 0, "ytick.minor.size": 0,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.75, "grid.linestyle": "-",
    "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False,
    "legend.frameon": False, "legend.fontsize": 8.5, "lines.solid_capstyle": "round",
    "lines.solid_joinstyle": "round",
})


def titles(fig, title, subtitle):
    fig.text(0.01, 0.985, title, ha="left", va="top", fontsize=11, fontweight="bold", color=INK)
    fig.text(0.01, 0.915, subtitle, ha="left", va="top", fontsize=8.5, color=INK_2)


def thousands(value, _):
    return f"{value:,.0f}"


def save(fig, out, name):
    out.mkdir(parents=True, exist_ok=True)
    fig.savefig(out / name, dpi=DPI)
    plt.close(fig)
    print(out / name)


def aomori_vs_kamchatka(out):
    minutes = pd.read_csv(DATA / "quake_minutes.csv")
    full = pd.RangeIndex(-60, 360, name="minute")
    fig, ax = plt.subplots(figsize=(6.4, 3.3))
    fig.subplots_adjust(left=0.09, right=0.96, top=0.78, bottom=0.14)
    ax.axvspan(0, 15, color=SERIES_1, alpha=0.08, lw=0)
    ax.text(-3, 0.5, "15-min window\nof the model →", transform=ax.get_xaxis_transform(), ha="right", va="center",
            fontsize=7.5, color=INK_2)
    # label offsets keep each text off its own line: Aomori to the right of the peak, Kamchatka above it
    for name, color, offset, va in (("Aomori M7.6", SERIES_1, (8, -2), "top"),
                                    ("Kamchatka M8.8", SERIES_2, (6, 6), "bottom")):
        per_min = minutes[minutes["name"] == name].set_index("minute")["human"].reindex(full, fill_value=0)
        ax.plot(per_min.index, per_min.values, color=color, lw=LINE, label=name)
        peak_minute, peak = int(per_min.idxmax()), int(per_min.max())
        ax.plot([peak_minute], [peak], "o", ms=6.5, color=color, mec=SURFACE, mew=1.5, zorder=3)
        ax.annotate(f"{name}: peak {peak} posts/min\nat T0+{peak_minute} min", (peak_minute, peak),
                    xytext=offset, textcoords="offset points", ha="left", va=va, fontsize=8, color=INK)
    ax.set_xlim(-60, 360)
    ax.set_ylim(0, None)
    ax.xaxis.set_major_locator(FixedLocator([-60, 0, 60, 120, 180, 240, 300, 360]))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: "T0" if v == 0 else f"{v / 60:+.0f} h"))
    ax.yaxis.set_major_formatter(FuncFormatter(thousands))
    ax.set_ylabel("human posts per minute")
    ax.legend(loc="upper right")
    titles(fig, "People react at once to Aomori, about an hour later to Kamchatka",
           "Bluesky posts per minute without bots and unrelated posts, 1 h before to 6 h after the origin time (UTC)")
    save(fig, out, "bsky_aomori_vs_kamchatka.png")


def daily_people_vs_bots(out):
    daily = pd.read_csv(DATA / "daily_posts.csv", parse_dates=["day"]).set_index("day")
    # usual level of a day = median of the 28 days before it
    usual = daily[["human", "bot"]].shift(1).rolling(28, min_periods=7).median()
    times = (daily.loc["2025-07-30", ["human", "bot"]] / usual.loc["2025-07-30"]).round(1)
    fig, ax = plt.subplots(figsize=(6.4, 3.3))
    fig.subplots_adjust(left=0.1, right=0.98, top=0.78, bottom=0.2)
    ax.plot(daily.index, daily["human"], color=SERIES_1, lw=1.0, label="people")
    # 2024-01-01 has no bots at all (no earlier posts known): a gap, not a fall to zero on the log scale
    ax.plot(daily.index, daily["bot"].where(daily["bot"] > 0), color=SERIES_2, lw=1.0, label="bots")
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(FixedLocator([100, 1_000, 10_000]))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v / 1000:.0f}K" if v >= 10_000 else f"{v:,.0f}"))
    ax.set_ylim(50, 60_000)
    ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 4, 7, 10]))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    ax.set_ylabel("posts per day (log scale)")
    for day, text in (("2025-07-30", "Kamchatka M8.8"), ("2025-12-08", "Aomori M7.6"),
                      ("2024-12-05", "Cape Mendocino M7.0"), ("2024-01-01", "Noto M7.5")):
        value = daily.loc[day, "human"]
        ax.plot([pd.Timestamp(day)], [value], "o", ms=6, color=SERIES_1, mec=SURFACE, mew=1.2, zorder=3)
        ax.annotate(text, (pd.Timestamp(day), value), xytext=(0, 5), textcoords="offset points", ha="center",
                    va="bottom", fontsize=7.5, color=INK)
    ax.legend(loc="lower right", ncols=2)
    titles(fig, "Big earthquakes multiply the posts of people, much less those of bots",
           f"Bluesky posts per day, 2024–2025. On the Kamchatka day people posted {times['human']:g}× "
           f"their usual level, bots {times['bot']:g}×")
    fig.text(0.01, 0.06, "Usual level = median of the 28 days before. Bot = author marked by the bot filter "
             "with the posts before that day;", fontsize=7.5, color=INK_2)
    fig.text(0.01, 0.015, "on 1 January 2024 the filter knows no earlier posts, so no post of that day counts "
             "as a bot post.", fontsize=7.5, color=INK_2)
    save(fig, out, "bsky_daily_people_vs_bots.png")


def reaction_by_magnitude(out):
    everything = pd.read_csv(DATA / "quakes.csv")
    incomplete = int((~everything["window_complete"]).sum())
    unlabelled = everything[everything["window_complete"] & everything["covered"].isna()]
    labelled = everything[everything["window_complete"] & everything["covered"].notna()]
    # independent earthquakes only, as in the models: articles about the main shock name the same place,
    # so an aftershock looks covered (docs/model_evaluation.md, section 4)
    aftershocks = int(labelled["aftershock"].sum())
    quakes = labelled[~labelled["aftershock"]].copy()
    edges = [4.5, 5.0, 5.5, 6.0, 6.5, 10.0]
    names = ["4.5–4.9", "5.0–5.4", "5.5–5.9", "6.0–6.4", "6.5+"]
    quakes["bin"] = pd.cut(quakes["mag"], edges, right=False, labels=names)
    stats = (quakes.groupby(["bin", "covered"], observed=True)["t15_lift"]
             .quantile([0.25, 0.5, 0.75]).unstack())
    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    fig.subplots_adjust(left=0.1, right=0.98, top=0.79, bottom=0.24)
    ax.axhline(1, color=INK_2, lw=0.75, zorder=1)
    ax.text(0.5, 1.03, "usual level", ha="center", va="bottom", fontsize=7.5, color=INK_2)  # between two bins
    for covered, color, shift, label in ((True, SERIES_1, -0.11, "covered by the media (GDELT, 48 h)"),
                                         (False, SERIES_2, 0.11, "not covered")):
        part = stats.xs(covered, level="covered").reindex(names)
        x = [i + shift for i in range(len(names))]
        ax.vlines(x, part[0.25], part[0.75], color=color, lw=LINE)
        ax.plot(x, part[0.5], "o", ms=6.5, color=color, mec=SURFACE, mew=1.5, label=label, zorder=3)
    last = stats.xs(True, level="covered").loc["6.5+"]
    ax.annotate(f"median {last[0.5]:.1f}×", (4 - 0.11, last[0.5]), xytext=(-8, 0), textcoords="offset points",
                ha="right", va="center", fontsize=8, color=INK)
    ax.set_yscale("log", base=2)
    ax.yaxis.set_major_locator(FixedLocator([0.25, 0.5, 1, 2, 4, 8]))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}×"))
    ax.set_xticks(range(len(names)), names)
    ax.grid(axis="x", visible=False)
    ax.set_xlabel("magnitude")
    ax.set_ylabel("human posts in 15 min / usual")
    ax.legend(loc="upper left")
    titles(fig, "Covered earthquakes get more Bluesky posts, clearly only from M6",
           "Independent earthquakes. t15_lift = human posts in the first 15 min / usual level; "
           "dot = median, bar = middle half")
    first, last_day = (pd.Timestamp(t).strftime("%d %b %Y") for t in (unlabelled["t0"].min(), unlabelled["t0"].max()))
    fig.text(0.01, 0.06, f"{len(quakes):,} independent earthquakes. Left out: {aftershocks:,} aftershocks, "
             f"{incomplete} earthquakes without a full day before (1 Jan 2024)", fontsize=7.5, color=INK_2)
    fig.text(0.01, 0.015, f"and {len(unlabelled)} without a media label ({first} – {last_day}).",
             fontsize=7.5, color=INK_2)
    save(fig, out, "bsky_reaction_by_magnitude.png")


def rounded_hbar(ax, y, width, height, color, radius_px=4):
    """A horizontal bar, square at the baseline, with 4 px rounded corners at its end."""
    fig = ax.figure
    fig.canvas.draw()
    box = ax.get_window_extent()
    (x0, x1), (y0, y1) = ax.get_xlim(), ax.get_ylim()
    rx = radius_px * DPI / 96 * (x1 - x0) / box.width
    ry = radius_px * DPI / 96 * abs(y1 - y0) / box.height
    rx = min(rx, width / 2)
    ax.add_patch(Rectangle((0, y - height / 2), max(width - rx, 0), height, color=color, lw=0))
    ax.add_patch(FancyBboxPatch((0, y - height / 2), width, height, boxstyle=f"round,pad=0,rounding_size={rx}",
                                mutation_aspect=ry / rx if rx else 1, color=color, lw=0))


def aomori_place_names(out):
    names = pd.read_csv(DATA / "aomori_names.csv").sort_values("posts")
    romaji = {"青森": "Aomori", "東北": "Tohoku", "北海道": "Hokkaido", "岩手": "Iwate", "八戸": "Hachinohe",
              "日本": "Japan"}
    labels = [f"{t} ({romaji[t]})" if t in romaji else t for t in names["term"]]
    total = int(names["human_posts_total"].iloc[0])
    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    fig.subplots_adjust(left=0.2, right=0.95, top=0.8, bottom=0.2)
    ax.set_xlim(0, names["posts"].max() * 1.12)
    ax.set_ylim(-0.6, len(names) - 0.4)
    ax.set_yticks(range(len(names)), labels)
    ax.grid(axis="y", visible=False)
    ax.xaxis.set_major_formatter(FuncFormatter(thousands))
    ax.set_xlabel("human posts")
    for i, (posts, script) in enumerate(zip(names["posts"], names["script"])):
        color = SERIES_1 if script == "ja" else SERIES_2
        if posts > 0:
            rounded_hbar(ax, i, posts, 0.6, color)
        ax.text(posts, i, f" {posts:,}", va="center", ha="left", fontsize=8, color=INK_2)
    handles = [Rectangle((0, 0), 1, 1, color=SERIES_1), Rectangle((0, 0), 1, 1, color=SERIES_2)]
    ax.legend(handles, ["Japanese script", "Latin script"], loc="lower right")
    titles(fig, "After Aomori, people name the prefecture, and mostly in Japanese",
           f"Human posts in the first 15 minutes after the M7.6 Aomori earthquake ({total:,}) that contain the name")
    fig.text(0.01, 0.015, "北海道 (Hokkaido) is not a place name of this earthquake in the feature table: "
             "Sapporo is only the 3rd nearest capital.", fontsize=7.5, color=INK_2)
    save(fig, out, "bsky_aomori_place_names.png")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default=str(OUT))
    out = Path(parser.parse_args().out)
    aomori_vs_kamchatka(out)
    daily_people_vs_bots(out)
    reaction_by_magnitude(out)
    aomori_place_names(out)


if __name__ == "__main__":
    main()
