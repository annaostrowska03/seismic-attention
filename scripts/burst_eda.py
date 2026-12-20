"""EDA of the 2024 availability-minute series. No detectors or 2025 data.

Run on the host with uv (numpy, pandas, matplotlib are project dependencies).
The numeric functions have no Spark or matplotlib dependency.
"""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "data/processed/eval/burst_detection/2024"
START, END = "2024-01-01", "2025-01-01"
SERIES = ("all", "no_bots", "human")
WINDOWS = (1, 5, 10, 15)
COLORS = dict(all="#345995", no_bots="#df8023", human="#168275")


def read_spark_csv(path):
    parts = sorted(Path(path).glob("part-*.csv"))
    if not parts:
        raise FileNotFoundError("No Spark CSV parts in %s" % path)
    return pd.concat([pd.read_csv(p) for p in parts], ignore_index=True)


def validate_counts(frame, start=START, end=END):
    """Reject incomplete, duplicate, noninteger, negative or inconsistent data."""
    frame = frame.loc[:, ["minute", *SERIES]].copy()
    frame["minute"] = pd.to_datetime(frame["minute"], utc=True, errors="raise")
    frame = frame.set_index("minute").sort_index()
    expected = pd.date_range(start, end, freq="min", inclusive="left", tz="UTC")
    if not frame.index.equals(expected):
        raise ValueError("Expected complete unique UTC minute grid, including observed zero counts")
    for col in SERIES:
        v = pd.to_numeric(frame[col], errors="raise").to_numpy(dtype=float)
        if not (np.isfinite(v).all() and (v >= 0).all() and (v == np.floor(v)).all()):
            raise ValueError("Invalid post counts in " + col)
        frame[col] = v.astype(np.int64)
    if not ((frame.human <= frame.no_bots) & (frame.no_bots <= frame["all"])).all():
        raise ValueError("Expected human <= no_bots <= all in every minute")
    return frame


def window_sums(values, width, overlapping=True):
    """Trailing complete windows only, or blocks anchored at period start."""
    x = np.asarray(values, dtype=np.int64)
    if width < 1:
        raise ValueError("Window width must be positive")
    if len(x) < width:
        return np.empty(0, dtype=np.int64)
    if overlapping:
        cs = np.cumsum(np.r_[0, x], dtype=np.int64)
        return cs[width:] - cs[:-width]
    return x[:len(x) // width * width].reshape(-1, width).sum(axis=1)


def describe(values):
    """Population variance (ddof=0), Fano factor undefined at zero mean."""
    x = np.asarray(values)
    if not len(x):
        raise ValueError("Cannot summarize an empty sequence")
    mean, var = float(np.mean(x)), float(np.var(x))
    quantiles = np.quantile(x, [0.5, 0.9, 0.95, 0.99, 0.999])
    zero = float(np.mean(x == 0))
    poisson_zero = float(np.exp(-mean))
    return dict(n=len(x), zero_fraction=zero, poisson_zero_fraction=poisson_zero,
                excess_zero_fraction=zero - poisson_zero, mean=mean,
                variance=var, std=float(np.sqrt(var)),
                fano=var / mean if mean > 0 else np.nan,
                min=int(np.min(x)), p50=quantiles[0], p90=quantiles[1],
                p95=quantiles[2], p99=quantiles[3], p999=quantiles[4], max=int(np.max(x)))


def autocorrelation(values, max_lag=7 * 1440):
    """Centered linear ACF via FFT, normalized by total centered sum of squares.

    No circular wrap. ACF is undefined for a constant series. Overlapping
    rolling sums are deliberately NOT used here (they induce autocorrelation).
    """
    x = np.asarray(values, dtype=float)
    if not len(x) or max_lag < 0:
        raise ValueError("Invalid series or lag")
    x = x - x.mean()
    lag = min(max_lag, len(x) - 1)
    norm = np.dot(x, x)
    if norm == 0:
        return np.full(lag + 1, np.nan)
    nfft = 1 << (2 * len(x) - 1).bit_length()
    f = np.fft.rfft(x, n=nfft)
    return np.fft.irfft(f * f.conj(), n=nfft)[:lag + 1] / norm


def statistics(counts):
    summaries, hourly, daily, monthly, local, acf = [], [], [], [], [], []
    days = counts.index.strftime("%Y-%m-%d")
    months = counts.index.strftime("%Y-%m")
    for series in SERIES:
        x = counts[series].to_numpy()
        for w in WINDOWS:
            for overlap in (True, False) if w > 1 else (True,):
                values = window_sums(x, w, overlap)
                summaries.append(dict(series=series, window_min=w,
                                      window_type="rolling" if overlap else "disjoint",
                                      **describe(values)))
        for hour, group in counts[series].groupby(counts.index.hour):
            hourly.append(dict(series=series, hour_utc=int(hour), **describe(group)))
        for day, group in counts[series].groupby(days):
            daily.append(dict(series=series, day=day, total_posts=int(group.sum()), **describe(group)))
            for w in WINDOWS:
                v = window_sums(group.to_numpy(), w, False)
                local.append(dict(series=series, day=day, window_min=w, **describe(v)))
        for month, group in counts[series].groupby(months):
            for w in WINDOWS:
                v = window_sums(group.to_numpy(), w, False)
                monthly.append(dict(series=series, month=month, window_min=w, **describe(v)))
        acf.extend(dict(series=series, lag_minutes=i, acf=v)
                   for i, v in enumerate(autocorrelation(x)))
    return {name: pd.DataFrame(rows) for name, rows in (
        ("window_summary", summaries), ("hourly_utc", hourly), ("daily_activity", daily),
        ("daily_disjoint_windows", local), ("monthly_disjoint_windows", monthly), ("acf", acf))}


def plot_results(counts, tables, audit_daily, out):
    # Lazy import: Spark Docker has numpy/pandas, but plotting is host-only.
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    def save(fig, name):
        fig.tight_layout()
        fig.savefig(out / (name + ".png"), dpi=160, bbox_inches="tight")
        plt.close(fig)

    fig, ax = plt.subplots(figsize=(10, 5))
    for s in SERIES:
        x = counts[s].to_numpy()
        # Last bar collects all larger counts so there is no silent truncation.
        freq = np.bincount(np.minimum(x, 20), minlength=21) / len(x)
        ax.plot(np.arange(21), freq, marker="o", markersize=3, label=s, color=COLORS[s])
    ax.set_xticks([0, 1, 2, 5, 10, 15, 20], ["0", "1", "2", "5", "10", "15", "20+"])
    ax.set(xlabel="Posts per minute", ylabel="Fraction of minutes", title="2024 — count distribution")
    ax.legend()
    save(fig, "01_minute_distribution")

    fig, axes = plt.subplots(2, 2, figsize=(11, 8))
    for w, ax in zip(WINDOWS, axes.flat):
        for s in SERIES:
            x = window_sums(counts[s].to_numpy(), w)
            values, freq = np.unique(x, return_counts=True)
            tail = np.cumsum(freq[::-1])[::-1] / len(x)
            positive = values > 0
            ax.step(values[positive], tail[positive], where="pre", label=s, color=COLORS[s])
        ax.set(xscale="log", yscale="log", xlabel="Count k", ylabel="P(sum >= k)",
               title="%d-minute trailing window" % w)
        ax.grid(alpha=0.2)
    axes[0, 0].legend()
    save(fig, "02_window_ccdf")

    fig, axes = plt.subplots(2, 1, figsize=(12, 7), sharex=True)
    for s in SERIES:
        d = tables["daily_activity"].query("series == @s")
        dates = pd.to_datetime(d.day)
        axes[0].plot(dates, d.total_posts, color=COLORS[s], alpha=0.22, linewidth=0.8)
        axes[0].plot(dates, d.total_posts.rolling(7, min_periods=1).mean(),
                     color=COLORS[s], label=s)
        axes[1].plot(dates, d.zero_fraction, color=COLORS[s], label=s)
    axes[0].set(ylabel="Daily posts", title="Daily activity and trailing 7-day average")
    axes[1].set(ylabel="Fraction of zero minutes", xlabel="UTC date")
    axes[0].legend()
    save(fig, "03_daily_activity")

    fig, axes = plt.subplots(2, 1, figsize=(10, 7), sharex=True)
    for s in SERIES:
        d = tables["hourly_utc"].query("series == @s")
        axes[0].plot(d.hour_utc, d["mean"], marker="o", color=COLORS[s], label=s)
        axes[1].plot(d.hour_utc, d.zero_fraction, marker="o", color=COLORS[s])
    axes[0].set(ylabel="Mean posts/min", title="Hourly seasonality (UTC)")
    axes[1].set(ylabel="Fraction of zero minutes", xlabel="UTC hour", xticks=np.arange(0, 24, 2))
    axes[0].legend()
    save(fig, "04_hourly_seasonality")

    fig, axes = plt.subplots(2, 1, figsize=(11, 7))
    for s in SERIES:
        d = tables["acf"].query("series == @s")
        short = d[d.lag_minutes <= 180]
        axes[0].plot(short.lag_minutes, short.acf, label=s, color=COLORS[s])
        axes[1].plot(d.lag_minutes / 1440, d.acf, label=s, color=COLORS[s])
    axes[0].set(xlabel="Lag (minutes)", ylabel="ACF", title="Minute-count autocorrelation")
    axes[1].set(xlabel="Lag (days)", ylabel="ACF", xticks=np.arange(8))
    for ax in axes:
        ax.axhline(0, color="grey", linewidth=0.8)
        ax.legend()
    save(fig, "05_autocorrelation")

    fig, axes = plt.subplots(2, 2, figsize=(12, 8), sharex=True)
    for w, ax in zip(WINDOWS, axes.flat):
        for s in SERIES:
            d = tables["daily_disjoint_windows"].query("series == @s and window_min == @w")
            # Daily Fano is conditional on a positive daily mean. Zero days
            # have undefined dispersion, not dispersion zero.
            ax.plot(pd.to_datetime(d.day), d.fano.rolling(7, min_periods=1).median(),
                    color=COLORS[s], label=s)
        ax.axhline(1, color="grey", linestyle="--", linewidth=0.8)
        ax.set(title="%d-minute disjoint windows" % w, ylabel="Fano (7-day median)", yscale="symlog")
        ax.tick_params(axis="x", labelrotation=25)
    axes[0, 0].legend()
    save(fig, "06_local_overdispersion")

    if audit_daily is not None:
        d = audit_daily.sort_values("event_day")
        dates = pd.to_datetime(d.event_day)
        denominator = d.event_year_posts.replace(0, np.nan)
        visible = d.available_in_year.replace(0, np.nan)
        fig, axes = plt.subplots(2, 1, figsize=(12, 7), sharex=True)
        for c, label in (("shifted_minute", "Different minute"), ("shifted_day", "Different day"),
                         ("lag_gt_15m", "Index lag >15 min")):
            axes[0].plot(dates, 100 * d[c] / denominator, label=label)
        for c, label in (("bot_verdict_changed_visible", "Bot verdict changed"),
                         ("human_verdict_changed_visible", "Human verdict changed")):
            axes[1].plot(dates, 100 * d[c] / visible, label=label)
        axes[0].set(ylabel="% of event-day posts", title="Timing and bot-cutoff audit (by event day)")
        axes[1].set(ylabel="% of visible posts", xlabel="UTC event date")
        for ax in axes:
            ax.legend()
        save(fig, "07_leakage_audit")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, help="new directory; default INPUT/eda")
    args = parser.parse_args()
    audit = json.loads((args.input / "audit_summary.json").read_text(encoding="utf-8"))
    if (audit["period_start_utc"], audit["period_end_utc_exclusive"]) != (START, END):
        raise ValueError("Only 2024 is allowed for this exploratory analysis")
    counts = validate_counts(read_spark_csv(args.input / "minute_counts"))
    for s in SERIES:
        if int(counts[s].sum()) != audit["minutes"]["total_" + s]:
            raise ValueError("Counts differ from preparation audit: " + s)
    out = args.output or args.input / "eda"
    out.mkdir(parents=True, exist_ok=False)
    tables = statistics(counts)
    # CSVs are the source of truth behind the plots (including NaN when undefined).
    for name, table in tables.items():
        table.to_csv(out / (name + ".csv"), index=False)
    plot_results(counts, tables, read_spark_csv(args.input / "daily_index_audit"), out)
    print(tables["window_summary"][["series", "window_min", "window_type",
                                    "zero_fraction", "mean", "variance", "fano", "p99", "max"]]
          .round(4).to_string(index=False))
    print("EDA saved to", out)


if __name__ == "__main__":
    main()
