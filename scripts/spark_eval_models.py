"""Evaluation of the media-coverage models on 2024-2025 (docs/model_evaluation.md). Started by
scripts/run_model_eval.py in a one-off container of the spark-tests service (Python 3.8 and the libraries of
the cluster, local Spark).

    python3 scripts/spark_eval_models.py export
    python3 scripts/spark_eval_models.py run [--folds 12] [--models batch,online,baselines]
                                             [--scenarios usgs,usgs_t0,usgs_t0_t15,all_posts] [--resamples 1000]
                                             [--quakes independent|all]

export (needs HDFS, i.e. the stack running): the model table, one row per earthquake of the feature table:
       the USGS event, the Bluesky columns of the contract, the label and the aftershock flag of
       coverage_labels, and the same Bluesky columns counted on all posts (all_<column>: no bot verdicts, no
       exclusion terms), into data/processed/eval/model_table. It checks that the rows equal what the replay
       trains on (spark_replay_batch.labelled_quakes).
run:   src/seismic_attention/model/evaluation.py on that table, with batch_model.py and online_model.py.
       --quakes independent (default, as in MS2): the models learn from and are scored on the earthquakes that
       are not aftershocks; outputs in data/processed/eval/models/. --quakes all: on every labelled earthquake,
       also scored on the independent ones and the aftershocks separately (why they are left out); outputs in
       data/processed/eval/models_all/. Outputs: results.md, results.csv, comparisons.csv, results.json,
       predictions.csv.gz (one line per series and earthquake, for the figures).
"""
import argparse
import csv
import gzip
import json
import os
import platform
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

os.environ["TZ"] = "UTC"  # collected Spark timestamps become naive datetimes in this time zone
if hasattr(time, "tzset"):  # not on Windows
    time.tzset()

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))  # /opt/app/src in the containers
sys.path.insert(0, str(ROOT / "scripts"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from seismic_attention.model import batch_model, contract, online_model  # noqa: E402
from seismic_attention.model import evaluation as ev  # noqa: E402

HDFS = "hdfs://namenode:9000"
POSTS = f"{HDFS}/curated/bsky/posts"
USGS = f"{HDFS}/history/usgs_history"
LABELS = f"{HDFS}/curated/coverage_labels"
FEATURES = f"{HDFS}/curated/bsky/quake_features"
EVAL_DIR = ROOT / "data" / "processed" / "eval"
TABLE = EVAL_DIR / "model_table"
OUT = {"independent": EVAL_DIR / "models", "all": EVAL_DIR / "models_all"}  # by --quakes
MODELS = ("batch", "online", "baselines")
FULL_SCENARIOS = ("usgs", ev.MAIN)  # logistic_full, the check of the logistic reference, only in these
QUAKE_COLUMNS = ["id", "time", "mag", "depth_km", "latitude", "longitude", "place"]
ONLINE = "test-then-train"


def log(message):
    print(f"{datetime.now():%H:%M:%S} {message}", flush=True)


def session(name, partitions):
    spark = (SparkSession.builder.master("local[4]").appName(name)
             .config("spark.driver.memory", "3g")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(partitions))
             .config("spark.ui.enabled", "false")
             .config("spark.jars.packages", "")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ---------------------------------------------------------------- export: the model table

def all_posts_features(spark):
    """The Bluesky feature table counted on all posts: the same function as the real table
    (scripts/spark_bsky_features.py), without bot verdicts and without exclusion terms."""
    from spark_bsky_features import POST_COLUMNS, period_quakes, with_place_terms
    from seismic_attention.bsky_features.quake_features import quake_features

    posts = (spark.read.parquet(POSTS).select(*POST_COLUMNS).where("in_period")
             .withColumn("unrelated_candidate", F.lit(False)))
    no_verdicts = spark.createDataFrame([], "did string, day date, is_bot boolean")
    quakes = with_place_terms(spark, period_quakes(spark.read.parquet(USGS)))
    return quake_features(posts, quakes, no_verdicts)


def export(spark):
    from spark_bsky_features import period_quakes
    from spark_replay_batch import labelled_quakes

    started = time.time()
    quakes = period_quakes(spark.read.parquet(USGS)).select(*QUAKE_COLUMNS)
    labels = spark.read.parquet(LABELS).select("id", "covered", ev.AFTERSHOCK)
    features = spark.read.parquet(FEATURES).select("id", "t0", *contract.BLUESKY_COLUMNS)
    log("computing the Bluesky columns on all posts (no bot filter, no exclusion terms) ...")
    every = all_posts_features(spark).select("id", *[F.col(c).alias(ev.ALL_POSTS + c)
                                                     for c in contract.BLUESKY_COLUMNS])
    table = (features.join(quakes, "id").join(labels, "id", "left").join(every, "id", "left")
             .orderBy("t0", "id"))
    table.coalesce(1).write.mode("overwrite").parquet(TABLE.as_uri())
    log(f"written {TABLE}")

    rows = load_rows(spark)
    replay = {r[contract.KEY]: r for r in labelled_quakes(spark)}
    # the aftershock flag too once the replay has it (it learns only from independent earthquakes)
    sample = next(iter(replay.values()), {})
    columns = [c for c in [contract.KEY, "t0", contract.LABEL, ev.AFTERSHOCK] + list(contract.INPUT_COLUMNS)
               if c in sample]
    differ = [r[contract.KEY] for r in rows
              if r[contract.KEY] not in replay or any(r[c] != replay[r[contract.KEY]][c] for c in columns)]
    labelled = [r for r in rows if r[contract.LABEL] is not None]
    independent = [r for r in labelled if not r[ev.AFTERSHOCK]]
    summary = {
        "rows": len(rows), "replay_rows": len(replay), "rows_differing_from_the_replay": len(differ),
        "columns_compared": len(columns), "aftershock_flag_compared": ev.AFTERSHOCK in columns,
        "labelled": len(labelled), "unlabelled": len(rows) - len(labelled),
        "labelled_aftershocks": len(labelled) - len(independent),
        "labelled_without_flag": sum(1 for r in labelled if r[ev.AFTERSHOCK] is None),
        "covered_share": round(sum(r[contract.LABEL] for r in labelled) / len(labelled), 4),
        "covered_share_independent": round(sum(r[contract.LABEL] for r in independent) / len(independent), 4),
        "per_year": {str(y): sum(1 for r in rows if r["t0"].year == y) for y in sorted({r["t0"].year for r in rows})},
        "sum_t15_posts": sum(r["t15_posts"] or 0 for r in rows),
        "sum_all_t15_posts": sum(r[ev.ALL_POSTS + "t15_posts"] or 0 for r in rows),
        "sum_t15_posts_all": sum(r["t15_posts_all"] or 0 for r in rows),
        "seconds": round(time.time() - started),
    }
    (EVAL_DIR / "model_table_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("SUMMARY " + json.dumps(summary), flush=True)
    if differ:
        raise SystemExit(f"{len(differ)} rows differ from the replay's labelled_quakes(), e.g. {differ[:5]}")
    if summary["labelled_without_flag"]:
        raise SystemExit(f"{summary['labelled_without_flag']} labelled earthquakes have no aftershock flag")


def load_rows(spark):
    """The model table as the models get it (contract.model_row, as the replay's labelled_quakes), with t0,
    covered (None = unknown), the aftershock flag and the all_<column> Bluesky columns; in time order. Every
    earthquake: evaluation.population chooses which labels the models get."""
    if not TABLE.exists():
        raise SystemExit(f"{TABLE} not found: run 'python scripts/run_model_eval.py export' (needs HDFS) "
                         "or copy the folder model_table there")
    table = spark.read.parquet(TABLE.as_uri())
    if ev.AFTERSHOCK not in table.columns:
        raise SystemExit(f"{TABLE} has no column {ev.AFTERSHOCK} (an export from before 12.12): run "
                         "'python scripts/run_model_eval.py export' again")
    rows = []
    for r in table.orderBy("t0", "id").collect():
        data = r.asDict()
        row = contract.model_row(data, data)
        row["t0"] = data["t0"]
        row[contract.LABEL] = None if data["covered"] is None else float(data["covered"])
        row[ev.AFTERSHOCK] = data[ev.AFTERSHOCK]
        row.update((ev.ALL_POSTS + c, data[ev.ALL_POSTS + c]) for c in contract.BLUESKY_COLUMNS)
        rows.append(row)
    return rows


# ---------------------------------------------------------------- run: the evaluation

def comparisons():
    pairs = []
    for model in ("batch:retrained", f"online:{ONLINE}", "logistic:retrained"):
        for a, b in (("usgs_t0", "usgs"), ("usgs_t0_t15", "usgs_t0"), ("usgs_t0_t15", "usgs"),
                     ("usgs_t0_t15", "all_posts")):
            pairs.append((f"{model}:{a}", f"{model}:{b}"))
    main = ev.MAIN
    pairs += [(f"batch:retrained:{main}", f"batch:frozen:{main}"),
              (f"online:{ONLINE}:{main}", f"batch:retrained:{main}"),
              (f"batch:retrained:{main}", "magnitude:retrained"),
              (f"online:{ONLINE}:{main}", "magnitude:retrained"),
              (f"batch:retrained:{main}", "location:retrained"),
              (f"online:{ONLINE}:{main}", "location:retrained"),
              (f"batch:retrained:{main}", f"logistic:retrained:{main}"),
              (f"online:{ONLINE}:{main}", f"logistic:retrained:{main}"),
              ("logistic:retrained:usgs", "location:retrained"),
              # the check: does the gain from Bluesky stay when the reference also knows depth and distance?
              (f"logistic_full:retrained:{main}", "logistic_full:retrained:usgs"),
              ("logistic_full:retrained:usgs", "logistic:retrained:usgs")]
    return pairs


def monthly_inputs(rows):
    """Data drift without any model: per month of T0, earthquakes, covered share and the Bluesky baseline."""
    months = defaultdict(list)
    for r in rows:
        months[r["t0"].strftime("%Y-%m")].append(r)
    out = []
    for month in sorted(months):
        rs = months[month]
        labelled = [r[contract.LABEL] for r in rs if r[contract.LABEL] is not None]
        base = [r["t0_base_per_min"] for r in rs if r["t0_base_per_min"] is not None]
        out.append({"month": month, "earthquakes": len(rs), "labelled": len(labelled),
                    "covered_share": round(sum(labelled) / len(labelled), 4) if labelled else None,
                    "median_t0_base_per_min": round(statistics.median(base), 4) if base else None,
                    "median_t15_posts": statistics.median([r["t15_posts"] or 0 for r in rs])})
    return out


def run(spark, args):
    started = time.time()
    table = load_rows(spark)
    rows = ev.population(table, args.quakes)
    labelled = sum(r[contract.LABEL] is not None for r in table)
    log(f"model table: {len(table)} earthquakes, {labelled} with a label; quakes={args.quakes}: the models learn "
        f"from {sum(r[contract.LABEL] is not None for r in rows)} labels")
    predictions, fits = {}, {}
    if "baselines" in args.models:
        log("references: prior, magnitude, location (and logistic in every scenario below)")
        predictions["prior:retrained"], fits["prior:retrained"] = ev.retrained(rows, ev.prior_fit_predict, args.folds)
        predictions["magnitude:retrained"], fits["magnitude:retrained"] = ev.retrained(
            rows, ev.magnitude_fit_predict, args.folds)
        predictions["magnitude:frozen"], fits["magnitude:frozen"] = ev.frozen(rows, ev.magnitude_fit_predict)
        predictions["location:retrained"], fits["location:retrained"] = ev.retrained(
            rows, ev.location_fit_predict, args.folds)
    fit_predict = ev.batch_fit_predict(spark)
    for scenario in args.scenarios:
        srows = [ev.scenario_row(r, scenario) for r in rows]
        if "batch" in args.models:
            name = f"batch:retrained:{scenario}"
            log(f"{name} ({batch_model.FORMAT}, {args.folds} trainings)")
            predictions[name], fits[name] = ev.retrained(srows, fit_predict, args.folds, log)
            name = f"batch:frozen:{scenario}"
            predictions[name], fits[name] = ev.frozen(srows, fit_predict)
            log(f"{name}: trained on {fits[name][0]['n_train']}, {fits[name][0]['seconds']} s")
        if "online" in args.models:
            name = f"online:{ONLINE}:{scenario}"
            predictions[name], info = ev.online(srows, online_model.create_model, online_model.features)
            fits[name] = [info]
            log(f"{name}: {info['predicted']} predicted, {info['learned']} labels learnt, {info['seconds']} s")
        if "baselines" in args.models:
            references = [("logistic", ev.logistic_fit_predict)]
            if scenario in FULL_SCENARIOS:
                references.append(("logistic_full", ev.logistic_full_fit_predict))
            for reference, reference_fit_predict in references:
                name = f"{reference}:retrained:{scenario}"
                predictions[name], fits[name] = ev.retrained(srows, reference_fit_predict, args.folds)
                log(f"{name}: {len(fits[name])} trainings, {sum(f['seconds'] for f in fits[name]):.1f} s")
    log(f"scoring {len(predictions)} series ({args.resamples} bootstrap samples of days)")
    scored = ev.score(predictions, rows, comparisons(), args.resamples, log=log)
    result = {
        "settings": {
            "quakes": args.quakes,
            "folds": args.folds, "models": args.models, "scenarios": args.scenarios, "resamples": args.resamples,
            "seed": ev.SEED, "test_period": [ev.TEST_START.date().isoformat(), ev.TEST_END.date().isoformat()],
            "label_delay_hours": 48, "threshold": ev.THRESHOLD, "python": platform.python_version(),
            "spark": spark.version, "batch_format": batch_model.FORMAT, "batch_columns": list(batch_model.INPUT_COLUMNS),
            "online_inputs": sorted(online_model.features(rows[0])), "fit_seconds_max": contract.FIT_SECONDS_MAX,
        },
        "data": {"earthquakes": len(rows), "labelled": labelled,
                 "labelled_aftershocks": sum(1 for r in table if r[contract.LABEL] is not None and r[ev.AFTERSHOCK]),
                 "labels_the_models_get": sum(r[contract.LABEL] is not None for r in rows),
                 "scored": scored["n"]},
        "fits": fits,
        "scores": scored,
        "monthly_inputs": monthly_inputs(rows),
        "column_auc": ev.column_auc(
            [r for r in rows if ev.TEST_START <= r["t0"] < ev.TEST_END],
            [c for c in contract.INPUT_COLUMNS if contract.INPUT_COLUMNS[c] != "string"]
            + [ev.ALL_POSTS + c for c in contract.BLUESKY_COLUMNS
               if contract.INPUT_COLUMNS[c] not in ("string", "boolean") and c != "t15_concurrent_quakes"]),
        "seconds": round(time.time() - started),
    }
    write_outputs(OUT[args.quakes], result, predictions, table)
    log(f"done in {result['seconds']} s: {OUT[args.quakes]}")


# ---------------------------------------------------------------- outputs

def split_name(series):
    parts = series.split(":")
    return parts[0], parts[1], (parts[2] if len(parts) > 2 else "-")


def fmt(value, places=3):
    return "-" if value is None else f"{value:.{places}f}"


def with_ci(point, name, places=3):
    ci = point.get(name + "_ci") or {}
    if point.get(name) is None:
        return "-"
    return f"{point[name]:.{places}f} [{fmt(ci.get('low'), places)}, {fmt(ci.get('high'), places)}]"


def fit_text(fits):
    seconds = [f["fit_seconds"] for f in fits if f.get("fit_seconds") is not None]
    if not seconds:
        return "-"
    return f"{statistics.mean(seconds):.1f} / {max(seconds):.1f}"


def write_outputs(out, result, predictions, rows):
    """``rows``: every earthquake of the model table (labels and flags as exported)."""
    out.mkdir(parents=True, exist_ok=True)
    series = result["scores"]["series"]
    columns = ["series", "model", "scheme", "scenario", "subset", "n", "positives", "covered_share", "mean_p"]
    for m in ev.CI_METRICS:
        columns += [m, m + "_low", m + "_high"]
    columns += ["precision", "recall", "f1", "flagged"]
    with open(out / "results.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        for s, subsets in series.items():
            model, scheme, scenario = split_name(s)
            for subset, point in subsets.items():
                line = [s, model, scheme, scenario, subset] + [point.get(c) for c in columns[5:9]]
                for m in ev.CI_METRICS:
                    ci = point.get(m + "_ci") or {}
                    line += [point.get(m), ci.get("low"), ci.get("high")]
                line += [point.get(c) for c in ("precision", "recall", "f1", "flagged")]
                w.writerow(["" if v is None else (round(v, 5) if isinstance(v, float) else v) for v in line])
    with open(out / "comparisons.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["a", "b", "subset", "n", "d_roc_auc", "low", "high", "d_pr_auc", "low", "high",
                    "d_brier", "low", "high"])
        for c in result["scores"]["comparisons"] + result["scores"]["subset_comparisons"]:
            line = [c["a"], c["b"], c["subset"], c["n"]]
            for m in ("roc_auc", "pr_auc", "brier"):
                line += [c[m], c[m + "_ci"]["low"], c[m + "_ci"]["high"]]
            w.writerow(["" if v is None else (round(v, 5) if isinstance(v, float) else v) for v in line])
    by_id = {r[contract.KEY]: r for r in rows}
    with gzip.open(out / "predictions.csv.gz", "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["series", "id", "t0", "mag", "distance", "aftershock", "covered", "p"])
        for s, ps in predictions.items():
            for p in ps:
                r = by_id[p.id]
                w.writerow([s, p.id, p.t0.strftime("%Y-%m-%d %H:%M:%S"), r["mag"], ev.distance_bin(r),
                            int(bool(r[ev.AFTERSHOCK])), int(r[contract.LABEL]), round(p.p, 6)])
    (out / "results.json").write_text(json.dumps(result, indent=1, default=str), encoding="utf-8")
    (out / "results.md").write_text(markdown(result), encoding="utf-8")


def difference(c, m="roc_auc"):
    if c.get(m) is None:
        return "-"
    return f"{c[m]:+.3f} [{fmt(c[m + '_ci']['low'])}, {fmt(c[m + '_ci']['high'])}]"


def subset_tables(result, subsets, title):
    """Metrics of the main scenario and the references in ``subsets``, then the paired differences there."""
    series = result["scores"]["series"]
    lines = ["", f"## {title} (scenario {ev.MAIN} and references): ROC AUC [95% CI], PR AUC", "",
             "| series | " + " | ".join(f"{b} (n, covered)" for b in subsets) + " |", "|---|" + "---|" * len(subsets)]
    for name, by_subset in series.items():
        if split_name(name)[2] not in (ev.MAIN, "-"):
            continue
        cells = []
        for b in subsets:
            p = by_subset.get(b, {})
            cells.append(f"{with_ci(p, 'roc_auc')}, PR {fmt(p.get('pr_auc'))} ({p.get('n')}, {p.get('positives')})")
        lines.append(f"| {name} | " + " | ".join(cells) + " |")
    pairs = {}
    for c in result["scores"]["subset_comparisons"]:
        if c["subset"] in subsets:
            pairs.setdefault((c["a"], c["b"]), {})[c["subset"]] = c
    lines += ["", f"### {title}: differences of ROC AUC (a minus b, paired bootstrap of days within the subset; "
                  "exploratory, no correction for the number of intervals)", "",
              "| a | b | " + " | ".join(subsets) + " |", "|---|---|" + "---|" * len(subsets)]
    for (a, b), by_subset in pairs.items():
        lines.append(f"| {a} | {b} | " + " | ".join(difference(by_subset[s]) if s in by_subset else "-"
                                                   for s in subsets) + " |")
    return lines


def markdown(result):
    s = result["settings"]
    series = result["scores"]["series"]
    fits = result["fits"]
    data = result["data"]
    allq = next(iter(series.values()))["all"] if series else {}
    if s["quakes"] == "independent":
        population = (f"Independent earthquakes only, as in MS2: the {data['labelled_aftershocks']} labelled "
                      f"aftershocks (a stronger or equal earthquake within 250 km in the 48 h before, "
                      f"coverage_labels) are predicted, but no model learns from them and they are not scored.")
    else:
        population = (f"All labelled earthquakes, the {data['labelled_aftershocks']} aftershocks too (a stronger or "
                      f"equal earthquake within 250 km in the 48 h before): the models learn from them and they are "
                      f"scored; the subsets independent / aftershock show why the default leaves them out.")
    lines = [
        "# Media-coverage models: evaluation on 2025 (docs/model_evaluation.md)",
        "",
        f"Quakes: {s['quakes']}. {population}",
        "",
        f"Earthquakes scored: {allq.get('n')} (T0 in 2025, with a label), covered: {allq.get('positives')} "
        f"({fmt(allq.get('covered_share'))}). Labels known 48 h after T0. Batch model: `{s['batch_format']}` on "
        f"{', '.join(s['batch_columns'])}; online model inputs: {', '.join(s['online_inputs'])}. "
        f"Batch retrained {s['folds']} times (start of each test period); frozen = trained once on the labels known "
        f"on 2025-01-01. References: prior = share of covered earthquakes; magnitude = logistic regression on "
        f"the magnitude; location = share of covered earthquakes in the 10° cell of the epicentre; logistic = "
        f"logistic regression on that location share, the magnitude and the Bluesky inputs of the batch "
        f"placeholder (per scenario); logistic_full = logistic + log depth, log distance to the place named by "
        f"USGS and no named place (scenarios usgs and {ev.MAIN}). 95% intervals: {s['resamples']} bootstrap "
        f"samples of whole days (seed {s['seed']}). Python {s['python']}, Spark {s['spark']}.",
        "",
        "## All of 2025",
        "",
        "| model | scheme | scenario | ROC AUC [95% CI] | PR AUC [95% CI] | Brier [95% CI] | log loss | "
        "precision / recall / F1 at P >= 0.5 | fit s (mean / max) |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for name, subsets in series.items():
        model, scheme, scenario = split_name(name)
        a = subsets["all"]
        lines.append(f"| {model} | {scheme} | {scenario} | {with_ci(a, 'roc_auc')} | {with_ci(a, 'pr_auc')} | "
                     f"{with_ci(a, 'brier')} | {fmt(a.get('log_loss'))} | {fmt(a.get('precision'))} / "
                     f"{fmt(a.get('recall'))} / {fmt(a.get('f1'))} | {fit_text(fits.get(name, []))} |")
    lines += ["", "## Differences (a minus b, paired bootstrap of days)", "",
              "| a | b | ROC AUC [95% CI] | PR AUC [95% CI] | Brier [95% CI] |", "|---|---|---|---|---|"]
    for c in result["scores"]["comparisons"]:
        lines.append(f"| {c['a']} | {c['b']} | " + " | ".join(difference(c, m)
                                                             for m in ("roc_auc", "pr_auc", "brier")) + " |")
    lines += subset_tables(result, [name for name, _, _ in ev.MAG_BINS], "By magnitude")
    lines += subset_tables(result, list(ev.DISTANCE_BINS), "By distance to the place named by USGS")
    if any(g in allq_keys(series) for g in ev.GROUPS):
        lines += subset_tables(result, list(ev.GROUPS), "Independent earthquakes and aftershocks")
    months = sorted(k for k in allq_keys(series) if k[:2] == "20")
    lines += ["", f"## By month of 2025 (drift; scenario {ev.MAIN}): ROC AUC", "",
              "| month | n | covered | " + " | ".join(n for n in series if split_name(n)[2] in (ev.MAIN, "-")) + " |",
              "|---|---|---|" + "---|" * sum(1 for n in series if split_name(n)[2] in (ev.MAIN, "-"))]
    for month in months:
        first = next(iter(series.values())).get(month, {})
        cells = [fmt(series[n].get(month, {}).get("roc_auc")) for n in series if split_name(n)[2] in (ev.MAIN, "-")]
        lines.append(f"| {month} | {first.get('n')} | {fmt(first.get('covered_share'))} | " + " | ".join(cells) + " |")
    lines += ["", "## Each input column by itself (2025, no model): ROC AUC", "",
              "Above 0.5: larger values go with covered earthquakes; below 0.5: with not covered ones. "
              "all_<column>: counted on all posts (no bot filter).", "",
              "| column | ROC AUC | share of earthquakes with a value > 0 |", "|---|---|---|"]
    for c in result["column_auc"]:
        lines.append(f"| {c['column']} | {fmt(c['roc_auc'])} | {fmt(c['share_above_0'])} |")
    lines += ["", "## Inputs per month (no model): drift of the data", "",
              "| month | earthquakes | labelled | covered share | median t0_base_per_min | median t15_posts |",
              "|---|---|---|---|---|---|"]
    for m in result["monthly_inputs"]:
        lines.append(f"| {m['month']} | {m['earthquakes']} | {m['labelled']} | {fmt(m['covered_share'])} | "
                     f"{fmt(m['median_t0_base_per_min'])} | {m['median_t15_posts']} |")
    return "\n".join(lines) + "\n"


def allq_keys(series):
    return next(iter(series.values())).keys() if series else []


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)
    sub.add_parser("export")
    r = sub.add_parser("run")
    r.add_argument("--folds", type=int, default=12, choices=ev.FOLDS,
                   help="test periods in 2025; the batch model is retrained at the start of each (12 = monthly)")
    r.add_argument("--models", default=",".join(MODELS), help=f"comma-separated, of {', '.join(MODELS)}")
    r.add_argument("--scenarios", default=",".join(ev.SCENARIOS),
                   help=f"comma-separated, of {', '.join(ev.SCENARIOS)}")
    r.add_argument("--resamples", type=int, default=ev.RESAMPLES)
    r.add_argument("--quakes", default=ev.QUAKES[0], choices=ev.QUAKES,
                   help="independent (default, as in MS2): the models learn from and are scored on the earthquakes "
                        "that are not aftershocks; all: on every labelled earthquake (outputs in models_all/)")
    args = ap.parse_args()
    if args.command == "export":
        spark = session("model-eval-export", 16)
        export(spark)
    else:
        args.models = [m for m in args.models.split(",") if m]
        args.scenarios = [s for s in args.scenarios.split(",") if s]
        unknown = [m for m in args.models if m not in MODELS] + [s for s in args.scenarios if s not in ev.SCENARIOS]
        if unknown:
            raise SystemExit(f"unknown model or scenario: {unknown}")
        spark = session("model-eval", 8)
        run(spark, args)
    spark.stop()


if __name__ == "__main__":
    main()
