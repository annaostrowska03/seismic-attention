"""How good are the media-coverage models? Evaluation on the whole period 2024-2025 (docs/model_evaluation.md).

You do not change this file to evaluate your model: scripts/run_model_eval.py runs batch_model.py and
online_model.py through the contract, as the replay does, and scores them here.

No leakage: the label of an earthquake is known 48 h after T0 (contract.py), so a model that predicts at
T0+15 learns only from the labels known by then:
    batch, retrained   at the start of every month of 2025 (or of every 2, 3, 4, 6 or 12 months: folds),
                       trained on the labels known at that moment and tested on the earthquakes of the month
    batch, frozen      trained once on the labels known on 2025-01-01 and tested on all of 2025 (the simple
                       2024 -> 2025 split; next to the retrained model it shows the drift)
    online             test-then-train from 2024-01-01, each label learnt 48 h after T0 (as the replay's warm
                       start), scored on the earthquakes of 2025: all three are scored on the same earthquakes
Scenarios are the columns a model sees; the other columns are NULL, which every model of the contract accepts
(contract.py: every value may be NULL):
    usgs               what USGS tells at T0 (magnitude, depth, place, time)
    usgs_t0            + Bluesky before T0 (t0_*, window_complete)
    usgs_t0_t15        + Bluesky in the first 15 minutes (t15_*): the replay's case, T0+15
    all_posts          as usgs_t0_t15, with the Bluesky columns counted on all posts (bots and posts with an
                       exclusion term too, as t15_posts_all): what the bot filter gives
Which earthquakes (population): by default the independent ones, as in MS2. An aftershock (coverage_labels:
a stronger or equal earthquake within 250 km in the 48 h before) looks covered because the articles about the
main shock name the same place, so no model learns from it and it is not scored; the models still predict it.
``all`` keeps every labelled earthquake and scores the independent ones and the aftershocks also separately.
Four simple references, trained in the same way: the share of covered earthquakes among the known labels
(prior), a logistic regression on the magnitude alone (magnitude), the share of covered earthquakes in the
10 x 10 degree cell of the epicentre (location; the placeholder models do not use the location at all), and,
in every scenario, a logistic regression on that location share, the magnitude and the Bluesky inputs of the
placeholder batch model (logistic): what a simple model that knows the location gets from Bluesky. A check of
it (logistic_full) adds the depth and the distance to the place named by USGS.
Metrics of P(covered): ROC AUC, PR AUC (average precision), Brier score, log loss, and precision, recall and
F1 of the rule "covered if P >= 0.5". 95% intervals: bootstrap that draws whole days (the UTC day of T0),
because the earthquakes of one day (aftershocks, one news story) are not independent; differences between
two models use the same draws (paired), also within the subsets: magnitude, distance to the named place and,
with ``all``, independent earthquakes and aftershocks.
Pure Python and numpy: it runs on the Spark driver, never on the Spark workers (they have no numpy).
"""
import math
import time
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Callable, Dict, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Tuple

import numpy as np

from seismic_attention.model import batch_model, contract
from seismic_attention.replay.models import predict_batch, prequential, train_batch

LABEL_DELAY = timedelta(hours=48)  # the label is known 48 h after T0
WINDOW = timedelta(minutes=15)  # the models predict 15 min after T0
TEST_START = datetime(2025, 1, 1)
TEST_END = datetime(2026, 1, 1)
FOLDS = (1, 2, 3, 4, 6, 12)  # the year is cut into this many test periods; the model is retrained at each start

T0_COLUMNS = ["window_complete", "t0_base_per_min", "t0_posts_60m"]
SCENARIOS = {
    "usgs": list(contract.USGS_COLUMNS),
    "usgs_t0": list(contract.USGS_COLUMNS) + T0_COLUMNS,
    "usgs_t0_t15": list(contract.INPUT_COLUMNS),
    "all_posts": list(contract.INPUT_COLUMNS),
}
MAIN = "usgs_t0_t15"
ALL_POSTS = "all_"  # the model table keeps the Bluesky columns counted on all posts as all_<column>
AFTERSHOCK = "aftershock"  # coverage_labels: a stronger or equal earthquake within 250 km in the 48 h before
QUAKES = ("independent", "all")  # the labelled earthquakes the models learn from and are scored on
MAG_BINS = (("M4.5-4.9", 0.0, 5.0), ("M5.0-5.9", 5.0, 6.0), ("M6.0+", 6.0, 99.0))
NEAR_KM = 100.0
DISTANCE_BINS = ("near (<=100 km)", "far (>100 km)", "no named place")  # to the place named by USGS
GROUPS = ("independent", "aftershock")  # subsets when aftershocks are scored too (quakes = all)
THRESHOLD = 0.5
GRID_DEGREES = 10.0  # the location reference: cells of 10 x 10 degrees
GRID_SMOOTHING = 10.0  # a cell with few labels is pulled towards the overall share (10 made-up labels)
LOGISTIC_RIDGE = 1.0  # L2 penalty of the logistic reference, as sklearn's LogisticRegression(C=1.0)
RESAMPLES = 1000
SEED = 20261212
CI_METRICS = ("roc_auc", "pr_auc", "brier", "log_loss")


class Prediction(NamedTuple):
    id: str
    t0: datetime
    p: float


# ---------------------------------------------------------------- population, data of one scenario, splits

def population(rows: Sequence[Mapping], quakes: str = "independent") -> List[Dict]:
    """The rows the models get. ``independent``: an aftershock keeps its row, so every model still predicts it,
    but its label becomes None, so no model learns from it and it is not scored (as the training set of MS2).
    ``all``: the rows unchanged. A labelled row needs its aftershock flag."""
    if quakes not in QUAKES:
        raise ValueError(f"quakes must be one of {QUAKES}, not {quakes!r}")
    out = []
    for r in rows:
        row = dict(r)
        if row[contract.LABEL] is not None and row.get(AFTERSHOCK) is None:
            raise ValueError(f"earthquake {row[contract.KEY]} has a label but no aftershock flag")
        if quakes == "independent" and row.get(AFTERSHOCK):
            row[contract.LABEL] = None
        out.append(row)
    return out


def distance_bin(row: Mapping) -> str:
    """Distance between the epicentre and the place named in the USGS text (features.py): near (<= 100 km), far,
    or no named place (only a region or a sea). An earthquake that USGS names after a place ("2025 Aomori
    Prefecture, Japan Earthquake") has a place but no distance: it counts as near."""
    distance = row.get("place_distance_km")
    if distance is None:
        return DISTANCE_BINS[0] if row.get("place_name") else DISTANCE_BINS[2]
    return DISTANCE_BINS[0] if distance <= NEAR_KM else DISTANCE_BINS[1]


def scenario_row(row: Mapping, scenario: str) -> Dict:
    """The row a model gets in a scenario: the columns outside it are None; for all_posts the Bluesky columns
    are the ones counted on all posts. Keeps the key, the label and t0."""
    keep = set(SCENARIOS[scenario])
    out = {contract.KEY: row[contract.KEY], "t0": row["t0"], contract.LABEL: row[contract.LABEL]}
    for column in contract.INPUT_COLUMNS:
        if column not in keep:
            out[column] = None
        elif scenario == "all_posts" and column in contract.BLUESKY_COLUMNS:
            out[column] = row[ALL_POSTS + column]
        else:
            out[column] = row[column]
    return out


def add_months(moment: datetime, months: int) -> datetime:
    index = moment.year * 12 + moment.month - 1 + months
    return datetime(index // 12, index % 12 + 1, 1)


def folds(n: int, start: datetime = TEST_START, end: datetime = TEST_END) -> List[Tuple[datetime, datetime]]:
    """The test periods: [start, end) cut into n blocks of whole months (12 = every month of 2025)."""
    months = (end.year - start.year) * 12 + end.month - start.month
    if n not in FOLDS or months % n:
        raise ValueError(f"folds must be one of {FOLDS}, not {n}")
    step = months // n
    return [(add_months(start, i * step), add_months(start, (i + 1) * step)) for i in range(n)]


def known_by(rows: Iterable[Mapping], moment: datetime) -> List[Mapping]:
    """Rows whose label is known at ``moment`` (T0 + 48 h <= moment): all a model may learn from then."""
    return [r for r in rows if r[contract.LABEL] is not None and r["t0"] + LABEL_DELAY <= moment]


def tested(rows: Iterable[Mapping], start: datetime, end: datetime) -> List[Mapping]:
    """Rows with a label and T0 in [start, end): the earthquakes a model is scored on."""
    return [r for r in rows if r[contract.LABEL] is not None and start <= r["t0"] < end]


# ---------------------------------------------------------------- the three ways to train

FitPredict = Callable[[List[Mapping], List[Mapping]], Tuple[Dict[str, float], Dict]]
"""fit_predict(train_rows, test_rows) -> ({id: P(covered)}, info); info may hold fit_seconds."""


def batch_fit_predict(spark, module=batch_model) -> FitPredict:
    """batch_model.py through the contract, as the replay trains it (batch layer) and predicts with it (speed
    layer): replay/models.train_batch and predict_batch. Spark ML trains in the JVM, LightGBM on the driver."""
    def fit_predict(train: List[Mapping], test: List[Mapping]) -> Tuple[Dict[str, float], Dict]:
        fmt, model, info = train_batch(spark, train, module)
        return predict_batch(spark, fmt, model, info["columns"], test), info
    return fit_predict


def fit_and_test(rows: Sequence[Mapping], fit_predict: FitPredict, start: datetime,
                 end: datetime) -> Tuple[List[Prediction], Dict]:
    """Trained on the labels known at ``start``, tested on the earthquakes of [start, end)."""
    train, test = known_by(rows, start), tested(rows, start, end)
    started = time.time()
    ps, info = fit_predict(list(train), list(test))
    fit = {"start": start.date().isoformat(), "end": end.date().isoformat(), "n_train": len(train),
           "n_test": len(test), "fit_seconds": info.get("fit_seconds"), "seconds": round(time.time() - started, 1)}
    return [Prediction(r[contract.KEY], r["t0"], ps[r[contract.KEY]]) for r in test], fit


def retrained(rows: Sequence[Mapping], fit_predict: FitPredict, n_folds: int = 12,
              log: Callable[[str], None] = lambda message: None) -> Tuple[List[Prediction], List[Dict]]:
    """Batch model retrained at the start of each test period on the labels known then."""
    predictions, fits = [], []
    for start, end in folds(n_folds):
        ps, fit = fit_and_test(rows, fit_predict, start, end)
        log(f"  {fit['start']}: trained on {fit['n_train']}, tested on {fit['n_test']}, {fit['seconds']} s")
        predictions += ps
        fits.append(fit)
    return predictions, fits


def frozen(rows: Sequence[Mapping], fit_predict: FitPredict, start: datetime = TEST_START,
           end: datetime = TEST_END) -> Tuple[List[Prediction], List[Dict]]:
    """Batch model trained once on the labels known at ``start`` and tested on all of [start, end)."""
    predictions, fit = fit_and_test(rows, fit_predict, start, end)
    return predictions, [fit]


def online(rows: Sequence[Mapping], create_model: Callable[[], object], features: Callable[[Mapping], Dict],
           start: datetime = TEST_START, end: datetime = TEST_END) -> Tuple[List[Prediction], Dict]:
    """Online model: test-then-train over all rows in time order (prediction at T0+15, label learnt at
    T0+48 h, replay/models.prequential); returns the predictions of the labelled rows with T0 in [start, end)."""
    started = time.time()
    t0 = {r[contract.KEY]: r["t0"] for r in rows}
    quakes = [(r[contract.KEY], r["t0"] + WINDOW, features(r),
               None if r[contract.LABEL] is None else int(r[contract.LABEL]), r["t0"] + LABEL_DELAY) for r in rows]
    predictions, pending, learned = prequential(quakes, create_model())
    out = [Prediction(qid, t0[qid], p) for qid, p, y in predictions if y is not None and start <= t0[qid] < end]
    return out, {"predicted": len(predictions), "learned": learned, "seconds": round(time.time() - started, 1)}


# ---------------------------------------------------------------- simple references

def prior_fit_predict(train: List[Mapping], test: List[Mapping]) -> Tuple[Dict[str, float], Dict]:
    """The share of covered earthquakes among the training labels, for every earthquake."""
    share = sum(r[contract.LABEL] for r in train) / len(train)
    return {r[contract.KEY]: share for r in test}, {"fit_seconds": 0.0}


def fit_logistic(x: np.ndarray, y: np.ndarray, iterations: int = 30, ridge: float = 1e-6) -> Tuple[float, float]:
    """Logistic regression with one input, by Newton's method: P = 1 / (1 + exp(-(a + b x)))."""
    mean, std = float(x.mean()), float(x.std()) or 1.0
    design = np.column_stack([np.ones(len(x)), (x - mean) / std])
    w = np.zeros(2)
    for _ in range(iterations):
        p = 1 / (1 + np.exp(-design @ w))
        hessian = design.T @ (design * (p * (1 - p))[:, None]) + ridge * np.eye(2)
        w = w + np.linalg.solve(hessian, design.T @ (y - p))
    return float(w[0] - w[1] * mean / std), float(w[1] / std)


def magnitude_fit_predict(train: List[Mapping], test: List[Mapping]) -> Tuple[Dict[str, float], Dict]:
    """Logistic regression on the magnitude alone."""
    started = time.time()
    a, b = fit_logistic(np.array([r["mag"] for r in train], float), np.array([r[contract.LABEL] for r in train]))
    return ({r[contract.KEY]: 1 / (1 + math.exp(-(a + b * r["mag"]))) for r in test},
            {"fit_seconds": round(time.time() - started, 3)})


def grid_cell(latitude: float, longitude: float) -> Tuple[int, int]:
    return int(math.floor(latitude / GRID_DEGREES)), int(math.floor(longitude / GRID_DEGREES))


def cell_counts(train: Sequence[Mapping]) -> Dict[Tuple[int, int], List[float]]:
    """Covered earthquakes and labels per 10 x 10 degree cell of the training rows."""
    counts: Dict[Tuple[int, int], List[float]] = defaultdict(lambda: [0.0, 0.0])
    for r in train:
        cell = counts[grid_cell(r["latitude"], r["longitude"])]
        cell[0] += r[contract.LABEL]
        cell[1] += 1
    return counts


def cell_share(r: Mapping, share: float, counts: Mapping[Tuple[int, int], List[float]],
               leave_out: bool = False) -> float:
    """The share of covered earthquakes in the cell of ``r``, pulled towards the overall share when the cell has
    few labels: (covered + 10 x share) / (labels + 10). ``leave_out``: without r's own label (a training row)."""
    covered, n = counts.get(grid_cell(r["latitude"], r["longitude"]), (0.0, 0.0))
    if leave_out:
        covered, n = covered - r[contract.LABEL], n - 1
    return (covered + GRID_SMOOTHING * share) / (n + GRID_SMOOTHING)


def location_fit_predict(train: List[Mapping], test: List[Mapping]) -> Tuple[Dict[str, float], Dict]:
    """The share of covered earthquakes in the 10 x 10 degree cell of the epicentre (training labels)."""
    share = sum(r[contract.LABEL] for r in train) / len(train)
    counts = cell_counts(train)
    return {r[contract.KEY]: cell_share(r, share, counts) for r in test}, {"fit_seconds": 0.0}


def fit_logistic_inputs(x: np.ndarray, y: np.ndarray, ridge: float = LOGISTIC_RIDGE,
                        iterations: int = 50) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Logistic regression with several inputs by Newton's method on standardised inputs, with the L2 penalty
    ridge / 2 x |w|^2 on the weights (not on the intercept), as sklearn's LogisticRegression(C = 1 / ridge)
    after a StandardScaler. Returns (mean, std, w): P = 1 / (1 + exp(-(w[0] + ((x - mean) / std) . w[1:])))."""
    mean = x.mean(axis=0)
    std = x.std(axis=0)
    std[std == 0] = 1.0  # a constant input (all NULL in a scenario) stays 0 and gets weight 0
    design = np.column_stack([np.ones(len(x)), (x - mean) / std])
    penalty = ridge * np.eye(design.shape[1])
    penalty[0, 0] = 0.0
    w = np.zeros(design.shape[1])
    for _ in range(iterations):
        p = 1 / (1 + np.exp(-design @ w))
        hessian = design.T @ (design * (p * (1 - p))[:, None]) + penalty
        step = np.linalg.solve(hessian, design.T @ (y - p) - penalty @ w)
        w = w + step
        if np.abs(step).max() < 1e-10:
            break
    return mean, std, w


def logistic_inputs(r: Mapping, location: float, full: bool = False) -> List[float]:
    """Inputs of the logistic reference: logit of the location share, the magnitude and the Bluesky inputs of
    the placeholder batch model (NULL = 0, as there; outside the scenario they are all NULL). ``full``
    (logistic_full, a check of the reference): also log(1 + depth), log(1 + distance to the place named by
    USGS) and 1 for an earthquake without a named place."""
    def value(column: str) -> float:
        return float(r.get(column) or 0.0)
    location = min(max(location, 1e-6), 1 - 1e-6)
    out = [math.log(location / (1 - location)), value("mag"), math.log1p(value("t15_posts")),
           math.log1p(value("t15_posts_place")), math.log1p(value("t0_posts_60m")),
           math.log1p(max(value("t15_lift"), 0.0)), value("t15_concurrent_quakes")]
    if full:
        out += [math.log1p(max(value("depth_km"), 0.0)), math.log1p(max(value("place_distance_km"), 0.0)),
                float(distance_bin(r) == DISTANCE_BINS[2])]
    return out


def logistic_reference(full: bool = False) -> FitPredict:
    """Reference that knows the location: logistic regression on logistic_inputs. The location share of a
    training row leaves its own label out, so the model does not learn from the answer."""
    def fit_predict(train: List[Mapping], test: List[Mapping]) -> Tuple[Dict[str, float], Dict]:
        started = time.time()
        if not test:
            return {}, {"fit_seconds": 0.0}
        share = sum(r[contract.LABEL] for r in train) / len(train)
        counts = cell_counts(train)
        x = np.array([logistic_inputs(r, cell_share(r, share, counts, leave_out=True), full) for r in train], float)
        mean, std, w = fit_logistic_inputs(x, np.array([r[contract.LABEL] for r in train], float))
        xt = np.array([logistic_inputs(r, cell_share(r, share, counts), full) for r in test], float)
        p = 1 / (1 + np.exp(-(w[0] + ((xt - mean) / std) @ w[1:])))
        return ({r[contract.KEY]: float(q) for r, q in zip(test, p)},
                {"fit_seconds": round(time.time() - started, 3)})
    return fit_predict


logistic_fit_predict = logistic_reference()
logistic_full_fit_predict = logistic_reference(full=True)


def column_auc(rows: Sequence[Mapping], columns: Sequence[str]) -> List[Dict[str, object]]:
    """ROC AUC of each column by itself (NULL = 0), without any model: which inputs carry the signal. Above 0.5:
    larger values go with covered earthquakes; below 0.5: with not covered ones."""
    labelled = [r for r in rows if r[contract.LABEL] is not None]
    y = np.array([r[contract.LABEL] for r in labelled], float)
    out = []
    for column in columns:
        x = np.array([float(r[column]) if r.get(column) is not None else 0.0 for r in labelled])
        out.append({"column": column, "roc_auc": roc_auc(x, y), "share_above_0": float(np.mean(x > 0))})
    return out


# ---------------------------------------------------------------- metrics

def average_ranks(values: np.ndarray) -> np.ndarray:
    """Ranks 1..n, ties get their mean rank."""
    order = np.argsort(values, kind="mergesort")
    _, first, counts = np.unique(values[order], return_index=True, return_counts=True)
    ranks = np.empty(len(values))
    ranks[order] = np.repeat(first + (counts + 1) / 2.0, counts)
    return ranks


def roc_auc(p, y) -> Optional[float]:
    """Area under the ROC curve: the chance that a covered earthquake gets a higher P than a not covered one
    (ties count half); None if one class is missing."""
    p, y = np.asarray(p, float), np.asarray(y, bool)
    positives = int(y.sum())
    negatives = len(y) - positives
    if positives == 0 or negatives == 0:
        return None
    return float((average_ranks(p)[y].sum() - positives * (positives + 1) / 2) / (positives * negatives))


def pr_auc(p, y) -> Optional[float]:
    """Area under the precision-recall curve as average precision (as scikit-learn's average_precision_score):
    the sum over the distinct thresholds of (gain in recall) x precision; None without a covered earthquake."""
    p, y = np.asarray(p, float), np.asarray(y, bool)
    positives = int(y.sum())
    if positives == 0:
        return None
    order = np.argsort(-p, kind="mergesort")
    p_sorted, y_sorted = p[order], y[order]
    last = np.r_[np.flatnonzero(np.diff(p_sorted)), len(p_sorted) - 1]  # last earthquake of each threshold
    tp = np.cumsum(y_sorted)[last]
    fp = np.cumsum(~y_sorted)[last]
    recall = tp / positives
    return float(np.sum(np.diff(np.r_[0.0, recall]) * tp / (tp + fp)))


def brier(p, y) -> float:
    p, y = np.asarray(p, float), np.asarray(y, float)
    return float(np.mean((p - y) ** 2))


def log_loss(p, y, eps: float = 1e-15) -> float:
    p, y = np.clip(np.asarray(p, float), eps, 1 - eps), np.asarray(y, float)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))


def at_threshold(p, y, threshold: float = THRESHOLD) -> Dict[str, Optional[float]]:
    """Precision, recall and F1 of the rule "covered if P >= threshold"."""
    flagged, y = np.asarray(p, float) >= threshold, np.asarray(y, bool)
    tp, fp, fn = int(np.sum(flagged & y)), int(np.sum(flagged & ~y)), int(np.sum(~flagged & y))
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / (tp + fn) if tp + fn else None
    f1 = (2 * tp / (2 * tp + fp + fn)) if tp + fp + fn else None
    return {"precision": precision, "recall": recall, "f1": f1, "flagged": tp + fp}


def metrics(p, y) -> Dict[str, Optional[float]]:
    """All metrics of one set of predictions."""
    p, y = np.asarray(p, float), np.asarray(y, float)
    if len(p) == 0:
        return {"n": 0}
    out = {"n": int(len(p)), "positives": int(y.sum()), "covered_share": float(y.mean()), "mean_p": float(p.mean()),
           "roc_auc": roc_auc(p, y), "pr_auc": pr_auc(p, y), "brier": brier(p, y), "log_loss": log_loss(p, y)}
    out.update(at_threshold(p, y))
    return out


# ---------------------------------------------------------------- bootstrap over days

def day_groups(days: Sequence) -> List[np.ndarray]:
    """Indices of the earthquakes of each day."""
    groups: Dict[object, List[int]] = defaultdict(list)
    for i, day in enumerate(days):
        groups[day].append(i)
    return [np.array(groups[day]) for day in sorted(groups)]


def bootstrap(series: Mapping[str, np.ndarray], y: np.ndarray, days: Sequence, resamples: int = RESAMPLES,
              seed: int = SEED, names: Sequence[str] = CI_METRICS) -> Dict[str, Dict[str, np.ndarray]]:
    """Every metric of every series on ``resamples`` bootstrap samples of whole days (the same days for all
    series, so differences are paired). NaN where a metric is undefined (e.g. a sample without a covered
    earthquake)."""
    rng = np.random.default_rng(seed)
    groups = day_groups(days)
    functions = {"roc_auc": roc_auc, "pr_auc": pr_auc, "brier": brier, "log_loss": log_loss}
    out = {s: {m: np.full(resamples, np.nan) for m in names} for s in series}
    y = np.asarray(y, float)
    for k in range(resamples):
        idx = np.concatenate([groups[g] for g in rng.integers(0, len(groups), len(groups))])
        for s, p in series.items():
            for m in names:
                value = functions[m](p[idx], y[idx])
                if value is not None:
                    out[s][m][k] = value
    return out


def interval(draws: np.ndarray) -> Dict[str, Optional[float]]:
    """95% percentile interval of bootstrap draws; ``undefined`` = draws without a value."""
    defined = draws[~np.isnan(draws)]
    if len(defined) == 0:
        return {"low": None, "high": None, "undefined": int(len(draws))}
    return {"low": float(np.percentile(defined, 2.5)), "high": float(np.percentile(defined, 97.5)),
            "undefined": int(len(draws) - len(defined))}


# ---------------------------------------------------------------- scoring the predictions

def aligned(predictions: Mapping[str, List[Prediction]], rows: Sequence[Mapping]) -> Tuple[List[Mapping],
                                                                                          Dict[str, np.ndarray]]:
    """The rows every series predicted (in time order) and each series' P in that order."""
    by_series = {s: {pr.id: pr.p for pr in ps} for s, ps in predictions.items()}
    common = set.intersection(*(set(v) for v in by_series.values())) if by_series else set()
    kept = sorted((r for r in rows if r[contract.KEY] in common), key=lambda r: (r["t0"], r[contract.KEY]))
    return kept, {s: np.array([v[r[contract.KEY]] for r in kept], float) for s, v in by_series.items()}


def mag_bin(mag: float) -> str:
    for name, low, high in MAG_BINS:
        if low <= mag < high:
            return name
    return MAG_BINS[-1][0]


def group(row: Mapping) -> str:
    return GROUPS[1] if row.get(AFTERSHOCK) else GROUPS[0]


def subsets_of(kept: Sequence[Mapping]) -> Dict[str, np.ndarray]:
    """Indices of the scored earthquakes in each subset: all, magnitude, distance to the named place, the
    independent earthquakes and the aftershocks (only when both are scored, quakes = all), month."""
    def where(test: Callable[[Mapping], bool]) -> np.ndarray:
        return np.array([i for i, r in enumerate(kept) if test(r)], int)
    subsets = {"all": np.arange(len(kept))}
    for name, _, _ in MAG_BINS:
        subsets[name] = where(lambda r, name=name: mag_bin(r["mag"]) == name)
    for name in DISTANCE_BINS:
        subsets[name] = where(lambda r, name=name: distance_bin(r) == name)
    if len({group(r) for r in kept}) > 1:
        for name in GROUPS:
            subsets[name] = where(lambda r, name=name: group(r) == name)
    for month in sorted({r["t0"].strftime("%Y-%m") for r in kept}):
        subsets[month] = where(lambda r, month=month: r["t0"].strftime("%Y-%m") == month)
    return subsets


def compared_subset(subset: str) -> bool:
    """Subsets with paired differences too (not the months: there only the metrics, for the drift)."""
    return subset in {name for name, _, _ in MAG_BINS} | set(DISTANCE_BINS) | set(GROUPS)


def score(predictions: Mapping[str, List[Prediction]], rows: Sequence[Mapping],
          comparisons: Sequence[Tuple[str, str]] = (), resamples: int = RESAMPLES, seed: int = SEED,
          log: Callable[[str], None] = lambda message: None) -> Dict[str, object]:
    """Metrics with 95% day-bootstrap intervals for every series: on all scored earthquakes and in the subsets of
    subsets_of; paired differences (a minus b) for the pairs in ``comparisons``: on all scored earthquakes in
    ``comparisons`` and in the subsets of magnitude, distance and group in ``subset_comparisons`` (exploratory:
    many intervals, no correction for that)."""
    kept, series = aligned(predictions, rows)
    y = np.array([r[contract.LABEL] for r in kept], float)
    days = [r["t0"].date() for r in kept]
    subsets = subsets_of(kept)

    result: Dict[str, object] = {"n": len(kept), "series": {s: {} for s in series}, "comparisons": [],
                                 "subset_comparisons": []}
    for subset, idx in subsets.items():
        started = time.time()
        draws = bootstrap({s: p[idx] for s, p in series.items()}, y[idx], [days[i] for i in idx], resamples,
                          seed) if len(idx) else {}
        for s, p in series.items():
            point = metrics(p[idx], y[idx])
            for m in CI_METRICS:
                if m in point and s in draws:
                    point[m + "_ci"] = interval(draws[s][m])
            result["series"][s][subset] = point
        if subset == "all" or (compared_subset(subset) and len(idx)):
            for a, b in comparisons:
                if a in series and b in series:
                    entry = {"a": a, "b": b, "subset": subset, "n": int(len(idx))}
                    for m in ("roc_auc", "pr_auc", "brier"):
                        value_a, value_b = result["series"][a][subset][m], result["series"][b][subset][m]
                        entry[m] = None if value_a is None or value_b is None else value_a - value_b
                        entry[m + "_ci"] = interval(draws[a][m] - draws[b][m])
                    result["comparisons" if subset == "all" else "subset_comparisons"].append(entry)
        log(f"  scored {subset}: {len(idx)} earthquakes, {time.time() - started:.1f} s")
    return result
