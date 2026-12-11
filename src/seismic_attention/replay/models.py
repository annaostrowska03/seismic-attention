"""How the replay runs the media-coverage models (docs/replay.md, section 4), metrics and test-then-train.

The models are in seismic_attention.model: batch_model.py (Anna, #19) and online_model.py (Norbert, #20);
what they get and return is in model/contract.py. This module only runs them:
    batch:  train_batch() in the batch layer (Spark ML trains on the cluster, LightGBM on the driver),
            predict_batch() in the speed layer, for the earthquakes due in a micro-batch
    online: predict_online() and learn_online(), one earthquake at a time on the driver (River)
No Python model code runs on the executors: Spark ML stays in the JVM and the probability is taken out of
its vector with vector_to_array (the Spark workers have no numpy).

The target is the media-coverage label (``covered``, GDELT within 48 h, src/seismic_attention/labels.py);
it is known 48 hours after T0, so in the replay a label arrives long after the prediction.
"""
import math
import time
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from seismic_attention.model import batch_model, contract

# ---------------------------------------------------------------- batch model (batch_model.py)


def train_batch(spark, rows: List[Mapping], module=batch_model) -> Tuple[str, object, Dict]:
    """Train the batch model on ``rows`` (contract.model_row plus ``covered``).
    Returns (format, fitted model, info: format, columns, n_train, fit_seconds)."""
    columns = list(module.INPUT_COLUMNS)
    contract.check_columns(columns)
    started = time.time()
    if module.FORMAT == "spark_ml":
        frame = contract.to_spark(spark, rows, label=True).select(contract.KEY, *columns, contract.LABEL)
        model = module.train(frame)
    elif module.FORMAT == "lightgbm":
        import pandas as pd

        covered = pd.Series([int(r[contract.LABEL]) for r in rows], name=contract.LABEL)
        model = module.train_lightgbm(contract.to_pandas(rows, columns), covered)
    else:
        raise ValueError(f"batch_model.FORMAT must be 'spark_ml' or 'lightgbm', not {module.FORMAT!r}")
    info = {"format": module.FORMAT, "columns": columns, "n_train": len(rows),
            "fit_seconds": round(time.time() - started, 1)}
    return module.FORMAT, model, info


def predict_batch(spark, fmt: str, model, columns: Sequence[str], rows: List[Mapping]) -> Dict[str, float]:
    """P(covered) from the batch model for every row (contract.model_row), by id."""
    if not rows:
        return {}
    if fmt == "spark_ml":
        from pyspark.ml.functions import vector_to_array

        frame = contract.to_spark(spark, rows).select(contract.KEY, *columns)
        out = model.transform(frame).select(contract.KEY, vector_to_array("probability").getItem(1).alias("p"))
        return {r[contract.KEY]: float(r["p"]) for r in out.collect()}
    if fmt == "lightgbm":
        ps = model.predict(contract.to_pandas(rows, columns))
        return {row[contract.KEY]: float(p) for row, p in zip(rows, ps)}
    raise ValueError(f"unknown model format {fmt!r}")


# ---------------------------------------------------------------- online model (online_model.py, River)

def predict_online(model, x: Mapping[str, float]) -> float:
    return contract.p_covered(model.predict_proba_one(x))


def learn_online(model, x: Mapping[str, float], covered) -> None:
    model.learn_one(x, bool(covered))


# ---------------------------------------------------------------- metrics (probability p of "covered")

def log_loss(ps: Sequence[float], ys: Sequence[int], eps: float = 1e-15) -> float:
    return -sum(y * math.log(min(max(p, eps), 1 - eps)) + (1 - y) * math.log(min(max(1 - p, eps), 1 - eps))
                for p, y in zip(ps, ys)) / len(ps)


def brier(ps: Sequence[float], ys: Sequence[int]) -> float:
    return sum((p - y) ** 2 for p, y in zip(ps, ys)) / len(ps)


def accuracy(ps: Sequence[float], ys: Sequence[int], threshold: float = 0.5) -> float:
    return sum((p >= threshold) == bool(y) for p, y in zip(ps, ys)) / len(ps)


def auc(ps: Sequence[float], ys: Sequence[int]) -> Optional[float]:
    """Area under the ROC curve = probability that a covered earthquake gets a higher p than a not covered
    one (ties count half); None if one class is missing."""
    positives = sum(1 for y in ys if y)
    negatives = len(ys) - positives
    if positives == 0 or negatives == 0:
        return None
    order = sorted(range(len(ps)), key=lambda i: ps[i])
    rank_sum, i = 0.0, 0
    while i < len(order):  # average ranks over ties
        j = i
        while j + 1 < len(order) and ps[order[j + 1]] == ps[order[i]]:
            j += 1
        mean_rank = (i + j) / 2 + 1
        rank_sum += sum(mean_rank for k in range(i, j + 1) if ys[order[k]])
        i = j + 1
    return (rank_sum - positives * (positives + 1) / 2) / (positives * negatives)


def scores(ps: Sequence[float], ys: Sequence[int]) -> Dict[str, Optional[float]]:
    """n, share of covered, log loss, Brier score, accuracy at 0.5 and AUC (rounded to 4 places)."""
    if not ps:
        return {"n": 0}
    result = {"n": len(ps), "covered_share": sum(ys) / len(ys), "log_loss": log_loss(ps, ys),
              "brier": brier(ps, ys), "accuracy": accuracy(ps, ys), "auc": auc(ps, ys)}
    return {k: (round(v, 4) if isinstance(v, float) else v) for k, v in result.items()}


# ---------------------------------------------------------------- test-then-train with delayed labels

def prequential(quakes: Iterable[Tuple[str, object, Mapping[str, float], Optional[int], object]],
                model, until=None) -> Tuple[List[Tuple[str, float, Optional[int]]], List[str], int]:
    """Test-then-train in time order, as the replay does it: every earthquake is predicted when its
    features are known (``predict_at``, T0+15) and learnt only when its label arrives (``label_at``,
    T0+48 h). At equal times the label comes first (it is known at that moment).

    quakes: (id, predict_at, x, y, label_at); x = the online model's input (online_model.features),
    y None = no label. ``until`` (the start of a replay): predictions before it and labels known at or
    before it are processed, as the replay releases the rest; labels arriving later stay pending.
    Returns the predictions (id, p, y), the ids whose label is still pending at ``until`` and the number
    of labels learnt.
    """
    events = []
    for qid, predict_at, x, y, label_at in quakes:
        if until is None or predict_at < until:
            events.append((predict_at, 1, qid, x, y))
            if y is not None and (until is None or label_at <= until):
                events.append((label_at, 0, qid, x, y))
    events.sort(key=lambda e: (e[0], e[1]))
    predictions, learned = [], set()
    for _, kind, qid, x, y in events:
        if kind == 1:
            predictions.append((qid, predict_online(model, x), y))
        else:
            learn_online(model, x, y)
            learned.add(qid)
    pending = [qid for qid, _, y in predictions if y is not None and qid not in learned]
    return predictions, pending, len(learned)
