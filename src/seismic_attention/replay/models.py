"""Placeholder models of the replay (docs/replay.md, section 4), metrics and test-then-train.

They stand in for the real models until those exist - the batch GBM (Anna, #19) and the River model
(Norbert, #20) - and have the same interfaces, so a real model replaces them without other changes:
    batch:  fit(xs, ys) once per simulated day on all labels known then; predict_proba(x)
    online: predict_proba_one(x) and learn_one(x, y), as in River; learns every label when it arrives
Both are logistic regressions on the inputs of ``model_input``. Pure Python: the Spark image has no numpy.

The target is the media-coverage label (``covered``, GDELT within 48 h, src/seismic_attention/labels.py);
it is known 48 hours after T0, so in the replay a label arrives long after the prediction.
"""
import math
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

FEATURES = ("mag", "log_posts", "log_lift", "log_place", "log_before", "concurrent")
CONCURRENT_CAP = 10


def _log1p(value) -> float:
    return math.log1p(max(float(value or 0.0), 0.0))


def model_input(row: Mapping) -> Dict[str, float]:
    """Features known at T0+15 (a row of the feature table or of the stream, plus ``mag``) -> model inputs."""
    return {
        "mag": float(row["mag"]),
        "log_posts": _log1p(row.get("t15_posts")),
        "log_lift": _log1p(row.get("t15_lift")),  # NULL lift (no human posts in the 24 h before) -> 0
        "log_place": _log1p(row.get("t15_posts_place")),
        "log_before": _log1p(row.get("t0_posts_60m")),
        "concurrent": float(min(row.get("t15_concurrent_quakes") or 0, CONCURRENT_CAP)),
    }


def sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    e = math.exp(z)
    return e / (1.0 + e)


def _solve(matrix: List[List[float]], vector: List[float]) -> List[float]:
    """Gaussian elimination with partial pivoting (small systems)."""
    n = len(vector)
    a = [row[:] + [vector[i]] for i, row in enumerate(matrix)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(a[r][col]))
        a[col], a[pivot] = a[pivot], a[col]
        if abs(a[col][col]) < 1e-12:
            raise ValueError("singular system")
        for r in range(col + 1, n):
            factor = a[r][col] / a[col][col]
            for c in range(col, n + 1):
                a[r][c] -= factor * a[col][c]
    solution = [0.0] * n
    for r in range(n - 1, -1, -1):
        solution[r] = (a[r][n] - sum(a[r][c] * solution[c] for c in range(r + 1, n))) / a[r][r]
    return solution


class BatchLogistic:
    """Placeholder batch model: L2-regularised logistic regression on standardised inputs, fitted with
    Newton steps (a few seconds for 15,000 earthquakes in pure Python)."""

    kind = "batch_logistic"

    def __init__(self, l2: float = 1.0, max_iter: int = 50, tol: float = 1e-9):
        self.l2, self.max_iter, self.tol = l2, max_iter, tol
        self.mean: Dict[str, float] = {}
        self.std: Dict[str, float] = {}
        self.weights: Dict[str, float] = {}
        self.bias = 0.0
        self.iterations = 0

    def _row(self, x: Mapping[str, float]) -> List[float]:
        return [(x[f] - self.mean[f]) / self.std[f] for f in FEATURES]

    def fit(self, xs: Sequence[Mapping[str, float]], ys: Sequence[int]) -> "BatchLogistic":
        if not xs:
            raise ValueError("no training examples")
        n = len(xs)
        for f in FEATURES:
            values = [x[f] for x in xs]
            mean = sum(values) / n
            std = math.sqrt(sum((v - mean) ** 2 for v in values) / n)
            self.mean[f], self.std[f] = mean, (std if std > 0 else 1.0)
        rows = [[1.0] + self._row(x) for x in xs]
        d = len(FEATURES) + 1
        w = [0.0] * d
        for iteration in range(1, self.max_iter + 1):
            grad = [0.0] * d
            hess = [[0.0] * d for _ in range(d)]
            for r, y in zip(rows, ys):
                p = sigmoid(sum(wi * ri for wi, ri in zip(w, r)))
                g, s = p - y, p * (1.0 - p)
                for i in range(d):
                    grad[i] += g * r[i]
                    si = s * r[i]
                    hi = hess[i]
                    for j in range(i, d):
                        hi[j] += si * r[j]
            for i in range(d):
                for j in range(i):
                    hess[i][j] = hess[j][i]
            for i in range(1, d):  # no penalty on the intercept
                grad[i] += self.l2 * w[i]
                hess[i][i] += self.l2
            step = _solve(hess, grad)
            w = [wi - si for wi, si in zip(w, step)]
            self.iterations = iteration
            if max(abs(s) for s in step) < self.tol:
                break
        self.bias = w[0]
        self.weights = dict(zip(FEATURES, w[1:]))
        return self

    def predict_proba(self, x: Mapping[str, float]) -> float:
        z = self.bias + sum(self.weights[f] * v for f, v in zip(FEATURES, self._row(x)))
        return sigmoid(z)

    def to_dict(self) -> Dict:
        return {"kind": self.kind, "features": list(FEATURES), "l2": self.l2, "mean": self.mean,
                "std": self.std, "weights": self.weights, "bias": self.bias, "iterations": self.iterations}

    @classmethod
    def from_dict(cls, data: Mapping) -> "BatchLogistic":
        model = cls(l2=data["l2"])
        model.mean, model.std = dict(data["mean"]), dict(data["std"])
        model.weights, model.bias = dict(data["weights"]), data["bias"]
        model.iterations = data.get("iterations", 0)
        return model


class OnlineLogistic:
    """Placeholder online model: logistic regression learned one example at a time (AdaGrad) after a
    running standard scaler (the River pipeline StandardScaler | LogisticRegression, in plain Python)."""

    kind = "online_logistic"

    def __init__(self, lr: float = 0.3, l2: float = 1e-4):
        self.lr, self.l2 = lr, l2
        self.n = 0
        self.mean = {f: 0.0 for f in FEATURES}
        self.m2 = {f: 0.0 for f in FEATURES}  # Welford sums of squares
        self.weights = {f: 0.0 for f in FEATURES}
        self.bias = 0.0
        self.g2 = {f: 0.0 for f in FEATURES}
        self.g2_bias = 0.0

    def _scaled(self, x: Mapping[str, float]) -> Dict[str, float]:
        out = {}
        for f in FEATURES:
            var = self.m2[f] / self.n if self.n > 1 else 0.0
            out[f] = (x[f] - self.mean[f]) / math.sqrt(var) if var > 0 else 0.0
        return out

    def predict_proba_one(self, x: Mapping[str, float]) -> float:
        xs = self._scaled(x)
        return sigmoid(self.bias + sum(self.weights[f] * xs[f] for f in FEATURES))

    def learn_one(self, x: Mapping[str, float], y: int) -> None:
        self.n += 1  # scaler first, then the model on the scaled example (as a River pipeline)
        for f in FEATURES:
            delta = x[f] - self.mean[f]
            self.mean[f] += delta / self.n
            self.m2[f] += delta * (x[f] - self.mean[f])
        xs = self._scaled(x)
        g = sigmoid(self.bias + sum(self.weights[f] * xs[f] for f in FEATURES)) - y
        for f in FEATURES:
            gw = g * xs[f] + self.l2 * self.weights[f]
            self.g2[f] += gw * gw
            self.weights[f] -= self.lr * gw / (math.sqrt(self.g2[f]) + 1e-8)
        self.g2_bias += g * g
        self.bias -= self.lr * g / (math.sqrt(self.g2_bias) + 1e-8)

    def to_dict(self) -> Dict:
        return {"kind": self.kind, "features": list(FEATURES), "lr": self.lr, "l2": self.l2, "n": self.n,
                "mean": self.mean, "m2": self.m2, "weights": self.weights, "bias": self.bias,
                "g2": self.g2, "g2_bias": self.g2_bias}

    @classmethod
    def from_dict(cls, data: Mapping) -> "OnlineLogistic":
        model = cls(lr=data["lr"], l2=data["l2"])
        model.n = data["n"]
        for name in ("mean", "m2", "weights", "g2"):
            setattr(model, name, dict(data[name]))
        model.bias, model.g2_bias = data["bias"], data["g2_bias"]
        return model


def load_model(data: Mapping):
    kinds = {BatchLogistic.kind: BatchLogistic, OnlineLogistic.kind: OnlineLogistic}
    return kinds[data["kind"]].from_dict(data)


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
                model, until=None) -> Tuple[List[Tuple[str, float, Optional[int]]], List[str]]:
    """Test-then-train in time order, as the replay does it: every earthquake is predicted when its
    features are known (``predict_at``, T0+15) and learnt only when its label arrives (``label_at``,
    T0+48 h). At equal times the label comes first (it is known at that moment).

    quakes: (id, predict_at, x, y, label_at); y None = no label. ``until`` (the start of a replay):
    predictions before it and labels known at or before it are processed, as the replay releases the
    rest; labels arriving later stay pending. Returns the predictions (id, p, y) and the ids whose label
    is still pending at ``until``.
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
            predictions.append((qid, model.predict_proba_one(x), y))
        else:
            model.learn_one(x, y)
            learned.add(qid)
    pending = [qid for qid, _, y in predictions if y is not None and qid not in learned]
    return predictions, pending
