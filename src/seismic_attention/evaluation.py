"""Precision, recall and F1 on the hand-labelled sample, weighted by the sample design.

The sample (scripts/make_label_sample.py) draws the same number of posts from every cell (author
activity x keyword group), so a drawn post stands for weight = posts in its cell / posts drawn.
Weighted counts estimate the counts for all posts of the study period. 95% intervals come from
bootstrap resamples drawn within the cells, as the sample was drawn.

Used by scripts/eval_bot_filter.py (docs/bot_filter.md, section 4) and by the topic filter
(docs/topic_filter.md, section 2). Pure Python: runs on the host, in CI and in the Spark container.
"""
import csv
import io
import random
from collections import defaultdict
from pathlib import Path
from typing import Callable, Dict, Iterable, List, NamedTuple, Optional, Sequence, Tuple

ALLOWED = {
    "author": ("human", "org", "bot", "unsure"),
    "topic": ("event", "general", "other", "unsure"),
}
BOOTSTRAP_RESAMPLES = 2000
BOOTSTRAP_SEED = 20261211
DELIMITERS = (";", ",", "\t")
METRICS = ("precision", "recall", "f1")


class Row(NamedTuple):
    """One labelled post: its cell, its weight, the true class and the filter's verdict."""
    cell: str
    weight: float
    actual: bool
    predicted: bool


def read_labels(path) -> Tuple[Dict[int, Dict[str, Optional[str]]], List[Tuple[str, str]]]:
    """Reads the labelled sample file, as saved by Excel or by a text editor.

    Accepts UTF-8 with or without BOM (Excel "CSV UTF-8") and, as a fallback, Windows-1250 (plain
    "CSV" from Excel on a Polish system). The delimiter (";", "," or tab) is taken from the header.
    Values are stripped and lower-cased; an empty cell is None (not labelled yet).

    Returns ({sample_id: {"author", "topic", "note"}}, problems). A problem is (column, message):
    a value that is not allowed (column author or topic; the value is then None), or a sample_id
    that is not a number or is repeated (column sample_id).
    """
    raw = Path(path).read_bytes()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1250", errors="replace")
    header = text.splitlines()[0] if text else ""
    delimiter = max(DELIMITERS, key=header.count)
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=delimiter)
    columns = [c.strip().lower() for c in next(reader, [])]
    if "sample_id" not in columns:
        raise ValueError(f"{path}: no sample_id column in the header")

    labels: Dict[int, Dict[str, Optional[str]]] = {}
    problems: List[Tuple[str, str]] = []
    for values in reader:
        if not any(v.strip() for v in values):
            continue  # an empty line at the end
        row = dict(zip(columns, values))
        raw_id = row.get("sample_id", "").strip()
        try:
            sample_id = int(float(raw_id))
        except ValueError:
            problems.append(("sample_id", f"sample_id {raw_id!r} is not a number"))
            continue
        if sample_id in labels:
            problems.append(("sample_id", f"sample_id {sample_id} is repeated"))
            continue
        parsed: Dict[str, Optional[str]] = {"note": (row.get("note") or "").strip()}
        for column, allowed in ALLOWED.items():
            value = (row.get(column) or "").strip().lower()
            if value and value not in allowed:
                problems.append((column, f"sample_id {sample_id}: {column} = {value!r}, "
                                         f"allowed: {', '.join(allowed)}"))
                value = ""
            parsed[column] = value or None
        labels[sample_id] = parsed
    return labels, problems


def confusion(rows: Iterable[Row], weighted: bool = True) -> Dict[str, float]:
    """tp, fp, fn and tn: sums of the weights, or numbers of rows with weighted=False."""
    counts = {"tp": 0.0, "fp": 0.0, "fn": 0.0, "tn": 0.0}
    for r in rows:
        key = ("t" if r.actual == r.predicted else "f") + ("p" if r.predicted else "n")
        counts[key] += r.weight if weighted else 1
    return counts


def scores(counts: Dict[str, float]) -> Dict[str, Optional[float]]:
    """Precision, recall and F1 from confusion counts; None when a denominator is 0."""
    tp, fp, fn = counts["tp"], counts["fp"], counts["fn"]
    precision = tp / (tp + fp) if tp + fp > 0 else None
    recall = tp / (tp + fn) if tp + fn > 0 else None
    if precision is None or recall is None:
        f1 = None
    else:
        f1 = 2 * precision * recall / (precision + recall) if precision + recall > 0 else 0.0
    return {"precision": precision, "recall": recall, "f1": f1}


def percentile(values: Sequence[float], q: float) -> float:
    """The q-th percentile (0-100), linear between order statistics (numpy's default method)."""
    s = sorted(values)
    position = (len(s) - 1) * q / 100
    low = int(position)
    high = min(low + 1, len(s) - 1)
    return s[low] + (s[high] - s[low]) * (position - low)


def bootstrap(rows: Sequence[Row], statistic: Callable[[List[Row]], object],
              resamples: int = BOOTSTRAP_RESAMPLES, seed: int = BOOTSTRAP_SEED) -> List[object]:
    """statistic() of each resample; a resample draws, in every cell, as many rows as the cell has,
    with replacement."""
    by_cell: Dict[str, List[Row]] = defaultdict(list)
    for r in rows:
        by_cell[r.cell].append(r)
    cells = [by_cell[c] for c in sorted(by_cell)]
    rng = random.Random(seed)
    results = []
    for _ in range(resamples):
        sample: List[Row] = []
        for cell_rows in cells:
            sample.extend(rng.choices(cell_rows, k=len(cell_rows)))
        results.append(statistic(sample))
    return results


def evaluate(rows: Iterable[Row], resamples: int = BOOTSTRAP_RESAMPLES,
             seed: int = BOOTSTRAP_SEED) -> Dict[str, object]:
    """Weighted precision, recall and F1 with 95% bootstrap intervals, and the counts behind them.

    Each metric: {"value", "low", "high", "undefined"}; "undefined" counts the resamples in which the
    metric has no value (e.g. no flagged post), they are left out of the interval.
    """
    rows = list(rows)
    result: Dict[str, object] = {
        "n": len(rows),
        "counts": confusion(rows, weighted=False),
        "weighted_counts": confusion(rows),
    }
    point = scores(confusion(rows))
    resampled = bootstrap(rows, lambda sample: scores(confusion(sample)), resamples, seed) if rows else []
    for name in METRICS:
        defined = [s[name] for s in resampled if s[name] is not None]
        result[name] = {
            "value": point[name],
            "low": percentile(defined, 2.5) if defined else None,
            "high": percentile(defined, 97.5) if defined else None,
            "undefined": len(resampled) - len(defined),
        }
    return result
