"""Threshold of the topic filter on the hand-labelled sample (test TOP-E-01, docs/topic_filter.md section 2).

Positive class: topic label other (the filter should remove these posts); negative: event or general;
unsure is left out and counted. A post is flagged when its score is below the threshold. On one half of
the sample, for each score (score_max, score_mean), the threshold with the highest weighted F1 is found
and the better score is kept; the other half measures it (A -> B and B -> A), with 95% intervals from
2,000 bootstrap resamples within the cells. The threshold used later is chosen the same way on A and B
together. Posts without text have no score and are reported separately. Nothing here changes the
prototype sentences.

Inputs (data/processed, not in Git; the label files are only read):
    labels/bsky_label_sample.csv          the labelled sample (column topic)
    labels/bsky_label_key.csv             uri, cell, cell_posts and half of every sample_id
    labels/bsky_label_sample_topup.csv    the 100 extra posts and their key, if they were drawn
    labels/bsky_label_key_topup.csv       (fewer than 40 posts labelled other: make_label_sample.py --top-up)
    topic/post_scores.parquet             the scores of every post (scripts/embed_posts.py)
    curated/posts                         unrelated_candidate, to compare with the exclusion terms
Outputs: data/processed/eval/topic_filter_eval.json and topic_filter_eval.txt (the printed report).

Usage (repository root, host Python with pyarrow):
    python scripts/eval_topic_filter.py
    python scripts/eval_topic_filter.py --allow-partial    # preliminary numbers before labelling ends
"""
import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, Optional, Sequence

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from seismic_attention.evaluation import (ALLOWED, BOOTSTRAP_RESAMPLES, BOOTSTRAP_SEED, METRICS,  # noqa: E402
                                          Row, confusion, evaluate, read_labels, scores)

PROCESSED = ROOT / "data" / "processed"
LABELS_FILE = PROCESSED / "labels" / "bsky_label_sample.csv"
KEY_FILE = PROCESSED / "labels" / "bsky_label_key.csv"
TOPUP_LABELS_FILE = PROCESSED / "labels" / "bsky_label_sample_topup.csv"
TOPUP_KEY_FILE = PROCESSED / "labels" / "bsky_label_key_topup.csv"
SCORES_FILE = PROCESSED / "topic" / "post_scores.parquet"
POSTS_DIR = PROCESSED / "curated" / "posts"
OUT_DIR = PROCESSED / "eval"

POSITIVE = "other"
NEGATIVE = ("event", "general")
VARIANTS = ("score_max", "score_mean")  # on equal F1 the first one is kept
MIN_OTHER = 40  # fewer posts labelled other (with a score): label 100 more first (protocol)
LABELS = ALLOWED["topic"]
FLAG_ALL_MARGIN = 1e-6  # the last candidate threshold lies just above the highest score: every post flagged


# ---------------------------------------------------------------- the sample

def read_key(path) -> List[Dict[str, str]]:
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def weights(key_rows: Iterable[Mapping[str, str]]) -> Dict[str, float]:
    """Weight of a post in each cell = posts in the cell / posts drawn from it (all key files together).

    Without the top-up this is the weight column of the key (there rounded to 3 places); with it, the two
    topped-up cells have twice as many drawn posts, so their weight halves."""
    drawn = Counter(k["cell"] for k in key_rows)
    cell_posts: Dict[str, int] = {}
    for k in key_rows:
        n = int(float(k["cell_posts"]))
        if cell_posts.setdefault(k["cell"], n) != n:
            raise ValueError(f"cell {k['cell']}: different cell_posts in the key files")
    return {cell: cell_posts[cell] / drawn[cell] for cell in drawn}


def join_posts(labels: Mapping[int, Mapping], key_rows: List[Mapping[str, str]],
               post_scores: Mapping[str, Mapping], unrelated: Mapping[str, bool]) -> List[Dict[str, object]]:
    """One dict per sampled post: design (cell, weight, half), topic label, scores and exclusion terms.

    A post missing in the scores file counts as a post without text (it has no score)."""
    cell_weight = weights(key_rows)
    posts = []
    for k in key_rows:
        sample_id = int(k["sample_id"])
        s = post_scores.get(k["uri"]) or {}
        posts.append({
            "sample_id": sample_id,
            "cell": k["cell"],
            "weight": cell_weight[k["cell"]],
            "half": k["half"],
            "label": (labels.get(sample_id) or {}).get("topic"),
            "has_text": bool(s.get("has_text")),
            "in_scores": bool(s),
            "score_max": s.get("score_max"),
            "score_mean": s.get("score_mean"),
            "unrelated": bool(unrelated.get(k["uri"])),
        })
    return posts


def usable(posts: Iterable[Mapping], half: Optional[str] = None) -> List[Mapping]:
    """Posts that take part in choosing and measuring: label event, general or other, and a score."""
    return [p for p in posts
            if p["label"] in NEGATIVE + (POSITIVE,) and p["score_max"] is not None and p["score_mean"] is not None
            and (half is None or p["half"] == half)]


def rows_at(posts: Iterable[Mapping], variant: str, threshold: float) -> List[Row]:
    """Rows for evaluate(): flagged = score below the threshold."""
    return [Row(p["cell"], p["weight"], p["label"] == POSITIVE, p[variant] < threshold) for p in posts]


# ---------------------------------------------------------------- choosing the threshold

def best_threshold(posts: Sequence[Mapping], variant: str) -> Optional[Dict[str, object]]:
    """The threshold with the highest weighted F1 for one score; None without a post labelled other.

    Candidates: the midpoints between neighbouring distinct scores (a post is flagged when its score is
    below the threshold) and one just above the highest score (every post flagged). On equal F1 the
    lower threshold wins: it flags fewer posts."""
    positives = sum(p["weight"] for p in posts if p["label"] == POSITIVE)
    if positives == 0:
        return None
    by_score: Dict[float, List[float]] = defaultdict(lambda: [0.0, 0.0])  # score -> [positive, negative] weight
    for p in posts:
        by_score[p[variant]][0 if p["label"] == POSITIVE else 1] += p["weight"]
    values = sorted(by_score)
    best = None
    tp = fp = 0.0
    for i, value in enumerate(values):
        tp += by_score[value][0]
        fp += by_score[value][1]
        threshold = (value + values[i + 1]) / 2 if i + 1 < len(values) else value + FLAG_ALL_MARGIN
        f1 = 2 * tp / (2 * tp + fp + (positives - tp))
        if best is None or f1 > best["f1"] + 1e-12:
            best = {"variant": variant, "threshold": threshold, "f1": f1}
    return best


def choose(posts: Sequence[Mapping]) -> Optional[Dict[str, object]]:
    """The score and threshold with the highest weighted F1 on ``posts`` (protocol: half A, half B, or both).
    Also returns the best threshold of every score ("variants")."""
    found = {v: best_threshold(posts, v) for v in VARIANTS}
    candidates = [found[v] for v in VARIANTS if found[v] is not None]
    if not candidates:
        return None
    chosen = dict(max(candidates, key=lambda c: (c["f1"], -VARIANTS.index(c["variant"]))))
    chosen["variants"] = found
    chosen["posts"] = len(posts)
    return chosen


def held_out(posts: Sequence[Mapping], choose_half: str, measure_half: str, resamples: int = BOOTSTRAP_RESAMPLES,
             seed: int = BOOTSTRAP_SEED) -> Dict[str, object]:
    """Chosen on one half, measured on the other (weighted, 95% bootstrap interval within cells)."""
    chosen = choose(usable(posts, choose_half))
    if chosen is None:
        return {"chosen_on": choose_half, "measured_on": measure_half, "chosen": None,
                "problem": f"no post labelled other in half {choose_half}"}
    measured = evaluate(rows_at(usable(posts, measure_half), chosen["variant"], chosen["threshold"]),
                        resamples, seed)
    return {"chosen_on": choose_half, "measured_on": measure_half, "chosen": chosen, "measured": measured}


# ---------------------------------------------------------------- the whole evaluation

def label_counts(posts: Iterable[Mapping]) -> Dict[str, int]:
    counts = Counter(p["label"] for p in posts if p["label"] is not None)
    return {label: counts.get(label, 0) for label in LABELS}


def per_cell(posts: Sequence[Mapping], variant: str, threshold: float) -> List[Dict[str, object]]:
    """Unweighted counts per cell at the threshold to use (tp/fp/fn/tn without unsure and without text)."""
    table = []
    for cell in sorted({p["cell"] for p in posts}):
        in_cell = [p for p in posts if p["cell"] == cell]
        rows = rows_at(usable(in_cell), variant, threshold)
        table.append({
            "cell": cell,
            "weight": in_cell[0]["weight"],
            "drawn": len(in_cell),
            "labelled": sum(p["label"] is not None for p in in_cell),
            "labels": label_counts(in_cell),
            "without_text": sum(p["score_max"] is None for p in in_cell),
            "flagged": sum(r.predicted for r in rows),
            "tp": sum(r.actual and r.predicted for r in rows),
            "fp": sum(not r.actual and r.predicted for r in rows),
            "fn": sum(r.actual and not r.predicted for r in rows),
            "tn": sum(not r.actual and not r.predicted for r in rows),
        })
    return table


def mean_of(values: Iterable[Optional[float]]) -> Optional[float]:
    values = [v for v in values if v is not None]
    return sum(values) / len(values) if values else None


def evaluation(posts: Sequence[Mapping], resamples: int = BOOTSTRAP_RESAMPLES,
               seed: int = BOOTSTRAP_SEED) -> Dict[str, object]:
    """Everything the report shows, as one dict (also written as JSON)."""
    used = usable(posts)
    a_to_b = held_out(posts, "A", "B", resamples, seed)
    b_to_a = held_out(posts, "B", "A", resamples, seed)
    final = choose(used)
    result: Dict[str, object] = {
        "posts": len(posts),
        "labelled": sum(p["label"] is not None for p in posts),
        "labels": label_counts(posts),
        "positive_class": POSITIVE,
        "negative_class": list(NEGATIVE),
        "used": len(used),
        "used_per_half": {h: len(usable(posts, h)) for h in ("A", "B")},
        "other_with_score": sum(p["label"] == POSITIVE for p in used),
        "min_other": MIN_OTHER,
        "missing_in_scores": sum(not p["in_scores"] for p in posts),
        "bootstrap": {"resamples": resamples, "seed": seed, "within": "cells"},
        "a_to_b": a_to_b,
        "b_to_a": b_to_a,
        "final": final,
        "without_text": {
            "posts": sum(p["score_max"] is None for p in posts),
            "labels": label_counts([p for p in posts if p["score_max"] is None]),
        },
        "exclusion_terms": evaluate([Row(p["cell"], p["weight"], p["label"] == POSITIVE, p["unrelated"])
                                     for p in used], resamples, seed),
    }
    measured = [r["measured"] for r in (a_to_b, b_to_a) if r.get("measured")]
    result["expected"] = {m: mean_of(r[m]["value"] for r in measured) for m in METRICS}
    if final is not None:
        result["final_in_sample"] = scores(confusion(rows_at(used, final["variant"], final["threshold"])))
        result["per_cell"] = per_cell(posts, final["variant"], final["threshold"])
    return result


# ---------------------------------------------------------------- report

def fmt(value, places: int = 3) -> str:
    return "-" if value is None else f"{value:.{places}f}"


def metric_line(name, m) -> str:
    return f"    {name:<10} {fmt(m['value'])}  [{fmt(m['low'])}, {fmt(m['high'])}]" + (
        f"  ({m['undefined']} resamples undefined)" if m["undefined"] else "")


def choice_text(chosen: Mapping) -> str:
    others = ", ".join(f"{v} {fmt(c['f1'])} at {fmt(c['threshold'], 4)}" if c else f"{v} -"
                       for v, c in chosen["variants"].items())
    return (f"{chosen['variant']} < {chosen['threshold']:.4f} (weighted F1 {fmt(chosen['f1'])} on "
            f"{chosen['posts']} posts; best per score: {others})")


def held_out_lines(r: Mapping, bootstrap: Mapping) -> List[str]:
    lines = [f"choose on {r['chosen_on']}, measure on {r['measured_on']}:"]
    if r["chosen"] is None:
        return lines + [f"  not possible: {r['problem']}"]
    m = r["measured"]
    c = m["counts"]
    lines += [f"  chosen on {r['chosen_on']}: " + choice_text(r["chosen"]),
              f"  measured on {r['measured_on']} ({m['n']} posts), weighted, 95% bootstrap interval "
              f"({bootstrap['resamples']} resamples within cells, seed {bootstrap['seed']}):"]
    lines += [metric_line(name, m[name]) for name in METRICS]
    lines.append(f"    unweighted counts: tp {c['tp']:.0f}, fp {c['fp']:.0f}, fn {c['fn']:.0f}, tn {c['tn']:.0f}")
    return lines


def report(result: Mapping, sources: str, flagged: Optional[Mapping] = None) -> str:
    lines = [
        "Topic filter threshold (TOP-E-01, docs/topic_filter.md section 2)",
        f"labels: {sources}",
        f"sampled posts: {result['posts']}, with a topic label: {result['labelled']}; "
        + ", ".join(f"{k}: {v}" for k, v in result["labels"].items()),
        f"positive class: {result['positive_class']}; negative: {' or '.join(result['negative_class'])}; "
        f"unsure left out; posts without text (no score) reported separately",
        f"posts used: {result['used']} (half A: {result['used_per_half']['A']}, half B: "
        f"{result['used_per_half']['B']}); labelled other with a score: {result['other_with_score']} "
        f"(protocol: at least {result['min_other']})",
        f"sampled posts missing in the scores file: {result['missing_in_scores']}",
        "",
    ]
    lines += held_out_lines(result["a_to_b"], result["bootstrap"]) + [""]
    lines += held_out_lines(result["b_to_a"], result["bootstrap"]) + [""]
    final = result["final"]
    if final is None:
        lines.append("threshold to use: none (no post labelled other)")
    else:
        e, s = result["expected"], result["final_in_sample"]
        lines += [
            "threshold to use (chosen the same way on A and B together):",
            "  " + choice_text(final),
            "  expected quality = mean of the two held-out results: "
            + ", ".join(f"{m} {fmt(e[m])}" for m in METRICS),
            "  on all labelled posts (in-sample, optimistic): "
            + ", ".join(f"{m} {fmt(s[m])}" for m in METRICS),
        ]
        if flagged:
            lines.append(
                f"  all posts of the period below the threshold: {flagged['flagged']:,} of "
                f"{flagged['with_text']:,} posts with text ({100 * flagged['flagged'] / flagged['with_text']:.1f}%); "
                f"posts without text ({flagged['without_text']:,}) are never flagged")
    ex = result["exclusion_terms"]
    lines += ["", "reported only (no decision): the exclusion terms (unrelated_candidate) on the same "
                  f"{ex['n']} posts, weighted:"]
    lines += [metric_line(name, ex[name]) for name in METRICS]
    if final is not None:
        lines += ["", "per cell, threshold to use (unweighted; tp/fp/fn/tn without unsure and without text):",
                  f"  {'cell':<26} {'weight':>8} {'labelled':>9} " + " ".join(f"{k:>7}" for k in LABELS)
                  + f" {'no text':>7} {'flagged':>7}   tp   fp   fn   tn"]
        for row in result["per_cell"]:
            lines.append(
                f"  {row['cell']:<26} {row['weight']:>8.1f} {row['labelled']:>5}/{row['drawn']:<3} "
                + " ".join(f"{row['labels'][k]:>7}" for k in LABELS)
                + f" {row['without_text']:>7} {row['flagged']:>7} {row['tp']:>4} {row['fp']:>4} {row['fn']:>4}"
                  f" {row['tn']:>4}")
    w = result["without_text"]
    lines += ["", f"posts without text (no score): {w['posts']}; labels: "
              + ", ".join(f"{k} {v}" for k, v in w["labels"].items())]
    return "\n".join(lines)


# ---------------------------------------------------------------- files

def read_scores(path, uris: Iterable[str]) -> Dict[str, Dict[str, object]]:
    """uri -> {has_text, score_max, score_mean} for the given posts."""
    import pyarrow.dataset as ds
    table = ds.dataset(str(path), format="parquet").to_table(
        columns=["uri", "has_text", "score_max", "score_mean"], filter=ds.field("uri").isin(sorted(set(uris))))
    return {r["uri"]: r for r in table.to_pylist()}


def read_unrelated(path, uris: Iterable[str]) -> Dict[str, bool]:
    """uri -> unrelated_candidate (an exclusion term matched) for the given posts of the period."""
    import pyarrow.dataset as ds
    table = ds.dataset(str(path), format="parquet", partitioning="hive").to_table(
        columns=["uri", "unrelated_candidate"],
        filter=ds.field("uri").isin(sorted(set(uris))) & (ds.field("in_period") == True))  # noqa: E712
    return {r["uri"]: bool(r["unrelated_candidate"]) for r in table.to_pylist()}


def count_flagged(path, variant: str, threshold: float) -> Dict[str, int]:
    """How many posts of the period the threshold flags (all of post_scores.parquet)."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    column = pq.read_table(str(path), columns=[variant]).column(variant)
    return {"posts": len(column), "with_text": len(column) - column.null_count,
            "without_text": column.null_count, "flagged": pc.sum(pc.less(column, threshold)).as_py() or 0}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--labels", default=str(LABELS_FILE))
    parser.add_argument("--key", default=str(KEY_FILE))
    parser.add_argument("--topup-labels", default=str(TOPUP_LABELS_FILE))
    parser.add_argument("--topup-key", default=str(TOPUP_KEY_FILE))
    parser.add_argument("--scores", default=str(SCORES_FILE))
    parser.add_argument("--posts", default=str(POSTS_DIR))
    parser.add_argument("--out", default=str(OUT_DIR))
    parser.add_argument("--allow-partial", action="store_true",
                        help="evaluate even if labelling is not finished or fewer than 40 posts are other "
                             "(preliminary)")
    args = parser.parse_args()

    files = [(args.labels, args.key)]
    if Path(args.topup_key).exists():
        files.append((args.topup_labels, args.topup_key))
    labels: Dict[int, Dict] = {}
    key_rows: List[Dict[str, str]] = []
    blocking: List[str] = []
    for labels_file, key_file in files:
        found, problems = read_labels(labels_file)
        rows = read_key(key_file)
        blocking += [msg for column, msg in problems if column in ("sample_id", "topic")]
        blocking += [f"sample_id {k['sample_id']} of {key_file} is missing in {labels_file}"
                     for k in rows if int(k["sample_id"]) not in found]
        for column, msg in problems:
            if column not in ("sample_id", "topic"):
                print(f"warning: {msg}")
        clash = set(found) & set(labels)
        if clash:
            blocking.append(f"sample_id {min(clash)} is in two labelled files")
        labels.update(found)
        key_rows += rows
    if blocking:
        print("Fix the labelled file first:\n  " + "\n  ".join(blocking[:30]))
        return 2
    labelled = sum(labels[int(k["sample_id"])]["topic"] is not None for k in key_rows)
    if labelled == 0:
        print(f"No topic labels yet in {args.labels}: nothing to evaluate.")
        return 2
    partial = labelled < len(key_rows)
    if partial and not args.allow_partial:
        print(f"Only {labelled} of {len(key_rows)} posts have a topic label. Finish labelling, "
              "or run with --allow-partial for preliminary numbers.")
        return 2

    uris = [k["uri"] for k in key_rows]
    posts = join_posts(labels, key_rows, read_scores(args.scores, uris), read_unrelated(args.posts, uris))
    result = evaluation(posts)
    few_other = result["other_with_score"] < MIN_OTHER
    topped_up = len(files) > 1
    if few_other and not topped_up and not partial and not args.allow_partial:
        print(f"Only {result['other_with_score']} posts with text are labelled other; the protocol "
              f"(docs/topic_filter.md, section 2) labels 100 more posts before choosing (at least {MIN_OTHER} "
              "needed). Draw them:  python scripts/make_label_sample.py --top-up  then fill the column topic "
              "in data/processed/labels/bsky_label_sample_topup.csv and run this again. "
              "--allow-partial shows preliminary numbers now.")
        return 2
    final = result["final"]
    flagged = count_flagged(args.scores, final["variant"], final["threshold"]) if final else None
    result.update({"partial": partial, "few_other": few_other, "topped_up": topped_up,
                   "flagged_in_period": flagged, "files": [{"labels": lf, "key": kf} for lf, kf in files]})
    text = report(result, " + ".join(lf for lf, _ in files), flagged)
    if few_other and topped_up:
        text = (f"note: fewer than {MIN_OTHER} posts labelled other also after the top-up; the protocol "
                "chooses the threshold anyway\n" + text)
    if partial or (few_other and not topped_up):
        text = ("PRELIMINARY: " + ("labelling not finished" if partial else
                                   f"fewer than {MIN_OTHER} posts labelled other, no top-up yet") + "\n" + text)
    print(text)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "topic_filter_eval.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (out / "topic_filter_eval.txt").write_text(text + "\n", encoding="utf-8")
    print(f"\nwritten: {out / 'topic_filter_eval.json'}, {out / 'topic_filter_eval.txt'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
