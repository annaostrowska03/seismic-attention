"""Evaluation of the bot filter on the hand-labelled sample (test BOT-E-01, docs/bot_filter.md section 4).

Positive class: author label bot or org; negative: human; unsure is left out (and counted both ways
as a check). The prediction is is_bot of the post's author in the author table built on all posts of
the period. Precision, recall and F1 are weighted with the cell weights of the sample, with 95%
intervals from 2,000 bootstrap resamples within the cells. Nothing here changes a threshold.

Inputs (data/processed, not in Git; the label files are only read):
    labels/bsky_label_sample.csv   the labelled sample (column author)
    labels/bsky_label_key.csv      uri, did, cell and weight of every sample_id
    bsky/authors                   local copy of the author table (docs/bot_filter.md, section 6)
    curated/posts                  the posts, for has_text
Outputs: data/processed/eval/bot_filter_eval.json and bot_filter_eval.txt (the printed report).

Usage (repository root, host Python with pyarrow):
    python scripts/eval_bot_filter.py
    python scripts/eval_bot_filter.py --allow-partial    # preliminary numbers before labelling ends
"""
import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Dict, Iterable, List, Optional

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from seismic_attention.bot_filter.rules import RULES  # noqa: E402
from seismic_attention.evaluation import (ALLOWED, BOOTSTRAP_RESAMPLES, BOOTSTRAP_SEED, METRICS,  # noqa: E402
                                          Row, evaluate, read_labels)

PROCESSED = ROOT / "data" / "processed"
LABELS_FILE = PROCESSED / "labels" / "bsky_label_sample.csv"
KEY_FILE = PROCESSED / "labels" / "bsky_label_key.csv"
AUTHORS_DIR = PROCESSED / "bsky" / "authors"
POSTS_DIR = PROCESSED / "curated" / "posts"
OUT_DIR = PROCESSED / "eval"

POSITIVE = ("bot", "org")
EXPECTED = {"precision": 0.90, "recall": 0.80}
LABELS = ALLOWED["author"]


def read_key(path) -> List[Dict[str, str]]:
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def read_authors(path, dids: Iterable[str]) -> Dict[str, Dict[str, object]]:
    """did -> {is_bot, bot_rules} for the given authors."""
    import pyarrow.dataset as ds
    table = ds.dataset(str(path), format="parquet").to_table(
        columns=["did", "is_bot", "bot_rules"], filter=ds.field("did").isin(sorted(set(dids))))
    return {r["did"]: r for r in table.to_pylist()}


def read_has_text(path, uris: Iterable[str]) -> Dict[str, bool]:
    """uri -> has_text: the text has a character that is not whitespace (as has_text in rules.py)."""
    import pyarrow.dataset as ds
    table = ds.dataset(str(path), format="parquet").to_table(
        columns=["uri", "text"], filter=ds.field("uri").isin(sorted(set(uris))) & (ds.field("in_period") == True))  # noqa: E712
    return {r["uri"]: bool(r["text"] and r["text"].strip()) for r in table.to_pylist()}


def join_posts(labels, key_rows, authors, has_text) -> List[Dict[str, object]]:
    """One dict per sampled post: design (cell, weight, half), label and the filter's verdict.

    An author missing from the table counts as a person, as in rules.label_posts.
    """
    posts = []
    for k in key_rows:
        sample_id = int(k["sample_id"])
        author = authors.get(k["did"]) or {}
        posts.append({
            "sample_id": sample_id,
            "cell": k["cell"],
            "weight": float(k["weight"]),
            "half": k["half"],
            "label": (labels.get(sample_id) or {}).get("author"),
            "is_bot": bool(author.get("is_bot")),
            "bot_rules": author.get("bot_rules") or "",
            "in_table": bool(author),
            "has_text": has_text.get(k["uri"]),
        })
    return posts


def rows_for(posts, unsure_as: Optional[bool] = None, only: Optional[Iterable[str]] = None) -> List[Row]:
    """Rows for evaluate(): labelled posts; unsure left out (unsure_as=None) or counted as unsure_as."""
    only = set(only) if only is not None else None
    rows = []
    for p in posts:
        label = p["label"]
        if label is None or (only is not None and label not in only):
            continue
        if label == "unsure":
            if unsure_as is None:
                continue
            actual = unsure_as
        else:
            actual = label in POSITIVE
        rows.append(Row(p["cell"], p["weight"], actual, p["is_bot"]))
    return rows


def label_counts(posts) -> Dict[str, int]:
    counts = Counter(p["label"] for p in posts if p["label"] is not None)
    return {label: counts.get(label, 0) for label in LABELS}


def per_cell(posts) -> List[Dict[str, object]]:
    """Unweighted counts per cell (unsure left out of tp/fp/fn/tn)."""
    table = []
    for cell in sorted({p["cell"] for p in posts}):
        in_cell = [p for p in posts if p["cell"] == cell]
        rows = rows_for(in_cell)
        table.append({
            "cell": cell,
            "weight": in_cell[0]["weight"],
            "drawn": len(in_cell),
            "labelled": sum(p["label"] is not None for p in in_cell),
            "labels": label_counts(in_cell),
            "flagged": sum(p["is_bot"] for p in in_cell if p["label"] is not None),
            "tp": sum(r.actual and r.predicted for r in rows),
            "fp": sum(not r.actual and r.predicted for r in rows),
            "fn": sum(r.actual and not r.predicted for r in rows),
            "tn": sum(not r.actual and not r.predicted for r in rows),
        })
    return table


def per_rule(posts) -> Dict[str, Dict[str, int]]:
    """Labels of the posts caught by each rule (a post can count under several rules)."""
    out = {rule: label_counts([p for p in posts if rule in p["bot_rules"].split("+")]) for rule in RULES}
    out["not flagged"] = label_counts([p for p in posts if not p["is_bot"]])
    return out


def without_text(posts) -> Dict[str, object]:
    empty = [p for p in posts if p["has_text"] is False]
    return {
        "posts": len(empty),
        "labels": label_counts(empty),
        "labels_flagged": label_counts([p for p in empty if p["is_bot"]]),
    }


def evaluation(posts, resamples: int = BOOTSTRAP_RESAMPLES, seed: int = BOOTSTRAP_SEED) -> Dict[str, object]:
    """Everything the report shows, as one dict (also written as JSON)."""
    main_result = evaluate(rows_for(posts), resamples, seed)
    met = {m: main_result[m]["value"] is not None and main_result[m]["value"] >= EXPECTED[m] for m in EXPECTED}
    return {
        "posts": len(posts),
        "labelled": sum(p["label"] is not None for p in posts),
        "labels": label_counts(posts),
        "authors_missing_in_table": sum(not p["in_table"] for p in posts),
        "positive_class": list(POSITIVE),
        "bootstrap": {"resamples": resamples, "seed": seed, "within": "cells"},
        "main": main_result,
        "expected": {"thresholds": EXPECTED, "met": all(met.values()), "per_metric": met},
        "unsure_as_positive": evaluate(rows_for(posts, unsure_as=True), resamples, seed),
        "unsure_as_negative": evaluate(rows_for(posts, unsure_as=False), resamples, seed),
        "recall_bot_only": evaluate(rows_for(posts, only=["bot"]), resamples, seed)["recall"],
        "recall_org_only": evaluate(rows_for(posts, only=["org"]), resamples, seed)["recall"],
        "per_cell": per_cell(posts),
        "per_rule": per_rule(posts),
        "without_text": without_text(posts),
    }


def fmt(value) -> str:
    return "-" if value is None else f"{value:.3f}"


def metric_line(name, m) -> str:
    return f"  {name:<10} {fmt(m['value'])}  [{fmt(m['low'])}, {fmt(m['high'])}]" + (
        f"  ({m['undefined']} resamples undefined)" if m["undefined"] else "")


def report(result, labels_file) -> str:
    main_result = result["main"]
    c = main_result["counts"]
    lines = [
        "Bot filter evaluation (BOT-E-01, docs/bot_filter.md section 4)",
        f"labels: {labels_file}",
        f"sampled posts: {result['posts']}, labelled: {result['labelled']}, "
        + ", ".join(f"{k}: {v}" for k, v in result["labels"].items()),
        f"positive class: {' or '.join(result['positive_class'])}; unsure left out; "
        f"posts used: {main_result['n']}",
        f"authors missing in the author table: {result['authors_missing_in_table']}",
        "",
        "weighted (cell weights), 95% bootstrap interval "
        f"({result['bootstrap']['resamples']} resamples within cells, seed {result['bootstrap']['seed']}):",
    ]
    lines += [metric_line(m, main_result[m]) for m in METRICS]
    lines.append(f"  unweighted counts: tp {c['tp']:.0f}, fp {c['fp']:.0f}, fn {c['fn']:.0f}, tn {c['tn']:.0f}")
    expected = result["expected"]
    lines += [
        "",
        "expected: weighted precision >= {precision:.2f} and weighted recall >= {recall:.2f} -> ".format(
            **expected["thresholds"]) + ("MET" if expected["met"] else "NOT MET"),
        "",
        "check, unsure counted as positive:",
    ]
    lines += [metric_line(m, result["unsure_as_positive"][m]) for m in METRICS]
    lines.append("check, unsure counted as negative:")
    lines += [metric_line(m, result["unsure_as_negative"][m]) for m in METRICS]
    lines += [
        "",
        "reported only (no decision):",
        metric_line("recall bot", result["recall_bot_only"]),
        metric_line("recall org", result["recall_org_only"]),
        "",
        "per cell (unweighted; tp/fp/fn/tn without unsure):",
        f"  {'cell':<26} {'weight':>8} {'labelled':>8}  " + " ".join(f"{k:>6}" for k in LABELS)
        + f" {'flagged':>7}   tp   fp   fn   tn",
    ]
    for row in result["per_cell"]:
        lines.append(
            f"  {row['cell']:<26} {row['weight']:>8.1f} {row['labelled']:>5}/{row['drawn']:<2}  "
            + " ".join(f"{row['labels'][k]:>6}" for k in LABELS)
            + f" {row['flagged']:>7} {row['tp']:>4} {row['fp']:>4} {row['fn']:>4} {row['tn']:>4}")
    lines += ["", "labels of the posts caught by each rule (unweighted):",
              f"  {'rule':<12} " + " ".join(f"{k:>6}" for k in LABELS)]
    for rule, counts in result["per_rule"].items():
        lines.append(f"  {rule:<12} " + " ".join(f"{counts[k]:>6}" for k in LABELS))
    w = result["without_text"]
    lines += [
        "",
        f"posts without text (has_text = false): {w['posts']}",
        "  labels:          " + ", ".join(f"{k} {v}" for k, v in w["labels"].items()),
        "  labels, flagged: " + ", ".join(f"{k} {v}" for k, v in w["labels_flagged"].items()),
    ]
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--labels", default=str(LABELS_FILE))
    parser.add_argument("--key", default=str(KEY_FILE))
    parser.add_argument("--authors", default=str(AUTHORS_DIR))
    parser.add_argument("--posts", default=str(POSTS_DIR))
    parser.add_argument("--out", default=str(OUT_DIR))
    parser.add_argument("--allow-partial", action="store_true",
                        help="evaluate even if some posts have no author label yet (preliminary)")
    args = parser.parse_args()

    labels, problems = read_labels(args.labels)
    key_rows = read_key(args.key)
    blocking = [msg for column, msg in problems if column in ("sample_id", "author")]
    blocking += [f"sample_id {k['sample_id']} of the key is missing in the labelled file"
                 for k in key_rows if int(k["sample_id"]) not in labels]
    for column, msg in problems:
        if column not in ("sample_id", "author"):
            print(f"warning: {msg}")
    if blocking:
        print("Fix the labelled file first:\n  " + "\n  ".join(blocking[:30]))
        return 2
    labelled = sum(labels[int(k["sample_id"])]["author"] is not None for k in key_rows)
    if labelled == 0:
        print(f"No author labels yet in {args.labels}: nothing to evaluate.")
        return 2
    if labelled < len(key_rows) and not args.allow_partial:
        print(f"Only {labelled} of {len(key_rows)} posts have an author label. Finish labelling, "
              "or run with --allow-partial for preliminary numbers.")
        return 2

    authors = read_authors(args.authors, [k["did"] for k in key_rows])
    has_text = read_has_text(args.posts, [k["uri"] for k in key_rows])
    posts = join_posts(labels, key_rows, authors, has_text)
    result = evaluation(posts)
    result["partial"] = labelled < len(key_rows)
    text = report(result, args.labels)
    if result["partial"]:
        text = "PRELIMINARY: labelling not finished\n" + text
    print(text)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "bot_filter_eval.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (out / "bot_filter_eval.txt").write_text(text + "\n", encoding="utf-8")
    print(f"\nwritten: {out / 'bot_filter_eval.json'}, {out / 'bot_filter_eval.txt'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
