"""Weighted metrics on the labelled sample (seismic_attention.evaluation) and the bot filter evaluation
(scripts/eval_bot_filter.py, test BOT-E-01). Pure Python, no Spark session."""
import csv
import io
from collections import Counter

import pytest

from eval_bot_filter import evaluation, join_posts, per_cell, per_rule, rows_for
from seismic_attention.evaluation import (METRICS, Row, bootstrap, confusion, evaluate, percentile, read_labels,
                                          scores)

HEADER = ["sample_id", "date_utc", "langs", "text", "author_post_1", "author_post_2", "link", "author", "topic",
          "note"]


def write_sample(path, rows, delimiter, encoding):
    buf = io.StringIO()
    writer = csv.writer(buf, delimiter=delimiter, lineterminator="\r\n")
    writer.writerow(HEADER)
    writer.writerows(rows)
    path.write_bytes(buf.getvalue().encode(encoding, errors="replace"))  # as Excel: "?" for other scripts


def sample_row(sample_id, author="", topic="", note=""):
    return [str(sample_id), "2025-12-08 14:15", "ja", "揺れた; 大きい", "", "", "https://bsky.app/x", author, topic,
            note]


def test_read_labels_from_excel_utf8(tmp_path):
    path = tmp_path / "sample.csv"
    write_sample(path, [sample_row(1, " Bot ", "EVENT"), sample_row(2, "human", "general", "felt it"),
                        sample_row(3)], ";", "utf-8-sig")
    labels, problems = read_labels(path)

    assert problems == []
    assert labels[1] == {"author": "bot", "topic": "event", "note": ""}
    assert labels[2] == {"author": "human", "topic": "general", "note": "felt it"}
    assert labels[3] == {"author": None, "topic": None, "note": ""}  # not labelled yet


def test_read_labels_with_comma_windows_1250_and_problems(tmp_path):
    path = tmp_path / "sample.csv"
    write_sample(path, [sample_row(1, "bots", "other", "zła etykieta; sprawdzić"), sample_row(1, "human"),
                        sample_row("x", "human"), sample_row(2, "org", "eventt")], ",", "cp1250")
    labels, problems = read_labels(path)

    assert labels[1] == {"author": None, "topic": "other", "note": "zła etykieta; sprawdzić"}
    assert labels[2] == {"author": "org", "topic": None, "note": ""}
    assert [column for column, _ in problems] == ["author", "sample_id", "sample_id", "topic"]


def test_confusion_and_weighted_scores():
    rows = [Row("a", 10.0, True, True), Row("a", 10.0, False, True), Row("b", 1.0, True, False),
            Row("b", 1.0, False, False)]
    assert confusion(rows) == {"tp": 10, "fp": 10, "fn": 1, "tn": 1}
    assert confusion(rows, weighted=False) == {"tp": 1, "fp": 1, "fn": 1, "tn": 1}
    result = scores(confusion(rows))
    assert result["precision"] == pytest.approx(0.5)
    assert result["recall"] == pytest.approx(10 / 11)
    assert result["f1"] == pytest.approx(20 / 31)


def test_scores_without_a_denominator():
    assert scores({"tp": 0, "fp": 0, "fn": 3, "tn": 1}) == {"precision": None, "recall": 0.0, "f1": None}
    assert scores({"tp": 0, "fp": 2, "fn": 3, "tn": 1})["f1"] == 0.0


def test_percentile_is_linear_between_order_statistics():
    values = [4, 1, 3, 2]
    assert [percentile(values, q) for q in (0, 25, 50, 100)] == [1, 1.75, 2.5, 4]
    assert percentile([7], 97.5) == 7


def test_bootstrap_draws_within_cells_and_is_reproducible():
    rows = [Row("a", 1.0, i % 2 == 0, True) for i in range(3)] + [Row("b", 2.0, i < 2, i < 3) for i in range(5)]
    sizes = bootstrap(rows, lambda s: Counter(r.cell for r in s), resamples=50, seed=1)
    assert all(size == {"a": 3, "b": 5} for size in sizes)
    assert bootstrap(rows, tuple, resamples=5, seed=7) == bootstrap(rows, tuple, resamples=5, seed=7)
    assert bootstrap(rows, tuple, resamples=5, seed=7) != bootstrap(rows, tuple, resamples=5, seed=8)


def test_evaluate_gives_intervals_around_the_value():
    rows = ([Row("a", 5.0, i < 6, i < 5) for i in range(10)]
            + [Row("b", 1.0, i < 2, i in (0, 5)) for i in range(10)])
    result = evaluate(rows, resamples=300, seed=3)
    for name in METRICS:
        assert result[name]["low"] <= result[name]["value"] <= result[name]["high"]

    perfect = evaluate([Row("a", 2.0, True, True), Row("a", 2.0, False, False)], resamples=100)
    assert (perfect["precision"]["value"], perfect["precision"]["low"], perfect["precision"]["high"]) == (1, 1, 1)
    assert 0 < perfect["precision"]["undefined"] < 100  # resamples without a flagged post


def bot_eval_posts():
    key = [
        {"sample_id": "1", "uri": "u1", "did": "d_bot", "cell": "c1", "weight": "10", "half": "A"},
        {"sample_id": "2", "uri": "u2", "did": "d_human", "cell": "c1", "weight": "10", "half": "B"},
        {"sample_id": "3", "uri": "u3", "did": "d_org", "cell": "c2", "weight": "5", "half": "A"},
        {"sample_id": "4", "uri": "u4", "did": "d_human", "cell": "c2", "weight": "5", "half": "B"},
        {"sample_id": "5", "uri": "u5", "did": "d_bot", "cell": "c2", "weight": "5", "half": "A"},
    ]
    labels = {1: {"author": "bot"}, 2: {"author": "human"}, 3: {"author": "org"}, 4: {"author": "unsure"},
              5: {"author": None}}
    authors = {"d_bot": {"did": "d_bot", "is_bot": True, "bot_rules": "volume+template"},
               "d_human": {"did": "d_human", "is_bot": False, "bot_rules": None}}  # d_org is not in the table
    has_text = {"u1": False, "u2": True, "u3": True, "u4": True, "u5": True}
    return join_posts(labels, key, authors, has_text)


def test_bot_eval_classes_and_unsure():
    posts = bot_eval_posts()
    assert [p["is_bot"] for p in posts] == [True, False, False, False, True]  # missing author: a person
    assert [(r.actual, r.predicted) for r in rows_for(posts)] == [(True, True), (False, False), (True, False)]
    assert [r.actual for r in rows_for(posts, unsure_as=True)] == [True, False, True, True]
    assert [r.actual for r in rows_for(posts, unsure_as=False)] == [True, False, True, False]
    assert [r.actual for r in rows_for(posts, only=["org"])] == [True]


def test_bot_eval_tables():
    posts = bot_eval_posts()
    rules = per_rule(posts)
    assert rules["volume"] == rules["template"] == {"human": 0, "org": 0, "bot": 1, "unsure": 0}
    assert rules["empty_feed"] == {"human": 0, "org": 0, "bot": 0, "unsure": 0}
    assert rules["not flagged"] == {"human": 1, "org": 1, "bot": 0, "unsure": 1}
    cells = {row["cell"]: row for row in per_cell(posts)}
    assert (cells["c1"]["drawn"], cells["c1"]["labelled"], cells["c1"]["tp"], cells["c1"]["tn"]) == (2, 2, 1, 1)
    assert (cells["c2"]["drawn"], cells["c2"]["labelled"], cells["c2"]["flagged"], cells["c2"]["fn"]) == (3, 2, 0, 1)


def test_bot_eval_result():
    result = evaluation(bot_eval_posts(), resamples=50)
    assert (result["labelled"], result["authors_missing_in_table"]) == (4, 1)
    assert result["main"]["precision"]["value"] == 1.0
    assert result["main"]["recall"]["value"] == pytest.approx(10 / 15)  # bot weight 10, org weight 5
    assert result["expected"]["met"] is False
    assert result["unsure_as_positive"]["recall"]["value"] == pytest.approx(10 / 20)
    assert (result["recall_bot_only"]["value"], result["recall_org_only"]["value"]) == (1.0, 0.0)
    assert result["without_text"] == {"posts": 1, "labels": {"human": 0, "org": 0, "bot": 1, "unsure": 0},
                                      "labels_flagged": {"human": 0, "org": 0, "bot": 1, "unsure": 0}}
