"""Threshold of the topic filter on the labelled sample (scripts/eval_topic_filter.py, test TOP-E-01,
docs/topic_filter.md section 2). Pure Python, made-up posts: no label file is read here."""
import random

import pytest

from eval_topic_filter import (MIN_OTHER, VARIANTS, best_threshold, choose, evaluation, held_out, join_posts, report,
                               rows_at, usable, weights)


def post(score, label, weight=1.0, cell="c", half="A", mean=None, unrelated=False, sample_id=0):
    return {"sample_id": sample_id, "cell": cell, "weight": weight, "half": half, "label": label,
            "has_text": score is not None, "in_scores": True, "score_max": score,
            "score_mean": score if mean is None and score is not None else mean, "unrelated": unrelated}


def test_weights_come_from_the_cell_size_and_all_drawn_posts():
    first = [{"cell": "a", "cell_posts": "1000"}] * 4 + [{"cell": "b", "cell_posts": "30"}] * 2
    assert weights(first) == {"a": 250.0, "b": 15.0}  # = the weight column of the key
    top_up = [{"cell": "a", "cell_posts": "1000"}] * 4
    assert weights(first + top_up) == {"a": 125.0, "b": 15.0}  # the topped-up cell: twice as many drawn
    with pytest.raises(ValueError):
        weights(first + [{"cell": "a", "cell_posts": "999"}])


def test_join_posts_takes_labels_scores_and_exclusion_terms():
    key = [{"sample_id": "1", "uri": "u1", "cell": "a", "cell_posts": "10", "half": "A"},
           {"sample_id": "2", "uri": "u2", "cell": "a", "cell_posts": "10", "half": "B"}]
    labels = {1: {"topic": "other"}, 2: {"topic": None}}
    scores = {"u1": {"has_text": True, "score_max": -0.1, "score_mean": 0.01}}
    posts = join_posts(labels, key, scores, {"u1": True})
    assert posts[0] == {"sample_id": 1, "cell": "a", "weight": 5.0, "half": "A", "label": "other", "has_text": True,
                        "in_scores": True, "score_max": -0.1, "score_mean": 0.01, "unrelated": True}
    # not in the scores file: no score, so no text; not labelled yet
    assert (posts[1]["label"], posts[1]["in_scores"], posts[1]["score_max"], posts[1]["unrelated"]) == (
        None, False, None, False)


def test_usable_leaves_out_unsure_unlabelled_and_posts_without_text():
    posts = [post(-0.1, "other"), post(0.1, "event", half="B"), post(0.2, "general"), post(0.0, "unsure"),
             post(0.0, None), post(None, "other")]
    assert [p["label"] for p in usable(posts)] == ["other", "event", "general"]
    assert [p["label"] for p in usable(posts, "B")] == ["event"]


def test_best_threshold_maximises_weighted_f1_at_a_midpoint():
    posts = [post(-0.3, "other"), post(-0.2, "other"), post(-0.15, "event"), post(-0.1, "other"),
             post(0.0, "general"), post(0.1, "event"), post(0.2, "event")]
    best = best_threshold(posts, "score_max")
    # flagged below -0.05: three "other" and one "event": F1 = 6 / 7
    assert best["threshold"] == pytest.approx(-0.05) and best["f1"] == pytest.approx(6 / 7)
    rows = rows_at(posts, "score_max", best["threshold"])
    assert sum(r.predicted for r in rows) == 4 and sum(r.actual and r.predicted for r in rows) == 3

    # the weights count: a heavy "event" post at -0.15 moves the threshold below it
    posts[2] = post(-0.15, "event", weight=5.0)
    best = best_threshold(posts, "score_max")
    assert best["threshold"] == pytest.approx(-0.175) and best["f1"] == pytest.approx(0.8)


def test_best_threshold_ties_and_edge_cases():
    # F1 2/3 when only the lowest post is flagged and when three posts are: the lower threshold wins
    tie = [post(-0.3, "other"), post(-0.2, "event", weight=2.0), post(-0.1, "other")]
    assert best_threshold(tie, "score_max")["threshold"] == pytest.approx(-0.25)
    # every post "other": the best threshold flags them all (just above the highest score)
    assert best_threshold([post(0.1, "other"), post(0.2, "other")], "score_max")["threshold"] > 0.2
    assert best_threshold([post(0.1, "event")], "score_max") is None  # no positive post: nothing to choose


def test_choose_keeps_the_better_score_and_score_max_on_a_tie():
    # score_mean separates the classes, score_max does not
    posts = [post(0.1, "other", mean=-0.2), post(-0.1, "other", mean=-0.1), post(0.0, "event", mean=0.1),
             post(-0.2, "event", mean=0.2)]
    chosen = choose(posts)
    assert chosen["variant"] == "score_mean" and chosen["f1"] == pytest.approx(1.0)
    assert set(chosen["variants"]) == set(VARIANTS) and chosen["posts"] == 4
    same = [post(-0.1, "other"), post(0.1, "event")]  # score_mean = score_max
    assert choose(same)["variant"] == "score_max"
    assert choose([post(0.1, "event")]) is None


def made_up_sample(n_per_cell=50, seed=3, other_share=0.25):
    """Two cells, halves A and B, a few unsure and posts without text; "other" has lower scores."""
    rng = random.Random(seed)
    posts = []
    for cell, weight in (("<10 | quake_tsunami", 40.0), ("1000+ | rest", 900.0)):
        for i in range(n_per_cell):
            label = rng.choices(["other", "event", "general", "unsure"],
                                [other_share, 0.5, 0.25 - other_share / 2, 0.05])[0]
            score = None if rng.random() < 0.05 else rng.gauss(-0.05 if label == "other" else 0.03, 0.03)
            posts.append(post(score, label, weight=weight, cell=cell, half="A" if i < n_per_cell / 2 else "B",
                              mean=None if score is None else score / 3 + rng.gauss(0, 0.01),
                              unrelated=rng.random() < (0.3 if label == "other" else 0.02), sample_id=len(posts)))
    return posts


def test_held_out_chooses_on_one_half_and_measures_on_the_other():
    posts = made_up_sample()
    r = held_out(posts, "A", "B", resamples=200, seed=1)
    assert r["chosen"] == choose(usable(posts, "A"))
    measured = r["measured"]
    assert measured["n"] == len(usable(posts, "B"))
    expected = rows_at(usable(posts, "B"), r["chosen"]["variant"], r["chosen"]["threshold"])
    assert measured["counts"]["tp"] == sum(x.actual and x.predicted for x in expected)
    assert measured["f1"]["low"] <= measured["f1"]["value"] <= measured["f1"]["high"]

    no_other = [p for p in posts if not (p["half"] == "A" and p["label"] == "other")]
    assert held_out(no_other, "A", "B", resamples=50)["problem"] == "no post labelled other in half A"


def test_evaluation_and_report():
    posts = made_up_sample()
    result = evaluation(posts, resamples=200, seed=1)

    used = usable(posts)
    assert result["used"] == len(used) and result["posts"] == len(posts)
    assert result["used_per_half"]["A"] + result["used_per_half"]["B"] == len(used)
    assert result["other_with_score"] == sum(p["label"] == "other" for p in used)
    assert result["min_other"] == MIN_OTHER == 40  # protocol: fewer posts labelled other -> 100 more first
    assert result["without_text"]["posts"] == sum(p["score_max"] is None for p in posts) > 0
    assert result["final"] == choose(used)
    # expected quality = the mean of the two held-out results
    f1s = [result[d]["measured"]["f1"]["value"] for d in ("a_to_b", "b_to_a")]
    assert result["expected"]["f1"] == pytest.approx(sum(f1s) / 2)
    assert result["final_in_sample"]["f1"] == pytest.approx(result["final"]["f1"])
    # made-up "other" posts have lower scores, so the held-out F1 is clearly above flagging at random
    assert result["expected"]["f1"] > 0.6
    assert sum(row["drawn"] for row in result["per_cell"]) == len(posts)
    assert sum(row["tp"] + row["fp"] + row["fn"] + row["tn"] for row in result["per_cell"]) == len(used)
    assert result["exclusion_terms"]["n"] == len(used)

    text = report(result, "made-up", {"posts": 1000, "with_text": 900, "without_text": 100, "flagged": 90})
    assert "choose on A, measure on B" in text and "choose on B, measure on A" in text
    assert "threshold to use" in text and "90 of 900 posts with text (10.0%)" in text

    empty = evaluation([post(0.1, "event", half=h) for h in "AB"], resamples=20)
    assert empty["final"] is None and empty["a_to_b"]["chosen"] is None
    assert "threshold to use: none" in report(empty, "made-up")
