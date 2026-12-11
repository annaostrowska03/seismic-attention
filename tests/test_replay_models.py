"""Placeholder models, metrics, test-then-train with delayed labels, registry and the JSON lines sink."""
import json
import math
import random
from datetime import datetime, timedelta

import pytest

from seismic_attention.replay.models import (FEATURES, BatchLogistic, OnlineLogistic, auc, load_model,
                                             model_input, prequential, scores)
from seismic_attention.replay.registry import Registry
from seismic_attention.replay.serving import PREDICTION_FIELDS, JsonlSink


def true_score(x):
    return -6 + 0.8 * x["mag"] + 1.2 * x["log_place"]


def synthetic(n, seed=7):
    """Coverage more likely with more place-name posts and a higher magnitude (true_score)."""
    rng = random.Random(seed)
    xs, ys = [], []
    for _ in range(n):
        row = {"mag": rng.uniform(4.5, 7.5), "t15_posts": rng.randint(0, 300), "t15_lift": rng.uniform(0, 20),
               "t15_posts_place": rng.randint(0, 40), "t0_posts_60m": rng.randint(0, 50),
               "t15_concurrent_quakes": rng.randint(0, 3)}
        x = model_input(row)
        xs.append(x)
        ys.append(int(rng.random() < 1 / (1 + math.exp(-true_score(x)))))
    return xs, ys


def best_auc(xs, ys):
    """AUC of the true model: no model can do better on average."""
    return auc([true_score(x) for x in xs], ys)


def test_model_input():
    x = model_input({"mag": 6.1, "t15_posts": 9, "t15_lift": None, "t15_posts_place": 0, "t0_posts_60m": 3,
                     "t15_concurrent_quakes": 25})
    assert set(x) == set(FEATURES)
    assert x["log_posts"] == pytest.approx(math.log(10)) and x["log_lift"] == 0.0
    assert x["concurrent"] == 10.0  # capped


def test_metrics():
    assert auc([0.1, 0.4, 0.35, 0.8], [0, 0, 1, 1]) == pytest.approx(0.75)
    assert auc([0.5, 0.5], [0, 1]) == pytest.approx(0.5)  # ties count half
    assert auc([0.2, 0.3], [1, 1]) is None
    s = scores([0.9, 0.2], [1, 0])
    assert s["n"] == 2 and s["accuracy"] == 1.0 and s["brier"] == pytest.approx(0.025)
    assert s["log_loss"] == pytest.approx(round(-(math.log(0.9) + math.log(0.8)) / 2, 4))


def test_batch_model_learns_and_round_trips():
    xs, ys = synthetic(3000)
    model = BatchLogistic().fit(xs[:2000], ys[:2000])
    held_out = auc([model.predict_proba(x) for x in xs[2000:]], ys[2000:])
    assert held_out > best_auc(xs[2000:], ys[2000:]) - 0.02
    assert model.weights["log_place"] > 0 and model.weights["mag"] > 0
    again = load_model(json.loads(json.dumps(model.to_dict())))
    assert [again.predict_proba(x) for x in xs[:20]] == [model.predict_proba(x) for x in xs[:20]]


def test_online_model_learns_and_round_trips():
    xs, ys = synthetic(3000, seed=3)
    model = OnlineLogistic()
    before = model.predict_proba_one(xs[0])
    assert before == 0.5
    for x, y in zip(xs[:2000], ys[:2000]):
        model.learn_one(x, y)
    assert auc([model.predict_proba_one(x) for x in xs[2000:]], ys[2000:]) > best_auc(xs[2000:], ys[2000:]) - 0.02
    again = load_model(json.loads(json.dumps(model.to_dict())))
    assert again.n == 2000
    assert again.predict_proba_one(xs[5]) == model.predict_proba_one(xs[5])


class Recorder:
    """Records what an online model saw, in order."""

    def __init__(self):
        self.calls = []
        self.n = 0

    def predict_proba_one(self, x):
        self.calls.append(("predict", x["id"], self.n))
        return 0.5

    def learn_one(self, x, y):
        self.n += 1
        self.calls.append(("learn", x["id"], y))


def test_prequential_uses_labels_only_after_they_arrive():
    t = datetime(2025, 12, 1)
    quake = lambda qid, minutes, y: (qid, t + timedelta(minutes=minutes + 15), {"id": qid}, y,  # noqa: E731
                                     t + timedelta(minutes=minutes + 48 * 60))
    quakes = [quake("a", 0, 1), quake("b", 60, 0), quake("c", 48 * 60 - 15, 1), quake("d", 50 * 60, None),
              quake("e", 4 * 24 * 60, 1)]
    model = Recorder()
    predictions, pending = prequential(quakes, model, until=t + timedelta(days=3))
    # a and b are learnt 48 h later; c is predicted exactly when a's label arrives: the label comes first
    assert model.calls == [("predict", "a", 0), ("predict", "b", 0), ("learn", "a", 1), ("predict", "c", 1),
                           ("learn", "b", 0), ("predict", "d", 2)]
    assert [p[0] for p in predictions] == ["a", "b", "c", "d"]  # e is after `until`
    assert pending == ["c"]  # labelled, but known only after `until`; d has no label


def test_registry_versions_and_valid_from(tmp_path):
    registry = Registry(tmp_path / "registry")
    assert registry.latest("batch") is None
    v1 = registry.register("batch", {"kind": "x", "w": 1}, "2025-12-05T00:00:00Z", {"n_train": 10})
    v2 = registry.register("batch", {"kind": "x", "w": 2}, "2025-12-06T00:00:00Z", {"n_train": 12})
    assert (v1, v2) == (1, 2)
    assert registry.latest("batch")["version"] == 2
    assert registry.latest("batch", at="2025-12-05T23:59:00Z")["version"] == 1  # not used before valid_from
    assert registry.latest("batch", at="2025-12-04T12:00:00Z") is None
    assert registry.load("batch", 2)["model"] == {"kind": "x", "w": 2}
    assert [r["info"]["n_train"] for r in registry.versions("batch")] == [10, 12]
    with pytest.raises(FileNotFoundError):
        registry.load("batch", 3)


def test_jsonl_sink(tmp_path):
    sink = JsonlSink(tmp_path / "out" / "predictions.jsonl")
    row = {f: None for f in PREDICTION_FIELDS}
    row.update(id="q1", t0=datetime(2025, 12, 8, 14, 15, 9, 520000), p_online=0.7)
    sink.write([row])
    sink.write([])
    lines = (tmp_path / "out" / "predictions.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["t0"] == "2025-12-08T14:15:09.520000Z"
