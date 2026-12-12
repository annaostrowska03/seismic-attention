"""How the replay runs the models: metrics, test-then-train with delayed labels, the model registry (local
files; on HDFS see test_model_contract_spark.py), the LightGBM path and the JSON lines sink.
The models themselves are checked in test_model_contract*.py."""
import json
import math
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from seismic_attention.model import contract
from seismic_attention.replay.models import auc, predict_batch, prequential, scores, train_batch
from seismic_attention.replay.registry import LocalFiles, Registry
from seismic_attention.replay.serving import PREDICTION_FIELDS, JsonlSink


def test_metrics():
    assert auc([0.1, 0.4, 0.35, 0.8], [0, 0, 1, 1]) == pytest.approx(0.75)
    assert auc([0.5, 0.5], [0, 1]) == pytest.approx(0.5)  # ties count half
    assert auc([0.2, 0.3], [1, 1]) is None
    s = scores([0.9, 0.2], [1, 0])
    assert s["n"] == 2 and s["accuracy"] == 1.0 and s["brier"] == pytest.approx(0.025)
    assert s["log_loss"] == pytest.approx(round(-(math.log(0.9) + math.log(0.8)) / 2, 4))


class Recorder:
    """Records what an online model saw, in order (River interface)."""

    def __init__(self):
        self.calls = []
        self.n = 0

    def predict_proba_one(self, x):
        self.calls.append(("predict", x["id"], self.n))
        return {False: 0.5, True: 0.5}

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
    predictions, pending, learned = prequential(quakes, model, until=t + timedelta(days=3))
    # a and b are learnt 48 h later; c is predicted exactly when a's label arrives: the label comes first
    assert model.calls == [("predict", "a", 0), ("predict", "b", 0), ("learn", "a", True), ("predict", "c", 1),
                           ("learn", "b", False), ("predict", "d", 2)]
    assert [p[0] for p in predictions] == ["a", "b", "c", "d"]  # e is after `until`
    assert pending == ["c"]  # labelled, but known only after `until`; d has no label
    assert learned == 2


def test_batch_layer_learns_only_from_independent_earthquakes(monkeypatch):
    """scripts/spark_replay_batch.py: the online warm start predicts an aftershock but neither learns its label
    nor keeps it pending, and the batch model is trained without aftershocks (as in MS2 and the evaluation)."""
    import spark_replay_batch as batch_layer

    start = datetime(2025, 3, 1)
    rows = contract.without(contract.synthetic_rows(300, seed=3), label=False)
    for i, row in enumerate(rows):  # one earthquake every 2 h, from 25 days before the start
        row["t0"] = start - timedelta(days=25) + timedelta(hours=2 * i)
        row[batch_layer.AFTERSHOCK] = i % 4 == 0
    aftershocks = {r["id"] for r in rows if r[batch_layer.AFTERSHOCK]}
    before = [r for r in rows if r["t0"] + timedelta(minutes=15) < start]  # predicted before the start
    known = [r for r in before if r["t0"] + timedelta(hours=48) <= start]

    model, info, pending = batch_layer.warm_start(rows, start)
    assert info["predicted"] == len(before)  # aftershocks too
    assert info["learned"] == sum(1 for r in known if r["id"] not in aftershocks)
    assert info["aftershocks_not_learnt"] == sum(1 for r in before if r["id"] in aftershocks)
    assert set(pending) == {r["id"] for r in before if r not in known and r["id"] not in aftershocks}

    seen = {}

    def train(spark, train_rows, module=None):
        seen["train"] = train_rows
        return "spark_ml", None, {"columns": []}

    monkeypatch.setattr(batch_layer, "train_batch", train)
    monkeypatch.setattr(batch_layer, "predict_batch", lambda spark, fmt, model, columns, rs: {r["id"]: 0.5 for r in rs})
    _, _, info = batch_layer.train_new_batch(None, rows, start)
    assert [r["id"] for r in seen["train"]] == [r["id"] for r in known if r["id"] not in aftershocks]
    assert info["aftershocks_left_out"] == sum(1 for r in known if r["id"] in aftershocks)
    assert batch_layer.learnt_label(dict(rows[1], covered=None)) is None


def test_registry_versions_and_valid_from(tmp_path):
    registry = Registry(str(tmp_path / "models"), LocalFiles())
    assert registry.latest("online") is None and registry.versions("online") == []
    v1 = registry.register("online", {"w": 1}, "pickle", "2025-12-05T00:00:00Z", {"learned": 10})
    v2 = registry.register("online", {"w": 2}, "pickle", "2025-12-06T00:00:00Z", {"learned": 12})
    assert (v1, v2) == (1, 2)
    assert registry.latest("online")["version"] == 2
    assert registry.latest("online", at="2025-12-05T23:59:00Z")["version"] == 1  # not used before valid_from
    assert registry.latest("online", at="2025-12-04T12:00:00Z") is None
    assert registry.load(registry.latest("online")) == {"w": 2}
    assert [r["info"]["learned"] for r in registry.versions("online")] == [10, 12]
    # the record is written last and no temporary file is left
    assert sorted(p.name for p in (tmp_path / "models" / "online").iterdir()) == [
        "v0001.json", "v0001.pkl", "v0002.json", "v0002.pkl"]
    # another reader (the speed layer) sees a version as soon as its record exists
    assert Registry(str(tmp_path / "models")).latest("online")["version"] == 2
    with pytest.raises(ValueError):
        registry.register("online", {}, "csv", "2025-12-07T00:00:00Z")
    assert registry.clear() and registry.versions("online") == []


def lightgbm_stub():
    """A batch model in the LightGBM format (the alternative of batch_model.py), as Anna could write it."""
    import lightgbm

    def train_lightgbm(features, covered):
        params = {"objective": "binary", "num_leaves": 7, "learning_rate": 0.1, "verbose": -1, "seed": 1}
        return lightgbm.train(params, lightgbm.Dataset(features, covered), num_boost_round=40)

    return SimpleNamespace(FORMAT="lightgbm", INPUT_COLUMNS=["mag", "t15_posts", "t15_lift", "place_region"],
                           train_lightgbm=train_lightgbm)


def test_lightgbm_format_trains_predicts_and_round_trips(tmp_path):
    rows = contract.synthetic_rows(1500, seed=4)
    train, test = rows[:1000], contract.without(rows[1000:])
    fmt, model, info = train_batch(None, train, module=lightgbm_stub())
    assert fmt == "lightgbm" and info["columns"] == ["mag", "t15_posts", "t15_lift", "place_region"]
    ps = predict_batch(None, fmt, model, info["columns"], test)
    assert sorted(ps) == sorted(r["id"] for r in test) and all(0 <= p <= 1 for p in ps.values())
    assert auc([ps[r["id"]] for r in test], [int(r[contract.LABEL]) for r in rows[1000:]]) > 0.6
    registry = Registry(str(tmp_path / "models"), LocalFiles())
    version = registry.register("batch", model, fmt, "2025-12-05T00:00:00Z", info)
    again = registry.load(registry.latest("batch"))
    assert version == 1 and predict_batch(None, fmt, again, info["columns"], test) == pytest.approx(ps)


def test_forbidden_columns_are_refused():
    stub = SimpleNamespace(FORMAT="lightgbm", INPUT_COLUMNS=["mag", "eda_t60_posts"], train_lightgbm=None)
    with pytest.raises(ValueError, match="T0 \\+ 60"):
        train_batch(None, contract.synthetic_rows(10), module=stub)


def test_jsonl_sink(tmp_path):
    sink = JsonlSink(tmp_path / "out" / "predictions.jsonl")
    row = {f: None for f in PREDICTION_FIELDS}
    row.update(id="q1", t0=datetime(2025, 12, 8, 14, 15, 9, 520000), p_online=0.7)
    sink.write([row])
    sink.write([])
    lines = (tmp_path / "out" / "predictions.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["t0"] == "2025-12-08T14:15:09.520000Z"
