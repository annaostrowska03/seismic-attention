"""Small regression tests for the standalone online experiment (no Spark/HDFS)."""
import csv
import gzip
import json
import math
import pickle
from datetime import datetime, timedelta

import pytest

import experiment_online_models as exp
from seismic_attention.model import contract, online_model
from seismic_attention.model import evaluation as ev


def test_feature_stages_and_grid_boundaries():
    row = contract.synthetic_rows(1)[0]
    row.update(latitude=90.0, longitude=180.0, hour_utc=23, hour_local=0, weekday=6)
    feats = {name: exp.features(row, config) for name, config in exp.CONFIGS.items()}
    assert feats["F0"] == {
        "mag": float(row["mag"]),
        "log_posts": math.log1p(max(float(row["t15_posts"] or 0), 0.0)),
        "log_lift": math.log1p(max(float(row["t15_lift"] or 0), 0.0)),
        "log_place": math.log1p(max(float(row["t15_posts_place"] or 0), 0.0)),
        "log_before": math.log1p(max(float(row["t0_posts_60m"] or 0), 0.0)),
        "concurrent": float(min(row["t15_concurrent_quakes"] or 0, 10)),
    }
    for a, b in zip(("F1", "F2", "F3", "F4", "F5"), ("F2", "F3", "F4", "F5", "F6")):
        assert feats[a].items() <= feats[b].items()
    assert not any("posts" in k for k in feats["F5"])
    for degree in (20, 10, 5):
        keys = [k for k in feats[f"F4-{degree}"] if k.startswith("bin_geo_")]
        assert len(keys) == 1
        assert keys[0] in feats["F4"]
        assert feats[f"F4-{degree}"][keys[0]] == 1
        assert exp.grid_cell(90, 180, degree) == exp.grid_cell(90, -180, degree)
        assert exp.grid_cell(90, 180, degree)[0] == math.ceil(90 / degree) - 1
    assert sum(k.startswith("bin_geo_") for k in feats["F4"]) == 3
    assert feats["F5"]["bin_weekday_6"] == 1
    assert feats["F5"]["num_hour_local_cos"] == 1
    assert all(math.isfinite(v) for x in feats.values() for v in x.values())


def test_missing_values_and_forbidden_columns():
    row = {name: None for name in contract.INPUT_COLUMNS}
    for name in exp.CONFIGS:
        if name == "F0":  # exact placeholder, including its original mag requirement
            continue
        x = exp.features(row, exp.CONFIGS[name])
        assert all(math.isfinite(v) and not isinstance(v, bool) for v in x.values())
        assert x["bin_mag_missing"] == 1
        assert not any(k.startswith("bin_geo_") for k in x)
        assert x == exp.features(dict(row, covered=1, id="other", eda_t60_posts=999,
                                     t0=datetime(2025, 1, 1), aftershock=True), exp.CONFIGS[name])


def test_selective_scaling_and_pickle():
    model = exp.SelectivelyScaledLogistic(0.05)
    x = {"num_mag": 4.5, "bin_geo_10_0_1": 1.0, "bin_missing": 0.0}

    class Recorder:
        def predict_proba_one(self, x):
            self.predicted = x
            return {False: 0.5, True: 0.5}

        def learn_one(self, x, y):
            self.learnt = x

    recorder = Recorder()
    model.classifier = recorder
    model.predict_proba_one(x)
    assert not model.scaler.counts  # predict must not update scaler
    model.learn_one(x, True)
    model.learn_one(dict(x, num_mag=5.5), False)
    model.predict_proba_one(x)
    assert set(model.scaler.counts) == {"num_mag"}
    assert recorder.learnt["bin_geo_10_0_1"] == recorder.predicted["bin_geo_10_0_1"] == 1
    assert recorder.learnt["bin_missing"] == recorder.predicted["bin_missing"] == 0
    assert recorder.predicted["num_mag"] < 0

    model = exp.SelectivelyScaledLogistic(0.05)
    model.learn_one(x, True)
    replica = pickle.loads(pickle.dumps(model, protocol=4))
    assert replica.predict_proba_one(x) == model.predict_proba_one(x)


def add_date(row, qid, date, label, aftershock=False):
    return dict(row, id=qid, t0=date, covered=label, aftershock=aftershock)


def test_cutoff_and_population():
    template = contract.synthetic_rows(1)[0]
    table = [
        add_date(template, "before", datetime(2023, 12, 31), 1),
        add_date(template, "warm", datetime(2024, 6, 30), 1),
        add_date(template, "valid", datetime(2024, 7, 1), 0),
        add_date(template, "aftershock", datetime(2024, 8, 1), 1, True),
        add_date(template, "exact_cutoff", datetime(2024, 12, 30), 1),
        add_date(template, "late_label", datetime(2024, 12, 31), 0),
        add_date(template, "late_prediction", datetime(2024, 12, 31, 23, 50), 1),
        add_date(template, "future", datetime(2025, 1, 1), 1),
    ]
    rows, late = exp.prepare_rows(table, ev.MAIN)
    by_id = {r["id"]: r["covered"] for r in rows}
    assert by_id == {"warm": 1, "valid": 0, "aftershock": None, "exact_cutoff": 1,
                     "late_label": None}
    assert late == 1
    assert table[5]["covered"] == 0  # must not mutate source data


def test_all_configs_and_exact_placeholder(tmp_path, monkeypatch):
    # Synthetic chronological stream spanning the validation boundary, with
    # a valid aftershock, a missing label and one 2025 row to be excluded.
    synthetic = contract.synthetic_rows(220, seed=4)
    table = [
        add_date(r, f"q{i}", datetime(2024, 5, 1) + timedelta(days=i), i % 2, i == 90)
        for i, r in enumerate(synthetic)
    ]
    table[120]["covered"] = None
    table.append(add_date(synthetic[0], "future", datetime(2025, 2, 1), 1))
    rows, _ = exp.prepare_rows(table, ev.MAIN)
    labels = {r["id"]: r["covered"] for r in rows
              if exp.VALID_START <= r["t0"] < exp.VALID_END and r["covered"] is not None}
    from river import compose, linear_model, optim, preprocessing
    original_factory = lambda: compose.Pipeline(
        preprocessing.StandardScaler(), linear_model.LogisticRegression(optimizer=optim.SGD(0.05)))
    expected = ev.online(rows, original_factory, exp.f0_features,
                         start=exp.VALID_START, end=exp.VALID_END)[0]

    results, points = [], {}
    for name, config in exp.CONFIGS.items():
        result, predictions = exp.evaluate_config(name, config, rows, labels)
        assert result["n_validation"] == len(labels)
        assert result["n_predict"] == len(rows)
        assert result["n_learn"] == sum(r["covered"] is not None for r in rows)
        assert all(math.isfinite(result[m]) for m in exp.METRICS)
        assert result["predict_seconds"] > 0 and result["learn_seconds"] > 0
        assert all(0 <= p.p <= 1 and p.id in labels for p in predictions)
        if name == "F0":
            assert predictions == expected
        results.append(result)
        points[name] = predictions

    monkeypatch.setattr(exp, "OUT", tmp_path)
    dest = exp.save_results({}, results, points, labels)
    with (dest / "results.csv").open() as file:
        assert len(list(csv.DictReader(file))) == len(exp.CONFIGS)
    with (dest / "results.json").open() as file:
        assert len(json.load(file)["results"]) == len(exp.CONFIGS)
    with gzip.open(dest / "predictions.csv.gz", "rt") as file:
        assert len(list(csv.DictReader(file))) == len(exp.CONFIGS) * len(labels)
    assert exp.save_results({}, results, points, labels) != dest


def test_cli_selection():
    assert exp.selected_configs(None) == list(exp.CONFIGS)
    assert exp.selected_configs(["F0,F1", "F4-5"]) == ["F0", "F1", "F4-5"]
    with pytest.raises(ValueError):
        exp.selected_configs(["unknown"])
    with pytest.raises(ValueError):
        exp.selected_configs(["F0", "F0"])


def test_grid_only_ablation_and_tree_encoding():
    row = contract.synthetic_rows(1)[0]
    row.update(latitude=20.0, longitude=-130.0, weekday=4)
    cfg = exp.FEATURE_CONFIGS["F1-grid"]
    baseline = exp.features(row, exp.FEATURE_CONFIGS["F1"])
    grid = exp.features(row, cfg)
    assert baseline.items() <= grid.items()
    assert len(grid) == len(baseline) + 3
    assert all(key.startswith("bin_geo_") for key in grid.keys() - baseline.keys())
    assert set(exp.features(row, exp.FEATURE_CONFIGS["F1-distance-value"])) == {"num_distance"}
    assert set(exp.features(row, exp.FEATURE_CONFIGS["F1-distance-missing"])) == {"bin_distance_missing"}
    assert set(exp.features(row, exp.FEATURE_CONFIGS["F1-has-place"])) == {"bin_has_place_name"}
    assert "num_distance" not in exp.features(row, exp.FEATURE_CONFIGS["F1-no-distance-value"])
    assert "bin_distance_missing" not in exp.features(row, exp.FEATURE_CONFIGS["F1-no-distance-missing"])
    cfg = exp.FEATURE_CONFIGS["F6"]
    other = dict(row, latitude=None, longitude=None, weekday=None)
    for encoding in ("nominal", "ordered"):
        a = exp.model_features(row, cfg, encoding)
        b = exp.model_features(other, cfg, encoding)
        assert a.keys() == b.keys()
        assert not any(key.startswith("bin_geo_") for key in a)
        assert all(math.isfinite(v) for v in b.values())
    nominal = exp.model_features(row, cfg, "nominal")
    assert set(k for k in nominal if k.startswith("cat_geo_")) == {
        "cat_geo_20", "cat_geo_10", "cat_geo_5"
    }
    fixed = exp.model_features(row, cfg, "fixed")
    assert fixed["num_mag"] == pytest.approx(row["mag"] / 2)
    assert all(v == 0.5 for k, v in fixed.items() if k.startswith("bin_geo_"))
    # Transformations do not depend on observations encountered in the meantime.
    exp.model_features(other, cfg, "fixed")
    assert fixed == exp.model_features(row, cfg, "fixed")


def synthetic_stream(n=400):
    table = []
    for i, row in enumerate(contract.synthetic_rows(n, seed=13)):
        # Starts in April, crosses July, provides enough events to split trees.
        date = datetime(2024, 4, 1) + timedelta(hours=12*i)
        if i % 17 == 0:
            row.update(latitude=None, longitude=None, weekday=None)
        table.append(add_date(row, f"v{i}", date, i % 2, i % 41 == 0))
    rows, _ = exp.prepare_rows(table, ev.MAIN)
    labels = {r["id"]: r["covered"] for r in rows
              if exp.VALID_START <= r["t0"] < exp.VALID_END and r["covered"] is not None}
    return rows, labels


@pytest.mark.parametrize("model_name", list(exp.MODEL_CONFIGS))
def test_every_algorithm_and_pickle(model_name):
    rows, labels = synthetic_stream()
    result, points = exp.evaluate_config(
        f"{model_name}:F6", exp.FEATURE_CONFIGS["F6"], rows, labels,
        model_name=model_name, timeout_seconds=30, feature_name="F6",
    )
    assert result["status"] in ("ok", "too_slow"), result
    assert result["pickle_ok"] is True, result
    assert result["pickle_bytes"] > 0
    assert result["estimated_15k_seconds"] >= 0
    assert result["n_validation"] == len(labels) == len(points)
    assert result["n_learn"] == sum(r["covered"] is not None for r in rows)
    assert all(math.isfinite(result[m]) for m in exp.METRICS)


def test_failure_timeout_and_continuation(monkeypatch):
    import time
    rows, labels = synthetic_stream(220)
    original = exp.create_candidate

    class Broken:
        def predict_proba_one(self, x):
            raise RuntimeError("intentional failure")

    class Slow:
        def predict_proba_one(self, x):
            time.sleep(0.1)
            return {True: 0.5, False: 0.5}

    class Unpicklable:
        def predict_proba_one(self, x):
            return {True: 0.5, False: 0.5}

        def learn_one(self, x, y):
            return self

        def __reduce__(self):
            raise TypeError("cannot pickle")

    for model, want, timeout in [(Broken(), "error", 1.0), (Slow(), "timeout", 0.01),
                                 (Unpicklable(), "pickle_failed", 2.0)]:
        monkeypatch.setattr(exp, "create_candidate", lambda *args: model)
        outcome, points = exp.evaluate_config("test", exp.FEATURE_CONFIGS["F1"], rows, labels,
                                              timeout_seconds=timeout)
        assert outcome["status"] == want, outcome
        assert bool(points) == (want == "pickle_failed")
    monkeypatch.setattr(exp, "create_candidate", original)
    outcome, points = exp.evaluate_config("next", exp.FEATURE_CONFIGS["F1"], rows, labels)
    assert outcome["status"] == "ok" and points


def test_cli_plan_and_smoke_and_audit():
    from types import SimpleNamespace
    defaults = dict(configs=None, models=None, features=None, ablation=False, smoke=False)
    def plan(**kw):
        return exp.experiment_plan(SimpleNamespace(**dict(defaults, **kw)))
    assert plan() == [(k, "sgd", k) for k in exp.CONFIGS]
    assert len(plan(models=["all"], features=["main"])) == 54
    assert len(plan(smoke=True)) == 9
    assert all(f == "F4" for _, _, f in plan(smoke=True))
    assert len(plan(ablation=True)) == len(exp.ABLATION_FEATURES)
    with pytest.raises(ValueError):
        plan(models=["all"], features=["F0"])
    rows, labels = synthetic_stream()
    small = exp.smoke_rows(rows, 20)
    assert len(small) == 40
    assert sum(r["t0"] < exp.VALID_START for r in small) == 20
    audit = exp.f1_audit(rows)
    assert sum(a["n"] for a in audit if a["period"] == "validation"
               and a["group"] == "distance_missing") == len(labels)


def test_no_place_features_are_completely_independent_of_description():
    row = contract.synthetic_rows(1)[0]
    row.update(latitude=12.3, longitude=-150.5, place_name="Town", place_region="Region",
               place_distance_km=123.0)
    altered = dict(row, place_name=None, place_region="Another", place_distance_km=None)
    class NoPlaceAccess(dict):
        def get(self, key, default=None):
            assert not key.startswith("place_"), key
            return super().get(key, default)
    for name in exp.NO_PLACE_FEATURES:
        config = exp.FEATURE_CONFIGS[name]
        for encoding in ("sparse", "nominal", "ordered", "fixed"):
            original = exp.model_features(NoPlaceAccess(row), config, encoding)
            assert original == exp.model_features(altered, config, encoding)
            assert not any("distance" in key or "place" in key for key in original)
            assert all(math.isfinite(v) for v in original.values())
    physical = exp.features(row, exp.FEATURE_CONFIGS["F1-no-place"])
    coords = exp.features(row, exp.FEATURE_CONFIGS["geo-coords"])
    grids = exp.features(row, exp.FEATURE_CONFIGS["geo-grid"])
    assert set(physical) == {"num_mag", "bin_mag_missing", "num_depth", "bin_depth_missing"}
    assert set(coords) == {"num_latitude", "num_longitude", "bin_latitude_missing",
                           "bin_longitude_missing", "num_lat_plus_lon", "num_lat_minus_lon",
                           "num_sphere_x", "num_sphere_y", "num_sphere_z"}
    assert len(grids) == 3 and all(k.startswith("bin_geo_") for k in grids)
    assert exp.features(row, exp.FEATURE_CONFIGS["F3-no-place"]) == dict(physical, **coords)
    assert exp.features(row, exp.FEATURE_CONFIGS["F4-no-place"]) == dict(physical, **coords, **grids)
    assert exp.features(row, exp.FEATURE_CONFIGS["F1-grid-no-place"]) == dict(physical, **grids)
    for encoding in ("nominal", "ordered"):
        config = exp.FEATURE_CONFIGS["geo-grid"]
        assert exp.model_features(row, config, encoding).keys() == exp.model_features(
            dict(row, latitude=None), config, encoding).keys()


def test_no_place_cli_and_models():
    from types import SimpleNamespace
    plan = exp.experiment_plan(SimpleNamespace(configs=None, models=["sgd", "arf", "amf"],
                                              features=["no-place"], ablation=False, smoke=False))
    assert len(plan) == 15
    assert {feature for _, _, feature in plan} == set(exp.NO_PLACE_FEATURES)
    rows, labels = synthetic_stream(220)
    for model in ("sgd", "arf", "amf"):
        result, points = exp.evaluate_config(f"{model}:geo-grid", exp.FEATURE_CONFIGS["geo-grid"],
                                              rows, labels, model_name=model, timeout_seconds=30)
        assert result["pickle_ok"] is True, result
        assert len(points) == len(labels)
        assert result["peak_rss_bytes"] > 0


def test_nominal_statistics_and_streamed_pickle():
    from river import tree
    model = tree.HoeffdingTreeClassifier(nominal_attributes=["cat_geo_5"],
                                         leaf_prediction="nb")
    model.learn_one({"cat_geo_5": 1.0}, True)
    model.learn_one({"cat_geo_5": 2.0}, False)
    probabilities = model.predict_proba_one({"cat_geo_5": 999.0})
    assert set(probabilities) == {False, True}
    assert all(0 <= p <= 1 for p in probabilities.values())
    assert sum(probabilities.values()) == pytest.approx(1.0)
    counts = exp.tree_diagnostics(model)
    assert counts["tree_count"] == 1
    assert counts["tree_nodes"] == counts["tree_leaves"] == 1
    assert counts["nominal_observers"] == 1
    assert counts["nominal_class_keys"] - counts["nominal_zero_keys"] == 2
    measured = exp.TimedModel(model)
    rows, labels = synthetic_stream(220)
    phases = []
    size, ok, n, error = exp.pickle_check(measured, lambda row: {"cat_geo_5": 1.0},
                                         rows, labels, lambda *args: phases.append(args[0]))
    assert ok and size > 0 and n > 0 and error is None
    assert measured.model is None
    assert phases == ["pickle_dump", "pickle_load"]


def test_isolated_worker_matches_in_process(tmp_path):
    rows, labels = synthetic_stream(220)
    rows_path = tmp_path / "rows.pkl"
    with rows_path.open("wb") as file:
        pickle.dump(rows, file, protocol=4)
    for model in ("sgd", "arf", "amf"):
        name = f"{model}:F3-no-place"
        direct, points = exp.evaluate_config(name, exp.FEATURE_CONFIGS["F3-no-place"], rows,
                                              labels, model_name=model, feature_name="F3-no-place")
        payload = exp.isolated_config(name, model, "F3-no-place", rows_path, tmp_path, 30)
        result = payload["result"]
        assert result["status"] in ("ok", "too_slow"), result
        assert result["worker_exit_code"] == 0
        assert result["peak_rss_bytes"] >= result["evaluation_peak_rss_bytes"] > 0
        assert not result["peak_rss_lower_bound"]
        assert result["pickle_ok"] is True
        assert payload["predictions"] == exp.prediction_records(name, points, labels)
        assert all(result[k] == direct[k] for k in exp.METRICS)


def test_process_timeout_and_sigkill(tmp_path):
    import signal
    import sys
    import time
    # Worker starts a descendant. No process in its group may survive the timeout
    # long enough to write the marker.
    marker = tmp_path / "orphan"
    ready = tmp_path / "ready"
    child = ("import time; from pathlib import Path; "
             f"time.sleep(1.0); Path({str(marker)!r}).touch()")
    parent = ("import subprocess, sys, time; from pathlib import Path; "
              f"subprocess.Popen([sys.executable, '-c', {child!r}]); "
              f"Path({str(ready)!r}).touch(); time.sleep(20)")
    outcome = exp.run_child([sys.executable, "-c", parent], timeout=0.5)
    assert ready.exists()
    assert outcome["hard_timeout"] and outcome["worker_exit_code"] < 0
    time.sleep(1.1)
    assert not marker.exists()
    killed = exp.run_child([sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"])
    assert not killed["hard_timeout"] and killed["worker_exit_code"] == -signal.SIGKILL


def test_killed_worker_keeps_completed_evaluation(tmp_path, monkeypatch):
    import sys
    rows, labels = synthetic_stream(220)
    row_path = tmp_path / "unused.pkl"
    original, points = exp.evaluate_config("sgd:F1", exp.FEATURE_CONFIGS["F1"], rows, labels)
    original.update(last_phase="pickle_dump", pickle_ok=None, pickle_bytes=None)
    snapshot = {"result": original, "predictions": exp.prediction_records("sgd:F1", points, labels)}
    def fake_command(*args):
        phase = args[3]
        code = ("from pathlib import Path; import os, signal; "
                f"Path({str(phase)!r}).write_text({json.dumps(snapshot)!r}); "
                "os.kill(os.getpid(), signal.SIGKILL)")
        return [sys.executable, "-c", code]
    monkeypatch.setattr(exp, "worker_command", fake_command)
    outcome = exp.isolated_config("sgd:F1", "sgd", "F1", row_path, tmp_path, 5)
    result = outcome["result"]
    assert result["status"] == "killed" and result["peak_rss_lower_bound"]
    assert result["last_phase"] == "pickle_dump"
    assert result["pickle_ok"] is None
    assert result["roc_auc"] == original["roc_auc"]
    assert len(outcome["predictions"]) == len(labels)


def test_checkpoint_interruption_resume_and_retry(tmp_path, monkeypatch):
    plan = [("sgd:F1", "sgd", "F1"), ("sgd:F3", "sgd", "F3"), ("knn:F4", "knn", "F4")]
    destination = tmp_path / "run"
    (destination / "checkpoints").mkdir(parents=True)
    rows, labels = synthetic_stream(220)
    calls = []

    def fake_worker(name, model, feature, *args):
        calls.append(name)
        if name == "sgd:F3" and calls.count(name) == 1:
            raise KeyboardInterrupt
        result, points = exp.evaluate_config(name, exp.FEATURE_CONFIGS[feature], rows, labels,
                                              model_name=model, feature_name=feature)
        if name == "knn:F4" and calls.count(name) == 1:
            result["status"] = "timeout"
        return {"result": result, "predictions": exp.prediction_records(name, points, labels)}

    monkeypatch.setattr(exp, "isolated_config", fake_worker)
    with pytest.raises(KeyboardInterrupt):
        exp.run_sweep(destination, {}, plan, tmp_path / "rows.pkl", tmp_path, 30)
    first = exp.checkpoint_path(destination, "sgd:F1")
    assert first.exists()
    assert len(exp.read_json(destination / "results.json")["results"]) == 1
    # Deliberately break an aggregate; the checkpoint is authoritative.
    (destination / "results.csv").write_text("interrupted")
    assert list(exp.pending_plan(destination, plan)) == plan[1:]
    result = exp.run_sweep(destination, {}, plan, tmp_path / "rows.pkl", tmp_path, 30)
    assert len(result) == 3
    assert calls.count("sgd:F1") == 1
    assert not list(exp.pending_plan(destination, plan))
    assert list(exp.pending_plan(destination, plan, retry_failed=True)) == [plan[2]]
    result = exp.run_sweep(destination, {}, plan, tmp_path / "rows.pkl", tmp_path, 30, retry_failed=True)
    assert all(r["status"] in ("ok", "too_slow") for r in result)
    assert calls.count("sgd:F1") == 1 and calls.count("knn:F4") == 2
    with gzip.open(destination / "predictions.csv.gz", "rt") as file:
        assert len(list(csv.DictReader(file))) == 3 * len(labels)


def test_resume_validation_detects_changed_rows_or_config():
    settings = {"rows_sha256": "abc", "configs": {"F4": {"grids": (20, 10, 5)}}}
    recorded = json.loads(json.dumps(settings))
    exp.validate_resume(recorded, settings)
    with pytest.raises(ValueError, match="rows_sha256"):
        exp.validate_resume(recorded, dict(settings, rows_sha256="changed"))
    with pytest.raises(ValueError, match="configs"):
        exp.validate_resume(recorded, dict(settings, configs={}))
    row = {"t0": datetime(2024, 1, 1), "id": "abc", "covered": 0}
    assert exp.rows_fingerprint([row]) == exp.rows_fingerprint([dict(reversed(list(row.items())))])
    assert exp.rows_fingerprint([row]) != exp.rows_fingerprint([dict(row, covered=1)])


def test_amf_new_geography_and_bluesky_representations():
    row = contract.synthetic_rows(1, seed=3)[0]
    row.update(latitude=45.0, longitude=-90.0, place_name="Town", place_region="Region",
               place_distance_km=10.0, t15_posts_place=2)
    def x(name, source=row):
        return exp.model_features(source, exp.FEATURE_CONFIGS[name], "ordered")

    raw = x("geo-latlon")
    sphere = x("geo-sphere")
    all_coords = x("geo-coords")
    scaled = x("geo-coords-scaled")
    flags = {"bin_latitude_missing", "bin_longitude_missing"}
    assert set(raw) == flags | {"num_latitude", "num_longitude"}
    assert set(sphere) == flags | {"num_sphere_x", "num_sphere_y", "num_sphere_z"}
    assert sum(sphere[k]**2 for k in sphere if k.startswith("num_sphere_")) == pytest.approx(1.0)
    assert set(scaled) == set(all_coords)
    assert scaled["num_latitude"] == pytest.approx(0.5)
    assert scaled["num_longitude"] == pytest.approx(-0.5)
    assert scaled["num_lat_plus_lon"] == pytest.approx(-45 / 270)
    assert scaled["num_lat_minus_lon"] == pytest.approx(135 / 270)
    for k in sphere:
        assert scaled[k] == sphere[k]
    physical = exp.features(row, exp.FEATURE_CONFIGS["F1-no-place"])
    for base in ("geo-latlon", "geo-sphere", "geo-coords-scaled"):
        assert x(base + "-physical") == dict(x(base), **physical)
    for base in ("geo-coords", "F4-no-place"):
        full = x(base + "-bluesky")
        strict = x(base + "-bluesky-no-place-count")
        assert x(base).items() <= full.items()
        bluesky = exp.features(row, exp.FEATURE_CONFIGS["F6"])
        f5 = exp.features(row, exp.FEATURE_CONFIGS["F5"])
        assert set(full) - set(x(base)) == set(bluesky) - set(f5)
        assert set(full) - set(strict) == {"num_t15_posts_place", "bin_t15_posts_place_missing"}
        assert not any("hour" in k or "weekday" in k for k in full)
        assert strict == x(base + "-bluesky-no-place-count", dict(row, t15_posts_place=None))
    for name in (exp.AMF_REPRESENTATIONS + exp.AMF_PHYSICAL + exp.AMF_BLUESKY +
                 exp.AMF_BLUESKY_NO_PLACE_COUNT):
        assert x(name) == x(name, dict(row, place_name=None, place_region=None, place_distance_km=None))
        # AMF depends on a stable schema, even when the first event has missing data.
        assert x(name).keys() == x(name, dict.fromkeys(contract.INPUT_COLUMNS)).keys()
        assert all(math.isfinite(v) for v in x(name, dict.fromkeys(contract.INPUT_COLUMNS)).values())


def test_grid_only_missing_is_nonempty_zero_vector():
    config = exp.FEATURE_CONFIGS["geo-grid"]
    assert exp.model_features({}, config, "sparse") == {"bin_geo_empty": 0.0}
    model = exp.create_candidate("sgd", config)
    x = exp.model_features({}, config, "sparse")
    model.learn_one(x, True)
    assert model.predict_proba_one(x) == model.predict_proba_one({})


def test_stage_plans_and_seed_ids():
    from types import SimpleNamespace
    def plan(**changes):
        args = dict(configs=None, models=None, features=None, ablation=False, smoke=False,
                    tune=None, base_model=None, seeds=None)
        return exp.experiment_plan(SimpleNamespace(**dict(args, **changes)))
    assert len(plan(models=["all"], features=["main"])) == 54
    assert len(plan(models=["amf"], features=["amf-representations", "amf-bluesky"])) == 8
    # Tuning is restricted to the explicitly selected features, not default all.
    assert len(plan(tune="amf", features=["geo-coords"])) == 8
    assert len(plan(tune="arf", features=["F4-no-place"])) == 13
    assert len(plan(tune="sgd-rate", features=["sgd-representations"])) == 15
    sgd = plan(tune="sgd-l2", base_model="sgd-lr0.1", features=["geo-grid"])
    assert len(sgd) == 4
    assert {exp.model_spec(m).params["learning_rate"] for _, m, _ in sgd} == {0.1}
    assert {exp.model_spec(m).params["l2"] for _, m, _ in sgd} == {0.0, 0.0001, 0.001, 0.01}
    ens = plan(models=["amf-n10"], features=["geo-coords"], seeds=[42, 7, 123])
    assert [m for _, m, _ in ens] == ["amf-n10", "amf-n10-seed7", "amf-n10-seed123"]
    assert [exp.model_spec(m).params["seed"] for _, m, _ in ens] == [42, 7, 123]
    assert all(exp.model_spec(m).params["n_estimators"] == 10 for _, m, _ in ens)
    for kwargs in (dict(tune="amf"), dict(tune="sgd-l2", features=["geo-grid"]),
                   dict(models=["sgd"], features=["geo-grid"], seeds=[1, 2]),
                   dict(models=["arf"], features=["F4"], seeds=[42, 42]),
                   dict(models=["arf"], features=["F4"], seeds=[-1]),
                   dict(tune="arf", models=["arf"], features=["F4"])):
        with pytest.raises(ValueError):
            plan(**kwargs)


def test_tuning_presets_use_configured_parameters():
    for name, spec in exp.AVAILABLE_MODELS.items():
        spec = exp.model_spec(name)
        if spec.algorithm not in ("amf", "arf", "logistic"):
            continue
        model = exp.create_candidate(name, exp.FEATURE_CONFIGS["F4-no-place"])
        p = spec.params
        if spec.algorithm == "amf":
            for key in ("n_estimators", "step", "use_aggregation", "dirichlet", "split_pure", "seed"):
                assert getattr(model, key) == p[key], (name, key)
        elif spec.algorithm == "arf":
            for key in ("n_models", "grace_period", "max_depth", "leaf_prediction",
                        "binary_split", "max_size", "memory_estimate_period", "seed"):
                assert getattr(model, key) == p[key], (name, key)
        else:
            assert model.classifier.l2 == p["l2"]
            assert model.classifier.optimizer.learning_rate == pytest.approx(p["learning_rate"])


def test_candidate_contract_missing_inputs_learning_probabilities_and_pickle():
    from seismic_attention.replay.models import learn_online, predict_online
    rows = contract.synthetic_rows(12, seed=9)
    rows += [dict.fromkeys(contract.INPUT_COLUMNS),
             dict(rows[0], latitude=None, longitude=180.0, mag=None, depth_km=None),
             dict(rows[0], latitude=90.0, longitude=None, mag=float("nan")),
             dict(rows[0], latitude=float("inf"), longitude=float("-inf"), depth_km=float("nan"))]
    # All actual tuning presets: exercise cold prediction, missing data, both
    # classes, learning, and a pickle round trip. Also test every feature encoding.
    pairs = [(m, "geo-coords-scaled") for m in exp.AVAILABLE_MODELS
             if exp.model_spec(m).algorithm == "amf"]
    pairs += [(m, "F4-no-place") for m in exp.AVAILABLE_MODELS
              if exp.model_spec(m).algorithm == "arf"]
    pairs += [(m, "geo-grid") for m in exp.AVAILABLE_MODELS
              if exp.model_spec(m).algorithm == "logistic"]
    pairs += [("amf", f) for f in (exp.AMF_REPRESENTATIONS + exp.AMF_PHYSICAL +
                                    exp.AMF_BLUESKY + exp.AMF_BLUESKY_NO_PLACE_COUNT)]
    pairs += [("arf", f) for f in exp.ARF_REPRESENTATIONS]
    pairs += [("sgd", f) for f in exp.SGD_REPRESENTATIONS]
    for model_name, feature in dict.fromkeys(pairs):
        spec = exp.model_spec(model_name)
        cfg = exp.FEATURE_CONFIGS[feature]
        model = exp.create_candidate(model_name, cfg)
        probes = []
        # Begin with a missing row: catches schema dependent tree initialization.
        for i, row in enumerate(rows[-4:] + rows[:-4]):
            allowed = {k: row.get(k) for k in contract.INPUT_COLUMNS}
            x = exp.model_features(allowed, cfg, spec.encoding)
            assert isinstance(x, dict) and x
            assert all(isinstance(k, str) and isinstance(v, (int, float))
                       and not isinstance(v, bool) and math.isfinite(v) for k, v in x.items())
            assert x == exp.model_features(dict(allowed, covered=i % 2, eda_t60_posts=999,
                                                aftershock=True), cfg, spec.encoding)
            # Replay treats an empty probability dict before training as 0.5.
            prob = predict_online(model, x)
            assert math.isfinite(prob) and 0 <= prob <= 1, (model_name, feature)
            learn_online(model, x, bool(i % 2))
            probes.append(x)
        replica = pickle.loads(pickle.dumps(model, protocol=4))
        for x in probes:
            assert predict_online(replica, x) == pytest.approx(predict_online(model, x), abs=1e-12)


def test_seed_worker_and_summary(tmp_path):
    rows, labels = synthetic_stream(220)
    rows_path = tmp_path / "rows.pkl"
    with rows_path.open("wb") as file:
        pickle.dump(rows, file, protocol=4)
    name = "amf-n3-seed7:geo-coords-scaled"
    payload = exp.isolated_config(name, "amf-n3-seed7", "geo-coords-scaled",
                                  rows_path, tmp_path, 30)
    first = payload["result"]
    assert first["status"] == "ok", first
    assert first["seed"] == 7 and first["pickle_ok"] is True
    assert json.loads(first["model_params"])["n_estimators"] == 3
    second = dict(first, seed=42, roc_auc=0.8, model_params=json.dumps({
        **json.loads(first["model_params"]), "seed": 42}))
    failed = dict(first, seed=123, status="error", model_params=json.dumps({
        **json.loads(first["model_params"]), "seed": 123}))
    summary = exp.seed_summary([first, second, failed])
    assert len(summary) == 1
    assert summary[0]["n_attempted"] == 3
    assert summary[0]["n_valid"] == 2
    assert summary[0]["roc_auc_mean"] == pytest.approx((first["roc_auc"] + 0.8)/2)
    assert summary[0]["roc_auc_sd"] > 0


def test_amf_physical_scales_are_fixed_and_independent():
    from types import SimpleNamespace
    plan = exp.experiment_plan(SimpleNamespace(configs=None, models=["amf-n10"],
                                              features=["amf-physical-scales"],
                                              ablation=False, smoke=False))
    assert len(plan) == 12
    assert {m for _, m, _ in plan} == {"amf-n10"}
    assert exp.model_spec("amf-n10").params["n_estimators"] == 10
    row = contract.synthetic_rows(1, seed=3)[0]
    row.update(latitude=45.0, longitude=-90.0, mag=5.0, depth_km=700.0)
    physical = {"num_mag", "bin_mag_missing", "num_depth", "bin_depth_missing"}
    for base, reference in (("geo-coords", 90.0), ("geo-coords-scaled", 1.0)):
        geo = exp.model_features(row, exp.FEATURE_CONFIGS[base], "ordered")
        for weight in (0.25, 0.5, 1.0):
            for suffix in ("mag", "mag-depth"):
                name = f"{base}-{suffix}-w{weight:g}"
                cfg = exp.FEATURE_CONFIGS[name]
                x = exp.model_features(row, cfg, "ordered")
                assert {k: v for k, v in x.items() if k not in physical} == geo
                assert x["num_mag"] == pytest.approx(0.5 * reference * weight)
                assert x["bin_mag_missing"] == 0.0
                if suffix == "mag-depth":
                    assert x["num_depth"] == pytest.approx(reference * weight)
                    assert x["bin_depth_missing"] == 0.0
                    negative = exp.model_features(dict(row, depth_km=-700.0), cfg, "ordered")
                    assert negative["num_depth"] == pytest.approx(-reference * weight)
                else:
                    assert "num_depth" not in x and "bin_depth_missing" not in x
                missing = exp.model_features(dict.fromkeys(contract.INPUT_COLUMNS), cfg, "ordered")
                assert missing.keys() == x.keys()
                assert missing["num_mag"] == 0.0 and missing["bin_mag_missing"] == 1.0
                assert all(isinstance(v, (int, float)) and math.isfinite(v) for v in missing.values())
                altered = dict(row, place_name="unrelated", place_region="unknown", place_distance_km=9,
                               covered=1, eda_t60_posts=123456, t15_posts=900)
                assert x == exp.model_features(altered, cfg, "ordered")


def test_amf_physical_presets_evaluate_and_pickle():
    # Chronological synthetic test, not the official quality dataset and not
    # a criterion for choosing the scale. Each representation is trainable.
    rows, labels = synthetic_stream(220)
    for feature in exp.AMF_PHYSICAL_SCALES:
        result, points = exp.evaluate_config("amf-n10:" + feature, exp.FEATURE_CONFIGS[feature],
                                              rows, labels, model_name="amf-n10", feature_name=feature)
        assert result["status"] in ("ok", "too_slow"), result
        assert result["pickle_ok"] is True
        assert len(points) == len(labels)


def test_contract_benchmark_actual_schedule_and_separate_metrics(monkeypatch):
    # Exercise the actual benchmark function on smaller counts in the unit
    # test. CLI always uses the unchanged 15k/2k/4k sizes and fixed seeds.
    monkeypatch.setattr(exp, "CONTRACT_N", 180)
    monkeypatch.setattr(exp, "CONTRACT_LATENCY_N", 20)
    monkeypatch.setattr(exp, "CONTRACT_QUALITY_N", 200)
    monkeypatch.setattr(exp, "CONTRACT_QUALITY_BURN_IN", 100)
    calls = []
    original = ev.prequential

    def checked_prequential(quakes, model):
        assert len(quakes) == 180
        assert all(t == i and release == i + 100 for i, (_, t, _, _, release) in enumerate(quakes))
        calls.append(len(quakes))
        return original(quakes, model)

    monkeypatch.setattr(ev, "prequential", checked_prequential)
    phases = []
    feature = "geo-coords-scaled-mag-depth-w0.5"
    r = exp.contract_benchmark("amf-n10:" + feature, "amf-n10", feature, 30,
                                lambda result: phases.append(result["last_phase"]))
    assert r["status"] in ("ok", "contract_failed"), r
    assert calls == [180]
    assert r["n_predict"] == r["n_learn"] == 180
    assert r["roc_auc"] is None and r["estimated_15k_seconds"] is None
    assert r["contract_15k_seconds"] > 0 and r["contract_predict_2000_ms"] > 0
    assert r["contract_inputs_ok"] is True and r["contract_pickle_ok"] is True
    assert 0 <= r["contract_quality_auc"] <= 1
    assert r["contract_quality_ok"] == (r["contract_quality_auc"] > 0.6)
    assert r["contract_benchmark_ok"] == all(r[k] is True for k in (
        "contract_inputs_ok", "contract_quality_ok", "contract_speed_ok",
        "contract_latency_ok", "contract_pickle_ok"))
    assert phases == ["contract_inputs", "contract_speed", "contract_latency",
                      "contract_quality", "contract_pickle", "contract_complete"]


def test_production_exact_experimental_parity():
    template = contract.synthetic_rows(220, seed=4)
    table = [
        add_date(r, f"production-{i}", datetime(2024, 5, 1) + timedelta(days=i), i % 2)
        for i, r in enumerate(template)
    ]
    table[0].update(mag=None, latitude=None, longitude=180.0)
    table[1].update(latitude=90.0, longitude=None)
    table[2].update(latitude=float("nan"), longitude=181.0)
    table[3].update(mag=float("inf"), latitude=-90.0, longitude=-180.0)
    table[4]["covered"] = None
    rows, _ = exp.prepare_rows(table, ev.MAIN)
    points = exp.verify_production(rows)
    assert len(points) == len(exp.validation_labels(rows))
    blank = online_model.features({})
    assert all(math.isfinite(v) for v in blank.values())
    assert blank["bin_mag_missing"] == blank["bin_latitude_missing"] == blank["bin_longitude_missing"] == 1


def test_ms3_bluesky_fixed_variants_and_scenario_mapping():
    assert len(exp.BS_VARIANTS) == 5
    row = contract.synthetic_rows(1)[0]
    row.update(id="q", t0=datetime(2024, 8, 1), covered=1,
               t15_posts=1000, t15_posts_place=100, t15_lift=None, t15_authors=100)
    for c in contract.BLUESKY_COLUMNS:
        row[ev.ALL_POSTS + c] = row.get(c)
    row["all_t15_posts_place"] = 0
    filtered = ev.scenario_row(row, ev.MAIN)
    raw = ev.scenario_row(row, "all_posts")
    base = exp.model_features(filtered, exp.FEATURE_CONFIGS[exp.BS_BASE], "ordered")
    assert base == {k: v for k, v in online_model.features(filtered).items() if not k.startswith("bs_")}
    assert base == {k: v for k, v in online_model.features(raw).items() if not k.startswith("bs_")}
    for name in exp.BS_VARIANTS:
        config = exp.FEATURE_CONFIGS[name]
        x = exp.model_features(filtered, config, "ordered")
        assert {k: v for k, v in x.items() if not k.startswith("bs_")} == base
        assert set(k for k in x if k.startswith("bs_")) == {
            k for c in config.selected_bluesky for k in ("bs_" + c, "bs_" + c + "_missing")}
        assert all(math.isfinite(v) for v in x.values())
        assert all(math.isfinite(v) for v in exp.model_features({}, config, "ordered").values())
        if "t15_posts_place" in config.selected_bluesky:
            assert x["bs_t15_posts_place"] > exp.model_features(raw, config, "ordered")["bs_t15_posts_place"]
        if "t15_lift" in config.selected_bluesky:
            assert x["bs_t15_lift_missing"] == 1
        assert x == exp.model_features(dict(filtered, covered=0, eda_t60_posts=999), config, "ordered")


def test_ms3_correction_uses_prediction_time_offset_not_updated_amf():
    class FakeBase:
        def __init__(self):
            self.p = 0.25
            self.updates = 0
        def predict_proba_one(self, x):
            assert all(not k.startswith("bs_") for k in x)
            return {True: self.p, False: 1 - self.p}
        def learn_one(self, x, y):
            self.updates += 1
            self.p = 0.9

    model = exp.AMFLogisticCorrection(FakeBase(), learning_rate=0.1, l2=0)
    x = exp.CorrectionFeatures({"num_mag": 4.0, "bs_t15_posts": 1.0})
    assert model.predict_proba_one(x)[True] == pytest.approx(0.25)
    assert not model.weights and model.base.updates == 0
    model.base.p = 0.9  # intervening labels change AMF before this label arrives
    model.learn_one(x, True)
    assert model.weights["bs_t15_posts"] == pytest.approx(0.075)
    assert model.base.updates == 1
    assert "issued_logit" not in x


def test_ms3_final_paired_report_synthetic():
    # Synthetic data only, not the real 2025 holdout.
    table = []
    for i, row in enumerate(contract.synthetic_rows(240, seed=4)):
        row = add_date(row, f"b-{i}", datetime(2024, 11, 1) + timedelta(days=i), i % 2)
        for c in contract.BLUESKY_COLUMNS:
            row[ev.ALL_POSTS + c] = row.get(c)
        row["all_t15_posts_place"] = 10
        table.append(row)
    population = ev.population(table, "independent")
    filtered = [ev.scenario_row(r, ev.MAIN) for r in population]
    raw = [ev.scenario_row(r, "all_posts") for r in population]
    baseline, _ = exp.final_bluesky_series(filtered, exp.BS_BASE)
    corrected, _ = exp.final_bluesky_series(filtered, "bs-residual")
    deployed, _ = exp.final_bluesky_series(filtered, "bs-residual", production=True)
    assert deployed == corrected
    all_posts, _ = exp.final_bluesky_series(raw, "bs-residual")
    labels = {r["id"]: r["covered"] for r in population if r["t0"] >= ev.TEST_START}
    series = dict(baseline=baseline, filtered=corrected, all_posts=all_posts)
    report = exp.paired_bluesky_report(series, labels, resamples=8)
    assert report["n"] == len(labels) and len(report["comparisons"]) == 3
    for comparison in report["comparisons"]:
        for m in exp.METRICS:
            assert comparison[m] == pytest.approx(
                report["scores"][comparison["a"]][m] - report["scores"][comparison["b"]][m])
            assert m + "_ci" in comparison
    with pytest.raises(ValueError):
        exp.paired_bluesky_report(dict(series, all_posts=all_posts[:-1]), labels, resamples=8)


def test_ms3_validation_residual_pickle_and_learning():
    table = [add_date(r, f"ms3-{i}", datetime(2024, 5, 1) + timedelta(days=i), i % 2)
             for i, r in enumerate(contract.synthetic_rows(220, seed=4))]
    rows, _ = exp.prepare_rows(table, ev.MAIN)
    labels = exp.validation_labels(rows)
    for name in exp.BS_VARIANTS:
        result, points = exp.evaluate_config("amf-n10:" + name, exp.FEATURE_CONFIGS[name], rows,
                                             labels, model_name="amf-n10", feature_name=name)
        assert result["status"] == "ok", result
        assert result["pickle_ok"] and len(points) == len(labels)


def test_production_pending_offset_survives_json_and_model_pickle():
    # Exact warm-start boundary: labels with later availability survive in
    # pending.json and the AMF/correction weights travel in the registry pickle.
    rows = contract.synthetic_rows(12, seed=3)
    inputs_a = {str(i): online_model.features(r) for i, r in enumerate(rows)}
    inputs_b = {str(i): online_model.features(r) for i, r in enumerate(rows)}
    schedule = lambda xs: [(str(i), i, xs[str(i)], i % 2, i + 4)
                            for i in range(len(rows))]
    continuous = online_model.create_model()
    expected, _, n = ev.prequential(schedule(inputs_a), continuous)
    cut = 7
    warm = online_model.create_model()
    first, pending, learned = ev.prequential(schedule(inputs_b), warm, until=cut)
    assert pending and learned < n
    assert all(online_model.ISSUED_LOGIT in inputs_b[qid] for qid in pending)
    restored_pending = json.loads(json.dumps({qid: inputs_b[qid] for qid in pending}, sort_keys=True))
    restored = pickle.loads(pickle.dumps(warm, protocol=4))
    # Replay the remaining events in the same chronological order. Label at
    # exactly cut already learnt during warm start, prediction at cut not yet.
    remaining = [(i, 1, str(i)) for i in range(cut, len(rows))]
    remaining += [(i + 4, 0, str(i)) for i in range(len(rows)) if i + 4 > cut]
    next_predictions = []
    for _, kind, qid in sorted(remaining):
        if kind == 0:
            x = restored_pending.pop(qid) if qid in restored_pending else inputs_b[qid]
            restored.learn_one(x, int(qid) % 2)
        else:
            p = contract.p_covered(restored.predict_proba_one(inputs_b[qid]))
            next_predictions.append((qid, p, int(qid) % 2))
    assert first + next_predictions == expected
    assert restored.weights == continuous.weights
    assert not restored_pending
    probe = online_model.features(rows[0])
    assert restored.predict_proba_one(probe) == continuous.predict_proba_one(probe)


def test_production_offset_does_not_enter_features_or_amf():
    class FakeBase:
        def __init__(self):
            self.p = 0.25
            self.updates = 0
        def predict_proba_one(self, x):
            assert all(not k.startswith("bs_") and k != online_model.ISSUED_LOGIT for k in x)
            return {True: self.p, False: 1 - self.p}
        def learn_one(self, x, y):
            assert all(not k.startswith("bs_") and k != online_model.ISSUED_LOGIT for k in x)
            self.updates += 1
    model = online_model.AMFLogisticCorrection(FakeBase(), learning_rate=0.1, l2=0)
    x = {"num_mag": 4.0, "bs_t15_posts": 1.0}
    assert model.predict_proba_one(x)[True] == pytest.approx(0.25)
    assert not model.weights and model.base.updates == 0
    transferred = json.loads(json.dumps(x))
    model.base.p = 0.9
    model.learn_one(transferred, True)
    assert model.weights["bs_t15_posts"] == pytest.approx(0.075)
    assert model.base.updates == 1
    assert online_model.ISSUED_LOGIT not in online_model.features({})


def test_production_filtered_features_match_reference_and_ignore_future():
    row = contract.synthetic_rows(1)[0]
    cfg = exp.FEATURE_CONFIGS["bs-residual"]
    expected = exp.model_features(row, cfg, "ordered")
    assert list(online_model.features(row).items()) == list(expected.items())
    altered = dict(row, covered=1, eda_t60_posts=999, all_t15_posts_place=9999,
                   all_t15_posts=9999, all_t15_authors=9999, all_t15_lift=9999)
    assert online_model.features(altered) == online_model.features(row)
