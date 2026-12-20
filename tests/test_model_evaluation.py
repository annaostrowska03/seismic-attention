"""Evaluation of the media-coverage models on 2024-2025 (src/seismic_attention/model/evaluation.py), on the
made-up earthquakes of the contract. No Spark here (the batch model with Spark: test_model_evaluation_spark.py).
Runs on Python 3.8 with the cluster's libraries and on 3.11 (CI), none skipped."""
import math
import random
from datetime import datetime, timedelta

import numpy as np
import pytest
from sklearn import metrics as skm

from seismic_attention.model import contract, online_model
from seismic_attention.model import evaluation as ev
from seismic_attention.replay.models import auc as replay_auc

START = datetime(2024, 1, 1)


def two_years(n=3000, seed=5, unlabelled=0.03):
    """Made-up earthquakes of the contract spread over 2024-2025, with t0, a few without a label, and the
    Bluesky columns "on all posts" (all_<column>) that the model table has."""
    rows = contract.without(contract.synthetic_rows(n, seed=seed), label=False)
    rng = random.Random(seed)
    step = (datetime(2026, 1, 1) - START) / n
    for i, row in enumerate(rows):
        row["t0"] = START + step * i
        if rng.random() < unlabelled:
            row[contract.LABEL] = None
        for column in contract.BLUESKY_COLUMNS:
            value = row[column]
            row[ev.ALL_POSTS + column] = value * 2 if isinstance(value, (int, float)) and value is not True \
                and value is not False else value
    return rows


def with_aftershocks(rows, every=3):
    """Copies of ``rows`` with the aftershock flag of coverage_labels: every ``every``-th earthquake with a label
    is an aftershock; an earthquake without a label has no flag either."""
    out = []
    for i, r in enumerate(rows):
        row = dict(r)
        row[ev.AFTERSHOCK] = None if row[contract.LABEL] is None else (i % every == 0)
        out.append(row)
    return out


# ---------------------------------------------------------------- metrics

def test_metrics_agree_with_scikit_learn():
    rng = np.random.default_rng(1)
    y = rng.random(500) < 0.3
    p = np.clip(np.round(0.3 + 0.3 * (y - 0.3) + rng.normal(0, 0.2, 500), 2), 0.01, 0.99)  # with ties
    assert ev.roc_auc(p, y) == pytest.approx(skm.roc_auc_score(y, p))
    assert ev.roc_auc(p, y) == pytest.approx(replay_auc(list(p), list(y.astype(int))))  # the replay's AUC
    assert ev.pr_auc(p, y) == pytest.approx(skm.average_precision_score(y, p))
    assert ev.brier(p, y) == pytest.approx(skm.brier_score_loss(y, p))
    assert ev.log_loss(p, y) == pytest.approx(skm.log_loss(y, p))
    m = ev.metrics(p, y)
    flagged = p >= 0.5
    assert m["precision"] == pytest.approx(skm.precision_score(y, flagged))
    assert m["recall"] == pytest.approx(skm.recall_score(y, flagged))
    assert m["f1"] == pytest.approx(skm.f1_score(y, flagged))
    assert (m["n"], m["positives"], m["covered_share"]) == (500, int(y.sum()), pytest.approx(y.mean()))


def test_metrics_without_one_class():
    assert ev.roc_auc([0.2, 0.4], [1, 1]) is None
    assert ev.pr_auc([0.2, 0.4], [0, 0]) is None
    assert ev.at_threshold([0.1, 0.2], [1, 0]) == {"precision": None, "recall": 0.0, "f1": 0.0, "flagged": 0}
    assert ev.metrics([], []) == {"n": 0}


# ---------------------------------------------------------------- scenarios and splits

def test_scenarios_hide_the_other_columns():
    assert set(ev.SCENARIOS["usgs"]) < set(ev.SCENARIOS["usgs_t0"]) < set(ev.SCENARIOS["usgs_t0_t15"])
    for columns in ev.SCENARIOS.values():
        contract.check_columns(columns)  # only inputs known at T0+15, never eda_t60_*
    row = two_years(20)[3]
    usgs = ev.scenario_row(row, "usgs")
    assert all(usgs[c] is None for c in contract.BLUESKY_COLUMNS)
    assert all(usgs[c] == row[c] for c in contract.USGS_COLUMNS)
    t0 = ev.scenario_row(row, "usgs_t0")
    assert t0["t0_posts_60m"] == row["t0_posts_60m"] and t0["t15_posts"] is None and t0["t15_lift"] is None
    every = ev.scenario_row(row, "all_posts")
    assert every["t15_posts"] == row["all_t15_posts"] and every["t0_posts_60m"] == row["all_t0_posts_60m"]
    assert every["mag"] == row["mag"]
    for scenario in ev.SCENARIOS:
        out = ev.scenario_row(row, scenario)
        assert set(out) == {contract.KEY, "t0", contract.LABEL} | set(contract.INPUT_COLUMNS)


def test_independent_population_hides_the_labels_of_aftershocks():
    rows = with_aftershocks(two_years(600))
    independent = ev.population(rows)
    assert len(independent) == len(rows)
    for before, after in zip(rows, independent):
        # an aftershock is still predicted (its row stays) but never learnt from and never scored (no label)
        assert after[contract.LABEL] == (None if before[ev.AFTERSHOCK] else before[contract.LABEL])
        assert {k: v for k, v in after.items() if k != contract.LABEL} == \
            {k: v for k, v in before.items() if k != contract.LABEL}
    assert any(r[ev.AFTERSHOCK] and r[contract.LABEL] is not None for r in rows)  # the input is not changed
    assert ev.population(rows, "all") == rows
    with pytest.raises(ValueError):
        ev.population(rows, "some")
    flagless = [dict(r) for r in rows]
    next(r for r in flagless if r[contract.LABEL] is not None)[ev.AFTERSHOCK] = None
    with pytest.raises(ValueError, match="aftershock flag"):
        ev.population(flagless)  # an old model table without the flag


def test_models_learn_and_are_scored_only_on_independent_earthquakes():
    rows = with_aftershocks(two_years(1200))
    aftershocks = {r[contract.KEY] for r in rows if r[ev.AFTERSHOCK]}
    independent = ev.population(rows)
    seen = []

    def spy(train, test):
        seen.append((train, test))
        return {r[contract.KEY]: 0.5 for r in test}, {"fit_seconds": 0.0}

    predictions, _ = ev.retrained(independent, spy, n_folds=4)
    frozen, _ = ev.frozen(independent, spy)
    assert len(seen) == 5 and all(train and test for train, test in seen)
    assert not {r[contract.KEY] for train, test in seen for r in train + test} & aftershocks
    assert not {p.id for p in predictions + frozen} & aftershocks
    online_predictions, info = ev.online(independent, online_model.create_model, online_model.features)
    assert info["predicted"] == len(rows)  # the aftershocks are predicted too
    assert info["learned"] == sum(1 for r in rows if r[contract.LABEL] is not None and not r[ev.AFTERSHOCK])
    assert not {p.id for p in online_predictions} & aftershocks


def test_distance_to_the_named_place():
    near, far, none = ev.DISTANCE_BINS
    assert ev.distance_bin({"place_distance_km": 40.0, "place_name": "Ancud"}) == near
    assert ev.distance_bin({"place_distance_km": 100.0, "place_name": "Ancud"}) == near
    assert ev.distance_bin({"place_distance_km": 180.0, "place_name": "Ancud"}) == far
    assert ev.distance_bin({"place_distance_km": None, "place_name": None}) == none  # "south of the Fiji Islands"
    # a named event ("2025 Aomori Prefecture, Japan Earthquake") has a place but no distance: near
    assert ev.distance_bin({"place_distance_km": None, "place_name": "Aomori Prefecture"}) == near


def test_folds_cut_2025_into_whole_months():
    months = ev.folds(12)
    assert months[0] == (datetime(2025, 1, 1), datetime(2025, 2, 1))
    assert months[-1] == (datetime(2025, 12, 1), datetime(2026, 1, 1))
    assert ev.folds(4)[1] == (datetime(2025, 4, 1), datetime(2025, 7, 1))
    assert ev.folds(1) == [(datetime(2025, 1, 1), datetime(2026, 1, 1))]
    with pytest.raises(ValueError):
        ev.folds(5)


def test_training_uses_only_labels_known_at_the_start_of_each_period():
    rows = two_years()
    seen = []

    def spy(train, test):
        seen.append((train, test))
        return {r[contract.KEY]: 0.5 for r in test}, {"fit_seconds": 0.0}

    predictions, fits = ev.retrained(rows, spy, n_folds=12)
    assert len(seen) == 12 and len(fits) == 12
    for (start, end), (train, test) in zip(ev.folds(12), seen):
        assert train and all(r[contract.LABEL] is not None and r["t0"] + timedelta(hours=48) <= start for r in train)
        assert all(start <= r["t0"] < end and r[contract.LABEL] is not None for r in test)
        # nothing known by then is left out
        assert len(train) == sum(1 for r in rows if r[contract.LABEL] is not None
                                 and r["t0"] + timedelta(hours=48) <= start)
    labelled_2025 = [r for r in rows if r[contract.LABEL] is not None and r["t0"] >= datetime(2025, 1, 1)]
    assert sorted(p.id for p in predictions) == sorted(r[contract.KEY] for r in labelled_2025)

    seen.clear()
    frozen, fits = ev.frozen(rows, spy)
    (train, test), = seen
    assert max(r["t0"] for r in train) <= datetime(2024, 12, 30)  # labels known on 2025-01-01
    assert len(test) == len(labelled_2025) == len(frozen) and fits[0]["n_train"] == len(train)


@pytest.mark.parametrize("model_kind", ["f0", "production"])
def test_online_model_learns_every_label_and_is_scored_on_2025(model_kind):
    from experiment_online_models import create_f0_model, f0_features

    rows = two_years(2000)

    if model_kind == "f0":
        create_model, features = create_f0_model, f0_features
    else:
        create_model, features = online_model.create_model, online_model.features

    predictions, info = ev.online(rows, create_model, features)
    labelled = [r for r in rows if r[contract.LABEL] is not None]

    assert info["predicted"] == len(rows)
    assert info["learned"] == len(labelled)
    assert len(predictions) == sum(
        1 for r in labelled if r["t0"] >= datetime(2025, 1, 1)
    )
    assert all(0.0 <= p.p <= 1.0 for p in predictions)

    if model_kind == "f0":
        y = {r[contract.KEY]: r[contract.LABEL] for r in rows}
        assert ev.roc_auc(
            [p.p for p in predictions],
            [y[p.id] for p in predictions],
        ) > 0.7

# ---------------------------------------------------------------- references

def test_prior_and_magnitude_references():
    rows = [r for r in two_years(2000) if r[contract.LABEL] is not None]
    train, test = rows[:1500], rows[1500:]
    share = sum(r[contract.LABEL] for r in train) / len(train)
    prior, _ = ev.prior_fit_predict(train, test)
    assert all(v == pytest.approx(share) for v in prior.values()) and len(prior) == len(test)
    by_mag, info = ev.magnitude_fit_predict(train, test)
    ordered = sorted(test, key=lambda r: r["mag"])
    assert by_mag[ordered[0][contract.KEY]] < by_mag[ordered[-1][contract.KEY]]  # larger earthquakes: higher P

    rng = np.random.default_rng(3)
    x = rng.normal(5.0, 0.5, 20000)
    y = (rng.random(20000) < 1 / (1 + np.exp(-(-10 + 2 * x)))).astype(float)
    a, b = ev.fit_logistic(x, y)
    assert a == pytest.approx(-10, abs=0.6) and b == pytest.approx(2, abs=0.12)


def test_location_reference_learns_the_share_of_each_cell():
    def quake(i, lat, lon, covered):
        return {contract.KEY: f"q{i}", "latitude": lat, "longitude": lon, contract.LABEL: covered}

    train = [quake(i, 35.5, 139.0, 1.0) for i in range(30)] + [quake(30 + i, -20.0, -175.0, 0.0) for i in range(30)]
    test = [quake(100, 36.0, 138.0, None), quake(101, -19.0, -176.0, None), quake(102, 0.0, 0.0, None)]
    ps, _ = ev.location_fit_predict(train, test)
    assert ps["q100"] == pytest.approx((30 + 10 * 0.5) / (30 + 10))  # Japan cell: mostly covered
    assert ps["q101"] == pytest.approx((0 + 10 * 0.5) / (30 + 10))  # Tonga cell: mostly not
    assert ps["q102"] == pytest.approx(0.5)  # a cell without labels: the overall share


def test_logistic_fit_agrees_with_scikit_learn():
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler

    rng = np.random.default_rng(4)
    x = np.column_stack([rng.normal(0, 1, 3000), rng.normal(5, 2, 3000), np.zeros(3000)])  # last: NULL = 0
    y = (rng.random(3000) < 1 / (1 + np.exp(-(0.5 + 1.2 * x[:, 0] - 0.4 * x[:, 1])))).astype(float)
    mean, std, w = ev.fit_logistic_inputs(x, y)
    sk = LogisticRegression(C=1.0, tol=1e-10, max_iter=1000).fit(StandardScaler().fit_transform(x), y)
    assert w[0] == pytest.approx(sk.intercept_[0], abs=1e-4)
    assert list(w[1:]) == pytest.approx(list(sk.coef_[0]), abs=1e-4)
    assert w[3] == 0.0 and std[2] == 1.0  # a column without values gets no weight


def test_logistic_reference_uses_the_location_without_its_own_label():
    def quake(i, lat, covered):
        return {contract.KEY: f"q{i}", "latitude": lat, "longitude": 10.0, "mag": 5.0, contract.LABEL: covered}

    alone = [quake(1, 35.0, 1.0), quake(2, -35.0, 0.0)]
    counts = ev.cell_counts(alone)
    assert ev.cell_share(alone[0], 0.5, counts, leave_out=True) == pytest.approx(0.5)  # not its own label
    assert ev.cell_share(alone[0], 0.5, counts) == pytest.approx((1 + 10 * 0.5) / (1 + 10))

    train = [quake(i, 35.0, float(i % 10 != 0)) for i in range(200)]  # 90% covered
    train += [quake(200 + i, -35.0, float(i % 10 == 0)) for i in range(200)]  # 10% covered
    ps, _ = ev.logistic_fit_predict(train, [quake(900, 35.0, None), quake(901, -35.0, None)])
    assert ps["q900"] > 0.8 and ps["q901"] < 0.2  # the Bluesky inputs are missing: NULL = 0
    assert ev.logistic_fit_predict(train, []) == ({}, {"fit_seconds": 0.0})


def test_logistic_full_also_knows_depth_and_distance():
    def quake(i, distance, covered):
        return {contract.KEY: f"q{i}", "latitude": 35.0, "longitude": 10.0, "mag": 5.0, "depth_km": 10.0,
                "place_distance_km": distance, "place_name": "Ancud", contract.LABEL: covered}

    train = [quake(i, 20.0, float(i % 10 != 0)) for i in range(200)]  # near the town: 90% covered
    train += [quake(200 + i, 250.0, float(i % 10 == 0)) for i in range(200)]  # far from it: 10% covered
    test = [quake(900, 20.0, None), quake(901, 250.0, None)]
    plain, _ = ev.logistic_fit_predict(train, test)
    full, _ = ev.logistic_full_fit_predict(train, test)
    assert plain["q900"] == pytest.approx(plain["q901"])  # one cell, one magnitude: the reference cannot tell
    # not 0.9 / 0.1: in one cell the leave-one-out share of a training row alone tells its label, and takes
    # part of the weight; the test rows get the same share
    assert full["q900"] - full["q901"] > 0.3
    assert len(ev.logistic_inputs(train[0], 0.5)) == 7
    above_sea = dict(train[0], depth_km=-1.2, place_distance_km=None, place_name=None)
    assert ev.logistic_inputs(above_sea, 0.5, full=True)[7:] == [0.0, 0.0, 1.0]  # depth < 0 as 0; no place


def test_logistic_reference_in_every_scenario():
    rows = two_years(2400)
    for scenario in ev.SCENARIOS:
        srows = [ev.scenario_row(r, scenario) for r in rows]
        predictions, fits = ev.retrained(srows, ev.logistic_fit_predict, 2)
        assert len(predictions) == len(ev.tested(srows, ev.TEST_START, ev.TEST_END)) == sum(f["n_test"] for f in fits)
        assert all(0.0 < p.p < 1.0 for p in predictions)


def test_column_auc_without_a_model():
    rows = [{contract.LABEL: 1.0, "a": 5, "b": None}, {contract.LABEL: 0.0, "a": 1, "b": 2},
            {contract.LABEL: None, "a": 0, "b": 0}]
    out = {c["column"]: c for c in ev.column_auc(rows, ["a", "b"])}
    assert out["a"]["roc_auc"] == 1.0 and out["b"]["roc_auc"] == 0.0  # NULL counts as 0
    assert out["a"]["share_above_0"] == 1.0 and out["b"]["share_above_0"] == 0.5


# ---------------------------------------------------------------- bootstrap of days

def test_bootstrap_draws_whole_days_and_pairs_the_series():
    days = [d for d in range(30) for _ in range(5)]  # 30 days, 5 earthquakes each
    y = np.array([1.0 if d % 3 == 0 else 0.0 for d in days])  # a day is all covered or all not
    rng = np.random.default_rng(0)
    good = np.clip(y * 0.6 + rng.random(len(y)) * 0.4, 0, 1)
    noise = rng.random(len(y))
    draws = ev.bootstrap({"good": good, "same": good.copy(), "noise": noise}, y, days, resamples=200, seed=1)
    # whole days: the covered share of every sample is a multiple of 1/30
    shares = []
    rng2 = np.random.default_rng(1)
    groups = ev.day_groups(days)
    for _ in range(5):
        idx = np.concatenate([groups[g] for g in rng2.integers(0, len(groups), len(groups))])
        shares.append(y[idx].mean() * 30)
    assert all(abs(s - round(s)) < 1e-9 for s in shares)
    assert np.allclose(draws["good"]["roc_auc"], draws["same"]["roc_auc"], equal_nan=True)  # same draws
    assert ev.interval(draws["good"]["roc_auc"] - draws["same"]["roc_auc"])["high"] == 0.0
    again = ev.bootstrap({"good": good}, y, days, resamples=200, seed=1)
    assert np.array_equal(again["good"]["brier"], draws["good"]["brier"])  # reproducible
    ci = ev.interval(draws["good"]["roc_auc"] - draws["noise"]["roc_auc"])
    assert ci["low"] > 0  # the good series is clearly better


def test_score_gives_intervals_by_magnitude_month_and_differences():
    rows = [r for r in two_years(1500) if r["t0"] >= datetime(2025, 1, 1) and r[contract.LABEL] is not None]
    rng = random.Random(2)
    good = [ev.Prediction(r[contract.KEY], r["t0"], 1 / (1 + math.exp(-(2.2 * (r["mag"] - 5.6)))))
            for r in rows]
    noise = [ev.Prediction(r[contract.KEY], r["t0"], rng.random()) for r in rows]
    result = ev.score({"good": good, "noise": noise}, rows, comparisons=[("good", "noise"), ("good", "missing")],
                      resamples=100)
    assert result["n"] == len(rows)
    all_good = result["series"]["good"]["all"]
    assert all_good["roc_auc_ci"]["low"] <= all_good["roc_auc"] <= all_good["roc_auc_ci"]["high"]
    assert set(result["series"]["good"]) >= {"all", "M4.5-4.9", "M5.0-5.9", "M6.0+", "2025-01", "2025-12"}
    assert sum(result["series"]["good"][b]["n"] for b in ("M4.5-4.9", "M5.0-5.9", "M6.0+")) == len(rows)
    (comparison,) = result["comparisons"]  # the pair with a missing series is skipped
    assert comparison["roc_auc"] == pytest.approx(all_good["roc_auc"] - result["series"]["noise"]["all"]["roc_auc"])
    assert comparison["roc_auc_ci"]["low"] > 0
    assert (comparison["subset"], comparison["n"]) == ("all", len(rows))


def test_score_by_distance_and_group_with_differences_in_the_subsets():
    rows = with_aftershocks([r for r in two_years(1500)
                             if r["t0"] >= datetime(2025, 1, 1) and r[contract.LABEL] is not None])
    rng = random.Random(3)
    good = [ev.Prediction(r[contract.KEY], r["t0"], 1 / (1 + math.exp(-(2.2 * (r["mag"] - 5.6))))) for r in rows]
    noise = [ev.Prediction(r[contract.KEY], r["t0"], rng.random()) for r in rows]
    result = ev.score({"good": good, "noise": noise}, rows, comparisons=[("good", "noise")], resamples=50)
    good_scores, noise_scores = result["series"]["good"], result["series"]["noise"]
    assert sum(good_scores[b]["n"] for b in ev.DISTANCE_BINS) == len(rows)
    assert all(good_scores[b]["n"] > 0 for b in ev.DISTANCE_BINS)
    assert good_scores["aftershock"]["n"] == sum(1 for r in rows if r[ev.AFTERSHOCK])
    assert good_scores["independent"]["n"] + good_scores["aftershock"]["n"] == len(rows)
    by_subset = {c["subset"]: c for c in result["subset_comparisons"]}
    # magnitude, distance and group; not the months (there only the metrics)
    assert set(by_subset) == {b for b, _, _ in ev.MAG_BINS} | set(ev.DISTANCE_BINS) | set(ev.GROUPS)
    for subset, c in by_subset.items():
        assert c["n"] == good_scores[subset]["n"]
        assert c["roc_auc"] == pytest.approx(good_scores[subset]["roc_auc"] - noise_scores[subset]["roc_auc"])
        assert c["roc_auc_ci"]["low"] <= c["roc_auc"] <= c["roc_auc_ci"]["high"]

    # independent earthquakes only (the default): the aftershocks are not scored, no group subsets
    independent = ev.population(rows)
    kept = {r[contract.KEY] for r in independent if r[contract.LABEL] is not None}
    result = ev.score({"good": [p for p in good if p.id in kept]}, independent, resamples=20)
    assert result["n"] == len(kept) == sum(1 for r in rows if not r[ev.AFTERSHOCK])
    assert not set(result["series"]["good"]) & set(ev.GROUPS)
