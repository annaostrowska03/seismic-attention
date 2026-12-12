"""Evaluation of the batch model (batch_model.py, Anna) with Spark, as scripts/run_model_eval.py runs it: trained
through the contract on the labels known at the start of each test period (src/seismic_attention/model/evaluation.py).

Needs Java; locally, as the cluster runs it: python scripts/run_spark_tests.py -k evaluation
"""
import os
import shutil
from datetime import datetime, timedelta

import pytest

if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
    pytest.skip("Java not found - run Spark tests with: python scripts/run_spark_tests.py",
                allow_module_level=True)

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from seismic_attention.model import contract  # noqa: E402
from seismic_attention.model import evaluation as ev  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("test-model-evaluation")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.jars.packages", "")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_batch_model_retrained_and_frozen_through_the_contract(spark):
    rows = contract.without(contract.synthetic_rows(2400, seed=11), label=False)
    start, step = datetime(2024, 1, 1), (datetime(2026, 1, 1) - datetime(2024, 1, 1)) / 2400
    for i, row in enumerate(rows):
        row["t0"] = start + step * i
    fit_predict = ev.batch_fit_predict(spark)

    for scenario in ("usgs", "usgs_t0_t15"):
        srows = [ev.scenario_row(r, scenario) for r in rows]  # columns outside the scenario are NULL
        predictions, fits = ev.retrained(srows, fit_predict, n_folds=2)
        assert [f["start"] for f in fits] == ["2025-01-01", "2025-07-01"]
        assert all(f["n_train"] == len(ev.known_by(srows, datetime.fromisoformat(f["start"]))) for f in fits)
        in_2025 = [r for r in rows if r["t0"] >= datetime(2025, 1, 1)]
        assert sorted(p.id for p in predictions) == sorted(r[contract.KEY] for r in in_2025)
        assert all(0.0 <= p.p <= 1.0 for p in predictions)
        y = {r[contract.KEY]: r[contract.LABEL] for r in rows}
        # the made-up coverage depends on the magnitude: the placeholder learns it even from USGS alone
        assert ev.roc_auc([p.p for p in predictions], [y[p.id] for p in predictions]) > 0.7

    frozen, fits = ev.frozen(srows, fit_predict)
    assert fits[0]["n_train"] == len(ev.known_by(srows, datetime(2025, 1, 1)))
    assert all(r["t0"] + timedelta(hours=48) <= datetime(2025, 1, 1)
               for r in ev.known_by(srows, datetime(2025, 1, 1)))
    assert len(frozen) == len(predictions)
