"""The batch model itself: its inputs, NULL handling, that it learns from the location,
and that the pipeline has only Spark ML stages and Spark SQL (no Python UDFs: the Spark workers have no numpy).
The contract (time limit on 15,000 earthquakes, output columns, registry): test_model_contract_spark.py.

Needs Java; locally, as the cluster runs it: python scripts/run_spark_tests.py -k batch_model
"""
import os
import random
import re
import shutil

import pytest

from seismic_attention.model import batch_model, contract

SPARK = bool(shutil.which("java") or os.environ.get("JAVA_HOME"))
needs_spark = pytest.mark.skipif(not SPARK, reason="Java not found - run Spark tests with: "
                                                   "python scripts/run_spark_tests.py")


def test_inputs_are_allowed_columns():
    assert batch_model.FORMAT == "spark_ml"
    contract.check_columns(batch_model.INPUT_COLUMNS)
    assert len(set(batch_model.INPUT_COLUMNS)) == len(batch_model.INPUT_COLUMNS)
    for column in ("latitude", "longitude", "depth_km", "place_distance_km"):
        assert column in batch_model.INPUT_COLUMNS, f"the location column {column} should be a model input"


def test_features_use_only_the_input_columns():
    words = set()
    for expression in batch_model.FEATURES.values():
        words |= set(re.findall(r"\b[a-z][a-z0-9_]*\b", expression))  # Spark SQL keywords are upper case
    assert words <= set(batch_model.INPUT_COLUMNS), f"not in INPUT_COLUMNS: {words - set(batch_model.INPUT_COLUMNS)}"
    assert set(batch_model.INPUT_COLUMNS) <= words, \
        f"inputs that no feature uses: {set(batch_model.INPUT_COLUMNS) - words}"
    assert all(name.startswith("x_") for name in batch_model.FEATURES), "features must not overwrite inputs"


@pytest.fixture(scope="module")
def spark():
    if not SPARK:
        pytest.skip("Java not found - run Spark tests with: python scripts/run_spark_tests.py")
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]").appName("test-batch-model")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.jars.packages", "")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def located_rows(n: int, seed: int):
    """Made-up earthquakes whose coverage depends only on where they are: covered near Japan (30-45 N,
    130-145 E), not elsewhere, with 10% of the labels flipped. Magnitude and posts carry no signal."""
    rng = random.Random(seed)
    rows = contract.without(contract.synthetic_rows(n, seed=seed), label=True)
    for row in rows:
        japan = rng.random() < 0.4
        row["latitude"] = rng.uniform(30, 45) if japan else rng.uniform(-60, 25)
        row["longitude"] = rng.uniform(130, 145) if japan else rng.uniform(-180, 120)
        row[contract.LABEL] = float(japan != (rng.random() < 0.1))
    return rows


@pytest.fixture(scope="module")
def located(spark):
    from seismic_attention.replay.models import train_batch

    rows = located_rows(1500, seed=3)
    _, model, info = train_batch(spark, rows[:1200])
    return model, info, rows[1200:]


@needs_spark
def test_model_learns_the_location(spark, located):
    from seismic_attention.replay.models import auc, predict_batch

    model, info, held_out = located
    ps = predict_batch(spark, "spark_ml", model, info["columns"], contract.without(held_out))
    score = auc([ps[r[contract.KEY]] for r in held_out], [int(r[contract.LABEL]) for r in held_out])
    assert score > 0.85, f"coverage that depends only on the location should be learnt (AUC {score:.3f})"


@needs_spark
def test_model_predicts_rows_with_all_inputs_null(spark, located):
    from seismic_attention.replay.models import predict_batch

    model, info, _ = located
    rows = [dict({c: None for c in contract.INPUT_COLUMNS}, id=f"null{i}") for i in range(3)]
    ps = predict_batch(spark, "spark_ml", model, info["columns"], rows)
    assert sorted(ps) == ["null0", "null1", "null2"]
    assert all(0.0 <= p <= 1.0 for p in ps.values())


@needs_spark
def test_pipeline_is_gradient_boosting_without_python_code(located):
    from pyspark.ml.classification import GBTClassificationModel
    from pyspark.ml.feature import SQLTransformer, VectorAssembler

    model, _, _ = located
    assert [type(s) for s in model.stages] == [SQLTransformer, VectorAssembler, GBTClassificationModel]
    gbt = model.stages[-1]
    assert gbt.getNumTrees == batch_model.TREES and gbt.numFeatures == len(batch_model.FEATURES)
    assert "udf" not in model.stages[0].getStatement().lower()
