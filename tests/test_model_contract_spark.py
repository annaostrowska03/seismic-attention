"""Contract of the media-coverage models, part 2 (Spark): the batch model (batch_model.py, Anna) and the
model registry on a Hadoop file system. Part 1 (online model, columns, Python 3.8): test_model_contract.py.

Needs Java; locally, as the cluster runs it: python scripts/run_spark_tests.py -k contract
Each failure message says what to change. What the models get and return: src/seismic_attention/model/contract.py.
"""
import os
import shutil

import pytest

if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
    pytest.skip("Java not found - run Spark tests with: python scripts/run_spark_tests.py",
                allow_module_level=True)

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from seismic_attention.model import batch_model, contract  # noqa: E402
from seismic_attention.replay.models import auc, predict_batch, train_batch  # noqa: E402
from seismic_attention.replay.registry import HadoopFiles, Registry  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("test-model-contract")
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


@pytest.fixture(scope="module")
def trained(spark):
    """The batch model trained on 15,000 made-up earthquakes (the size of the whole period)."""
    rows = contract.synthetic_rows(16000, seed=8)
    fmt, model, info = train_batch(spark, rows[:15000])
    return fmt, model, info, rows[15000:]


def test_batch_model_trains_within_the_time_limit(trained):
    _, _, info, _ = trained
    assert info["n_train"] == 15000
    assert info["fit_seconds"] <= contract.FIT_SECONDS_MAX, \
        f"training on 15,000 earthquakes took {info['fit_seconds']} s (limit {contract.FIT_SECONDS_MAX} s): " \
        "the replay trains it at every simulated midnight"


def test_batch_model_gives_one_probability_per_earthquake(spark, trained):
    fmt, model, info, held_out = trained
    rows = contract.without(held_out)  # the speed layer gives only id + the input columns, no label
    ps = predict_batch(spark, fmt, model, info["columns"], rows)
    assert sorted(ps) == sorted(r[contract.KEY] for r in rows), "one prediction per earthquake, keyed by id"
    assert all(0.0 <= p <= 1.0 for p in ps.values()), "P(covered) must be between 0 and 1"
    score = auc([ps[r[contract.KEY]] for r in held_out], [int(r[contract.LABEL]) for r in held_out])
    assert score > 0.6, f"the model should beat chance on made-up data (AUC {score:.3f})"


def test_spark_ml_output_columns(spark, trained):
    fmt, model, info, held_out = trained
    if fmt != "spark_ml":
        assert fmt == "lightgbm"  # checked through predict_batch above
        return
    from pyspark.ml.functions import vector_to_array

    frame = contract.to_spark(spark, contract.without(held_out)).select(contract.KEY, *info["columns"])
    out = model.transform(frame)
    assert contract.KEY in out.columns, "transform() must keep the column id"
    assert "probability" in out.columns, "transform() must add 'probability' (any Spark ML classifier does)"
    sums = out.select(vector_to_array("probability").alias("p")).collect()
    assert all(len(r["p"]) == 2 and abs(sum(r["p"]) - 1) < 1e-6 for r in sums), \
        "probability must be [P(not covered), P(covered)]"
    assert out.count() == len(held_out), "transform() must not drop or add rows"


def test_batch_model_survives_the_registry_on_a_hadoop_file_system(spark, trained, tmp_path):
    fmt, model, info, held_out = trained
    registry = Registry(f"file://{tmp_path}/models", HadoopFiles(spark))
    version = registry.register("batch", model, fmt, "2025-12-05T00:00:00Z", info)
    reader = Registry(f"file://{tmp_path}/models", HadoopFiles(spark))  # the speed layer, another process
    record = reader.latest("batch", at="2025-12-05T00:15:00Z")
    assert version == 1 and record["format"] == fmt and record["info"]["columns"] == info["columns"]
    rows = contract.without(held_out)
    again = reader.load(record)
    assert predict_batch(spark, fmt, again, info["columns"], rows) == \
        pytest.approx(predict_batch(spark, fmt, model, info["columns"], rows))
    assert reader.latest("batch", at="2025-12-04T23:59:00Z") is None


def test_registry_on_hadoop_keeps_bytes_and_records(spark, tmp_path):
    files = HadoopFiles(spark)
    registry = Registry(f"file://{tmp_path}/models", files)
    data = {"weights": [0.5, -1.25], "text": "zażółć 青森"}
    assert registry.register("online", data, "pickle", "2025-12-05T00:00:00Z", {"learned": 3}) == 1
    assert registry.register("online", data, "pickle", "2025-12-06T00:00:00Z", {"learned": 4}) == 2
    assert registry.load(registry.latest("online", at="2025-12-05T12:00:00Z")) == data
    assert [r["info"]["learned"] for r in registry.versions("online")] == [3, 4]
    assert files.list(f"file://{tmp_path}/models/online") == ["v0001.json", "v0001.pkl", "v0002.json",
                                                             "v0002.pkl"]
    assert registry.clear() and registry.versions("online") == []


def test_batch_model_module_is_what_the_replay_uses():
    """batch_model.py itself (not a copy): the replay imports this module."""
    from seismic_attention.replay import models

    assert models.batch_model is batch_model
