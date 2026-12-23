"""Tests of the coverage tables of the exploratory analysis (src/seismic_attention/coverage_eda.py).

Needs Java. Without it the module is skipped; run it in the Spark container instead:
    python scripts/run_spark_tests.py -k coverage_eda
Must stay compatible with Python 3.8 (Spark containers).
"""
import os
import shutil
from datetime import datetime

import pytest

if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
    pytest.skip("Java not found - run Spark tests with: python scripts/run_spark_tests.py",
                allow_module_level=True)

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import (BooleanType, DoubleType, StringType, StructField,  # noqa: E402
                               StructType, TimestampType)

from seismic_attention import coverage_eda  # noqa: E402

SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("time", TimestampType()),
    StructField("mag", DoubleType()),
    StructField("depth_km", DoubleType()),
    StructField("place_distance_km", DoubleType()),
    StructField("aftershock", BooleanType()),
    StructField("covered", BooleanType()),
])

JAN = datetime(2025, 1, 10, 12, 0)
FEB = datetime(2025, 2, 10, 12, 0)

# id, time, mag, depth, distance to the named place, aftershock, covered
ROWS = [
    ("a", JAN, 4.5, 10.0, 5.0, False, True),
    ("b", JAN, 4.99, 9.9, 30.0, False, False),
    ("c", JAN, 5.0, 300.0, None, False, False),
    ("d", JAN, 7.3, 35.0, 250.0, True, True),
    ("e", FEB, 6.2, 70.0, 10.0, True, True),
    ("f", FEB, 5.5, 150.0, None, False, None),   # incomplete GDELT window: no label
    ("g", FEB, 4.6, 0.0, 99.9, True, None),      # aftershock without a label
]


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test-coverage-eda")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        # ignore cluster defaults when run inside the Spark container
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.jars.packages", "")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def quakes(spark):
    return coverage_eda.with_groups(spark.createDataFrame(ROWS, SCHEMA))


def by_id(quakes, column):
    return {r["id"]: r[column] for r in quakes.select("id", column).collect()}


def test_magnitude_bins_use_lower_edges(quakes):
    assert by_id(quakes, "mag_bin") == {"a": 4.5, "b": 4.5, "c": 5.0, "d": 7.0, "e": 6.0, "f": 5.0, "g": 4.5}


def test_place_distance_bins_and_region_only(quakes):
    bins = by_id(quakes, "place_dist_bin_km")
    assert bins == {"a": 0.0, "b": 25.0, "c": coverage_eda.NO_PLACE, "d": 200.0, "e": 10.0,
                    "f": coverage_eda.NO_PLACE, "g": 50.0}


def test_depth_bins_and_month(quakes):
    assert by_id(quakes, "depth_bin_km") == {"a": 10.0, "b": 0.0, "c": 300.0, "d": 35.0, "e": 70.0,
                                             "f": 150.0, "g": 0.0}
    assert by_id(quakes, "month") == {"a": "2025-01", "b": "2025-01", "c": "2025-01", "d": "2025-01",
                                      "e": "2025-02", "f": "2025-02", "g": "2025-02"}


def test_total_counts_and_shares_skip_missing_labels(quakes):
    (row,) = coverage_eda.coverage_by(quakes).collect()
    assert row.asDict() == {
        "quakes": 7, "no_label": 2, "labelled": 5, "pct_all": 60.0,
        "independent": 3, "pct_independent": 33.3,
        "aftershocks": 2, "pct_aftershocks": 100.0,
    }
    assert list(row.asDict()) == coverage_eda.COUNT_COLUMNS


def test_coverage_by_month(quakes):
    rows = {r["month"]: r for r in coverage_eda.coverage_by(quakes, "month").collect()}
    assert list(rows) == ["2025-01", "2025-02"]
    jan, feb = rows["2025-01"], rows["2025-02"]
    assert (jan["quakes"], jan["labelled"], jan["pct_all"]) == (4, 4, 50.0)
    assert (jan["independent"], jan["pct_independent"]) == (3, 33.3)
    # February: one labelled aftershock, no labelled independent earthquake -> share is NULL, not 0
    assert (feb["quakes"], feb["no_label"], feb["labelled"]) == (3, 2, 1)
    assert (feb["independent"], feb["pct_independent"]) == (0, None)
    assert (feb["aftershocks"], feb["pct_aftershocks"]) == (1, 100.0)
