"""Batch model: will an earthquake be covered by the media? (Anna)

The replay imports this file by itself. Its batch layer calls train() at every simulated midnight and saves
the model in the registry on HDFS (hdfs:///models/coverage/batch). Its speed layer predicts every
earthquake 15 min after T0 with the newest model.

Model: gradient-boosted trees (Spark ML GBTClassifier, 100 trees of depth 5). What matters most is where the
earthquake is, so the trees split the epicentre directly: latitude, longitude, two diagonal coordinates
(latitude +/- longitude) and the position on the globe (cos/sin of the longitude times cos of the latitude),
which let shallow trees cut regions that are not aligned with the meridians. Also the depth, the distance to
the place named by USGS (-1 = no named place), the magnitude, the local hour and the Bluesky counts of the
first 15 minutes (log-scaled). The region name (place_region) is left out: as a categorical input it scored
lower in the evaluation than the coordinates alone.

Check it:  python scripts/run_spark_tests.py -k "contract or batch_model"   (Python 3.8, cluster libraries)
Score it:  python scripts/run_model_eval.py --models batch,baselines   (line batch:retrained:usgs_t0_t15)

Environment: Python 3.8 (no "list[str]", "X | Y" or "match"), the versions in docker/airflow/requirements.txt.
No Python UDFs in the pipeline: the Spark workers have no numpy. Every input may be NULL, so each one is
COALESCEd in Spark SQL before the VectorAssembler.
"""
from typing import Dict, List

from seismic_attention.model.contract import LABEL

FORMAT = "spark_ml"

INPUT_COLUMNS: List[str] = ["mag", "depth_km", "latitude", "longitude", "hour_local", "place_distance_km",
                            "t0_posts_60m", "t15_posts", "t15_posts_place", "t15_lift", "t15_concurrent_quakes"]

# model input -> Spark SQL expression on INPUT_COLUMNS (in this order in the feature vector)
FEATURES: Dict[str, str] = {
    "x_mag": "COALESCE(mag, 0D)",
    "x_depth": "COALESCE(depth_km, 0D)",
    "x_lat": "COALESCE(latitude, 0D)",
    "x_lon": "COALESCE(longitude, 0D)",
    "x_lat_plus_lon": "COALESCE(latitude + longitude, 0D)",
    "x_lat_minus_lon": "COALESCE(latitude - longitude, 0D)",
    "x_globe_x": "COALESCE(COS(RADIANS(latitude)) * COS(RADIANS(longitude)), 0D)",
    "x_globe_y": "COALESCE(COS(RADIANS(latitude)) * SIN(RADIANS(longitude)), 0D)",
    "x_distance": "COALESCE(place_distance_km, -1D)",  # NULL = no named place, its own branch of the trees
    "x_hour": "COALESCE(CAST(hour_local AS DOUBLE), -1D)",
    "x_before": "LOG1P(GREATEST(COALESCE(CAST(t0_posts_60m AS DOUBLE), 0D), 0D))",
    "x_posts": "LOG1P(GREATEST(COALESCE(CAST(t15_posts AS DOUBLE), 0D), 0D))",
    "x_place": "LOG1P(GREATEST(COALESCE(CAST(t15_posts_place AS DOUBLE), 0D), 0D))",
    "x_lift": "LOG1P(GREATEST(COALESCE(t15_lift, 0D), 0D))",  # NULL lift (no baseline) -> 0
    "x_concurrent": "LEAST(COALESCE(CAST(t15_concurrent_quakes AS DOUBLE), 0D), 10D)",
}

# Spark has no checkpoint directory here, so the lineage of the GBT grows with every tree: 200 trees made
# StackOverflowError in task serialization; 100 trees of depth 5 score about as well and train faster.
TREES = 100
DEPTH = 5
STEP = 0.1
SUBSAMPLE = 0.8  # each tree sees 80% of the earthquakes
MIN_PER_LEAF = 10
SEED = 42


def train(train_df):
    """Train the model on all earthquakes with a known label.

    train_df: Spark DataFrame, one row per earthquake: "id", the columns INPUT_COLUMNS above (values may
              be NULL; the types are in contract.INPUT_COLUMNS) and "covered" (1.0 = covered by the media,
              0.0 = not). About 15,000 rows for the whole period. At most contract.FIT_SECONDS_MAX seconds.
              The speed layer calls transform() on the same columns, without "covered".
    returns:  a fitted pyspark.ml.PipelineModel. model.transform(df) keeps the columns of df and adds
              "probability" = [P(not covered), P(covered)].
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.feature import SQLTransformer, VectorAssembler

    inputs = SQLTransformer(statement="SELECT *, " + ", ".join(f"{e} AS {name}" for name, e in FEATURES.items())
                            + " FROM __THIS__")
    assemble = VectorAssembler(inputCols=list(FEATURES), outputCol="x_vector")
    classifier = GBTClassifier(featuresCol="x_vector", labelCol=LABEL, maxIter=TREES, maxDepth=DEPTH,
                               stepSize=STEP, subsamplingRate=SUBSAMPLE, minInstancesPerNode=MIN_PER_LEAF,
                               seed=SEED)
    return Pipeline(stages=[inputs, assemble, classifier]).fit(train_df)


def train_lightgbm(features, covered):
    """FORMAT = "lightgbm" (alternative, not used): train on the driver with pandas.

    features: pandas DataFrame with the columns INPUT_COLUMNS: numbers as float (NULL -> NaN), strings
              (place_name, place_region) as "category".
    covered:  pandas Series of 0/1, same order.
    returns:  a fitted lightgbm.Booster whose predict(features) gives P(covered).
    """
    raise NotImplementedError("the batch model is a Spark ML GBTClassifier (FORMAT = 'spark_ml'); see train()")
