"""Batch model: will an earthquake be covered by the media? (Anna, issue #19)

The replay imports this file by itself. Its batch layer calls train() at every simulated midnight and saves
the model in the registry on HDFS (hdfs:///models/coverage/batch). Its speed layer predicts every
earthquake 15 min after T0 with the newest model. To plug in your model, change only this file:

TODO (Anna):
  1. INPUT_COLUMNS: the columns your model uses, from contract.INPUT_COLUMNS (never eda_t60_*).
  2. train(): your gradient boosting instead of the placeholder logistic regression.
  3. Check it:  python scripts/run_spark_tests.py -k contract   (Python 3.8 and the libraries of the
     cluster, as the replay runs it); CI runs the same tests on every pull request.

Format: Spark ML (FORMAT = "spark_ml", recommended), e.g. pyspark.ml.classification.GBTClassifier: it
trains on the Spark cluster and is saved to HDFS as it is. Alternative: LightGBM (FORMAT = "lightgbm",
train_lightgbm below), trained with pandas on the driver.
Environment: Python 3.8 (no "list[str]", "X | Y" or "match"), the versions in docker/airflow/requirements.txt
(lightgbm 4.6.0, scikit-learn 1.3.2, numpy 1.24.4, pandas 2.0.3). No Python UDFs in the pipeline:
the Spark workers have no numpy.
"""
from typing import List

from seismic_attention.model.contract import LABEL

FORMAT = "spark_ml"  # or "lightgbm"

# TODO (Anna): the columns your model uses (any of contract.INPUT_COLUMNS)
INPUT_COLUMNS: List[str] = ["mag", "t15_posts", "t15_lift", "t15_posts_place", "t0_posts_60m",
                            "t15_concurrent_quakes"]


def train(train_df):
    """FORMAT = "spark_ml": train the model on all earthquakes with a known label.

    train_df: Spark DataFrame, one row per earthquake: "id", the columns INPUT_COLUMNS above (values may
              be NULL; the types are in contract.INPUT_COLUMNS) and "covered" (1.0 = covered by the media,
              0.0 = not). About 15,000 rows for the whole period. At most contract.FIT_SECONDS_MAX seconds.
              The speed layer calls transform() on the same columns, without "covered".
    returns:  a fitted pyspark.ml.PipelineModel. model.transform(df) must keep the columns of df and add
              "probability" = [P(not covered), P(covered)], as every Spark ML classifier does.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.feature import SQLTransformer, StandardScaler, VectorAssembler

    # TODO (Anna): replace this placeholder (logistic regression on 6 log-scaled inputs) with your model.
    inputs = SQLTransformer(statement=(
        "SELECT *, CAST(mag AS DOUBLE) AS x_mag, "
        "LOG1P(GREATEST(COALESCE(CAST(t15_posts AS DOUBLE), 0D), 0D)) AS x_posts, "
        "LOG1P(GREATEST(COALESCE(t15_lift, 0D), 0D)) AS x_lift, "  # NULL lift (no baseline) -> 0
        "LOG1P(GREATEST(COALESCE(CAST(t15_posts_place AS DOUBLE), 0D), 0D)) AS x_place, "
        "LOG1P(GREATEST(COALESCE(CAST(t0_posts_60m AS DOUBLE), 0D), 0D)) AS x_before, "
        "LEAST(COALESCE(CAST(t15_concurrent_quakes AS DOUBLE), 0D), 10D) AS x_concurrent "
        "FROM __THIS__"))
    assemble = VectorAssembler(inputCols=["x_mag", "x_posts", "x_lift", "x_place", "x_before", "x_concurrent"],
                               outputCol="x_vector")
    scale = StandardScaler(inputCol="x_vector", outputCol="x_scaled", withMean=True, withStd=True)
    classifier = LogisticRegression(featuresCol="x_scaled", labelCol=LABEL, regParam=1e-4, maxIter=100)
    return Pipeline(stages=[inputs, assemble, scale, classifier]).fit(train_df)


def train_lightgbm(features, covered):
    """FORMAT = "lightgbm" (alternative): train on the driver with pandas.

    features: pandas DataFrame with the columns INPUT_COLUMNS: numbers as float (NULL -> NaN), strings
              (place_name, place_region) as "category".
    covered:  pandas Series of 0/1, same order.
    returns:  a fitted lightgbm.Booster, e.g. lightgbm.train(params, lightgbm.Dataset(features, covered))
              or LGBMClassifier(...).fit(features, covered).booster_. booster.predict(features) must give
              P(covered); the registry saves it with booster.model_to_string().
    """
    # TODO (Anna, only if you choose LightGBM): set FORMAT = "lightgbm" and train here.
    raise NotImplementedError("set FORMAT = 'lightgbm' and train your LightGBM model in train_lightgbm()")
