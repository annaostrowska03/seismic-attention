"""Online model: will an earthquake be covered by the media? Learned one earthquake at a time with River
(Norbert, issue #20).

The replay imports this file by itself and runs it on the Spark driver (the Airflow container):
    model = create_model()                     once: the batch layer first learns the history (warm start)
    model.predict_proba_one(features(row))     every earthquake, 15 min after T0 (speed layer)
    model.learn_one(features(row), covered)    when its label arrives, 48 h after T0 (test-then-train)
Once a simulated day the model is saved with pickle to the registry on HDFS (hdfs:///models/coverage/online).
To plug in your model, change only this file:

TODO (Norbert):
  1. features(): the inputs of your model, from the columns of contract.INPUT_COLUMNS (never eda_t60_*).
  2. create_model(): your River model or pipeline instead of the placeholder.
  3. Check it:  python scripts/run_spark_tests.py -k contract   (Python 3.8, river 0.19.0 as in the
     cluster); CI runs the same tests on every pull request.

Environment: Python 3.8 (no "list[str]", "X | Y" or "match") and river 0.19.0, numpy 1.24.4
(docker/airflow/requirements.txt). The newest River needs Python 3.10+, so check that what you use
exists in 0.19.0. Only the driver runs this code: no Spark here.
"""
import math
from typing import Dict, Mapping


def features(row: Mapping) -> Dict[str, float]:
    """row: one earthquake, the columns of contract.INPUT_COLUMNS (values may be None).
    returns: the dict the model learns from and predicts on (numbers; River takes dicts)."""
    # TODO (Norbert): your inputs. Placeholder: magnitude and 5 log-scaled Bluesky counts.
    def log_count(column):
        value = row.get(column)
        return math.log1p(max(float(value), 0.0)) if value is not None else 0.0

    return {
        "mag": float(row["mag"]),
        "log_posts": log_count("t15_posts"),
        "log_lift": log_count("t15_lift"),  # NULL lift (no human posts in the 24 h before) -> 0
        "log_place": log_count("t15_posts_place"),
        "log_before": log_count("t0_posts_60m"),
        "concurrent": float(min(row.get("t15_concurrent_quakes") or 0, 10)),
    }


def create_model():
    """A new River classifier or pipeline, not trained yet: predict_proba_one(x) -> {False: p0, True: p1},
    learn_one(x, y) with y = True/False. The time limits are in contract.py."""
    from river import compose, linear_model, optim, preprocessing

    # TODO (Norbert): replace this placeholder (scaled logistic regression) with your model.
    return compose.Pipeline(preprocessing.StandardScaler(),
                            linear_model.LogisticRegression(optimizer=optim.SGD(0.05)))
