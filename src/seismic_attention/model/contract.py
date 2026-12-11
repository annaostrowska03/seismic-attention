"""What the media-coverage models get and must return, so that the replay can run them (docs/replay.md, section 4).

The replay trains and calls the two models of this folder by itself:
    batch_model.py   (Anna)     trained by the batch layer at every simulated midnight, on the labels known then
    online_model.py  (Norbert)  River; predicts every earthquake and learns its label when it arrives
Both get one row per earthquake with the columns INPUT_COLUMNS: everything a live system knows 15 minutes
after T0. Both return the probability that the earthquake is covered by the media (``covered``: a GDELT
article within 48 h, labels.py). The label is known only 48 h after T0.

tests/test_model_contract.py checks both models against this file. CI runs it on Python 3.11 and on
Python 3.8 with the library versions of the cluster (docker/airflow/requirements.txt).
"""
import calendar
import math
import random
from datetime import datetime, timedelta
from typing import Dict, Iterable, List, Mapping, Optional

from seismic_attention.features import usgs_features

# name -> Spark SQL type. Every value may be NULL (None in Python), e.g. t15_lift without posts in the
# 24 h before T0, place_* when USGS gives no town, t15_peak_minute without posts.
USGS_COLUMNS = {  # from the USGS event: features.usgs_features (Anna's USGS features)
    "mag": "double", "depth_km": "double", "latitude": "double", "longitude": "double",
    "hour_utc": "int", "hour_local": "int", "weekday": "int",
    "place_distance_km": "double", "place_name": "string", "place_region": "string",
}
BLUESKY_COLUMNS = {  # from the Bluesky feature table (docs/bluesky_features.md, section 2)
    "window_complete": "boolean", "t0_base_per_min": "double", "t0_posts_60m": "bigint",
    "t15_posts_all": "bigint", "t15_posts": "bigint", "t15_authors": "bigint", "t15_lift": "double",
    "t15_peak_per_min": "bigint", "t15_peak_minute": "int", "t15_posts_place": "bigint",
    "t15_concurrent_quakes": "bigint",
}
INPUT_COLUMNS = dict(USGS_COLUMNS, **BLUESKY_COLUMNS)
KEY = "id"
LABEL = "covered"  # in training data: 1.0 = covered by the media, 0.0 = not (double, as Spark ML wants it)
# Known only at T0 + 60 min, after the prediction: never a model input (also the label and the key).
FORBIDDEN_PREFIXES = ("eda_t60_",)

# Time limits (tests/test_model_contract.py, on 15,000 earthquakes = the size of the whole period):
FIT_SECONDS_MAX = 180  # batch: one training, local Spark with 2 cores. The replay trains at every midnight.
ONLINE_SECONDS_MAX = 60  # online: predict and learn all 15,000 one by one (the warm start does this)
PREDICT_MS_MAX = 20  # online: one prediction on average (the speed layer predicts on the driver)


def check_columns(columns: Iterable[str]) -> None:
    """ValueError if a column is not a model input known at T0 + 15 min."""
    for column in columns:
        if column.startswith(FORBIDDEN_PREFIXES):
            raise ValueError(f"{column} is known only at T0 + 60 min: it cannot be a model input")
        if column not in INPUT_COLUMNS:
            raise ValueError(f"{column} is not in contract.INPUT_COLUMNS: {sorted(INPUT_COLUMNS)}")


def spark_schema(columns: Iterable[str] = tuple(INPUT_COLUMNS), label: bool = False) -> str:
    """DDL schema of the rows the models get: id, the columns, and ``covered`` if ``label``."""
    parts = [f"{KEY} string"] + [f"{c} {INPUT_COLUMNS[c]}" for c in columns]
    return ", ".join(parts + ([f"{LABEL} double"] if label else []))


def epoch_ms(t: datetime) -> int:
    """UTC datetime (naive = UTC, as in the Spark jobs, or aware) -> epoch milliseconds."""
    return calendar.timegm(t.utctimetuple()) * 1000 + t.microsecond // 1000


def model_row(quake: Mapping, features: Mapping) -> Dict:
    """One earthquake as both models get it.

    quake:    the USGS event: id, time (datetime, UTC), mag, depth_km, latitude, longitude, place
    features: its Bluesky features (a row of the feature table or of the stream, BLUESKY_COLUMNS)
    """
    usgs = usgs_features(quake["mag"], quake["depth_km"], quake["latitude"], quake["longitude"],
                         epoch_ms(quake["time"]), quake["place"])
    row = {KEY: quake["id"]}
    row.update((c, usgs[c]) for c in USGS_COLUMNS)
    row.update((c, features.get(c)) for c in BLUESKY_COLUMNS)
    return row


def to_spark(spark, rows: List[Mapping], label: bool = False):
    """Rows of model_row (plus ``covered`` if ``label``) -> Spark DataFrame with the schema spark_schema()."""
    kinds = dict(INPUT_COLUMNS, **{KEY: "string", LABEL: "double"})
    columns = [KEY] + list(INPUT_COLUMNS) + ([LABEL] if label else [])
    data = [tuple(_cast(row.get(c), kinds[c]) for c in columns) for row in rows]
    return spark.createDataFrame(data, spark_schema(label=label))


def to_pandas(rows: List[Mapping], columns: Iterable[str]):
    """Rows -> pandas DataFrame for LightGBM: numbers as float (None -> NaN), strings as "category"."""
    import pandas as pd

    columns = list(columns)
    frame = pd.DataFrame([[row.get(c) for c in columns] for row in rows], columns=columns)
    for column in columns:
        if INPUT_COLUMNS[column] == "string":
            frame[column] = frame[column].astype("category")
        else:
            frame[column] = pd.to_numeric(frame[column], errors="coerce").astype(float)
    return frame


def p_covered(proba: Mapping) -> float:
    """River's predict_proba_one result -> probability of ``covered`` (0.5 before anything is learnt)."""
    if not proba:
        return 0.5
    return float(proba.get(True, proba.get(1, 0.0)))


def _cast(value, kind: str):
    if value is None or kind == "string":
        return value
    if kind in ("int", "bigint"):
        return int(value)
    if kind == "boolean":
        return bool(value)
    return float(value)


# ---------------------------------------------------------------- made-up earthquakes for the tests

REGIONS = ["Japan", "Indonesia", "Chile", "Tonga", "Alaska", None]


def synthetic_rows(n: int, seed: int = 0) -> List[Dict]:
    """``n`` made-up earthquakes with INPUT_COLUMNS, ``covered`` and the forbidden eda_t60_* columns, for
    tests. Coverage depends on the magnitude and the posts, so a model can learn it."""
    rng = random.Random(seed)
    start = datetime(2025, 1, 1)
    rows = []
    for i in range(n):
        mag = round(4.5 + rng.expovariate(2.0), 1)
        base = rng.choice([0.0, rng.uniform(0.01, 3.0)])
        posts = int(rng.expovariate(1.0 / max(0.2, (mag - 4.3) * 8)))
        place = rng.random() < 0.6
        quake = {"id": f"syn{i:05d}", "time": start + timedelta(minutes=37 * i), "mag": mag,
                 "depth_km": round(rng.uniform(1, 600), 1), "latitude": round(rng.uniform(-60, 70), 3),
                 "longitude": round(rng.uniform(-180, 180), 3),
                 "place": (f"{rng.randint(1, 300)} km N of Town{i % 40}, {rng.choice(REGIONS[:-1])}" if place
                           else rng.choice(["south of the Fiji Islands", "Mid-Atlantic Ridge", ""]))}
        features = {
            "window_complete": rng.random() > 0.01, "t0_base_per_min": base,
            "t0_posts_60m": int(rng.expovariate(0.2)), "t15_posts_all": posts + int(rng.expovariate(0.5)),
            "t15_posts": posts, "t15_authors": max(0, posts - int(rng.expovariate(1.0))),
            "t15_lift": (posts / (15 * base)) if base > 0 else None,
            "t15_peak_per_min": min(posts, int(rng.expovariate(0.3))),
            "t15_peak_minute": rng.randint(0, 14) if posts else None,
            "t15_posts_place": int(posts * rng.random() * 0.5), "t15_concurrent_quakes": rng.randint(0, 3),
        }
        row = model_row(quake, features)
        z = 2.2 * (mag - 5.6) + 0.6 * math.log1p(posts) - 0.8
        row[LABEL] = 1.0 if rng.random() < 1 / (1 + math.exp(-z)) else 0.0
        row.update({"eda_t60_posts": posts * 4, "eda_t60_posts_all": posts * 5, "eda_t60_peak_per_min": posts,
                    "eda_t60_peak_minute": 3, "eda_t60_posts_place": posts})
        rows.append(row)
    return rows


def without(rows: List[Mapping], prefixes=FORBIDDEN_PREFIXES, label: bool = True) -> List[Dict]:
    """Copies of ``rows`` without the forbidden columns (and without the label if ``label``)."""
    drop = (lambda c: c.startswith(prefixes) or (label and c == LABEL))
    return [{k: v for k, v in row.items() if not drop(k)} for row in rows]


def scrambled(rows: List[Mapping], seed: int = 1) -> List[Dict]:
    """Copies of ``rows`` whose forbidden columns and label are replaced by noise: a model that uses only the
    allowed inputs gives the same predictions for them."""
    rng = random.Random(seed)
    out = []
    for row in rows:
        copy = dict(row)
        for key in copy:
            if key.startswith(FORBIDDEN_PREFIXES):
                copy[key] = rng.randint(0, 10000)
        copy[LABEL] = float(rng.random() < 0.5)
        out.append(copy)
    return out


def optional(value: Optional[float], default: float = 0.0) -> float:
    """None -> ``default``; for features that may be NULL."""
    return default if value is None else float(value)
