"""Model and feature-engineering experiments for the online coverage model.

Use the existing delayed prequential evaluation, with history from 2024-01-01
and validation from 2024-07-01 to 2025-01-01 (UTC, end exclusive). Labels not
known by the validation cutoff are not used for either learning or scoring.
No 2025 events enter the experiment. No HDFS or existing model changes needed.

Python 3.8 / River 0.19.0. Run inside the spark-tests image via
scripts/run_online_experiments.py. The model table is read from the same
local Parquet directory as in the official evaluation.
"""
import argparse
import csv
import gzip
import gc
import hashlib
import json
import math
import os
import pickle
import resource
import signal
import platform
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Dict, Mapping, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from seismic_attention.model import contract, online_model
from seismic_attention.model import evaluation as ev

HISTORY_START = datetime(2024, 1, 1)
VALID_START = datetime(2024, 7, 1)
VALID_END = datetime(2025, 1, 1)
OUT = ROOT / "data" / "processed" / "eval" / "online_experiments"
METRICS = ("roc_auc", "pr_auc", "brier", "log_loss")
NUM = "num_"
BIN = "bin_"


# ---------------------------------------------------------------- configurations
@dataclass(frozen=True)
class FeatureConfig:
    stage: int
    grids: Tuple[int, ...] = ()
    coordinates: bool = True
    # None = all F1 groups; an empty tuple = no F1 inputs.
    groups: Optional[Tuple[str, ...]] = None
    coordinate_mode: str = "all"  # all, raw, or sphere
    scale_coordinates: bool = False  # fixed, not learned
    bluesky: bool = False  # add Bluesky without implicitly adding time
    bluesky_place_count: bool = True  # optional indirect-place ablation
    physical_weight: Optional[float] = None  # fixed relative to latitude amplitude
    physical_reference: float = 1.0  # 90 degrees (raw) or 1 (scaled)
    selected_bluesky: Tuple[str, ...] = ()
    bluesky_weight: float = 0.25
    bluesky_residual: bool = False


F1_GROUPS = {
    "mag": ("num_mag", "bin_mag_missing"),
    "depth": ("num_depth", "bin_depth_missing"),
    "distance_value": ("num_distance",),
    "distance_missing": ("bin_distance_missing",),
    "has_place": ("bin_has_place_name",),
}
GRIDS = (20, 10, 5)
FEATURE_CONFIGS = {
    "F0": FeatureConfig(0),
    "F1": FeatureConfig(1),
    "F2": FeatureConfig(2),
    "F3": FeatureConfig(3),
    "F4": FeatureConfig(4, GRIDS),
    "F4-20": FeatureConfig(4, (20,)),
    "F4-10": FeatureConfig(4, (10,)),
    "F4-5": FeatureConfig(4, (5,)),
    "F5": FeatureConfig(5, GRIDS),
    "F6": FeatureConfig(6, GRIDS),
    "F1-grid": FeatureConfig(4, GRIDS, coordinates=False),
}

# The previous CLI and the ten old configurations remain unchanged.
CONFIGS = {name: FEATURE_CONFIGS[name] for name in (
    "F0", "F1", "F2", "F3", "F4", "F4-20", "F4-10", "F4-5", "F5", "F6"
)}
DEFAULT_FEATURES = ("F1", "F3", "F4", "F1-grid", "F5", "F6")

# Isolate each F1 input and remove one input/group at a time.
_ALL_GROUPS = tuple(F1_GROUPS)
ABLATION_GROUPS = {
    "F1-mag": ("mag",),
    "F1-depth": ("depth",),
    "F1-no-place": ("mag", "depth"),
    "F1-distance-value": ("distance_value",),
    "F1-distance-missing": ("distance_missing",),
    "F1-has-place": ("has_place",),
    "F1-place": ("distance_value", "distance_missing", "has_place"),
}
for _group in _ALL_GROUPS:
    ABLATION_GROUPS["F1-no-" + _group.replace("_", "-")] = tuple(
        g for g in _ALL_GROUPS if g != _group
    )
FEATURE_CONFIGS.update({
    name: FeatureConfig(1, groups=groups) for name, groups in ABLATION_GROUPS.items()
})
ABLATION_FEATURES = ("F1",) + tuple(ABLATION_GROUPS)

# Completely independent of the USGS place description. The physical group
# includes the magnitude/depth missing indicators, but no place indicators.
PHYSICAL = ("mag", "depth")
FEATURE_CONFIGS.update({
    "F3-no-place": FeatureConfig(3, groups=PHYSICAL),
    "F4-no-place": FeatureConfig(4, GRIDS, groups=PHYSICAL),
    "F1-grid-no-place": FeatureConfig(4, GRIDS, coordinates=False, groups=PHYSICAL),
    "geo-coords": FeatureConfig(3, groups=()),
    "geo-grid": FeatureConfig(4, GRIDS, coordinates=False, groups=()),
})
NO_PLACE_FEATURES = ("F3-no-place", "F4-no-place", "F1-grid-no-place",
                     "geo-coords", "geo-grid")

# Independent representation ablation for AMF. Missing-coordinate indicators
# remain in all representations, so only the geographic numeric encoding varies.
FEATURE_CONFIGS.update({
    "geo-latlon": FeatureConfig(2, groups=(), coordinate_mode="raw"),
    "geo-sphere": FeatureConfig(3, groups=(), coordinate_mode="sphere"),
    "geo-coords-scaled": FeatureConfig(3, groups=(), scale_coordinates=True),
    "geo-coords-bluesky": replace(FEATURE_CONFIGS["geo-coords"], bluesky=True),
    "F4-no-place-bluesky": replace(FEATURE_CONFIGS["F4-no-place"], bluesky=True),
})
for _name in ("geo-latlon", "geo-sphere", "geo-coords-scaled"):
    FEATURE_CONFIGS[_name + "-physical"] = replace(FEATURE_CONFIGS[_name], groups=PHYSICAL)

AMF_REPRESENTATIONS = ("geo-coords", "F3-no-place", "F4-no-place",
                       "geo-latlon", "geo-sphere", "geo-coords-scaled")
AMF_BLUESKY = ("geo-coords-bluesky", "F4-no-place-bluesky")
AMF_BLUESKY_NO_PLACE_COUNT = tuple(name + "-no-place-count" for name in AMF_BLUESKY)
for _name, _variant in zip(AMF_BLUESKY, AMF_BLUESKY_NO_PLACE_COUNT):
    FEATURE_CONFIGS[_variant] = replace(FEATURE_CONFIGS[_name], bluesky_place_count=False)
AMF_PHYSICAL = ("F3-no-place", "geo-latlon-physical",
                "geo-sphere-physical", "geo-coords-scaled-physical")
# Fixed domain-based scales, selected before reading any validation or
# synthetic labels. Magnitude / 10, signed log1p(depth) / log1p(700 km), then
# multiply by the reference latitude amplitude and weight. Missing flags stay
# binary; the previous unscaled physical configurations are left untouched.
AMF_PHYSICAL_SCALES = []
for _base, _reference in (("geo-coords", 90.0), ("geo-coords-scaled", 1.0)):
    for _suffix, _groups in (("mag", ("mag",)), ("mag-depth", PHYSICAL)):
        for _weight in (0.25, 0.5, 1.0):
            _name = f"{_base}-{_suffix}-w{_weight:g}"
            FEATURE_CONFIGS[_name] = replace(FEATURE_CONFIGS[_base], groups=_groups,
                                              physical_weight=_weight,
                                              physical_reference=_reference)
            AMF_PHYSICAL_SCALES.append(_name)
AMF_PHYSICAL_SCALES = tuple(AMF_PHYSICAL_SCALES)
# MS3 incremental-value study: five fixed variants, each run on filtered and
# all_posts (10 additional configurations total). No parameters fitted on 2025.
BS_BASE = "geo-coords-mag-w0.25"
BS_PLACE = ("t15_posts_place",)
BS_ACTIVITY = ("t15_posts", "t15_authors", "t15_lift")
BS_COMBINED = BS_PLACE + BS_ACTIVITY
BS_VARIANTS = ("bs-place-w0.25", "bs-activity-w0.25", "bs-combined-w0.1",
               "bs-combined-w0.5", "bs-residual")
for _name, _columns, _weight, _residual in (
    (BS_VARIANTS[0], BS_PLACE, 0.25, False),
    (BS_VARIANTS[1], BS_ACTIVITY, 0.25, False),
    (BS_VARIANTS[2], BS_COMBINED, 0.1, False),
    (BS_VARIANTS[3], BS_COMBINED, 0.5, False),
    (BS_VARIANTS[4], BS_COMBINED, 0.25, True),
):
    FEATURE_CONFIGS[_name] = replace(FEATURE_CONFIGS[BS_BASE],
                                     selected_bluesky=_columns, bluesky_weight=_weight,
                                     bluesky_residual=_residual)
BS_FEATURES = (BS_BASE,) + BS_VARIANTS

SGD_REPRESENTATIONS = ("geo-grid", "F1-grid-no-place", "F1-grid")
ARF_REPRESENTATIONS = ("F4-no-place", "F4")


@dataclass(frozen=True)
class ModelConfig:
    algorithm: str
    encoding: str
    params: Dict = field(default_factory=dict)


# Actual River 0.19.0 parameter names. No tuning or 2025 data involved.
MODEL_CONFIGS = {
    "sgd": ModelConfig("logistic", "sparse", {"optimizer": "sgd", "learning_rate": 0.05}),
    "adam": ModelConfig("logistic", "sparse", {"optimizer": "adam", "learning_rate": 0.01}),
    "ht": ModelConfig("ht", "nominal", {"grace_period": 100, "max_depth": 12}),
    "hat": ModelConfig("hat", "nominal", {"grace_period": 100, "max_depth": 12, "seed": 42}),
    "efdt": ModelConfig("efdt", "nominal", {"grace_period": 100, "max_depth": 12}),
    "arf": ModelConfig("arf", "nominal", {"n_models": 5, "grace_period": 50,
                                         "max_depth": 12, "seed": 42}),
    "amf": ModelConfig("amf", "ordered", {"n_estimators": 5, "seed": 42}),
    "srp": ModelConfig("srp", "nominal", {"n_models": 5, "subspace_size": 0.6,
                                         "seed": 42}),
    "knn": ModelConfig("knn", "fixed", {"n_neighbors": 15, "window_size": 250,
                                       "weighted": False}),
}
# Named one-factor-at-a-time presets. The original registry remains unchanged
# so "--models all" and the default smoke test never include tuning variants.
TUNING_MODELS = {}


def register_variant(name, base, **changes):
    spec = MODEL_CONFIGS.get(base) or TUNING_MODELS[base]
    TUNING_MODELS[name] = replace(spec, params=dict(spec.params, **changes))
    return name


# AMF: defaults step=1, use_aggregation=True, dirichlet=0.5, split_pure=False.
AMF_TUNE = ("amf",
            register_variant("amf-n3", "amf", n_estimators=3),
            register_variant("amf-n10", "amf", n_estimators=10),
            register_variant("amf-n15", "amf", n_estimators=15),
            register_variant("amf-step0.25", "amf", step=0.25),
            register_variant("amf-step0.5", "amf", step=0.5),
            register_variant("amf-step2", "amf", step=2.0),
            register_variant("amf-noagg", "amf", use_aggregation=False))
register_variant("amf-n20", "amf", n_estimators=20)  # optional, not default tune
# Forest max_size is MiB PER tree, an estimate rather than a hard process cap.
ARF_TUNE = ("arf",
            register_variant("arf-n3", "arf", n_models=3),
            register_variant("arf-n10", "arf", n_models=10),
            register_variant("arf-grace25", "arf", grace_period=25),
            register_variant("arf-grace100", "arf", grace_period=100),
            register_variant("arf-depth8", "arf", max_depth=8),
            register_variant("arf-depth16", "arf", max_depth=16),
            register_variant("arf-mc", "arf", leaf_prediction="mc"),
            register_variant("arf-nb", "arf", leaf_prediction="nb"),
            register_variant("arf-binary", "arf", binary_split=True),
            register_variant("arf-mem32", "arf", max_size=32.0, memory_estimate_period=500),
            register_variant("arf-mem16", "arf", max_size=16.0, memory_estimate_period=500),
            register_variant("arf-binary-mem32", "arf", binary_split=True,
                             max_size=32.0, memory_estimate_period=500))
register_variant("arf-n15", "arf", n_models=15)

SGD_RATE_TUNE = tuple("sgd" if rate == 0.05 else
                      register_variant(f"sgd-lr{rate:g}", "sgd", learning_rate=rate)
                      for rate in (0.01, 0.025, 0.05, 0.1, 0.2))
# Register all named L2 variants, but run ONLY for the selected learning rate
# when using --tune sgd-l2. There is no automatic Cartesian product.
SGD_L2_TUNE = {
    base: (base,) + tuple(register_variant(f"{base}-l2-{l2:g}", base, l2=l2)
                           for l2 in (0.0001, 0.001, 0.01))
    for base in SGD_RATE_TUNE
}
AVAILABLE_MODELS = dict(MODEL_CONFIGS, **TUNING_MODELS)

# Explicit River 0.19.0 defaults of the parameters under study; unchanged
# relative to the earlier experiments. Remaining API defaults are version-pinned.
MODEL_DEFAULTS = {
    "amf": {"step": 1.0, "use_aggregation": True, "dirichlet": 0.5, "split_pure": False},
    "arf": {"leaf_prediction": "nba", "binary_split": False, "max_size": 100.0,
            "memory_estimate_period": 2_000_000, "stop_mem_management": False,
            "max_features": "sqrt", "lambda_value": 6, "disable_weighted_vote": False},
    "logistic": {"l2": 0.0},
}


def explicit_spec(spec):
    return replace(spec, params=dict(MODEL_DEFAULTS.get(spec.algorithm, {}), **spec.params))


def model_spec(name):
    """Resolve named presets and deterministic seed suffixes in any worker."""
    if name in AVAILABLE_MODELS:
        return explicit_spec(AVAILABLE_MODELS[name])
    base, separator, seed_value = name.rpartition("-seed")
    if separator and base in AVAILABLE_MODELS:
        spec = AVAILABLE_MODELS[base]
        if spec.algorithm in ("amf", "arf") and seed_value.isdigit():
            seed = int(seed_value)
            if 0 <= seed <= 2**32 - 1:
                return explicit_spec(replace(spec, params=dict(spec.params, seed=seed)))
    raise ValueError(f"Unknown model ID {name!r}")


def seeded_model_id(name, seed):
    spec = model_spec(name)
    if spec.algorithm not in ("amf", "arf"):
        raise ValueError("--seeds is only for AMF and ARF")
    if not 0 <= seed <= 2**32 - 1:
        raise ValueError("Seeds must be in [0, 2**32-1]")
    if name not in AVAILABLE_MODELS:
        raise ValueError("Use an unsuffixed named model with --seeds")
    return name if seed == spec.params["seed"] else f"{name}-seed{seed}"


DEFAULT_TIMEOUT = 60.0
CONTRACT_N = 15000
CONTRACT_SECONDS = contract.ONLINE_SECONDS_MAX
CONTRACT_PREDICT_MS = contract.PREDICT_MS_MAX


# ---------------------------------------------------------------- features
def number(value, lower=None, upper=None):
    """Finite number in the optional allowed range; missing/invalid -> None."""
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(v):
        return None
    if (lower is not None and v < lower) or (upper is not None and v > upper):
        return None
    return v


def add_number(x, name, value, transform=lambda v: v):
    """Use 0 for missing continuous inputs, but explicitly mark missingness."""
    x[NUM + name] = 0.0 if value is None else float(transform(value))
    x[BIN + name + "_missing"] = float(value is None)


def signed_log(value):
    """Depth can occasionally be negative in USGS; preserve its sign."""
    return math.copysign(math.log1p(abs(value)), value)


def grid_cell(lat, lon, degrees):
    """Angular grid; wrap +180 to -180 and keep +90 in the last latitude cell."""
    lon = (lon + 180.0) % 360.0 - 180.0
    i = min(math.floor(lat / degrees), math.ceil(90.0 / degrees) - 1)
    j = math.floor(lon / degrees)
    return i, j


def add_hour(x, row, name):
    hour = number(row.get(name), 0, 23)
    angle = 2 * math.pi * hour / 24 if hour is not None else None
    x[NUM + name + "_sin"] = math.sin(angle) if angle is not None else 0.0
    x[NUM + name + "_cos"] = math.cos(angle) if angle is not None else 0.0
    x[BIN + name + "_missing"] = float(hour is None)


def f0_features(row: Mapping) -> Dict[str, float]:
    """row: one earthquake, the columns of contract.INPUT_COLUMNS (values may be None).
    returns: the dict the model learns from and predicts on (numbers; River takes dicts)."""
    # Frozen original placeholder: magnitude and 5 log-scaled Bluesky counts.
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


def create_f0_model():
    """A new River classifier or pipeline, not trained yet: predict_proba_one(x) -> {False: p0, True: p1},
    learn_one(x, y) with y = True/False. The time limits are in contract.py."""
    from river import compose, linear_model, optim, preprocessing

    # Frozen original pipeline; do not delegate to the production model.
    return compose.Pipeline(preprocessing.StandardScaler(),
                            linear_model.LogisticRegression(optimizer=optim.SGD(0.05)))



def features(row: Mapping, config: FeatureConfig) -> Dict[str, float]:
    """Pure feature mapping using only contract.INPUT_COLUMNS.

    num_* = continuous (online standardization).
    bin_* = binary / sparse one-hot (never standardized).
    F0 preserves the original placeholder independently of production.
    """
    if config.stage == 0:
        return f0_features(row)

    x = {}
    # F1: physical inputs, distance and missingness; no Bluesky and no location
    # coordinates. Named events can lack a distance: distinguish from no name.
    groups = _ALL_GROUPS if config.groups is None else config.groups
    if "mag" in groups:
        add_number(x, "mag", number(row.get("mag")))
    if "depth" in groups:
        add_number(x, "depth", number(row.get("depth_km")), signed_log)
    if "distance_value" in groups or "distance_missing" in groups:
        add_number(x, "distance", number(row.get("place_distance_km"), 0), math.log1p)
    if "has_place" in groups:
        place_name = row.get("place_name")
        x[BIN + "has_place_name"] = float(isinstance(place_name, str) and bool(place_name.strip()))
    # Filter only F1 inputs, before adding coordinates and grids.
    allowed = {key for group in groups for key in F1_GROUPS[group]}
    x = {key: value for key, value in x.items() if key in allowed}
    if config.physical_weight is not None:
        factor = config.physical_weight * config.physical_reference
        if "num_mag" in x:
            x["num_mag"] = x["num_mag"] / 10.0 * factor
        if "num_depth" in x:
            x["num_depth"] = x["num_depth"] / math.log1p(700.0) * factor

    if config.stage >= 2:
        lat = number(row.get("latitude"), -90, 90)
        lon = number(row.get("longitude"), -180, 180)
        if lon == 180.0:
            lon = -180.0
        if config.coordinates:
            # Even sphere-only uses explicit availability indicators.
            add_number(x, "latitude", lat)
            add_number(x, "longitude", lon)

    if config.stage >= 3 and config.coordinates:
        # F3: diagonal and spherical coordinates (all three components).
        both = lat is not None and lon is not None
        phi = math.radians(lat) if lat is not None else None
        lam = math.radians(lon) if lon is not None else None
        x[NUM + "lat_plus_lon"] = lat + lon if both else 0.0
        x[NUM + "lat_minus_lon"] = lat - lon if both else 0.0
        x[NUM + "sphere_x"] = math.cos(phi) * math.cos(lam) if both else 0.0
        x[NUM + "sphere_y"] = math.cos(phi) * math.sin(lam) if both else 0.0
        x[NUM + "sphere_z"] = math.sin(phi) if phi is not None else 0.0

    if config.stage >= 2 and config.coordinates:
        if config.coordinate_mode == "sphere":
            for key in ("num_latitude", "num_longitude", "num_lat_plus_lon", "num_lat_minus_lon"):
                x.pop(key, None)
        elif config.coordinate_mode == "raw":
            for key in ("num_lat_plus_lon", "num_lat_minus_lon", "num_sphere_x",
                        "num_sphere_y", "num_sphere_z"):
                x.pop(key, None)
        elif config.coordinate_mode != "all":
            raise ValueError(f"Unknown coordinate mode {config.coordinate_mode}")
        if config.scale_coordinates:
            # Comparable theoretical ranges [-1, 1]; sphere values already in
            # that interval. Preserve missing indicators and other inputs.
            for key, scale in (("num_latitude", 90.0), ("num_longitude", 180.0),
                               ("num_lat_plus_lon", 270.0), ("num_lat_minus_lon", 270.0)):
                if key in x:
                    x[key] /= scale

    if config.stage >= 4 and lat is not None and lon is not None:
        # Sparse one-hot: only the active cell in each grid is present.
        for degrees in config.grids:
            i, j = grid_cell(lat, lon, degrees)
            x[f"{BIN}geo_{degrees}_{i}_{j}"] = 1.0

    if config.stage >= 5:
        # F5: both local solar time and UTC time, plus weekday one-hot.
        add_hour(x, row, "hour_utc")
        add_hour(x, row, "hour_local")
        weekday = number(row.get("weekday"), 0, 6)
        if weekday is not None and not weekday.is_integer():
            weekday = None
        x[BIN + "weekday_missing"] = float(weekday is None)
        if weekday is not None:
            x[f"{BIN}weekday_{int(weekday)}"] = 1.0

    if config.stage >= 6 or config.bluesky:
        # F6 / explicit Bluesky ablation: all 11 contract inputs, including
        # t15_posts_place (an INDIRECT dependency on USGS location terms).
        # Explicit Bluesky variants do NOT add F5 time features.
        for name in (
            "t0_base_per_min", "t0_posts_60m", "t15_posts_all", "t15_posts",
            "t15_authors", "t15_lift", "t15_peak_per_min", "t15_posts_place",
        ):
            add_number(x, name, number(row.get(name), 0), math.log1p)
        add_number(x, "t15_peak_minute", number(row.get("t15_peak_minute"), 0, 14))
        add_number(x, "t15_concurrent_quakes",
                   number(row.get("t15_concurrent_quakes"), 0), lambda v: min(v, 10))
        if not config.bluesky_place_count:
            x.pop("num_t15_posts_place")
            x.pop("bin_t15_posts_place_missing")
        complete = row.get("window_complete")
        x[BIN + "window_complete"] = float(complete is not None and bool(complete))
        x[BIN + "window_complete_missing"] = float(complete is None)

    # Study-only fixed bounded log transform. Reference amplitudes are domain
    # constants, not quantiles estimated on the validation or test period.
    # Place/lift use a cap of 100; broad counts/authors a cap of 1000.
    # Direct AMF receives geography-relative amplitude 90 * weight; residual
    # SGD receives [0,1] inputs. Missing flags stay 0/1.
    for name in config.selected_bluesky:
        value = number(row.get(name), 0)
        cap = 100.0 if name in ("t15_posts_place", "t15_lift") else 1000.0
        unit = 0.0 if value is None else math.log1p(min(value, cap)) / math.log1p(cap)
        x["bs_" + name] = unit if config.bluesky_residual else unit * (90.0 * config.bluesky_weight)
        x["bs_" + name + "_missing"] = float(value is None)

    # Official features() must return a NON-EMPTY numeric dict. For sparse
    # grid-only inputs with unknown coordinates preserve the old zero vector
    # (intercept-only for SGD), not an additional predictive missing category.
    if not x:
        x["bin_geo_empty"] = 0.0
    return x


# ---------------------------------------------------------------- model-specific representations
def fixed_scale(x):
    """Fixed, data-independent KNN scaling: no changing historical vectors.

    Sparse one-hot distances use River's union-of-keys Minkowski distance
    (missing keys are zeros). Downweight indicators and cell mismatches.
    The units are domain-based, not estimated from train or validation.
    """
    scales = {
        "mag": 2.0, "depth": math.log1p(700), "distance": math.log1p(1000),
        "latitude": 90.0, "longitude": 180.0,
        "lat_plus_lon": 270.0, "lat_minus_lon": 270.0,
        "t15_peak_minute": 14.0, "t15_concurrent_quakes": 10.0,
    }
    out = {}
    for key, value in x.items():
        if key.startswith(BIN):
            out[key] = value * 0.5
        else:
            name = key[len(NUM):]
            scale = scales.get(name, math.log1p(1000) if name.startswith(("t0_", "t15_")) else 1.0)
            out[key] = value / scale
    return out


def model_features(row, config, encoding="sparse"):
    """Build the same information set in a model-appropriate representation.

    Linear / KNN: sparse indicators (absence = 0).
    Hoeffding family / SRP / ARF: one fixed nominal cell ID per resolution.
    AMF: fixed numeric lat/lon cell indices, since Mondrian ranges are numeric.
    Trees never receive a changing feature schema (SRP picks its subspaces
    from the first row). No fitting or labels are used by these mappings.
    """
    x = features(row, config)
    if config.bluesky_residual:
        x = CorrectionFeatures(x)
    if encoding == "sparse":
        return x
    if encoding == "fixed":
        return fixed_scale(x)
    if encoding not in ("nominal", "ordered"):
        raise ValueError(f"Unknown encoding {encoding}")
    if config.grids:
        lat = number(row.get("latitude"), -90, 90)
        lon = number(row.get("longitude"), -180, 180)
        x = {k: v for k, v in x.items() if not k.startswith(BIN + "geo_")}
        missing = lat is None or lon is None
        for degree in config.grids:
            i, j = (0, 0) if missing else grid_cell(lat, lon, degree)
            if encoding == "nominal":
                # Distinct cells (j is always within [-36, 35] for our grids).
                x[f"cat_geo_{degree}"] = -1000000.0 if missing else float(i * 1000 + j)
            else:
                x[f"geo_{degree}_lat"] = float(i)
                x[f"geo_{degree}_lon"] = float(j)
                x[f"geo_{degree}_missing"] = float(missing)
    if config.stage >= 5:
        # Only seven categories; fixed dense one-hot is inexpensive.
        for day in range(7):
            x.setdefault(f"{BIN}weekday_{day}", 0.0)
    return x


# ---------------------------------------------------------------- models
class CorrectionFeatures(dict):
    """Prediction-time offset lives on the event, not in the feature keys/model.

    The official prequential replay passes the same mapping at T+15 and the
    delayed label event. Unlabelled events never grow a model-side cache.
    """


class AMFLogisticCorrection:
    """Fixed AMF log-odds offset + online logistic SGD on Bluesky only."""

    def __init__(self, base, learning_rate=0.05, l2=0.001):
        self.base = base
        self.learning_rate = learning_rate
        self.l2 = l2
        self.weights = {}

    @staticmethod
    def split(x):
        return ({k: v for k, v in x.items() if not k.startswith("bs_")},
                {k: v for k, v in x.items() if k.startswith("bs_")})

    def base_logit(self, geo):
        p = contract.p_covered(self.base.predict_proba_one(geo))
        p = min(max(p, 1e-12), 1.0 - 1e-12)
        return math.log(p / (1.0 - p))

    def probability(self, offset, social):
        z = offset + sum(self.weights.get(k, 0.0) * v for k, v in social.items())
        return 1.0 / (1.0 + math.exp(-max(-700.0, min(700.0, z))))

    def predict_proba_one(self, x):
        geo, social = self.split(x)
        offset = self.base_logit(geo)
        x.issued_logit = offset
        p = self.probability(offset, social)
        return {False: 1.0 - p, True: p}

    def learn_one(self, x, y):
        geo, social = self.split(x)
        # For ordinary direct warm-start calls without a preceding prediction,
        # use the pre-update base forecast. Official delayed replay always
        # carries the original prediction-time offset on CorrectionFeatures.
        offset = getattr(x, "issued_logit", None)
        if offset is None:
            offset = self.base_logit(geo)
        error = self.probability(offset, social) - float(y)
        for k, v in social.items():
            w = self.weights.get(k, 0.0)
            self.weights[k] = w - self.learning_rate * (error * v + self.l2 * w)
        self.base.learn_one(geo, bool(y))
        return self


class SelectivelyScaledLogistic:
    """Scale only num_* inputs. Keep binary flags and sparse one-hot unchanged.

    The scaler is updated at learn_one, not at predict_proba_one, i.e. only
    with observations whose labels have arrived. This follows the supervised
    learning schedule of the default River pipeline.
    """
    def __init__(self, learning_rate, optimizer='sgd', l2=0.0):
        from river import linear_model, optim, preprocessing

        self.scaler = preprocessing.StandardScaler()
        self.classifier = linear_model.LogisticRegression(
            optimizer=(optim.SGD(learning_rate) if optimizer == 'sgd'
                       else optim.Adam(lr=learning_rate)),
            l2=l2,
        )

    @staticmethod
    def split(x):
        return (
            {k: v for k, v in x.items() if k.startswith(NUM)},
            {k: v for k, v in x.items() if k.startswith(BIN)},
        )

    def predict_proba_one(self, x):
        continuous, binary = self.split(x)
        transformed = self.scaler.transform_one(continuous)
        transformed.update(binary)
        return self.classifier.predict_proba_one(transformed)

    def learn_one(self, x, y):
        continuous, binary = self.split(x)
        self.scaler.learn_one(continuous)
        transformed = self.scaler.transform_one(continuous)
        transformed.update(binary)
        self.classifier.learn_one(transformed, bool(y))
        return self


# Direct execution sets __name__ to __main__. Give the wrapper a stable
# module name so its pickles are also loadable when this script is imported.
if __name__ == '__main__':
    sys.modules['experiment_online_models'] = sys.modules[__name__]
    SelectivelyScaledLogistic.__module__ = 'experiment_online_models'
    AMFLogisticCorrection.__module__ = 'experiment_online_models'
    CorrectionFeatures.__module__ = 'experiment_online_models'


def create_candidate(model_name, feature_config):
    """A fresh model from the central model registry."""
    from river import ensemble, forest, neighbors, tree

    spec = model_spec(model_name)
    params = dict(spec.params)
    if feature_config.stage == 0:
        if model_name != "sgd":
            raise ValueError("F0 is the exact original SGD placeholder only")
        return create_f0_model()
    if spec.algorithm == "logistic":
        return SelectivelyScaledLogistic(**params)
    nominal = [f"cat_geo_{degree}" for degree in feature_config.grids]
    if spec.algorithm == "ht":
        return tree.HoeffdingTreeClassifier(nominal_attributes=nominal, **params)
    if spec.algorithm == "hat":
        return tree.HoeffdingAdaptiveTreeClassifier(nominal_attributes=nominal, **params)
    if spec.algorithm == "efdt":
        return tree.ExtremelyFastDecisionTreeClassifier(nominal_attributes=nominal, **params)
    if spec.algorithm == "arf":
        return forest.ARFClassifier(nominal_attributes=nominal, **params)
    if spec.algorithm == "amf":
        base = forest.AMFClassifier(**params)
        return AMFLogisticCorrection(base) if feature_config.bluesky_residual else base
    if spec.algorithm == "srp":
        base_model = tree.HoeffdingTreeClassifier(
            grace_period=100, max_depth=12, nominal_attributes=nominal)
        return ensemble.SRPClassifier(model=base_model, **params)
    if spec.algorithm == "knn":
        window_size = params.pop("window_size")
        # Exact bounded FIFO search. River's LazySearch defaults to Euclidean
        # distance over the union of dictionary keys, including sparse cells.
        return neighbors.KNNClassifier(engine=neighbors.LazySearch(window_size=window_size), **params)
    raise ValueError(f"Unknown algorithm {spec.algorithm}")


class ExperimentTimeout(TimeoutError):
    pass


@contextmanager
def time_limit(seconds):
    """Per-configuration wall-time guard (Linux Docker; 0 disables it)."""
    if not seconds:
        yield
        return
    def alarm_handler(signum, frame):
        raise ExperimentTimeout(f"configuration exceeded {seconds:g} seconds")
    previous = signal.signal(signal.SIGALRM, alarm_handler)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


class TimedModel:
    """Measure model API calls without changing event ordering or outputs."""
    def __init__(self, model):
        self.model = model
        self.predict_seconds = 0.0
        self.learn_seconds = 0.0
        self.n_predict = 0
        self.n_learn = 0

    def predict_proba_one(self, x):
        start = time.perf_counter()
        p = self.model.predict_proba_one(x)
        self.predict_seconds += time.perf_counter() - start
        self.n_predict += 1
        return p

    def learn_one(self, x, y):
        start = time.perf_counter()
        self.model.learn_one(x, y)
        self.learn_seconds += time.perf_counter() - start
        self.n_learn += 1
        return self

    def timings(self):
        return {
            "n_predict": self.n_predict,
            "n_learn": self.n_learn,
            "predict_seconds": self.predict_seconds,
            "learn_seconds": self.learn_seconds,
            "predict_ms_mean": 1000 * self.predict_seconds / max(1, self.n_predict),
            "learn_ms_mean": 1000 * self.learn_seconds / max(1, self.n_learn),
        }


# ---------------------------------------------------------------- experiment
def prepare_rows(table, scenario):
    """Use only the 2024 history; hide labels unavailable at the cutoff."""
    history = [
        r for r in table
        if HISTORY_START <= r["t0"] and r["t0"] + ev.WINDOW < VALID_END
    ]
    rows = ev.population(history, "independent")
    late = 0
    for row in rows:
        if row[contract.LABEL] is not None and row["t0"] + ev.LABEL_DELAY > VALID_END:
            row[contract.LABEL] = None
            late += 1
    rows = [ev.scenario_row(r, scenario) for r in rows]
    return rows, late


def peak_rss_bytes():
    """OS high-water RSS for this process (Linux KiB, macOS bytes)."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak if sys.platform == "darwin" else peak * 1024)


def tree_diagnostics(model):
    """Count River 0.19 Hoeffding nodes and observers, not a byte estimate.

    Include background ARF/SRP trees and alternate HAT branches. The private
    fields are diagnostic only; no model state is modified. AMF has a different
    representation, so these fields are not applicable there.
    """
    from river.tree.splitter.nominal_splitter_classif import NominalSplitterClassif

    roots = []
    if hasattr(model, "_root") and hasattr(model, "nominal_attributes"):
        roots = [model._root]
    elif hasattr(model, "data"):
        for member in model.data:
            for candidate in (member, getattr(member, "background_learner", None),
                              getattr(member, "_background_learner", None)):
                tree = getattr(candidate, "model", None)
                if hasattr(tree, "_root") and hasattr(tree, "nominal_attributes"):
                    roots.append(tree._root)
    roots = [root for root in roots if root is not None]
    if not roots:
        return {}
    counts = dict(tree_count=len(roots), tree_nodes=0, tree_leaves=0,
                  tree_observers=0, nominal_observers=0, nominal_class_keys=0,
                  nominal_zero_keys=0, max_branch_children=0)
    seen = set()
    stack = list(roots)
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        counts["tree_nodes"] += 1
        children = getattr(node, "children", ())
        if children:
            stack.extend(children)
            counts["max_branch_children"] = max(counts["max_branch_children"], len(children))
        else:
            counts["tree_leaves"] += 1
        alternate = getattr(node, "_alternate_tree", None)
        if alternate is not None:
            stack.append(alternate)
        for observer in (getattr(node, "splitters", None) or {}).values():
            counts["tree_observers"] += 1
            if isinstance(observer, NominalSplitterClassif):
                counts["nominal_observers"] += 1
                for dist in observer._att_dist_per_class.values():
                    counts["nominal_class_keys"] += len(dist)
                    counts["nominal_zero_keys"] += sum(v == 0 for v in dist.values())
    return counts


def pickle_check(measured, feature_fn, rows, expected_labels, progress):
    """Stream pickle to disk, then release the original before unpickling.

    The same deterministic validation probes and tolerance as before. Serializing
    precedes the original probes (important for models with mutable predict).
    The original model is not needed after evaluation; only its probabilities
    and the timing wrapper survive. No persistent model file is written.
    """
    model = measured.model
    validation = [r for r in rows if r[contract.KEY] in expected_labels]
    step = max(1, len(validation) // 20)
    probes = [feature_fn(r) for r in validation[::step][:20]]
    with tempfile.TemporaryFile(mode="w+b") as file:
        progress("pickle_dump")
        pickle.dump(model, file, protocol=4)
        size = file.tell()
        checked = 0
        try:
            expected = [contract.p_covered(model.predict_proba_one(x)) for x in probes]
            # Avoid holding two large tree ensembles and a serialized bytes
            # object simultaneously. Collect cycles before creating the replica.
            measured.model = None
            del model
            gc.collect()
            progress("pickle_load", size)
            file.seek(0)
            replica = pickle.load(file)
            for x, before in zip(probes, expected):
                after = contract.p_covered(replica.predict_proba_one(x))
                checked += 1
                if (not math.isfinite(before) or not math.isfinite(after) or
                        not 0 <= before <= 1 or not 0 <= after <= 1 or
                        not math.isclose(before, after, rel_tol=0.0, abs_tol=1e-12)):
                    return size, False, checked, f"probability mismatch: {before} != {after}"
            return size, True, checked, None
        except ExperimentTimeout:
            raise
        except Exception as exc:
            return size, False, checked, f"{type(exc).__name__}: {exc}"


def empty_result(name, model_name, feature_name, config):
    spec = model_spec(model_name)
    return {
        "config": name, "feature_set": feature_name,
        "stage": config.stage, "grids": ",".join(str(g) for g in config.grids),
        "model": "placeholder" if config.stage == 0 else (
            "logistic" if model_name == "sgd" else model_name),
        "model_id": model_name, "encoding": spec.encoding,
        "learning_rate": spec.params.get("learning_rate"),
        "l2": spec.params.get("l2", 0.0) if spec.algorithm == "logistic" else None,
        "seed": spec.params.get("seed"),
        "algorithm": spec.algorithm,
        "model_params": json.dumps(spec.params, sort_keys=True),
        "status": "ok", "error": None,
        "n_validation": None, "n_positive": None,
        **{metric: None for metric in METRICS},
        "n_predict": 0, "n_learn": 0, "predict_seconds": 0.0, "learn_seconds": 0.0,
        "predict_ms_mean": None, "learn_ms_mean": None, "total_seconds": None,
        "estimated_15k_seconds": None, "contract_time_ok_estimate": None,
        "pickle_bytes": None, "pickle_ok": None, "pickle_probes": 0, "pickle_error": None,
        "peak_rss_bytes": None, "evaluation_peak_rss_bytes": None,
        "pre_unpickle_peak_rss_bytes": None, "peak_rss_lower_bound": None,
        "worker_sampled_peak_rss_bytes": None, "worker_wall_seconds": None,
        "worker_exit_code": None, "oom_kill_delta": None, "last_phase": None,
        **{key: None for key in ("tree_count", "tree_nodes", "tree_leaves", "tree_observers",
                                "nominal_observers", "nominal_class_keys", "nominal_zero_keys",
                                "max_branch_children")},
    }


def evaluate_config(name, config, rows, expected_labels, model_name="sgd",
                    timeout_seconds=DEFAULT_TIMEOUT, feature_name=None, on_phase=None):
    """Run a configuration via the official delayed evaluation.

    A failed or slow configuration is recorded, not allowed to stop the sweep.
    Completed metrics are retained even if the contract estimate/pickle check
    fails. No partial predictive metrics are computed for an incomplete run.
    """
    spec = model_spec(model_name)
    feature_fn = partial(model_features, config=config, encoding=spec.encoding)
    result = empty_result(name, model_name, feature_name or name, config)

    def progress(phase, pickle_bytes=None):
        result["last_phase"] = phase
        if phase == "pickle_load":
            result["pickle_bytes"] = pickle_bytes
            result["pre_unpickle_peak_rss_bytes"] = peak_rss_bytes()
        if on_phase is not None:
            on_phase(phase, result, predictions)

    measured = None
    predictions = []
    started = time.perf_counter()
    try:
        with time_limit(timeout_seconds):
            progress("evaluation")
            measured = TimedModel(create_candidate(model_name, config))
            points, info = ev.online(rows, lambda: measured, feature_fn,
                                     start=VALID_START, end=VALID_END)
            result["total_seconds"] = time.perf_counter() - started
            ids = [p.id for p in points]
            if len(ids) != len(expected_labels) or set(ids) != set(expected_labels):
                raise RuntimeError("Predictions do not match validation IDs")
            if measured.n_predict != len(rows) or measured.n_predict != info["predicted"]:
                raise RuntimeError("Unexpected prediction count")
            known = sum(r[contract.LABEL] is not None for r in rows)
            if measured.n_learn != info["learned"] or measured.n_learn != known:
                raise RuntimeError("Unexpected update count")
            ps, ys = [p.p for p in points], [expected_labels[qid] for qid in ids]
            if any(not math.isfinite(p) or not 0 <= p <= 1 for p in ps):
                raise RuntimeError("Invalid probability")
            scores = ev.metrics(ps, ys)
            result.update({"n_validation": len(ids), "n_positive": int(sum(ys)),
                           **{metric: scores[metric] for metric in METRICS}})
            predictions = points
            result["evaluation_peak_rss_bytes"] = peak_rss_bytes()
            timings = measured.timings()
            result.update(timings)
            # Estimate a 15k history with one prediction AND one update per
            # observation. It is not the actual contract performance test.
            estimate = CONTRACT_N * (timings["predict_ms_mean"] + timings["learn_ms_mean"]) / 1000
            ok = estimate <= CONTRACT_SECONDS and timings["predict_ms_mean"] <= CONTRACT_PREDICT_MS
            result.update(estimated_15k_seconds=estimate, contract_time_ok_estimate=ok)
            if not ok:
                result["status"] = "too_slow"
            try:
                # Diagnostic counters are read-only and separate from model timing.
                progress("diagnostics")
                result.update(tree_diagnostics(measured.model))
                size, same, n, error = pickle_check(measured, feature_fn, rows, expected_labels, progress)
                result.update(pickle_bytes=size, pickle_ok=same, pickle_probes=n, pickle_error=error)
                if not same:
                    result["status"] = "pickle_failed"
            except ExperimentTimeout:
                raise
            except Exception as exc:
                result.update(status="pickle_failed", pickle_ok=False,
                              pickle_error=f"{type(exc).__name__}: {exc}")
    except ExperimentTimeout as exc:
        result.update(status="timeout", error=str(exc))
    except Exception as exc:
        result.update(status="error", error=f"{type(exc).__name__}: {exc}")
    finally:
        if measured is not None:
            result.update(measured.timings())
        if result["total_seconds"] is None:
            result["total_seconds"] = time.perf_counter() - started
        result["peak_rss_bytes"] = peak_rss_bytes()
        result["peak_rss_lower_bound"] = False
    return result, predictions


def selected(tokens, registry, default, aliases=None):
    if not tokens:
        return list(default)
    aliases = aliases or {}
    names = []
    for token in tokens:
        for name in token.split(","):
            name = name.strip()
            if name:
                names.extend(aliases.get(name, (name,)))
    if not names or any(name not in registry for name in names):
        invalid = [name for name in names if name not in registry]
        raise ValueError(f"Unknown or empty selection: {', '.join(invalid)}")
    if len(names) != len(set(names)):
        raise ValueError("Duplicate configurations")
    return names


def selected_configs(tokens):
    return selected(tokens, CONFIGS, CONFIGS)


def experiment_plan(args):
    """Select exact combinations; legacy --models all stays the original nine."""
    tune = getattr(args, "tune", None)
    base = getattr(args, "base_model", None)
    seeds = getattr(args, "seeds", None)
    if args.configs and (args.models or args.features or args.ablation or tune or base or seeds):
        raise ValueError("--configs cannot be combined with model/feature/tuning flags")
    if args.ablation and (args.features or tune or base or seeds):
        raise ValueError("--ablation already selects the F1 ablation features")
    if tune and (args.models or not args.features):
        raise ValueError("--tune requires explicit --features and cannot be combined with --models")
    if base and tune != "sgd-l2":
        raise ValueError("--base-model is only used with --tune sgd-l2")
    if args.configs or not (args.models or args.features or args.ablation or args.smoke or tune or seeds):
        return [(name, "sgd", name) for name in selected_configs(args.configs)]
    model_default = ("sgd",) if args.ablation else tuple(MODEL_CONFIGS)
    if tune == "sgd-l2":
        if base not in SGD_L2_TUNE:
            raise ValueError("--tune sgd-l2 requires --base-model from the SGD rate presets")
        models = SGD_L2_TUNE[base]
    elif tune:
        models = {"amf": AMF_TUNE, "arf": ARF_TUNE, "sgd-rate": SGD_RATE_TUNE}[tune]
    else:
        models = selected(args.models, AVAILABLE_MODELS, model_default, {"all": tuple(MODEL_CONFIGS)})
    if seeds is not None:
        if len(set(seeds)) != len(seeds):
            raise ValueError("Duplicate seeds")
        models = [seeded_model_id(m, seed) for m in models for seed in seeds]
    if args.ablation:
        fs = list(ABLATION_FEATURES)
    else:
        fs = selected(args.features, FEATURE_CONFIGS, ("F4",) if args.smoke else DEFAULT_FEATURES,
                      {"main": DEFAULT_FEATURES, "ablation": ABLATION_FEATURES,
                       "no-place": NO_PLACE_FEATURES,
                       "amf-representations": AMF_REPRESENTATIONS,
                       "amf-bluesky": AMF_BLUESKY,
                       "amf-bluesky-no-place-count": AMF_BLUESKY_NO_PLACE_COUNT,
                       "amf-physical": AMF_PHYSICAL,
                       "amf-physical-scales": AMF_PHYSICAL_SCALES,
                       "bluesky-ms3": BS_FEATURES,
                       "arf-representations": ARF_REPRESENTATIONS,
                       "sgd-representations": SGD_REPRESENTATIONS})
    if any(f in BS_VARIANTS for f in fs) and any(m != "amf-n10" for m in models):
        raise ValueError("MS3 Bluesky variants require the fixed amf-n10 model")
    if "F0" in fs and any(m != "sgd" for m in models):
        raise ValueError("F0 can only be used with sgd (exact placeholder)")
    return [(f"{m}:{f}", m, f) for m in models for f in fs]


def smoke_rows(rows, count):
    """A small chronological subset around July 1; never include 2025."""
    ordered = sorted(rows, key=lambda r: (r["t0"], r[contract.KEY]))
    warm = [r for r in ordered if r["t0"] < VALID_START][-count:]
    val = [r for r in ordered if VALID_START <= r["t0"] < VALID_END][:count]
    return warm + val


def f1_audit(rows):
    """Descriptive coverage rates for the available independent labels only."""
    from collections import defaultdict
    counts = defaultdict(lambda: [0, 0])
    for row in rows:
        label = row[contract.LABEL]
        if label is None:
            continue
        period = "warm" if row["t0"] < VALID_START else "validation"
        distance = number(row.get("place_distance_km"), 0)
        place = row.get("place_name")
        named = isinstance(place, str) and bool(place.strip())
        band = ("missing" if distance is None else "0-25" if distance <= 25
                else "25-100" if distance <= 100 else "100-250" if distance <= 250 else ">250")
        entries = (
            ("distance_band_km", band),
            ("distance_missing", str(distance is None)),
            ("has_place_name", str(named)),
            ("name_and_distance", f"name={named}; distance_missing={distance is None}"),
        )
        for group, value in entries:
            c = counts[period, group, value]
            c[0] += 1
            c[1] += int(label)
    return [{"period": period, "group": group, "value": value,
             "n": n, "covered": positive, "covered_rate": positive / n}
            for (period, group, value), (n, positive) in sorted(counts.items())]


def new_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


@contextmanager
def atomic_path(path):
    """Write in the same directory and replace only a complete file."""
    fd, filename = tempfile.mkstemp(prefix="." + path.name + "-", dir=str(path.parent))
    os.close(fd)
    temporary = Path(filename)
    try:
        yield temporary
        with temporary.open("rb") as file:
            os.fsync(file.fileno())
        os.replace(str(temporary), str(path))
    finally:
        if temporary.exists():
            temporary.unlink()


def write_json(path, data):
    with atomic_path(path) as temporary:
        temporary.write_text(json.dumps(data, indent=2, allow_nan=False), encoding="utf-8")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def prediction_records(name, points, labels):
    return [[name, p.id, p.t0.isoformat(), p.p, labels[p.id]] for p in points]


def checkpoint_path(destination, name):
    # Config names are registry-controlled and contain no path components.
    return destination / "checkpoints" / (name.replace(":", "__") + ".json")


def save_checkpoint(destination, result, predictions):
    write_json(checkpoint_path(destination, result["config"]),
               {"result": result, "predictions": predictions})


def seed_summary(results):
    """Descriptive mean and sample SD across seeds, not confidence intervals."""
    from collections import defaultdict
    from statistics import mean, stdev
    groups = defaultdict(list)
    for result in results:
        if result.get("benchmark") or result.get("algorithm") not in ("amf", "arf") or result.get("seed") is None:
            continue
        params = json.loads(result["model_params"])
        params.pop("seed", None)
        groups[(result["algorithm"], result["feature_set"],
                json.dumps(params, sort_keys=True))].append(result)
    summary = []
    for (algorithm, feature, params), group in groups.items():
        seeds = {row["seed"] for row in group}
        if len(seeds) < 2:
            continue
        valid = [row for row in group if row["status"] in ("ok", "too_slow")
                 and row["pickle_ok"] is True and row["roc_auc"] is not None]
        record = {"algorithm": algorithm, "feature_set": feature, "model_params": params,
                  "seeds": ",".join(str(seed) for seed in sorted(seeds)),
                  "n_attempted": len(group), "n_valid": len(valid),
                  "n_time_ok_estimate": sum(row["contract_time_ok_estimate"] is True for row in valid),
                  "statuses": ",".join(f"{r['seed']}:{r['status']}" for r in group)}
        for key in (*METRICS, "estimated_15k_seconds", "pickle_bytes", "peak_rss_bytes"):
            values = [row[key] for row in valid if row[key] is not None]
            record[key + "_mean"] = mean(values) if values else None
            record[key + "_sd"] = stdev(values) if len(values) >= 2 else None
        summary.append(record)
    return summary


def refresh_exports(destination, settings, names):
    """Rebuild the familiar aggregate files from committed configuration results.

    Checkpoints are authoritative, including after an interruption between
    writes to the three aggregate files. Read one prediction set at a time.
    """
    checkpoints = [checkpoint_path(destination, name) for name in names]
    checkpoints = [path for path in checkpoints if path.exists()]
    results = [read_json(path)["result"] for path in checkpoints]
    fields = list(dict.fromkeys(key for result in results for key in result))
    if not fields:
        fields = ["config", "status"]
    with atomic_path(destination / "results.csv") as temporary:
        with temporary.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=fields)
            writer.writeheader()
            writer.writerows(results)
    write_json(destination / "results.json", {"settings": settings, "results": results})
    with atomic_path(destination / "predictions.csv.gz") as temporary:
        with gzip.open(temporary, "wt", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["config", "id", "t0_utc", "p", "covered"])
            for path in checkpoints:
                writer.writerows(read_json(path)["predictions"])
    summary = seed_summary(results)
    if summary:
        with atomic_path(destination / "seed_summary.csv") as temporary:
            with temporary.open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=list(summary[0]))
                writer.writeheader()
                writer.writerows(summary)
    return results


def save_audit(destination, audit):
    if audit:
        with atomic_path(destination / "f1_audit.csv") as temporary:
            with temporary.open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=list(audit[0]))
                writer.writeheader()
                writer.writerows(audit)


def save_results(settings, results, predictions, labels, audit=None):
    """Compatibility helper for callers using the previous in-process API."""
    destination = OUT / new_run_id()
    (destination / "checkpoints").mkdir(parents=True, exist_ok=False)
    for result in results:
        name = result["config"]
        save_checkpoint(destination, result, prediction_records(name, predictions.get(name, []), labels))
    refresh_exports(destination, settings, [r["config"] for r in results])
    save_audit(destination, audit)
    return destination


# ---------------------------------------------------------------- isolated workers
def process_peak_rss(pid):
    """Poll Linux VmHWM, including peaks between polls, while the PID exists."""
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError):
        pass
    return None


def oom_kills():
    """Best-effort cgroup counter; a delta is evidence, not proof of victim ID."""
    paths = [Path("/sys/fs/cgroup/memory.events"),
             Path("/sys/fs/cgroup/memory/memory.oom_control")]
    try:
        for line in Path("/proc/self/cgroup").read_text().splitlines():
            _, controllers, relative = line.split(":", 2)
            if not controllers:
                paths.insert(0, Path("/sys/fs/cgroup") / relative.lstrip("/") / "memory.events")
            elif "memory" in controllers.split(","):
                paths.insert(0, Path("/sys/fs/cgroup/memory") / relative.lstrip("/") / "memory.oom_control")
    except (OSError, ValueError):
        pass
    for path in paths:
        try:
            for line in path.read_text().splitlines():
                key, value = line.split()
                if key == "oom_kill":
                    return int(value)
        except (OSError, ValueError):
            continue
    return None


def kill_group(process):
    """Terminate the entire isolated process group, including Spark's JVM."""
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        pass
    # Even if the leader exited, child processes may remain in its group.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def run_child(command, timeout=0):
    """Sequential subprocess, hard wall timeout, no queues of model objects."""
    before = oom_kills()
    started = time.monotonic()
    process = subprocess.Popen(command, start_new_session=True)
    sampled = None
    expired = False

    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    previous = signal.signal(signal.SIGTERM, terminate)
    try:
        while True:
            rss = process_peak_rss(process.pid)
            if rss is not None:
                sampled = max(sampled or 0, rss)
            if process.poll() is not None:
                break
            if timeout and time.monotonic() - started >= timeout:
                expired = True
                break
            time.sleep(0.05)
    finally:
        try:
            kill_group(process)
        finally:
            signal.signal(signal.SIGTERM, previous)
    after = oom_kills()
    return {
        "worker_exit_code": process.returncode,
        "worker_wall_seconds": time.monotonic() - started,
        "worker_sampled_peak_rss_bytes": sampled,
        "oom_kill_delta": after - before if before is not None and after is not None else None,
        "hard_timeout": expired,
    }


def worker_command(*args):
    return [sys.executable, str(Path(__file__).resolve()), *map(str, args)]


def load_worker(path, scenario):
    """Load once in its own process so the Spark JVM cannot overlap model runs."""
    from spark_eval_models import load_rows, session

    spark = session("online-feature-experiments", 4)
    try:
        rows, late = prepare_rows(load_rows(spark), scenario)
    finally:
        spark.stop()
    # Internal, locally generated input only. Never unpickle an external file.
    with open(path, "wb") as file:
        pickle.dump((rows, late), file, protocol=4)


def validation_labels(rows):
    return {r[contract.KEY]: r[contract.LABEL] for r in rows
            if VALID_START <= r["t0"] < VALID_END and r[contract.LABEL] is not None}


def evaluation_worker(rows_path, output_path, phase_path, name, model, feature, timeout):
    with open(rows_path, "rb") as file:
        rows = pickle.load(file)
    labels = validation_labels(rows)

    def on_phase(phase, result, points):
        # If SIGKILL strikes after evaluation, we can still recover the full
        # validation predictions and metrics (but not claim pickle success).
        snapshot = dict(result, peak_rss_bytes=peak_rss_bytes())
        write_json(Path(phase_path), {"result": snapshot,
                                     "predictions": prediction_records(name, points, labels)})

    result, points = evaluate_config(name, FEATURE_CONFIGS[feature], rows, labels, model_name=model,
                                     timeout_seconds=float(timeout), feature_name=feature, on_phase=on_phase)
    write_json(Path(output_path), {"result": result, "predictions": prediction_records(name, points, labels)})


# ---------------------------------------------------------------- final contract benchmark
# Match tests/test_model_contract.py; these synthetic checks are deliberately
# NOT done during the 2024 representation sweep or used to select its winners.
CONTRACT_BENCHMARK_TIMEOUT = 180.0
CONTRACT_QUALITY_N = 4000
CONTRACT_QUALITY_BURN_IN = 2000
CONTRACT_QUALITY_MIN = 0.6
CONTRACT_LATENCY_N = 2000
CONTRACT_DELAY = 100


def empty_benchmark(name, model, feature):
    result = empty_result(name, model, feature, FEATURE_CONFIGS[feature])
    result.update(benchmark=True, contract_inputs_ok=None, contract_quality_auc=None,
                  contract_quality_ok=None, contract_pickle_ok=None,
                  contract_15k_seconds=None, contract_predict_2000_ms=None,
                  contract_speed_ok=None, contract_latency_ok=None,
                  contract_benchmark_ok=None)
    return result


def contract_benchmark(name, model_name, feature_name, timeout, on_phase=None):
    """Run the actual official synthetic contract, not the linear 15k estimate.

    Keep quality AUC separate from 2024 validation metrics; the official
    synthetic labels depend on magnitudes and social counts, not geography.
    The benchmark must not be used to tune against this synthetic sample.
    """
    from seismic_attention.replay.models import auc, learn_online, predict_online

    config = FEATURE_CONFIGS[feature_name]
    spec = model_spec(model_name)
    features_fn = partial(model_features, config=config, encoding=spec.encoding)
    result = empty_benchmark(name, model_name, feature_name)
    started = time.perf_counter()

    def phase(value):
        result["last_phase"] = value
        result["peak_rss_bytes"] = peak_rss_bytes()
        if on_phase is not None:
            on_phase(result)

    def valid_x(x):
        return isinstance(x, dict) and bool(x) and all(
            isinstance(k, str) and isinstance(v, (int, float))
            and not isinstance(v, bool) and math.isfinite(v) for k, v in x.items())

    def valid_p(p):
        return math.isfinite(p) and 0 <= p <= 1

    try:
        with time_limit(timeout):
            phase("contract_inputs")
            rows = contract.synthetic_rows(300, seed=2)
            xs = [features_fn(r) for r in contract.without(rows)]
            scrambled = [features_fn(r) for r in contract.scrambled(rows)]
            missing = features_fn(dict.fromkeys(contract.INPUT_COLUMNS))
            result["contract_inputs_ok"] = xs == scrambled and all(valid_x(x) for x in xs + [missing])
            if not result["contract_inputs_ok"]:
                raise ValueError("Non-finite, empty, or forbidden-dependent feature mapping")

            phase("contract_speed")
            # Exactly the speed-test schedule and seed from the existing test:
            # 15k predictions, 15k delayed updates (i+100), then 2k predictions.
            rows = contract.without(contract.synthetic_rows(CONTRACT_N, seed=6), label=False)
            quakes = [(r[contract.KEY], i, features_fn(r), int(r[contract.LABEL]), i + CONTRACT_DELAY)
                      for i, r in enumerate(rows)]
            model = create_candidate(model_name, config)
            tick = time.perf_counter()
            predictions, _, learned = ev.prequential(quakes, model)
            seconds = time.perf_counter() - tick
            result.update(contract_15k_seconds=seconds, n_predict=len(predictions), n_learn=learned,
                          contract_speed_ok=(len(predictions) == CONTRACT_N and learned == CONTRACT_N
                                             and seconds <= CONTRACT_SECONDS))
            phase("contract_latency")
            tick = time.perf_counter()
            for _, _, x, _, _ in quakes[:CONTRACT_LATENCY_N]:
                predict_online(model, x)
            per_prediction_ms = (time.perf_counter() - tick) / CONTRACT_LATENCY_N * 1000
            result.update(contract_predict_2000_ms=per_prediction_ms,
                          contract_latency_ok=per_prediction_ms <= CONTRACT_PREDICT_MS)
            del model, rows, quakes, predictions
            gc.collect()

            phase("contract_quality")
            rows = contract.without(contract.synthetic_rows(CONTRACT_QUALITY_N, seed=3), label=False)
            model = create_candidate(model_name, config)
            ps, ys = [], []
            probabilities_ok = True
            for row in rows:
                x = features_fn(row)
                y = bool(row[contract.LABEL])
                p = predict_online(model, x)
                probabilities_ok &= valid_p(p)
                ps.append(p)
                ys.append(int(y))
                learn_online(model, x, y)
            quality = auc(ps[CONTRACT_QUALITY_BURN_IN:], ys[CONTRACT_QUALITY_BURN_IN:]) if probabilities_ok else None
            result.update(contract_quality_auc=quality,
                          contract_quality_ok=(quality is not None and quality > CONTRACT_QUALITY_MIN))
            del model, rows, ps, ys
            gc.collect()

            phase("contract_pickle")
            rows = contract.without(contract.synthetic_rows(500, seed=5), label=False)
            model = create_candidate(model_name, config)
            for row in rows[:400]:
                learn_online(model, features_fn(row), row[contract.LABEL])
            probes = [features_fn(row) for row in rows[400:]]
            # Stream rather than retaining two copies; same protocol and probes.
            with tempfile.TemporaryFile(mode="w+b") as file:
                pickle.dump(model, file, protocol=4)
                size = file.tell()
                before = [predict_online(model, x) for x in probes]
                del model
                gc.collect()
                file.seek(0)
                restored = pickle.load(file)
                after = [predict_online(restored, x) for x in probes]
            ok = all(valid_p(a) and valid_p(b) and math.isclose(a, b, abs_tol=1e-12, rel_tol=0.0)
                     for a, b in zip(before, after))
            result.update(contract_pickle_ok=ok, pickle_ok=ok, pickle_probes=len(probes),
                          pickle_bytes=size)
            result["contract_benchmark_ok"] = all(result[k] is True for k in (
                "contract_inputs_ok", "contract_speed_ok", "contract_latency_ok",
                "contract_quality_ok", "contract_pickle_ok"))
            if not result["contract_benchmark_ok"]:
                result["status"] = "contract_failed"
            phase("contract_complete")
    except ExperimentTimeout as exc:
        result.update(status="timeout", error=str(exc))
    except Exception as exc:
        result.update(status="error", error=f"{type(exc).__name__}: {exc}")
    finally:
        result.update(total_seconds=time.perf_counter() - started, peak_rss_bytes=peak_rss_bytes(),
                      peak_rss_lower_bound=False)
    return result


def benchmark_worker(unused_rows_path, output_path, phase_path, name, model, feature, timeout):
    def on_phase(result):
        write_json(Path(phase_path), {"result": result, "predictions": []})
    result = contract_benchmark(name, model, feature, float(timeout), on_phase)
    write_json(Path(output_path), {"result": result, "predictions": []})


def isolated_config(name, model, feature, rows_path, workdir, timeout, benchmark=False):
    """The worker writes only its small result/predictions, never a trained model."""
    output = workdir / "worker_result.json"
    phase = workdir / "worker_phase.json"
    for path in (output, phase):
        if path.exists():
            path.unlink()
    # The worker's original 60 s algorithm guard remains. Allow 15 s for
    # interpreter startup, imports and output, then enforce an OS-level kill.
    # A native hang cannot prevent the parent from terminating the worker.
    worker = "--worker-contract" if benchmark else "--worker-eval"
    monitor = run_child(worker_command(worker, rows_path, output, phase,
                                       name, model, feature, timeout),
                        timeout=timeout + 15 if timeout else 0)
    expired = monitor.pop("hard_timeout")
    if output.exists():
        payload = read_json(output)
    else:
        payload = (read_json(phase) if phase.exists() else
                   {"result": (empty_benchmark(name, model, feature) if benchmark
                               else empty_result(name, model, feature, FEATURE_CONFIGS[feature])),
                    "predictions": []})
        result = payload["result"]
        if expired:
            result.update(status="timeout", error=f"worker exceeded hard limit ({timeout + 15:g}s)")
        elif monitor["worker_exit_code"] == -signal.SIGKILL:
            result.update(status="killed", error="worker received SIGKILL; cause not established")
        else:
            result.update(status="error", error=f"worker exited with code {monitor['worker_exit_code']}")
        result["peak_rss_lower_bound"] = True
    result = payload["result"]
    result.update(monitor)
    peaks = [result["peak_rss_bytes"], monitor["worker_sampled_peak_rss_bytes"]]
    result["peak_rss_bytes"] = max((value for value in peaks if value is not None), default=None)
    return payload


def pending_plan(destination, plan, retry_failed=False):
    for name, model, feature in plan:
        path = checkpoint_path(destination, name)
        if path.exists():
            result = read_json(path)["result"]
            if not retry_failed or result["status"] in ("ok", "too_slow"):
                continue
        yield name, model, feature


def rows_fingerprint(rows):
    # Value-based, unlike pickle's memoization of object identities.
    canonical = json.dumps(rows, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def source_fingerprint():
    digest = hashlib.sha256()
    for path in (__file__, ev.__file__, contract.__file__, online_model.__file__,
                 ev.prequential.__code__.co_filename):
        digest.update(Path(path).read_bytes())
    return digest.hexdigest()


def validate_resume(previous, current):
    # A run ID must not mix a different data snapshot, model/feature registry,
    # scenario, evaluation code, smoke subset, or timeout policy.
    if previous != json.loads(json.dumps(current, allow_nan=False)):
        changed = sorted(k for k in set(previous) | set(current)
                         if previous.get(k) != json.loads(json.dumps(current.get(k))))
        raise ValueError("Cannot resume: settings changed: " + ", ".join(changed))


def run_sweep(destination, settings, plan, rows_path, workdir, timeout, retry_failed=False,
              benchmark=False):
    names = [name for name, _, _ in plan]
    refresh_exports(destination, settings, names)  # recover interrupted aggregate writes
    pending = list(pending_plan(destination, plan, retry_failed))
    print(f"Run directory: {destination}; {len(plan) - len(pending)} skipped, "
          f"{len(pending)} pending", flush=True)
    for name, model, feature in pending:
        print(f"Running {name} ...", flush=True)
        try:
            if benchmark:
                payload = isolated_config(name, model, feature, rows_path, workdir, timeout, benchmark=True)
            else:
                payload = isolated_config(name, model, feature, rows_path, workdir, timeout)
        except (OSError, ValueError) as exc:
            result = (empty_benchmark(name, model, feature) if benchmark
                      else empty_result(name, model, feature, FEATURE_CONFIGS[feature]))
            result.update(status="error", error=f"Worker infrastructure: {type(exc).__name__}: {exc}")
            payload = {"result": result, "predictions": []}
        result = payload["result"]
        save_checkpoint(destination, result, payload["predictions"])
        refresh_exports(destination, settings, names)
        print_result(result)
    return refresh_exports(destination, settings, names)


def print_result(result):
    name = result["config"]
    peak = result["peak_rss_bytes"]
    memory = "-" if peak is None else f"{peak / 2**20:.1f} MiB"
    if result["peak_rss_lower_bound"] and peak is not None:
        memory = ">=" + memory
    if result.get("benchmark"):
        def fmt(key, precision):
            value = result.get(key)
            return "-" if value is None else f"{value:.{precision}f}"
        print(f"{name:25s} [{result['status']}] "
              f"15k={fmt('contract_15k_seconds', 2)} s ({result['contract_speed_ok']})  "
              f"predict={fmt('contract_predict_2000_ms', 4)} ms ({result['contract_latency_ok']})  "
              f"synthetic AUC={fmt('contract_quality_auc', 4)} ({result['contract_quality_ok']})  "
              f"inputs={result['contract_inputs_ok']} pickle={result['contract_pickle_ok']}  "
              f"peak RSS={memory} phase={result['last_phase']}", flush=True)
    elif result["roc_auc"] is not None:
        estimate = result["estimated_15k_seconds"]
        estimate_text = "-" if estimate is None else f"{estimate:.2f}"
        print(f"{name:25s} [{result['status']}] ROC AUC={result['roc_auc']:.4f}  "
              f"PR AUC={result['pr_auc']:.4f}  Brier={result['brier']:.4f}  "
              f"log loss={result['log_loss']:.4f}  predict={result['predict_ms_mean']:.4f} ms  "
              f"learn={result['learn_ms_mean']:.4f} ms  total={result['total_seconds']:.2f} s  "
              f"est15k={estimate_text} s  pickle={result['pickle_ok']} ({result['pickle_bytes']} B)  "
              f"peak RSS={memory}", flush=True)
    else:
        print(f"{name:25s} [{result['status']}] phase={result['last_phase']}  "
              f"peak RSS={memory}  oom_kill_delta={result['oom_kill_delta']}", flush=True)
    if result["error"] or result["pickle_error"]:
        print(f"  {result['error'] or result['pickle_error']}", flush=True)


def run_contract_benchmarks(args, destination, manifest_path, previous, plan, parser):
    """Independent synthetic-only run; no Spark or access to the model table."""
    import river
    settings = {
        "mode": "contract_benchmark", "scenario": None, "smoke": False,
        "smoke_rows_per_segment": None, "timeout_seconds": args.timeout,
        "python": platform.python_version(), "river": river.__version__,
        "source_sha256": source_fingerprint(),
        "configs": {name: {"model_id": model, "model": asdict(model_spec(model)),
                            "feature_id": feature, "features": asdict(FEATURE_CONFIGS[feature])}
                    for name, model, feature in plan},
        "speed_test": {"rows": CONTRACT_N, "generator_seed": 6, "delay": CONTRACT_DELAY,
                       "seconds_max": CONTRACT_SECONDS, "latency_rows": CONTRACT_LATENCY_N,
                       "pred_ms_max": CONTRACT_PREDICT_MS},
        "quality_test": {"rows": CONTRACT_QUALITY_N, "generator_seed": 3,
                         "burn_in": CONTRACT_QUALITY_BURN_IN, "auc_strictly_greater": CONTRACT_QUALITY_MIN},
        "inputs_test": {"rows": 300, "generator_seed": 2},
        "pickle_test": {"rows": 500, "generator_seed": 5, "train_rows": 400, "protocol": 4},
    }
    if previous is not None:
        try:
            validate_resume(previous, settings)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        (destination / "checkpoints").mkdir(parents=True, exist_ok=False)
        write_json(manifest_path, {"settings": settings, "plan": plan})
    with tempfile.TemporaryDirectory(prefix="online-contract-") as directory:
        results = run_sweep(destination, settings, plan, "-", Path(directory), args.timeout,
                            args.retry_failed, benchmark=True)
    print(f"Contract passed: {sum(r.get('contract_benchmark_ok') is True for r in results)}"
          f"/{len(plan)}; saved to {destination}", flush=True)
    return 0


def verify_production(rows):
    """Exact feature and prediction parity with the selected 2024 experiment."""
    model_name = "amf-n10"
    feature_name = "bs-residual"
    config = FEATURE_CONFIGS[feature_name]
    feature_fn = partial(model_features, config=config, encoding=model_spec(model_name).encoding)
    if not rows or any(not HISTORY_START <= r["t0"] < VALID_END for r in rows):
        raise ValueError("Production verification requires nonempty 2024 history")
    labels = validation_labels(rows)
    if set(labels.values()) != {0, 1}:
        raise ValueError("Validation must contain both classes")
    for row in rows:
        if list(online_model.features(row).items()) != list(feature_fn(row).items()):
            raise AssertionError(f"Production features differ for {row[contract.KEY]}")
    expected, _ = ev.online(rows, lambda: create_candidate(model_name, config), feature_fn,
                            start=VALID_START, end=VALID_END)
    actual, _ = ev.online(rows, online_model.create_model, online_model.features,
                          start=VALID_START, end=VALID_END)
    if actual != expected or len(actual) != len(labels):
        raise AssertionError("Production predictions differ from the selected experiment")
    return actual


def run_production_verification():
    # Read only; preserve all historical predictions, manifests and reports.
    with tempfile.TemporaryDirectory(prefix="online-production-verification-") as directory:
        loaded = Path(directory) / "table.pkl"
        loader = run_child(worker_command("--worker-full-table", loaded))
        if loader["worker_exit_code"] != 0 or not loaded.exists():
            raise RuntimeError(f"Data loader failed: {loader}")
        with loaded.open("rb") as file:
            table = pickle.load(file)
    rows, late = prepare_rows(table, ev.MAIN)
    points = verify_production(rows)
    labels = validation_labels(rows)
    name = "amf-n10:bs-residual"
    previous = checkpoint_path(OUT / "ms3-bluesky-filtered-2024", name)
    if previous.exists():
        saved = read_json(previous)
        if saved["result"]["status"] != "ok" or saved["predictions"] != prediction_records(name, points, labels):
            raise AssertionError("Production predictions differ from the saved 2024 checkpoint")
        print("Saved 2024 checkpoint: exact prediction match", flush=True)
    else:
        print("Saved 2024 checkpoint not found; compared against a fresh experimental rerun.", flush=True)
    print(f"Production parity 2024 OK: {len(rows)} history rows, {len(points)} scored, "
          f"{late} labels hidden at cutoff", flush=True)

    # Check against the frozen final result, not a new experiment/selection.
    final = OUT / "ms3-bluesky-final-2025"
    saved_path = final / "filtered_predictions.json"
    if saved_path.exists():
        if read_json(final / "selection.json")["winner"] != "bs-residual":
            raise ValueError("Frozen 2025 result is not bs-residual")
        population = ev.population([r for r in table if HISTORY_START <= r["t0"] < ev.TEST_END],
                                   "independent")
        final_rows = [ev.scenario_row(r, ev.MAIN) for r in population]
        labels = {r[contract.KEY]: r[contract.LABEL] for r in final_rows
                  if ev.TEST_START <= r["t0"] < ev.TEST_END and r[contract.LABEL] is not None}
        points, info = final_bluesky_series(final_rows, "bs-residual", production=True)
        if read_json(saved_path) != prediction_records("filtered", points, labels):
            raise AssertionError("Production predictions differ from the saved 2025 filtered series")
        print(f"Saved 2025 filtered series: exact prediction match ({len(points)} scored; {info})", flush=True)
    else:
        print("Saved 2025 filtered series not found; 2025 parity not checked.", flush=True)
    return 0


def bluesky_selection(filtered, raw):
    """Choose one representation for BOTH scenarios, only from matched 2024 runs.

    Mean of the two validation ROC AUCs is primary, mean Brier breaks ties.
    Paired all_posts vs filtered must use exactly the same configuration.
    """
    import river

    payloads = []
    for path, scenario in ((filtered, ev.MAIN), (raw, "all_posts")):
        manifest = read_json(path / "manifest.json")
        settings = manifest["settings"]
        expected_names = ["amf-n10:" + f for f in BS_FEATURES]
        if (settings.get("scenario") != scenario or settings.get("smoke")
                or settings.get("quakes") != "independent"
                or settings.get("validation_start") != VALID_START.isoformat()
                or settings.get("validation_end_exclusive") != VALID_END.isoformat()
                or settings.get("source_sha256") != source_fingerprint()
                or settings.get("river") != river.__version__
                or [p[0] for p in manifest["plan"]] != expected_names):
            raise ValueError(f"{path}: expected complete matching 2024 MS3 run ({scenario})")
        checkpoints = {f: read_json(checkpoint_path(path, "amf-n10:" + f)) for f in BS_FEATURES}
        for f, payload in checkpoints.items():
            declared = settings["configs"]["amf-n10:" + f]
            if (declared["model"] != json.loads(json.dumps(asdict(model_spec("amf-n10"))))
                    or declared["features"] != json.loads(json.dumps(asdict(FEATURE_CONFIGS[f])))):
                raise ValueError(f"{path}: changed configuration {f}")
            if payload["result"]["status"] == "ok" and not payload["predictions"]:
                raise ValueError(f"{path}: missing predictions for {f}")
        payloads.append((settings, checkpoints))

    a, b = (entry[1] for entry in payloads)
    if a[BS_BASE]["result"]["status"] != "ok" or b[BS_BASE]["result"]["status"] != "ok":
        raise ValueError("Both validation baselines must succeed")
    if a[BS_BASE]["predictions"] != b[BS_BASE]["predictions"]:
        raise ValueError("Filtered and all_posts geographic baseline predictions differ")
    base_keys = [(r[1], r[2], r[4]) for r in a[BS_BASE]["predictions"]]
    if len(base_keys) != len(set(r[0] for r in base_keys)):
        raise ValueError("Duplicate baseline prediction IDs")
    ranked = []
    for f in BS_VARIANTS:
        pair = [a[f], b[f]]
        if any(p["result"]["status"] != "ok" for p in pair):
            continue
        if any([(r[1], r[2], r[4]) for r in q["predictions"]] != base_keys for q in pair):
            raise ValueError(f"Unmatched validation observations for {f}")
        scores = [p["result"] for p in pair]
        ranked.append({
            "feature": f,
            "mean_roc_auc": sum(r["roc_auc"] for r in scores) / 2,
            "mean_brier": sum(r["brier"] for r in scores) / 2,
            "filtered": {m: scores[0][m] for m in METRICS},
            "all_posts": {m: scores[1][m] for m in METRICS},
        })
    if not ranked:
        raise ValueError("No successful matched Bluesky variant")
    ranked.sort(key=lambda r: (-r["mean_roc_auc"], r["mean_brier"], BS_VARIANTS.index(r["feature"])))
    return ranked, [entry[0] for entry in payloads]


def full_table_worker(path):
    from spark_eval_models import load_rows, session

    spark = session("online-bluesky-final", 4)
    try:
        table = load_rows(spark)
    finally:
        spark.stop()
    with open(path, "wb") as file:
        pickle.dump(table, file, protocol=4)


def final_bluesky_series(rows, feature, production=False):
    """Official 2025 prediction window and delayed replay; no batch model."""
    config = FEATURE_CONFIGS[feature]
    if production:
        factory, feature_fn = online_model.create_model, online_model.features
        reference = partial(model_features, config=config, encoding="ordered")
        if any(list(feature_fn(r).items()) != list(reference(r).items()) for r in rows):
            raise AssertionError("Production features differ from the selected experiment")
    else:
        factory = lambda: create_candidate("amf-n10", config)
        feature_fn = partial(model_features, config=config, encoding="ordered")
    points, info = ev.online(rows, factory, feature_fn, start=ev.TEST_START, end=ev.TEST_END)
    expected = {r[contract.KEY] for r in rows
                if ev.TEST_START <= r["t0"] < ev.TEST_END and r[contract.LABEL] is not None}
    if (len(points) != len(expected) or {p.id for p in points} != expected
            or info["predicted"] != len(rows)
            or info["learned"] != sum(r[contract.LABEL] is not None for r in rows)
            or any(not math.isfinite(p.p) or not 0 <= p.p <= 1 for p in points)):
        raise AssertionError("Final evaluation violated prediction/learning contract")
    return points, info


def paired_bluesky_report(predictions, labels, resamples=1000):
    """Same day-bootstrap draws for all series; strict matching, all four metrics."""
    import numpy as np

    if resamples < 1:
        raise ValueError("resamples must be positive")
    baseline = predictions["baseline"]
    ids = [p.id for p in baseline]
    if not ids or len(ids) != len(set(ids)) or set(ids) != set(labels):
        raise ValueError("Invalid baseline ID coverage")
    keys = [(p.id, p.t0) for p in baseline]
    if any([(p.id, p.t0) for p in points] != keys for points in predictions.values()):
        raise ValueError("Final series must have exactly the same ordered observations")
    y = np.asarray([labels[qid] for qid in ids], float)
    if set(y) != {0, 1}:
        raise ValueError("Final evaluation requires both classes")
    series = {name: np.asarray([p.p for p in points], float) for name, points in predictions.items()}
    days = [p.t0.date() for p in baseline]
    draws = ev.bootstrap(series, y, days, resamples=resamples, seed=ev.SEED)
    scores = {name: ev.metrics(p, y) for name, p in series.items()}
    for name in series:
        for metric in METRICS:
            scores[name][metric + "_ci"] = ev.interval(draws[name][metric])
    comparisons = []
    for a, b in (("filtered", "baseline"), ("all_posts", "baseline"), ("filtered", "all_posts")):
        entry = {"a": a, "b": b}
        for metric in METRICS:
            entry[metric] = scores[a][metric] - scores[b][metric]
            entry[metric + "_ci"] = ev.interval(draws[a][metric] - draws[b][metric])
        comparisons.append(entry)
    return {"n": len(ids), "scores": scores, "comparisons": comparisons,
            "bootstrap": {"resamples": resamples, "seed": ev.SEED, "unit": "UTC day"}}


def run_bluesky_final(args):
    """Freeze the winner before reading 2025; keep outputs separate."""
    filtered, raw = (OUT / name for name in args.bluesky_final)
    run_id = args.run_id or new_run_id()
    if any(not name or not name[0].isalnum() or any(
            not (c.isalnum() or c in "-_.") for c in name)
            for name in (*args.bluesky_final, run_id)):
        raise ValueError("Use simple run IDs")
    ranked, settings = bluesky_selection(filtered, raw)
    winner = ranked[0]["feature"]
    destination = OUT / run_id
    destination.mkdir(parents=True, exist_ok=False)
    selection = {
        "selection_rule": "2024 mean ROC AUC across scenarios; tie mean Brier; then registry order",
        "validation_runs": args.bluesky_final,
        "winner": winner, "ranking": ranked,
        "excluded": [f for f in BS_VARIANTS if f not in {r["feature"] for r in ranked}],
        "source_sha256": source_fingerprint(),
        "baseline": BS_BASE,
        "model": asdict(model_spec("amf-n10")),
        "config": asdict(FEATURE_CONFIGS[winner]),
        "test_period": [ev.TEST_START.isoformat(), ev.TEST_END.isoformat()],
    }
    write_json(destination / "selection.json", selection)
    print(f"Frozen from 2024: {winner}; final 2025 output: {destination}", flush=True)

    with tempfile.TemporaryDirectory(prefix="online-bluesky-final-") as directory:
        loaded = Path(directory) / "table.pkl"
        loader = run_child(worker_command("--worker-full-table", loaded))
        if loader["worker_exit_code"] != 0 or not loaded.exists():
            raise RuntimeError(f"Data loader failed: {loader}")
        with loaded.open("rb") as file:
            table = pickle.load(file)
    for scenario, st in zip((ev.MAIN, "all_posts"), settings):
        prepared, _ = prepare_rows(table, scenario)
        if rows_fingerprint(prepared) != st["rows_sha256"]:
            raise ValueError("2024 model table changed since selection")
    population = ev.population([r for r in table if HISTORY_START <= r["t0"] < ev.TEST_END], "independent")
    labels = {r[contract.KEY]: r[contract.LABEL] for r in population
              if ev.TEST_START <= r["t0"] < ev.TEST_END and r[contract.LABEL] is not None}
    if len({r[contract.KEY] for r in population}) != len(population):
        raise ValueError("Duplicate earthquake IDs")
    predictions, timings = {}, {}
    for name, feature, scenario in (("baseline", BS_BASE, ev.MAIN),
                                    ("filtered", winner, ev.MAIN),
                                    ("all_posts", winner, "all_posts")):
        rows = [ev.scenario_row(r, scenario) for r in population]
        predictions[name], timings[name] = final_bluesky_series(rows, feature)
        write_json(destination / (name + "_predictions.json"), prediction_records(name, predictions[name], labels))
        gc.collect()
        print(f"{name}: {len(predictions[name])} scored, {timings[name]}", flush=True)
    report = paired_bluesky_report(predictions, labels, 1000)
    report["selection"] = selection
    report["timings"] = timings
    write_json(destination / "paired_bootstrap.json", report)
    with atomic_path(destination / "predictions.csv.gz") as temporary:
        with gzip.open(temporary, "wt", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["config", "id", "t0_utc", "p", "covered"])
            for name, points in predictions.items():
                writer.writerows(prediction_records(name, points, labels))
    for name, scores in report["scores"].items():
        print(name, {m: scores[m] for m in METRICS}, flush=True)
    for pair in report["comparisons"]:
        print(pair, flush=True)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configs", nargs="+", metavar="CONFIG",
                        help="Legacy SGD configurations; default without other flags: original ten")
    parser.add_argument("--models", nargs="+", metavar="MODEL",
                        help="Model IDs (or all); space or comma separated")
    parser.add_argument("--features", nargs="+", metavar="FEATURE",
                        help="Feature IDs or aliases (see --list-configs); space or comma separated")
    parser.add_argument("--tune", choices=("amf", "arf", "sgd-rate", "sgd-l2"),
                        help="Named one-factor tuning sweep; requires explicit --features")
    parser.add_argument("--base-model", help="Selected learning-rate model ID for --tune sgd-l2")
    parser.add_argument("--seeds", type=int, nargs="+", help="Repeat selected AMF/ARF presets with explicit seeds")
    parser.add_argument("--benchmark-contract", action="store_true",
                        help="Official synthetic contract checks for explicitly selected finalists; no Parquet")
    parser.add_argument("--ablation", action="store_true", help="F1 ablation, SGD by default")
    parser.add_argument("--smoke", action="store_true", help="Small chronological subset, all models/F4 by default")
    parser.add_argument("--smoke-rows", type=int, help="Max rows per warm/validation segment (default: 200)")
    parser.add_argument("--timeout", type=float,
                        help="Worker wall limit (60s validation / 180s contract benchmark); 0 disables it")
    parser.add_argument("--bluesky-final", nargs=2, metavar=("FILTERED_RUN", "ALL_POSTS_RUN"),
                        help="Freeze one joint 2024 winner and evaluate on 2025 with paired bootstrap")
    parser.add_argument("--verify-production", action="store_true",
                        help="Check exact production parity against the selected 2024 experiment; no output writes")
    parser.add_argument("--list-configs", action="store_true", help="List models and feature sets and exit")
    parser.add_argument("--scenario", choices=list(ev.SCENARIOS))
    run_group = parser.add_mutually_exclusive_group()
    run_group.add_argument("--run-id", help="Name a new run instead of using a timestamp")
    run_group.add_argument("--resume", metavar="RUN_ID", help="Resume a saved run, using its original settings")
    parser.add_argument("--retry-failed", action="store_true",
                        help="With --resume, retry errors, timeouts, killed workers and pickle failures")
    args = parser.parse_args()
    if args.bluesky_final:
        if (args.configs or args.models or args.features or args.tune or args.base_model or args.seeds
                or args.benchmark_contract or args.ablation or args.smoke or args.smoke_rows is not None
                or args.timeout is not None or args.list_configs or args.scenario or args.resume
                or args.retry_failed or args.verify_production):
            parser.error("--bluesky-final only accepts the two validation run IDs and optional --run-id")
        return run_bluesky_final(args)
    if args.verify_production:
        if sys.argv[1:] != ["--verify-production"]:
            parser.error("--verify-production is a standalone check")
        return run_production_verification()
    if args.list_configs:
        print("MODELS")
        for name, config in AVAILABLE_MODELS.items():
            print(f"{name:27s} {model_spec(name)}")
        print("TUNING GROUPS")
        for group, models in (("amf", AMF_TUNE), ("arf", ARF_TUNE), ("sgd-rate", SGD_RATE_TUNE)):
            print(f"{group}: {', '.join(models)}")
        print("sgd-l2: --base-model from sgd-rate (L2 0, 0.0001, 0.001, 0.01)")
        print("FEATURE ALIASES")
        for name, configs in (("amf-representations", AMF_REPRESENTATIONS),
                              ("amf-bluesky", AMF_BLUESKY),
                              ("amf-bluesky-no-place-count", AMF_BLUESKY_NO_PLACE_COUNT),
                              ("amf-physical", AMF_PHYSICAL),
                              ("amf-physical-scales", AMF_PHYSICAL_SCALES),
                              ("bluesky-ms3", BS_FEATURES),
                              ("arf-representations", ARF_REPRESENTATIONS),
                              ("sgd-representations", SGD_REPRESENTATIONS)):
            print(f"{name}: {', '.join(configs)}")
        print("FEATURES")
        for name, config in FEATURE_CONFIGS.items():
            print(f"{name:25s} {config}")
        return 0
    if args.retry_failed and not args.resume:
        parser.error("--retry-failed requires --resume")
    run_id = args.resume or args.run_id or new_run_id()
    if not run_id or not run_id[0].isalnum() or any(
            not (c.isalnum() or c in "-_.") for c in run_id):
        parser.error("Run ID must be a simple directory name")
    destination = OUT / run_id
    manifest_path = destination / "manifest.json"
    previous = None
    if args.resume:
        if (args.configs or args.models or args.features or args.ablation or args.smoke
                or args.smoke_rows is not None or args.timeout is not None or args.scenario
                or args.tune or args.base_model or args.seeds or args.benchmark_contract):
            parser.error("--resume uses the original selection, timeout and scenario; do not pass them again")
        if not manifest_path.exists():
            parser.error(f"No resumable manifest in {destination}; old interrupted runs have no checkpoints")
        manifest = read_json(manifest_path)
        previous = manifest["settings"]
        plan = [tuple(item) for item in manifest["plan"]]
        args.benchmark_contract = previous.get("mode") == "contract_benchmark"
        args.scenario = previous["scenario"]
        args.smoke = previous["smoke"]
        args.smoke_rows = previous["smoke_rows_per_segment"] or 200
        args.timeout = previous["timeout_seconds"]
    else:
        if destination.exists():
            parser.error(f"{destination} already exists; choose --resume or another --run-id")
        if args.benchmark_contract:
            if (not args.models or not args.features or args.configs or args.ablation or args.tune
                    or args.smoke or args.smoke_rows is not None or args.scenario):
                parser.error("--benchmark-contract requires explicit --models and --features, without "
                             "--smoke, --scenario, or tuning/ablation flags")
        else:
            args.scenario = args.scenario or ev.MAIN
        args.smoke_rows = 200 if args.smoke_rows is None else args.smoke_rows
        args.timeout = ((CONTRACT_BENCHMARK_TIMEOUT if args.benchmark_contract else DEFAULT_TIMEOUT)
                        if args.timeout is None else args.timeout)
        try:
            plan = experiment_plan(args)
        except ValueError as exc:
            parser.error(str(exc))
    if args.smoke_rows <= 0 or not math.isfinite(args.timeout) or args.timeout < 0:
        parser.error("--smoke-rows must be positive and --timeout finite and nonnegative")

    if args.benchmark_contract:
        return run_contract_benchmarks(args, destination, manifest_path, previous, plan, parser)

    # The loader is deliberately separate so that the Spark JVM and its memory
    # are gone before evaluating the first model. Only 2024 prepared rows are
    # passed to workers; the official protocol and prepare_rows are unchanged.
    import river
    with tempfile.TemporaryDirectory(prefix="online-experiment-") as directory:
        workdir = Path(directory)
        loaded = workdir / "loaded.pkl"
        loader = run_child(worker_command("--worker-load", loaded, args.scenario))
        if loader["worker_exit_code"] != 0 or not loaded.exists():
            raise RuntimeError(f"Data loader failed: {loader}")
        with loaded.open("rb") as file:
            rows, late = pickle.load(file)
        loaded.unlink()

        full_history_rows = len(rows)
        full_validation_scored = len(validation_labels(rows))
        if args.smoke:
            rows = smoke_rows(rows, args.smoke_rows)
        ids = [r[contract.KEY] for r in rows]
        if len(ids) != len(set(ids)):
            raise RuntimeError("Duplicate earthquake IDs in model table")
        labels = validation_labels(rows)
        if set(labels.values()) != {0, 1}:
            raise RuntimeError("Validation must contain both classes")
        rows_path = workdir / "rows.pkl"
        with rows_path.open("wb") as file:
            pickle.dump(rows, file, protocol=4)
        settings = {
            "history_start": HISTORY_START.isoformat(),
            "validation_start": VALID_START.isoformat(),
            "validation_end_exclusive": VALID_END.isoformat(),
            "label_delay_hours": 48,
            "scenario": args.scenario,
            "quakes": "independent",
            "python": platform.python_version(),
            "river": river.__version__,
            "history_rows": len(rows),
            "full_history_rows": full_history_rows,
            "full_validation_scored": full_validation_scored,
            "warm_start_rows": sum(r["t0"] < VALID_START for r in rows),
            "warm_start_labels_known_at_validation_start": sum(
                r[contract.LABEL] is not None and r["t0"] + ev.WINDOW < VALID_START
                and r["t0"] + ev.LABEL_DELAY <= VALID_START for r in rows
            ),
            "labels_hidden_at_cutoff": late,
            "validation_scored": len(labels),
            "smoke": args.smoke,
            "smoke_rows_per_segment": args.smoke_rows if args.smoke else None,
            "timeout_seconds": args.timeout,
            "rows_sha256": rows_fingerprint(rows),
            "source_sha256": source_fingerprint(),
            "configs": {name: {"model_id": model, "model": asdict(model_spec(model)),
                                "feature_id": feature, "features": asdict(FEATURE_CONFIGS[feature])}
                        for name, model, feature in plan},
            "timing_scope": "All selected 2024 prediction/learning calls including model preprocessing; "
                            "total_seconds also includes feature mapping and event sorting, not data loading. "
                            "worker_wall_seconds includes process startup, diagnostics and pickle.",
            "memory_scope": "Worker high-water RSS (including Python/runtime, rows and serialization); "
                            "for killed workers sampled or last-reported RSS is a lower bound. "
                            "oom_kill_delta is the cgroup-wide counter, not victim attribution.",
        }
        if previous is not None:
            try:
                validate_resume(previous, settings)
            except ValueError as exc:
                parser.error(str(exc))
        else:
            (destination / "checkpoints").mkdir(parents=True, exist_ok=False)
            write_json(manifest_path, {"settings": settings, "plan": plan})
        save_audit(destination, f1_audit(rows))
        print(f"Scenario: {args.scenario}; {len(rows)} history rows; {len(labels)} scored; "
              f"{late} labels hidden at cutoff", flush=True)
        # No model or prediction history retained in the orchestrator's memory.
        del rows, labels, ids
        results = run_sweep(destination, settings, plan, rows_path, workdir,
                            args.timeout, args.retry_failed)
    from collections import Counter
    print("Statuses: " + ", ".join(f"{k}={v}" for k, v in
                                  Counter(r["status"] for r in results).items()), flush=True)
    print(f"Saved results to {destination}", flush=True)
    return 0


if __name__ == "__main__":
    # Internal subprocess protocol, not a second evaluation implementation.
    if sys.argv[1:2] == ["--worker-load"]:
        load_worker(*sys.argv[2:])
    elif sys.argv[1:2] == ["--worker-full-table"]:
        full_table_worker(*sys.argv[2:])
    elif sys.argv[1:2] == ["--worker-eval"]:
        evaluation_worker(*sys.argv[2:])
    elif sys.argv[1:2] == ["--worker-contract"]:
        benchmark_worker(*sys.argv[2:])
    else:
        sys.exit(main())
