"""Online media coverage classifier (River 0.19.0, Python 3.8).

Selected representation: bs-residual, filtered Bluesky, AMF with 10 trees
(seed 42). Correction uses the original T+15 AMF log-odds and is updated
only when the label is released (T+48 h). No experiment imports.
"""
import math
from typing import Dict, Mapping

# The replay stores pending inputs as JSON across warm-start/speed processes.
# This numeric event metadata is deliberately not a predictive feature.
ISSUED_LOGIT = "_amf_issued_logit"
SOCIAL_COLUMNS = ("t15_posts_place", "t15_posts", "t15_authors", "t15_lift")
GEO_KEYS = ("num_mag", "bin_mag_missing", "num_latitude", "bin_latitude_missing",
            "num_longitude", "bin_longitude_missing", "num_lat_plus_lon",
            "num_lat_minus_lon", "num_sphere_x", "num_sphere_y", "num_sphere_z")
SOCIAL_KEYS = tuple(key for column in SOCIAL_COLUMNS
                    for key in ("bs_" + column, "bs_" + column + "_missing"))


def _number(value, lower=None, upper=None):
    """Return a finite float in the allowed range, or None."""
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(v):
        return None
    if (lower is not None and v < lower) or (upper is not None and v > upper):
        return None
    return v


def features(row: Mapping) -> Dict[str, float]:
    """Geography, downweighted magnitude and fixed-scale filtered Bluesky."""
    mag = _number(row.get("mag"))
    lat = _number(row.get("latitude"), -90, 90)
    lon = _number(row.get("longitude"), -180, 180)
    if lon == 180.0:
        lon = -180.0

    both = lat is not None and lon is not None
    phi = math.radians(lat) if lat is not None else None
    lam = math.radians(lon) if lon is not None else None

    # Preserve the experimental feature names, order and arithmetic exactly.
    x = {
        "num_mag": (0.0 if mag is None else mag) / 10.0 * (0.25 * 90.0),
        "bin_mag_missing": float(mag is None),
        "num_latitude": 0.0 if lat is None else lat,
        "bin_latitude_missing": float(lat is None),
        "num_longitude": 0.0 if lon is None else lon,
        "bin_longitude_missing": float(lon is None),
        "num_lat_plus_lon": lat + lon if both else 0.0,
        "num_lat_minus_lon": lat - lon if both else 0.0,
        "num_sphere_x": math.cos(phi) * math.cos(lam) if both else 0.0,
        "num_sphere_y": math.cos(phi) * math.sin(lam) if both else 0.0,
        "num_sphere_z": math.sin(phi) if phi is not None else 0.0,
    }


    for name in SOCIAL_COLUMNS:
        value = _number(row.get(name), 0)
        cap = 100.0 if name in ("t15_posts_place", "t15_lift") else 1000.0
        x["bs_" + name] = (0.0 if value is None
                            else math.log1p(min(value, cap)) / math.log1p(cap))
        x["bs_" + name + "_missing"] = float(value is None)
    return x


class AMFLogisticCorrection:
    """Geographic AMF plus logistic SGD on filtered social features.

    The pending event mapping carries its issued offset: warm_start serializes
    it to pending.json, and speed reuses that mapping when the label arrives.
    No unbounded model-side cache; the offset never enters either model.
    """

    def __init__(self, base, learning_rate=0.05, l2=0.001):
        self.base = base
        self.learning_rate = learning_rate
        self.l2 = l2
        self.weights = {}

    @staticmethod
    def split(x):
        # controller.write_json sorts keys in pending.json. Restore the exact
        # experiment order before River and the floating-point dot product.
        return ({k: x[k] for k in GEO_KEYS if k in x},
                {k: x[k] for k in SOCIAL_KEYS if k in x})

    def base_logit(self, geo):
        proba = self.base.predict_proba_one(geo)
        p = float(proba.get(True, proba.get(1, 0.0))) if proba else 0.5
        p = min(max(p, 1e-12), 1.0 - 1e-12)
        return math.log(p / (1.0 - p))

    def probability(self, offset, social):
        z = offset + sum(self.weights.get(k, 0.0) * v for k, v in social.items())
        return 1.0 / (1.0 + math.exp(-max(-700.0, min(700.0, z))))

    def predict_proba_one(self, x):
        geo, social = self.split(x)
        offset = self.base_logit(geo)
        # A plain numeric dictionary field survives pending.json and pickle.
        # It is excluded by split() and never supplied to AMF or SGD.
        x[ISSUED_LOGIT] = offset
        p = self.probability(offset, social)
        return {False: 1.0 - p, True: p}

    def learn_one(self, x, y):
        geo, social = self.split(x)
        offset = x.get(ISSUED_LOGIT)
        if offset is None:
            # Supports the contract's direct learn_one (no preceding predict).
            # Actual prequential replay always supplies the issued offset.
            offset = self.base_logit(geo)
        error = self.probability(offset, social) - float(y)
        for k, v in social.items():
            w = self.weights.get(k, 0.0)
            self.weights[k] = w - self.learning_rate * (error * v + self.l2 * w)
        self.base.learn_one(geo, bool(y))
        return self


def create_model():
    """Fresh, untrained AMF + correction, with the frozen experiment parameters."""
    from river import forest

    base = forest.AMFClassifier(
        n_estimators=10, step=1.0, use_aggregation=True,
        dirichlet=0.5, split_pure=False, seed=42,
    )
    return AMFLogisticCorrection(base)
