"""Place names of an earthquake, for the column t15_posts_place (docs/bluesky_features.md, section 3).

Three sources, all offline:
- the English name and region of the USGS place text (``features.parse_place``), word by word;
- the 2 Japanese prefectures with the nearest capital, if it is within 400 km: kanji, romaji and the
  region (東北, 関東, ...), because posts in Japanese name the prefecture and the region, rarely the
  country (Aomori, 15 min: 青森 501 posts, 東北 187, 日本 43, "japan" 35);
- countries and regions found in the USGS place text, with their names in en, ja, tr, es, pt, de,
  fr, it and id (place_names.json).

Matching runs in Spark (``place_regex``): Latin-script names as whole words, Japanese names anywhere.
Runs on the Spark driver too, so it must stay compatible with Python 3.8.
"""
import json
import math
import re
from functools import lru_cache
from pathlib import Path
from typing import Dict, Iterable, List, Optional

from seismic_attention.features import parse_place

NAMES_FILE = Path(__file__).with_name("place_names.json")
WORD = re.compile(r"[^\W\d_][\w'-]*")  # a word that starts with a letter
CJK = re.compile("[぀-ヿ㐀-鿿豈-﫿ｦ-ﾟ]")
SAFE = re.compile(r"^[\w' -]+$")  # characters with no special meaning in Java and Python regexes
MIN_WORD_CHARS = 4
EARTH_RADIUS_KM = 6371.0


@lru_cache(maxsize=None)
def load_names(path: str = str(NAMES_FILE)) -> Dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance (haversine)."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2)
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, a)))


def nearest_prefectures(lat: Optional[float], lon: Optional[float], names: Dict) -> List[Dict]:
    """Up to prefectures_per_quake prefectures whose capital is within prefecture_max_km."""
    if lat is None or lon is None:
        return []
    ranked = sorted(names["prefectures"], key=lambda p: (distance_km(lat, lon, p["lat"], p["lon"]), p["romaji"]))
    return [p for p in ranked[:names["prefectures_per_quake"]]
            if distance_km(lat, lon, p["lat"], p["lon"]) <= names["prefecture_max_km"]]


def usgs_words(place: Optional[str], generic: Iterable[str]) -> List[str]:
    """Words of the name and region of the USGS place text, without generic words and short ones."""
    generic = set(generic)
    _, name, region = parse_place(place)
    words = []
    for part in (name, region):
        for word in WORD.findall((part or "").lower()):
            word = word.strip("'-")
            if len(word) >= MIN_WORD_CHARS and word not in generic:
                words.append(word)
    return words


def area_names(place: Optional[str], areas: List[Dict]) -> List[str]:
    """Names of every area whose match word occurs as a whole word in the USGS place text."""
    text = (place or "").lower()
    found = []
    for area in areas:
        if any(re.search(r"\b" + re.escape(m) + r"\b", text) for m in area["match"]):
            found += area["names"]
    return found


def place_terms(place: Optional[str], lat: Optional[float], lon: Optional[float],
                names: Optional[Dict] = None) -> List[str]:
    """All names of the earthquake's place, lower case, sorted."""
    names = names or load_names()
    terms = set(usgs_words(place, names["generic_words"]))
    terms.update(area_names(place, names["areas"]))
    for prefecture in nearest_prefectures(lat, lon, names):
        terms.update([prefecture["kanji"], prefecture["romaji"]] + prefecture["regions"])
    return sorted(t for t in terms if SAFE.match(t))


def place_regex(terms: Iterable[str]) -> Optional[str]:
    """One regex for Spark's rlike (Java): Latin-script terms as whole words, Japanese terms anywhere.

    Starts with (?U) so that \\b also knows letters such as ü or ç; Python's re needs it removed.
    None when there is no term.
    """
    terms = sorted(set(terms), key=lambda t: (-len(t), t))  # longer names first
    latin = [t for t in terms if not CJK.search(t)]
    parts = [r"\b(?:" + "|".join(latin) + r")\b"] if latin else []
    parts += [t for t in terms if CJK.search(t)]
    return "(?U)" + "|".join(parts) if parts else None
