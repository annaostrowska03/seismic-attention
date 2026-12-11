"""Place names of an earthquake (src/seismic_attention/bsky_features/places.py). Pure Python.
Must stay compatible with Python 3.8 (the module runs on the Spark driver)."""
import re

from seismic_attention.bsky_features import places


def matcher(terms):
    """The Spark regex in Python (Python's re is Unicode-aware without the (?U) flag)."""
    return re.compile(places.place_regex(terms).replace("(?U)", ""))


def test_aomori_gets_prefectures_region_and_country_names():
    terms = places.place_terms("2025 Aomori Prefecture, Japan Earthquake", 41.0, 142.2)
    for name in ("aomori", "青森", "岩手", "iwate", "東北", "japan", "日本", "japonya", "jepang"):
        assert name in terms
    assert "北海道" not in terms  # the third nearest capital
    assert "prefecture" not in terms  # generic word


def test_kamchatka_gets_names_from_the_place_text_only():
    terms = places.place_terms("128 km ESE of Petropavlovsk-Kamchatsky, Russia", 52.5, 160.3)
    for name in ("petropavlovsk-kamchatsky", "russia", "ロシア", "kamchatka", "カムチャツカ", "カムチャッカ"):
        assert name in terms
    assert not any(p["kanji"] in terms for p in places.load_names()["prefectures"])  # far from Japan


def test_us_state_code_and_generic_words():
    california = places.place_terms("10 km NE of Ridgecrest, CA", 35.7, -117.5)
    assert {"ridgecrest", "california", "カリフォルニア"} <= set(california)
    assert "ca" not in california
    fiji = places.place_terms("south of the Fiji Islands", -23.6, -179.9)
    assert "fiji" in fiji and "south" not in fiji and "islands" not in fiji
    assert places.place_terms(None, None, None) == []
    assert places.place_regex([]) is None


def test_regex_matches_whole_latin_words_and_japanese_anywhere():
    nara = matcher(["nara", "奈良", "近畿"])
    assert nara.search("felt it in nara just now")
    assert nara.search("奈良県で揺れた")
    assert not nara.search("what a narrative")
    turkey = matcher(places.place_terms("12 km SW of Sindirgi, Türkiye", 39.2, 28.1))
    assert turkey.search("deprem türkiye'de hissedildi")
    assert turkey.search("sindirgi")
    assert not turkey.search("turkeys are birds")  # whole words only


def test_names_file():
    names = places.load_names()
    prefectures = names["prefectures"]
    assert len(prefectures) == 47 and len({p["kanji"] for p in prefectures}) == 47
    every_name = [n for a in names["areas"] for n in a["names"] + a["match"]]
    every_name += [p["romaji"] for p in prefectures] + [r for p in prefectures for r in p["regions"]]
    assert all(n == n.lower() and places.SAFE.match(n) for n in every_name)
    assert all(-90 <= p["lat"] <= 90 and -180 <= p["lon"] <= 180 for p in prefectures)
