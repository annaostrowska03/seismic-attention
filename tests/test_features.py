import pytest

from seismic_attention.features import SPARK_SCHEMA, local_hour, parse_place, usgs_features


@pytest.mark.parametrize("place, expected", [
    ("72 km SSE of Ancud, Chile", (72.0, "Ancud", "Chile")),
    ("215 km NW of Port-Olry, Vanuatu", (215.0, "Port-Olry", "Vanuatu")),
    ("4 km N of The Geysers, CA", (4.0, "The Geysers", "CA")),
    ("12 km N of Somewhere", (12.0, "Somewhere", None)),
    ("Izu Islands, Japan region", (None, None, "Japan")),
    ("Kermadec Islands, New Zealand", (None, None, "New Zealand")),
    ("Fiji region", (None, None, "Fiji")),
    ("south of the Fiji Islands", (None, None, "south of the Fiji Islands")),
    ("Mid-Indian Ridge", (None, None, "Mid-Indian Ridge")),
    ("", (None, None, None)),
    (None, (None, None, None)),
])
def test_parse_place(place, expected):
    assert parse_place(place) == expected


# all 16 named events of 2024-2025: USGS gives a title instead of "<distance> km <direction> of <place>"
@pytest.mark.parametrize("place, expected", [
    ("2024 Noto Peninsula, Japan Earthquake", (None, "Noto Peninsula", "Japan")),
    ("2024 Tewksbury, New Jersey Earthquake", (None, "Tewksbury", "New Jersey")),
    ("2024 Hyuganada Sea, Japan Earthquake", (None, "Hyuganada Sea", "Japan")),
    ("2024 North of Tarzan, Texas Earthquake", (None, "North of Tarzan", "Texas")),
    ("2024 Offshore Cape Mendocino, California Earthquake", (None, "Offshore Cape Mendocino", "California")),
    ("2024 Parker Butte, Nevada Earthquake", (None, "Parker Butte", "Nevada")),
    ("2025 Southern Tibetan Plateau Earthquake", (None, None, "Southern Tibetan Plateau")),
    ("2025 Mandalay, Burma (Myanmar) Earthquake", (None, "Mandalay", "Burma (Myanmar)")),
    ("2025 Drake Passage Earthquake", (None, None, "Drake Passage")),
    ("2025 Sand Point, Alaska Earthquake", (None, "Sand Point", "Alaska")),
    ("2025 Eastern Kamchatka, Russia Earthquake", (None, "Eastern Kamchatka", "Russia")),
    ("2025 Kamchatka Peninsula, Russia Earthquake", (None, "Kamchatka Peninsula", "Russia")),
    ("2025 Southern Drake Passage Earthquake", (None, None, "Southern Drake Passage")),
    ("2025 Hubbard Glacier Earthquake", (None, None, "Hubbard Glacier")),
    ("2025 Aomori Prefecture, Japan Earthquake", (None, "Aomori Prefecture", "Japan")),
    ("2025 Taitung, Taiwan Earthquake", (None, "Taitung", "Taiwan")),
    # a year without "Earthquake" is not a named event: parsed like "Izu Islands, Japan region"
    ("2025 Orcas Island, Washington", (None, None, "Washington")),
])
def test_parse_place_named_events(place, expected):
    assert parse_place(place) == expected


def test_local_hour():
    noon_utc = 1788264000000 # 2026-09-01 12:00:00 UTC
    assert local_hour(noon_utc, 0) == 12
    assert local_hour(noon_utc, 139.7) == 21  # Tokyo
    assert local_hour(noon_utc, -70.6) == 7  # Santiago
    assert local_hour(noon_utc, 180) == 0
    assert local_hour(noon_utc, -180) == 0


def test_usgs_features():
    # M5.0 near Ancud, 2026-11-11 19:37:20 UTC (Wednesday)
    features = usgs_features(5, 35, -42.5, -73.6, 1794425840000, "72 km SSE of Ancud, Chile")
    assert features == {
        "mag": 5.0,
        "depth_km": 35.0,
        "latitude": -42.5,
        "longitude": -73.6,
        "hour_utc": 19,
        "hour_local": 14,
        "weekday": 2,
        "place_distance_km": 72.0,
        "place_name": "Ancud",
        "place_region": "Chile",
    }


def test_spark_schema_matches_feature_names():
    features = usgs_features(5, 35, -42.5, -73.6, 1794425840000, None)
    schema_names = [column.split()[0] for column in SPARK_SCHEMA.split(", ")]
    assert schema_names == list(features)
