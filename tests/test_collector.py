"""Tests for the collector. Nothing here talks to the network or AWS."""

import gzip
from datetime import datetime, timezone

from collector.collector import build_s3_key, collect_round, load_enabled_cities

CONFIG_YAML = """
cities:
  city_a:
    enabled: true
    timezone: UTC
    realtime_feeds:
      vehicle_positions: https://a.example/vp.pb
      trip_updates: https://a.example/tu.pb
  city_b:
    enabled: false
    timezone: UTC
    realtime_feeds:
      vehicle_positions: https://b.example/vp.pb
"""


def test_build_s3_key_uses_utc_fetch_time():
    fetched_at = datetime(2026, 10, 26, 3, 4, 5, 678000, tzinfo=timezone.utc)
    key = build_s3_key("city_a", "trip_updates", fetched_at)
    assert key == "raw/city=city_a/feed=trip_updates/date=2026-10-26/20261026T030405Z.pb.gz"


def test_load_enabled_cities_skips_disabled(tmp_path):
    config_file = tmp_path / "cities.yaml"
    config_file.write_text(CONFIG_YAML, encoding="utf-8")
    cities = load_enabled_cities(config_file)
    assert list(cities) == ["city_a"]


def test_one_failing_feed_does_not_stop_the_others():
    cities = {
        "city_a": {"realtime_feeds": {"vehicle_positions": "https://a/vp", "trip_updates": "https://a/tu"}},
        "city_c": {"realtime_feeds": {"vehicle_positions": "https://c/vp"}},
    }
    uploaded = {}

    def fake_fetch(url):
        if url == "https://a/tu":
            raise TimeoutError("feed did not answer")
        return b"feed bytes from " + url.encode()

    def fake_upload(key, data, fetched_at):
        uploaded[key] = data

    ok, failed = collect_round(cities, fake_fetch, fake_upload)

    assert (ok, failed) == (2, 1)
    assert sorted(key.split("/")[1] + "/" + key.split("/")[2] for key in uploaded) == [
        "city=city_a/feed=vehicle_positions",
        "city=city_c/feed=vehicle_positions",
    ]


def test_saved_file_decompresses_to_the_exact_original_bytes():
    original = bytes(range(256)) * 100
    uploaded = []
    collect_round(
        {"city_a": {"realtime_feeds": {"vehicle_positions": "https://a/vp"}}},
        lambda url: original,
        lambda key, data, fetched_at: uploaded.append(data),
    )
    assert gzip.decompress(uploaded[0]) == original
