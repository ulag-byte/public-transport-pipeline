"""Tests for the static GTFS loader. Fake feeds are built in each test; no network."""

import zipfile

import duckdb
import pytest

from ingestion.config import load_enabled_cities
from ingestion.load_static_gtfs import load_zip, resolve_ckan_zip_url

FEED = {
    # BOM at the start and a non-standard column (stop_extra) on purpose.
    "stops.txt": "﻿stop_id,stop_name,stop_lat,stop_lon,stop_extra\n"
                 "S1,First,42.35,-71.06,x\n"
                 "S2,Second,42.36,-71.05,y\n",
    "routes.txt": "route_id,route_short_name,route_type\nR1,1,3\n",
    "trips.txt": "route_id,service_id,trip_id,direction_id\nR1,WEEKDAY,T1,0\n",
    # The second stop is after midnight on the same service day.
    "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                      "T1,23:50:00,23:51:00,S1,1\n"
                      "T1,25:13:00,25:13:30,S2,2\n",
    "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                    "WEEKDAY,1,1,1,1,1,0,0,20261026,20261231\n",
    "calendar_dates.txt": "service_id,date,exception_type\nWEEKDAY,20261126,2\n",
    "feed_info.txt": "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\n"
                     "Test,https://example.org,en,v1\n",
}


def make_zip(path, files):
    with zipfile.ZipFile(path, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content.encode("utf-8"))
    return path


@pytest.fixture
def con():
    connection = duckdb.connect(":memory:")
    yield connection
    connection.close()


def test_loads_tables_with_city_and_feed_version(con, tmp_path):
    feed_version, counts = load_zip(con, "city_a", make_zip(tmp_path / "a.zip", FEED))

    assert feed_version == "v1"
    assert counts["gtfs_stops"] == 2
    assert counts["gtfs_stop_times"] == 2
    assert con.execute("SELECT DISTINCT city, feed_version FROM gtfs_trips").fetchall() == [("city_a", "v1")]


def test_times_past_midnight_become_seconds_and_text_is_kept(con, tmp_path):
    load_zip(con, "city_a", make_zip(tmp_path / "a.zip", FEED))

    rows = con.execute(
        "SELECT arrival_time, arrival_seconds, departure_seconds FROM gtfs_stop_times ORDER BY stop_sequence"
    ).fetchall()
    assert rows == [("23:50:00", 85800, 85860), ("25:13:00", 90780, 90810)]


def test_typed_columns_and_text_columns(con, tmp_path):
    load_zip(con, "city_a", make_zip(tmp_path / "a.zip", FEED))

    lat, start_date, route_type = con.execute(
        "SELECT s.stop_lat, c.start_date, r.route_type FROM gtfs_stops s, gtfs_calendar c, gtfs_routes r "
        "WHERE s.stop_id = 'S1'"
    ).fetchone()
    assert lat == 42.35
    assert str(start_date) == "2026-10-26"
    assert route_type == "3"  # not converted: stays text, as in the file


def test_bom_is_removed_extra_columns_ignored_missing_columns_null(con, tmp_path):
    load_zip(con, "city_a", make_zip(tmp_path / "a.zip", FEED))

    columns = [row[0] for row in con.execute("DESCRIBE gtfs_stops").fetchall()]
    assert "stop_id" in columns and "stop_extra" not in columns
    assert con.execute("SELECT stop_id, stop_code FROM gtfs_stops ORDER BY stop_id").fetchall() == [
        ("S1", None),
        ("S2", None),
    ]


def test_reloading_same_version_does_not_duplicate_and_new_version_is_kept(con, tmp_path):
    zip_v1 = make_zip(tmp_path / "v1.zip", FEED)
    load_zip(con, "city_a", zip_v1)
    load_zip(con, "city_a", zip_v1)

    feed_v2 = dict(FEED, **{"feed_info.txt": FEED["feed_info.txt"].replace(",v1", ",v2")})
    load_zip(con, "city_a", make_zip(tmp_path / "v2.zip", feed_v2))

    counts = con.execute(
        "SELECT feed_version, count(*) FROM gtfs_stop_times GROUP BY feed_version ORDER BY feed_version"
    ).fetchall()
    assert counts == [("v1", 2), ("v2", 2)]
    assert con.execute("SELECT count(*) FROM gtfs_feed_versions").fetchone()[0] == 2


def test_cities_are_kept_apart(con, tmp_path):
    zip_path = make_zip(tmp_path / "a.zip", FEED)
    load_zip(con, "city_a", zip_path)
    load_zip(con, "city_b", zip_path)

    assert con.execute("SELECT city, count(*) FROM gtfs_stops GROUP BY city ORDER BY city").fetchall() == [
        ("city_a", 2),
        ("city_b", 2),
    ]


def test_feed_without_feed_info_gets_hash_version(con, tmp_path):
    feed = {k: v for k, v in FEED.items() if k != "feed_info.txt"}
    feed_version, _ = load_zip(con, "city_a", make_zip(tmp_path / "a.zip", feed))
    assert feed_version.startswith("sha256-") and len(feed_version) == len("sha256-") + 12


def test_incomplete_feed_is_rejected(con, tmp_path):
    feed = {k: v for k, v in FEED.items() if k != "stop_times.txt"}
    with pytest.raises(ValueError, match="stop_times"):
        load_zip(con, "city_a", make_zip(tmp_path / "a.zip", feed))


def test_ckan_picks_newest_zip():
    package = {"result": {"resources": [
        {"format": "ZIP", "created": "2026-09-08T07:00:09", "url": "https://x/08.zip"},
        {"format": "ZIP", "created": "2026-10-06T11:12:17", "url": "https://x/09.zip"},
        {"format": "CSV", "created": "2026-10-30T00:00:00", "url": "https://x/notes.csv"},
    ]}}
    assert resolve_ckan_zip_url("https://ckan/api", "ds", get_json=lambda url: package) == "https://x/09.zip"


def test_config_returns_only_enabled_cities(tmp_path):
    config = tmp_path / "cities.yaml"
    config.write_text("cities:\n  a: {enabled: true}\n  b: {enabled: false}\n", encoding="utf-8")
    assert list(load_enabled_cities(config)) == ["a"]
