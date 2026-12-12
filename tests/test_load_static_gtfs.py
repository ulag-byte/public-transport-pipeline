"""Tests for the static GTFS loader. Fake feeds are built in each test; no network."""

import zipfile
from datetime import date
from pathlib import Path

import duckdb
import pytest

from ingestion.config import load_enabled_cities
from ingestion.load_static_gtfs import load_from_s3, load_zip, validity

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


def test_capture_is_valid_from_the_next_local_day_backfill_keeps_its_dates():
    # 02:30 UTC on 9 Dec is still 8 Dec in Boston.
    assert validity("capture", {"fetched-at": "2026-12-09T02:30:00+00:00"}, "America/New_York") == \
        (date(2026, 12, 9), None)
    assert validity("backfill", {"valid-from": "2026-10-27", "valid-to": "2026-11-01"}, "America/New_York") == \
        (date(2026, 10, 27), date(2026, 11, 1))


class FakeS3:
    """Just enough of boto3's S3 client for load_from_s3."""

    def __init__(self, objects):
        self.objects = objects  # {key: (bytes, metadata)}
        self.downloads = 0

    def get_paginator(self, name):
        objects = self.objects

        class Paginator:
            def paginate(self, Bucket, Prefix):
                return [{"Contents": [{"Key": k} for k in sorted(objects) if k.startswith(Prefix)]}]
        return Paginator()

    def head_object(self, Bucket, Key):
        return {"Metadata": self.objects[Key][1]}

    def download_file(self, bucket, key, filename):
        self.downloads += 1
        Path(filename).write_bytes(self.objects[key][0])


def test_load_from_s3_loads_each_version_once_and_records_validity(con, tmp_path):
    v1 = make_zip(tmp_path / "v1.zip", FEED).read_bytes()
    v2 = make_zip(tmp_path / "v2.zip", dict(FEED, **{"feed_info.txt": FEED["feed_info.txt"].replace(",v1", ",v2")}))
    v2 = v2.read_bytes()
    s3 = FakeS3({
        "raw/city=a/feed=static_gtfs_backfill/20261027.zip": (v1, {"valid-from": "2026-10-27", "valid-to": "2026-11-01"}),
        "raw/city=a/feed=static_gtfs/date=2026-12-08/20261208T183405Z.zip": (v2, {"fetched-at": "2026-12-08T18:34:05+00:00"}),
        # Same version name again: validity recorded, tables not reloaded.
        "raw/city=a/feed=static_gtfs/date=2026-12-10/20261210T223304Z.zip": (v2, {"fetched-at": "2026-12-10T22:33:04+00:00"}),
    })

    load_from_s3(con, s3, "bucket", "a", "America/New_York", static_dir=tmp_path / "cache")
    load_from_s3(con, s3, "bucket", "a", "America/New_York", static_dir=tmp_path / "cache")

    assert s3.downloads == 3  # cached after the first run
    assert con.execute("SELECT feed_version, count(*) FROM gtfs_stop_times GROUP BY 1 ORDER BY 1").fetchall() == \
        [("v1", 2), ("v2", 2)]
    assert con.execute("SELECT feed_version, kind, valid_from, valid_to FROM gtfs_version_validity "
                       "ORDER BY valid_from").fetchall() == [
        ("v1", "backfill", date(2026, 10, 27), date(2026, 11, 1)),
        ("v2", "capture", date(2026, 12, 9), None),
        ("v2", "capture", date(2026, 12, 11), None),
    ]


def test_config_returns_only_enabled_cities(tmp_path):
    config = tmp_path / "cities.yaml"
    config.write_text("cities:\n  a: {enabled: true}\n  b: {enabled: false}\n", encoding="utf-8")
    assert list(load_enabled_cities(config)) == ["a"]
