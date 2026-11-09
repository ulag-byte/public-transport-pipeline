"""Tests for the archive decoder. Feeds are built by hand; no network or S3."""

from datetime import datetime, timezone

import pyarrow.parquet as pq

from ingestion.decode_archive import decode_day, fetched_at_from_name
from tests.feed_builders import DAY, trip_update_feed, unix, vehicle_feed, write_raw


def read(parquet_dir, table):
    return pq.read_table(parquet_dir / table / "city=city_a" / "date=2026-10-27" / "data.parquet").to_pylist()


def test_fetched_at_comes_from_the_file_name():
    assert fetched_at_from_name("20261027T120023Z.pb.gz") == unix(12, 0, 23)


def test_vehicle_positions_are_flattened(tmp_path):
    raw, out = tmp_path / "raw", tmp_path / "parquet"
    write_raw(raw, "vehicle_positions", "20261027T120023Z",
              vehicle_feed(unix(12, 0, 20), [("v1", "T1", 42.35, -71.06), ("v2", "T2", 42.36, -71.05)]))

    report = decode_day("city_a", "vehicle_positions", DAY, raw, out)

    assert report["rows"] == 2
    row = read(out, "vehicle_positions")[0]
    assert row["city"] == "city_a"
    assert row["fetched_at"] == datetime(2026, 10, 27, 12, 0, 23, tzinfo=timezone.utc)
    assert row["feed_timestamp"] == datetime(2026, 10, 27, 12, 0, 20, tzinfo=timezone.utc)
    assert (row["vehicle_id"], row["trip_id"], row["route_id"]) == ("v1", "T1", "R1")
    assert abs(row["latitude"] - 42.35) < 1e-4
    assert row["current_status"] == "STOPPED_AT"
    assert row["bearing"] is None  # not set in the feed -> NULL, not 0


def test_trip_updates_give_one_row_per_stop_and_keep_cancelled_trips(tmp_path):
    raw, out = tmp_path / "raw", tmp_path / "parquet"
    write_raw(raw, "trip_updates", "20261027T120023Z", trip_update_feed(unix(12, 0, 20)))

    decode_day("city_a", "trip_updates", DAY, raw, out)

    rows = read(out, "trip_update_stop_times")
    assert [(r["trip_id"], r["stop_sequence"], r["stop_id"]) for r in rows] == [
        ("T1", 1, "S1"), ("T1", 2, "S2"), ("T2", None, None),
    ]
    assert rows[0]["arrival_time"] == datetime(2026, 10, 27, 12, 1, 20, tzinfo=timezone.utc)
    assert rows[0]["arrival_delay"] is None  # optional field not sent
    assert rows[2]["trip_schedule_relationship"] == "CANCELED"


def test_empty_corrupt_and_duplicate_files_are_counted_not_written(tmp_path):
    raw, out = tmp_path / "raw", tmp_path / "parquet"
    feed = "vehicle_positions"
    write_raw(raw, feed, "20261027T120023Z", vehicle_feed(unix(12, 0, 20), [("v1", "T1", 42.0, -71.0)]))
    # Same feed timestamp as the previous file: the feed had not changed.
    write_raw(raw, feed, "20261027T120053Z", vehicle_feed(unix(12, 0, 20), [("v1", "T1", 42.0, -71.0)]))
    write_raw(raw, feed, "20261027T120123Z", b"")
    write_raw(raw, feed, "20261027T120153Z", b"not gzip at all", compress=False)
    write_raw(raw, feed, "20261027T120223Z", b"\xff\xff not a protobuf")
    write_raw(raw, feed, "20261027T120253Z", vehicle_feed(unix(12, 2, 50), [("v1", "T1", 42.1, -71.0)]))

    report = decode_day("city_a", feed, DAY, raw, out)

    assert report == {"files": 6, "empty": 1, "duplicate": 1, "failed": 2, "rows": 2, "parquet_mb": report["parquet_mb"]}
    assert len(read(out, "vehicle_positions")) == 2


def test_decoding_a_day_again_replaces_it(tmp_path):
    raw, out = tmp_path / "raw", tmp_path / "parquet"
    write_raw(raw, "vehicle_positions", "20261027T120023Z", vehicle_feed(unix(12, 0, 20), [("v1", "T1", 42.0, -71.0)]))

    decode_day("city_a", "vehicle_positions", DAY, raw, out)
    decode_day("city_a", "vehicle_positions", DAY, raw, out)

    assert len(read(out, "vehicle_positions")) == 1
