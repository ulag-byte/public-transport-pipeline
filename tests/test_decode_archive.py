"""Tests for the archive decoder. Feeds are built by hand; no network or S3."""

import gzip
from datetime import date, datetime, timezone

import pyarrow.parquet as pq
from google.transit import gtfs_realtime_pb2 as rt

from ingestion.decode_archive import archive_prefix, decode_day, fetched_at_from_name

DAY = date(2026, 10, 27)


def vehicle_feed(header_time, vehicles):
    feed = rt.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = header_time
    for vehicle_id, trip_id, lat, lon in vehicles:
        entity = feed.entity.add(id=vehicle_id)
        entity.vehicle.vehicle.id = vehicle_id
        entity.vehicle.trip.trip_id = trip_id
        entity.vehicle.trip.route_id = "R1"
        entity.vehicle.position.latitude = lat
        entity.vehicle.position.longitude = lon
        entity.vehicle.current_status = rt.VehiclePosition.STOPPED_AT
        entity.vehicle.timestamp = header_time - 5
    return feed.SerializeToString()


def trip_update_feed(header_time):
    feed = rt.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = header_time
    running = feed.entity.add(id="e1").trip_update
    running.trip.trip_id = "T1"
    running.trip.start_date = "20261027"
    for sequence, stop_id, arrival in [(1, "S1", header_time + 60), (2, "S2", header_time + 180)]:
        stu = running.stop_time_update.add(stop_sequence=sequence, stop_id=stop_id)
        stu.arrival.time = arrival
    cancelled = feed.entity.add(id="e2").trip_update
    cancelled.trip.trip_id = "T2"
    cancelled.trip.schedule_relationship = rt.TripDescriptor.CANCELED
    return feed.SerializeToString()


def write_raw(raw_dir, feed, stamp, data, compress=True):
    path = raw_dir / archive_prefix("city_a", feed, DAY) / f"{stamp}.pb.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(data) if compress else data)


def unix(hour, minute, second):
    return int(datetime(2026, 10, 27, hour, minute, second, tzinfo=timezone.utc).timestamp())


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
