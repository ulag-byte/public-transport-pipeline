"""Hand-built GTFS-Realtime feeds and archive files for tests."""

import gzip
from datetime import date, datetime, timezone

from google.transit import gtfs_realtime_pb2 as rt

from ingestion.decode_archive import archive_prefix

DAY = date(2026, 10, 27)


def unix(hour, minute, second, day=DAY):
    """Unix seconds of a UTC time on `day`."""
    return int(datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=timezone.utc).timestamp())


def vehicle_feed(header_time, vehicles):
    """VehiclePositions feed; vehicles = [(vehicle_id, trip_id, lat, lon), ...]."""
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
    """TripUpdates feed: trip T1 with two stop predictions, trip T2 cancelled (no stops)."""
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


def write_raw(raw_dir, feed, stamp, data, compress=True, city="city_a", day=DAY):
    """Write one archive file at raw_dir/<S3 layout>/<stamp>.pb.gz."""
    path = raw_dir / archive_prefix(city, feed, day) / f"{stamp}.pb.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(data) if compress else data)
    return path
