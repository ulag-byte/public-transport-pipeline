"""Decode archived GTFS-Realtime files into Parquet tables.

For each enabled city, feed and day in the requested range:
  1. download the day's raw files from the S3 archive into data/raw/, using
     the same layout as S3 (files already on disk are skipped),
  2. decode each file (gunzip, then parse the GTFS-Realtime protobuf),
  3. flatten it into rows and write one Parquet file per table, city and day:
       data/parquet/vehicle_positions/city=<city>/date=YYYY-MM-DD/data.parquet
       data/parquet/trip_update_stop_times/city=<city>/date=YYYY-MM-DD/data.parquet
  4. print a report: files read, empty, duplicated, failed to decode, rows.

Every row has city, fetched_at (our download time, from the file name) and
feed_timestamp (the feed's own header time). All times are UTC.

vehicle_positions has one row per vehicle per file. trip_update_stop_times
has one row per predicted stop per trip per file; a trip update without any
stop predictions (e.g. a cancelled trip) still gets one row, with empty stop
columns, so it isn't lost.

A file whose feed_timestamp equals the previous file's is a duplicate: the
feed had not changed since our last download. It is counted in the report but
its rows are not written again (they would be exact copies). The raw archive
still has the file, so stale feeds can be detected later.

`date` is our fetch date in UTC, as in the archive. Decoding a day again
replaces that day's Parquet file, so there are never duplicate rows.

Usage (from the project root):
    python -m ingestion.decode_archive --start 2026-10-27 --end 2026-10-27
    python -m ingestion.decode_archive --city boston --start 2026-10-27 --end 2026-10-28 --no-download
"""

import argparse
import gzip
import os
import sys
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2 as rt

from ingestion.config import load_enabled_cities

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PARQUET_DIR = PROJECT_ROOT / "data" / "parquet"
ARCHIVE_BUCKET = "transit-pipeline-raw-161464500203"
ARCHIVE_REGION = "eu-central-1"
DOWNLOAD_THREADS = 16
# Rows are written to Parquet after this many input files, so memory stays low.
FILES_PER_BATCH = 20

UTC_SECONDS = pa.timestamp("s", tz="UTC")

# Shared columns describing the trip (GTFS-Realtime TripDescriptor).
TRIP_FIELDS = [
    ("trip_id", pa.string()),
    ("route_id", pa.string()),
    ("direction_id", pa.int32()),
    ("start_date", pa.string()),
    ("start_time", pa.string()),
    ("trip_schedule_relationship", pa.string()),
]

FEED_FIELDS = [
    ("city", pa.string()),
    ("fetched_at", UTC_SECONDS),
    ("feed_timestamp", UTC_SECONDS),
    ("entity_id", pa.string()),
]

VEHICLE_POSITIONS_SCHEMA = pa.schema(FEED_FIELDS + TRIP_FIELDS + [
    ("vehicle_id", pa.string()),
    ("vehicle_label", pa.string()),
    ("latitude", pa.float64()),
    ("longitude", pa.float64()),
    ("bearing", pa.float32()),
    ("speed", pa.float32()),
    ("current_stop_sequence", pa.int32()),
    ("stop_id", pa.string()),
    ("current_status", pa.string()),
    ("occupancy_status", pa.string()),
    ("vehicle_timestamp", UTC_SECONDS),
])

TRIP_UPDATE_STOP_TIMES_SCHEMA = pa.schema(FEED_FIELDS + TRIP_FIELDS + [
    ("vehicle_id", pa.string()),
    ("trip_update_timestamp", UTC_SECONDS),
    ("trip_delay", pa.int32()),
    ("stop_sequence", pa.int32()),
    ("stop_id", pa.string()),
    ("arrival_time", UTC_SECONDS),
    ("arrival_delay", pa.int32()),
    ("arrival_uncertainty", pa.int32()),
    ("departure_time", UTC_SECONDS),
    ("departure_delay", pa.int32()),
    ("departure_uncertainty", pa.int32()),
    ("stop_schedule_relationship", pa.string()),
])

# Which table each feed (the key in cities.yaml) is decoded into.
FEED_TABLES = {
    "vehicle_positions": ("vehicle_positions", VEHICLE_POSITIONS_SCHEMA),
    "trip_updates": ("trip_update_stop_times", TRIP_UPDATE_STOP_TIMES_SCHEMA),
}


# ---------------------------------------------------------------- download

def archive_prefix(city, feed, day):
    return f"raw/city={city}/feed={feed}/date={day:%Y-%m-%d}/"


def download_day(s3, bucket, city, feed, day, raw_dir=RAW_DIR):
    """Download one day of one feed from S3 into raw_dir (same layout as S3).

    Files already on disk with the right size are skipped. Returns
    (files in S3, files downloaded now).
    """
    objects = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=archive_prefix(city, feed, day)):
        objects += [(o["Key"], o["Size"]) for o in page.get("Contents", [])]

    def fetch(key):
        target = Path(raw_dir) / key
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(target.name + ".part")
        s3.download_file(bucket, key, str(partial))
        os.replace(partial, target)

    missing = [key for key, size in objects if not ((Path(raw_dir) / key).exists() and (Path(raw_dir) / key).stat().st_size == size)]
    with ThreadPoolExecutor(max_workers=DOWNLOAD_THREADS) as pool:
        list(pool.map(fetch, missing))
    return len(objects), len(missing)


# ---------------------------------------------------------------- decode

def fetched_at_from_name(path):
    """'20261027T120023Z.pb.gz' -> Unix seconds (UTC)."""
    stamp = Path(path).name.split(".")[0]
    return int(datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).timestamp())


def opt(message, field):
    """Value of an optional protobuf field, or None if it isn't set."""
    return getattr(message, field) if message.HasField(field) else None


def enum_name(enum_type, message, field):
    """Optional enum field as its name (e.g. 'STOPPED_AT'), or None."""
    return enum_type.Name(getattr(message, field)) if message.HasField(field) else None


def trip_columns(trip):
    return [
        opt(trip, "trip_id"),
        opt(trip, "route_id"),
        opt(trip, "direction_id"),
        opt(trip, "start_date"),
        opt(trip, "start_time"),
        enum_name(rt.TripDescriptor.ScheduleRelationship, trip, "schedule_relationship"),
    ]


def vehicle_position_rows(city, fetched_at, feed):
    """One row per vehicle in a VehiclePositions feed message."""
    header_time = opt(feed.header, "timestamp")
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        v = entity.vehicle
        position = v.position if v.HasField("position") else None
        yield [city, fetched_at, header_time, entity.id] + trip_columns(v.trip) + [
            opt(v.vehicle, "id"),
            opt(v.vehicle, "label"),
            position.latitude if position else None,
            position.longitude if position else None,
            opt(position, "bearing") if position else None,
            opt(position, "speed") if position else None,
            opt(v, "current_stop_sequence"),
            opt(v, "stop_id"),
            enum_name(rt.VehiclePosition.VehicleStopStatus, v, "current_status"),
            enum_name(rt.VehiclePosition.OccupancyStatus, v, "occupancy_status"),
            opt(v, "timestamp"),
        ]


def stop_time_event(stu, field):
    """(time, delay, uncertainty) of a StopTimeUpdate's arrival or departure."""
    if not stu.HasField(field):
        return [None, None, None]
    event = getattr(stu, field)
    return [opt(event, "time"), opt(event, "delay"), opt(event, "uncertainty")]


def trip_update_rows(city, fetched_at, feed):
    """One row per stop prediction in a TripUpdates feed message.

    A trip update without stop predictions (e.g. a cancelled trip) gives one
    row with empty stop columns.
    """
    header_time = opt(feed.header, "timestamp")
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        trip = [city, fetched_at, header_time, entity.id] + trip_columns(tu.trip) + [
            opt(tu.vehicle, "id"),
            opt(tu, "timestamp"),
            opt(tu, "delay"),
        ]
        if not tu.stop_time_update:
            yield trip + [None] * 9
            continue
        for stu in tu.stop_time_update:
            yield trip + [opt(stu, "stop_sequence"), opt(stu, "stop_id")] + \
                stop_time_event(stu, "arrival") + stop_time_event(stu, "departure") + \
                [enum_name(rt.TripUpdate.StopTimeUpdate.ScheduleRelationship, stu, "schedule_relationship")]


ROW_FUNCTIONS = {"vehicle_positions": vehicle_position_rows, "trip_updates": trip_update_rows}


def rows_to_table(rows, schema):
    """Turn a list of row lists into an Arrow table with the given schema."""
    columns = list(zip(*rows)) if rows else [[] for _ in schema]
    arrays = []
    for values, field in zip(columns, schema):
        if field.type == UTC_SECONDS:
            # Times arrive as Unix seconds; Arrow turns them into UTC timestamps.
            arrays.append(pa.array(values, pa.int64()).cast(UTC_SECONDS))
        else:
            arrays.append(pa.array(values, field.type))
    return pa.Table.from_arrays(arrays, schema=schema)


def decode_day(city, feed, day, raw_dir=RAW_DIR, parquet_dir=PARQUET_DIR):
    """Decode one day of one feed from raw_dir into Parquet. Returns a report dict."""
    table_name, schema = FEED_TABLES[feed]
    make_rows = ROW_FUNCTIONS[feed]
    files = sorted((Path(raw_dir) / archive_prefix(city, feed, day)).glob("*.pb.gz"))
    report = {"files": len(files), "empty": 0, "duplicate": 0, "failed": 0, "rows": 0}

    out_dir = Path(parquet_dir) / table_name / f"city={city}" / f"date={day:%Y-%m-%d}"
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / "data.parquet"
    partial = out_dir / "data.parquet.part"

    previous_header_time = None
    batch = []
    with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
        for i, path in enumerate(files, start=1):
            try:
                raw = gzip.decompress(path.read_bytes())
                if not raw:
                    report["empty"] += 1
                    continue
                message = rt.FeedMessage()
                message.ParseFromString(raw)
            except (OSError, EOFError, zlib.error, DecodeError) as error:
                report["failed"] += 1
                print(f"  failed to decode {path.name}: {type(error).__name__}: {error}", file=sys.stderr)
                continue

            header_time = opt(message.header, "timestamp")
            if header_time is not None and header_time == previous_header_time:
                report["duplicate"] += 1
                continue
            previous_header_time = header_time

            batch.extend(make_rows(city, fetched_at_from_name(path), message))
            if i % FILES_PER_BATCH == 0:
                writer.write_table(rows_to_table(batch, schema))
                report["rows"] += len(batch)
                batch = []
        if batch:
            writer.write_table(rows_to_table(batch, schema))
            report["rows"] += len(batch)

    # Replace the old file only once the new one is complete.
    os.replace(partial, target)
    report["parquet_mb"] = round(target.stat().st_size / 1e6, 1)
    return report


# ---------------------------------------------------------------- main

def days_between(start, end):
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--city", help="only this city (default: all enabled cities)")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="first day, YYYY-MM-DD (UTC)")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="last day, YYYY-MM-DD (UTC)")
    parser.add_argument("--no-download", action="store_true", help="use only files already in data/raw/")
    parser.add_argument("--bucket", default=ARCHIVE_BUCKET)
    args = parser.parse_args()

    cities = load_enabled_cities()
    if args.city:
        cities = {name: c for name, c in cities.items() if name == args.city}
    if not cities:
        print("no enabled cities to decode", file=sys.stderr)
        return 1

    # Credentials come from the AWS CLI profile or environment (design rule 6).
    s3 = None if args.no_download else boto3.client("s3", region_name=ARCHIVE_REGION)
    failed = 0
    for city, city_config in cities.items():
        for feed in city_config["realtime_feeds"]:
            if feed not in FEED_TABLES:
                print(f"{city}/{feed}: no decoder for this feed, skipped", file=sys.stderr)
                continue
            for day in days_between(args.start, args.end):
                label = f"{city}/{feed}/{day}"
                if s3:
                    started = time.monotonic()
                    total, downloaded = download_day(s3, args.bucket, city, feed, day)
                    print(f"{label}: {total} files in S3, downloaded {downloaded} in {time.monotonic() - started:.0f} s")
                started = time.monotonic()
                report = decode_day(city, feed, day)
                failed += report["failed"]
                print(
                    f"{label}: {report['files']} files, {report['empty']} empty, "
                    f"{report['duplicate']} duplicate, {report['failed']} failed -> "
                    f"{report['rows']:,} rows, {report['parquet_mb']} MB Parquet "
                    f"in {time.monotonic() - started:.0f} s"
                )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
