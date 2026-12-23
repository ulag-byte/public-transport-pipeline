"""Replay archived GTFS-Realtime files into Kafka, or stream the live feeds.

Archive mode (default):
  1. takes the raw files of every enabled city and feed for the requested days
     from data/raw/ (missing days are downloaded from S3 first),
  2. merges them into one timeline ordered by our fetch time, so both feeds
     arrive interleaved, as they did live,
  3. decodes each file and sends every entity as one JSON message:
       vehicle_positions  one message per vehicle,       key "<city>:<vehicle_id>"
       trip_updates       one message per trip update,   key "<city>:<trip_id>"
                          (its stop predictions are a list inside the message)
  4. paces the sending: --speed 60 plays 30 s of collected data in 0.5 s, so
     one day takes 24 minutes. --speed 0 sends as fast as possible.

Live mode (--live): downloads every enabled city's feeds every 30 s and sends
the same messages.

The key keeps all messages about one vehicle or trip in one partition, in
order. Field names match the Parquet tables of decode_archive.py. All times are
Unix seconds (UTC).

Kafka's own message timestamp is the time of sending, not the original time:
the topics delete messages older than 24 h by that timestamp, so original
(weeks-old) times would make Kafka delete them at once. The original times
travel inside the message as fetched_at and feed_timestamp; Spark uses those
as event time.

Every file is sent as it is, including files the feed had not updated since
the previous one. Removing duplicates is the streaming job's task.

Usage (from the project root, with Kafka running):
    python -m ingestion.replay_producer --start 2026-10-27 --end 2026-10-27 --speed 60
    python -m ingestion.replay_producer --from 2026-11-02T12:00 --to 2026-11-02T12:15 --speed 1
    python -m ingestion.replay_producer --live
"""

import argparse
import gzip
import json
import sys
import time
import urllib.request
import zlib
from datetime import date, datetime, timezone
from pathlib import Path

import boto3
from confluent_kafka import Producer
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2 as rt

from infra.create_topics import BOOTSTRAP_SERVERS
from ingestion.config import load_enabled_cities
from ingestion.decode_archive import (
    ARCHIVE_BUCKET,
    ARCHIVE_REGION,
    RAW_DIR,
    archive_prefix,
    days_between,
    download_day,
    enum_name,
    fetched_at_from_name,
    opt,
)

# Topic for each feed (the feed key in cities.yaml).
FEED_TOPICS = {"vehicle_positions": "vehicle_positions", "trip_updates": "trip_updates"}
LIVE_INTERVAL_SECONDS = 30
FETCH_TIMEOUT_SECONDS = 10
USER_AGENT = "transit-pipeline (University of Latvia student project)"
PROGRESS_EVERY_FILES = 500

PRODUCER_CONFIG = {
    # zstd: JSON compresses ~10x, so a full day fits under the topics' size cap.
    "compression.type": "zstd",
    # Wait up to 100 ms to fill a batch: fewer, bigger requests.
    "linger.ms": 100,
    # Idempotent producer: a send retried after a network error is stored once.
    "enable.idempotence": True,
    "acks": "all",
}


# ---------------------------------------------------------------- messages

def trip_fields(trip):
    return {
        "trip_id": opt(trip, "trip_id"),
        "route_id": opt(trip, "route_id"),
        "direction_id": opt(trip, "direction_id"),
        "start_date": opt(trip, "start_date"),
        "start_time": opt(trip, "start_time"),
        "trip_schedule_relationship": enum_name(rt.TripDescriptor.ScheduleRelationship, trip, "schedule_relationship"),
    }


def vehicle_position_messages(city, fetched_at, feed):
    """(key, message) for every vehicle in a VehiclePositions feed."""
    header_time = opt(feed.header, "timestamp")
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        v = entity.vehicle
        position = v.position if v.HasField("position") else None
        vehicle_id = opt(v.vehicle, "id")
        message = {
            "city": city,
            "fetched_at": fetched_at,
            "feed_timestamp": header_time,
            "entity_id": entity.id,
            **trip_fields(v.trip),
            "vehicle_id": vehicle_id,
            "vehicle_label": opt(v.vehicle, "label"),
            "latitude": position.latitude if position else None,
            "longitude": position.longitude if position else None,
            "bearing": opt(position, "bearing") if position else None,
            "speed": opt(position, "speed") if position else None,
            "current_stop_sequence": opt(v, "current_stop_sequence"),
            "stop_id": opt(v, "stop_id"),
            "current_status": enum_name(rt.VehiclePosition.VehicleStopStatus, v, "current_status"),
            "occupancy_status": enum_name(rt.VehiclePosition.OccupancyStatus, v, "occupancy_status"),
            "vehicle_timestamp": opt(v, "timestamp"),
        }
        yield f"{city}:{vehicle_id or entity.id}", message


def stop_time_update_fields(stu):
    fields = {"stop_sequence": opt(stu, "stop_sequence"), "stop_id": opt(stu, "stop_id")}
    for event in ("arrival", "departure"):
        has_event = stu.HasField(event)
        e = getattr(stu, event)
        fields[f"{event}_time"] = opt(e, "time") if has_event else None
        fields[f"{event}_delay"] = opt(e, "delay") if has_event else None
        fields[f"{event}_uncertainty"] = opt(e, "uncertainty") if has_event else None
    fields["stop_schedule_relationship"] = enum_name(
        rt.TripUpdate.StopTimeUpdate.ScheduleRelationship, stu, "schedule_relationship"
    )
    return fields


def trip_update_messages(city, fetched_at, feed):
    """(key, message) for every trip update in a TripUpdates feed."""
    header_time = opt(feed.header, "timestamp")
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        trip = trip_fields(tu.trip)
        message = {
            "city": city,
            "fetched_at": fetched_at,
            "feed_timestamp": header_time,
            "entity_id": entity.id,
            **trip,
            "vehicle_id": opt(tu.vehicle, "id"),
            "trip_update_timestamp": opt(tu, "timestamp"),
            "trip_delay": opt(tu, "delay"),
            "stop_time_updates": [stop_time_update_fields(stu) for stu in tu.stop_time_update],
        }
        yield f"{city}:{trip['trip_id'] or entity.id}", message


MESSAGE_FUNCTIONS = {"vehicle_positions": vehicle_position_messages, "trip_updates": trip_update_messages}


def decode(raw):
    """Parse GTFS-Realtime bytes. Returns None for an empty file."""
    if not raw:
        return None
    feed = rt.FeedMessage()
    feed.ParseFromString(raw)
    return feed


# ---------------------------------------------------------------- timeline and pacing

def archive_timeline(cities, days, raw_dir=RAW_DIR, start=None, end=None):
    """All raw files of the given cities and days as (fetched_at, city, feed, path),
    in fetch-time order across cities and feeds. start/end (Unix seconds, end exclusive)
    cut out part of a day."""
    timeline = []
    for city, city_config in cities.items():
        for feed in city_config["realtime_feeds"]:
            if feed not in FEED_TOPICS:
                continue
            for day in days:
                for path in (Path(raw_dir) / archive_prefix(city, feed, day)).glob("*.pb.gz"):
                    fetched_at = fetched_at_from_name(path)
                    if (start is None or fetched_at >= start) and (end is None or fetched_at < end):
                        timeline.append((fetched_at, city, feed, path))
    timeline.sort(key=lambda item: (item[0], item[1], item[2]))
    return timeline


class Pacer:
    """Keeps a replay at `speed` times real time.

    The first file is sent at once; a file fetched N seconds after the first
    is sent N / speed seconds after the replay started. speed <= 0 = no waiting.
    """

    def __init__(self, speed, clock=time.monotonic, sleep=time.sleep):
        self.speed, self.clock, self.sleep = speed, clock, sleep
        self.first_event = self.started = None

    def wait_for(self, event_time):
        """Sleep until it is time to send `event_time`. Returns seconds behind schedule (0 if on time)."""
        if self.speed <= 0:
            return 0.0
        if self.first_event is None:
            self.first_event, self.started = event_time, self.clock()
            return 0.0
        due = self.started + (event_time - self.first_event) / self.speed
        delay = due - self.clock()
        if delay > 0:
            self.sleep(delay)
            return 0.0
        return -delay


# ---------------------------------------------------------------- sending

class Sender:
    """Sends messages to Kafka and counts them."""

    def __init__(self, producer, topics=FEED_TOPICS):
        self.producer, self.topics = producer, topics
        self.sent = {topic: 0 for topic in topics.values()}
        self.delivery_errors = 0

    def _on_delivery(self, error, _message):
        if error is not None:
            self.delivery_errors += 1

    def send_feed(self, city, feed, fetched_at, message):
        topic = self.topics[feed]
        for key, value in MESSAGE_FUNCTIONS[feed](city, fetched_at, message):
            payload = json.dumps(value, separators=(",", ":"))
            while True:
                try:
                    self.producer.produce(topic, key=key, value=payload, on_delivery=self._on_delivery)
                    break
                except BufferError:
                    # The local send queue is full: let it drain, then retry.
                    self.producer.poll(0.5)
            self.sent[topic] += 1
        self.producer.poll(0)

    def flush(self):
        remaining = self.producer.flush(60)
        if remaining:
            self.delivery_errors += remaining
        return self.delivery_errors


def replay(timeline, sender, pacer, progress=print):
    """Send every file of the timeline. Returns a report dict."""
    report = {"files": len(timeline), "empty": 0, "failed": 0, "max_behind_s": 0.0}
    started = time.monotonic()
    for i, (fetched_at, city, feed, path) in enumerate(timeline, start=1):
        behind = pacer.wait_for(fetched_at)
        report["max_behind_s"] = max(report["max_behind_s"], behind)
        try:
            message = decode(gzip.decompress(Path(path).read_bytes()))
        except (OSError, EOFError, zlib.error, DecodeError) as error:
            report["failed"] += 1
            print(f"  failed to decode {path}: {type(error).__name__}: {error}", file=sys.stderr)
            continue
        if message is None:
            report["empty"] += 1
            continue
        sender.send_feed(city, feed, fetched_at, message)
        if i % PROGRESS_EVERY_FILES == 0:
            event_time = datetime.fromtimestamp(fetched_at, timezone.utc)
            progress(f"  {i}/{len(timeline)} files, data time {event_time:%Y-%m-%d %H:%M} UTC, "
                     f"{sum(sender.sent.values()):,} messages, {behind:.1f} s behind schedule")
    report["delivery_errors"] = sender.flush()
    report["sent"] = dict(sender.sent)
    report["seconds"] = round(time.monotonic() - started, 1)
    return report


def fetch(url):
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT_SECONDS) as response:
        return response.read()


def live(cities, sender):
    """Download every enabled feed every 30 s and send it, until Ctrl+C."""
    print(f"live mode: {', '.join(cities)} every {LIVE_INTERVAL_SECONDS} s (Ctrl+C to stop)")
    next_round = time.monotonic()
    try:
        while True:
            for city, city_config in cities.items():
                for feed, url in city_config["realtime_feeds"].items():
                    if feed not in FEED_TOPICS:
                        continue
                    fetched_at = int(time.time())
                    try:
                        message = decode(fetch(url))
                    except Exception as error:
                        print(f"  {city}/{feed} failed: {type(error).__name__}: {error}", file=sys.stderr)
                        continue
                    if message is not None:
                        sender.send_feed(city, feed, fetched_at, message)
            print(f"  {datetime.now(timezone.utc):%H:%M:%S} UTC, sent so far: {sender.sent}")
            next_round += LIVE_INTERVAL_SECONDS
            time.sleep(max(0.0, next_round - time.monotonic()))
    except KeyboardInterrupt:
        print("stopping")
    return sender.flush()


# ---------------------------------------------------------------- main

def utc_time(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--live", action="store_true", help="stream the live feeds instead of the archive")
    parser.add_argument("--start", type=date.fromisoformat, help="first day to replay, YYYY-MM-DD (UTC)")
    parser.add_argument("--end", type=date.fromisoformat, help="last day to replay, YYYY-MM-DD (UTC)")
    parser.add_argument("--from", dest="from_time", type=utc_time,
                        help="instead of --start: first moment to replay, YYYY-MM-DDTHH:MM (UTC)")
    parser.add_argument("--to", dest="to_time", type=utc_time,
                        help="instead of --end: replay up to this moment (exclusive)")
    parser.add_argument("--speed", type=float, default=1.0, help="1 = real time, 60 = 60x faster, 0 = no waiting")
    parser.add_argument("--city", help="only this city (default: all enabled cities)")
    parser.add_argument("--no-download", action="store_true", help="use only files already in data/raw/")
    parser.add_argument("--bootstrap", default=BOOTSTRAP_SERVERS, help="Kafka address")
    args = parser.parse_args()

    cities = load_enabled_cities()
    if args.city:
        cities = {name: c for name, c in cities.items() if name == args.city}
    if not cities:
        print("no enabled cities", file=sys.stderr)
        return 1

    sender = Sender(Producer({"bootstrap.servers": args.bootstrap, **PRODUCER_CONFIG}))

    if args.live:
        return 1 if live(cities, sender) else 0

    if args.from_time and args.to_time:
        days = list(days_between(args.from_time.date(), args.to_time.date()))
        window = {"start": args.from_time.timestamp(), "end": args.to_time.timestamp()}
    elif args.start and args.end:
        days, window = list(days_between(args.start, args.end)), {}
    else:
        parser.error("archive mode needs --start and --end, or --from and --to (or use --live)")

    if not args.no_download:
        s3 = boto3.client("s3", region_name=ARCHIVE_REGION)
        for city, city_config in cities.items():
            for feed in city_config["realtime_feeds"]:
                for day in days:
                    total, downloaded = download_day(s3, ARCHIVE_BUCKET, city, feed, day)
                    if downloaded:
                        print(f"{city}/{feed}/{day}: downloaded {downloaded} of {total} files")

    timeline = archive_timeline(cities, days, **window)
    if not timeline:
        print("no archived files for these days", file=sys.stderr)
        return 1
    span = timeline[-1][0] - timeline[0][0]
    expected = f"about {span / args.speed / 60:.0f} min" if args.speed > 0 else "as fast as possible"
    print(f"replaying {len(timeline)} files ({span / 3600:.1f} h of data) at speed {args.speed:g}: {expected}")

    report = replay(timeline, sender, Pacer(args.speed))
    rate = sum(report["sent"].values()) / report["seconds"] if report["seconds"] else 0
    print(
        f"done in {report['seconds'] / 60:.1f} min: {report['files']} files "
        f"({report['empty']} empty, {report['failed']} failed), sent {report['sent']}, "
        f"{rate:,.0f} messages/s, at most {report['max_behind_s']:.1f} s behind schedule, "
        f"{report['delivery_errors']} delivery errors"
    )
    return 1 if report["failed"] or report["delivery_errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
