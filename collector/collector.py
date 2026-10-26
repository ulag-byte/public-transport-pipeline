"""Collect GTFS-Realtime feeds and archive them in S3.

Runs as a long-lived service on the EC2 server (see transit-collector.service).
Every interval (default 30 s) it downloads every realtime feed of every enabled
city in config/cities.yaml, in parallel, and saves each response to S3 as

    raw/city=<city>/feed=<feed>/date=YYYY-MM-DD/<YYYYMMDDTHHMMSSZ>.pb.gz

The date and timestamp are our fetch time in UTC. The bytes are gzip-compressed
but otherwise unchanged, so decompressing gives exactly what the feed sent.
One failing feed never stops the others: every error is logged and the loop
carries on.

Settings come from environment variables (set in the systemd unit):
    COLLECTOR_BUCKET            S3 bucket name (required)
    COLLECTOR_INTERVAL_SECONDS  seconds between fetch rounds (default 30)
    COLLECTOR_CONFIG            path to cities.yaml (default ../config/cities.yaml)

Usage:
    python collector/collector.py          run forever
    python collector/collector.py --once   one round, then exit (for testing)
"""

import gzip
import logging
import os
import signal
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import boto3
import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "config" / "cities.yaml"
FETCH_TIMEOUT_SECONDS = 10
USER_AGENT = "transit-pipeline-collector (University of Latvia student project)"

log = logging.getLogger("collector")


def load_enabled_cities(config_path):
    """Return {city_name: city_config} for the cities with enabled: true."""
    with open(config_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    return {name: city for name, city in config["cities"].items() if city.get("enabled")}


def build_s3_key(city, feed, fetched_at):
    """Build the archive key for one downloaded file. fetched_at must be UTC."""
    return (
        f"raw/city={city}/feed={feed}/date={fetched_at:%Y-%m-%d}/"
        f"{fetched_at:%Y%m%dT%H%M%SZ}.pb.gz"
    )


def fetch(url):
    """Download a feed and return the raw bytes. Raises on HTTP or network errors."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT_SECONDS) as response:
        return response.read()


def collect_feed(city, feed, url, fetch_fn, upload_fn):
    """Fetch one feed and upload it. Returns the number of raw bytes saved.

    mtime=0 keeps the gzip header free of a timestamp, so the same feed bytes
    always produce the same compressed file.
    """
    fetched_at = datetime.now(timezone.utc)
    body = fetch_fn(url)
    if not body:
        log.warning("%s/%s returned an empty response (saved anyway)", city, feed)
    upload_fn(build_s3_key(city, feed, fetched_at), gzip.compress(body, mtime=0), fetched_at)
    return len(body)


def collect_round(cities, fetch_fn, upload_fn):
    """Fetch and upload every feed of every city in parallel.

    Each feed runs in its own thread, so a slow or broken feed cannot delay or
    stop the others. Returns (number_ok, number_failed).
    """
    jobs = [
        (city, feed, url)
        for city, city_config in cities.items()
        for feed, url in city_config["realtime_feeds"].items()
    ]
    results = []
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        futures = {
            pool.submit(collect_feed, city, feed, url, fetch_fn, upload_fn): (city, feed)
            for city, feed, url in jobs
        }
        for future, (city, feed) in futures.items():
            try:
                size = future.result()
                results.append(f"{city}/{feed} {size // 1024} KB")
            except Exception as error:
                log.error("%s/%s failed: %s: %s", city, feed, type(error).__name__, error)

    failed = len(jobs) - len(results)
    log.info("saved %d/%d feeds: %s", len(results), len(jobs), ", ".join(results) or "-")
    return len(results), failed


def make_s3_uploader(bucket):
    """Return a function that writes one compressed file to the S3 bucket.

    No credentials here: on EC2, boto3 picks up the instance's IAM role
    automatically; on the laptop it uses the AWS CLI profile.
    """
    s3 = boto3.client("s3")

    def upload(key, data, fetched_at):
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=data,
            ContentType="application/gzip",
            Metadata={"fetched-at": fetched_at.isoformat(timespec="milliseconds")},
        )

    return upload


def main():
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s", stream=sys.stdout)

    bucket = os.environ.get("COLLECTOR_BUCKET")
    if not bucket:
        log.error("COLLECTOR_BUCKET environment variable is not set")
        return 1
    interval = float(os.environ.get("COLLECTOR_INTERVAL_SECONDS", "30"))
    config_path = os.environ.get("COLLECTOR_CONFIG", DEFAULT_CONFIG)

    cities = load_enabled_cities(config_path)
    if not cities:
        log.error("no enabled cities in %s", config_path)
        return 1
    log.info("collecting %s every %.0f s into s3://%s", ", ".join(cities), interval, bucket)

    upload = make_s3_uploader(bucket)

    if "--once" in sys.argv:
        _, failed = collect_round(cities, fetch, upload)
        return 1 if failed else 0

    # systemd sends SIGTERM on stop/reboot; finish the current round and exit.
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    # Schedule rounds on a fixed grid (start, start+30, start+60, ...) using a
    # monotonic clock, so slow rounds don't make the schedule drift.
    next_round = time.monotonic()
    while not stop.is_set():
        collect_round(cities, fetch, upload)
        next_round += interval
        now = time.monotonic()
        if now > next_round:
            skipped = int((now - next_round) // interval) + 1
            log.warning("round took longer than %.0f s, skipping %d round(s)", interval, skipped)
            next_round += skipped * interval
        stop.wait(next_round - time.monotonic())

    log.info("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
