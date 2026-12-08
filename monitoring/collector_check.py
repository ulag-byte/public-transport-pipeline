"""Lambda: check that the collector's files keep arriving in S3."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3

MAX_AGE = timedelta(minutes=5)
MIN_BYTES = 100       # gzipped; smallest valid file seen: 371
FROZEN_FILES = 10     # 5 minutes of identical files
LOOKBACK = timedelta(minutes=15)
TIME_FORMAT = "%Y%m%dT%H%M%SZ"


def recent_files(s3, bucket, city, feed, now):
    """Files fetched within LOOKBACK, oldest first."""
    start = now - LOOKBACK
    files = []
    for day in sorted({start.date(), now.date()}):
        prefix = f"raw/city={city}/feed={feed}/date={day}/"
        page = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, StartAfter=f"{prefix}{start:{TIME_FORMAT}}")
        files += page.get("Contents", [])
    return files


def feed_problem(files, now):
    """Return 'stopped', 'empty', 'frozen', or None if healthy."""
    if not files:
        return "stopped"
    name = files[-1]["Key"].rsplit("/", 1)[-1].removesuffix(".pb.gz")
    fetched_at = datetime.strptime(name, TIME_FORMAT).replace(tzinfo=timezone.utc)
    if now - fetched_at > MAX_AGE:
        return "stopped"
    if files[-1]["Size"] < MIN_BYTES:
        return "empty"
    last = files[-FROZEN_FILES:]
    if len(last) == FROZEN_FILES and len({f["ETag"] for f in last}) == 1:
        return "frozen"
    return None


def find_problems(s3, bucket, feeds, now):
    """Return {"city/feed": problem} for the unhealthy feeds."""
    problems = {}
    for city, feed in feeds:
        problem = feed_problem(recent_files(s3, bucket, city, feed, now), now)
        if problem:
            problems[f"{city}/{feed}"] = problem
    return problems


def handler(event, context):
    cities = json.loads((Path(__file__).parent / "cities.json").read_text())
    feeds = [(city, feed) for city, config in cities.items() for feed in config["realtime_feeds"]]
    if not feeds:
        raise ValueError("cities.json lists no feeds")
    problems = find_problems(boto3.client("s3"), os.environ["BUCKET"], feeds, datetime.now(timezone.utc))
    print(json.dumps({"checked": len(feeds), "problems": problems}))
    boto3.client("cloudwatch").put_metric_data(
        Namespace=os.environ["METRIC_NAMESPACE"],
        MetricData=[{"MetricName": "UnhealthyFeeds", "Value": len(problems), "Unit": "Count"}],
    )
