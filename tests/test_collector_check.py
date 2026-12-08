"""Tests for the collector check, with a fake S3."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from infra import build_lambda
from monitoring import collector_check
from monitoring.collector_check import feed_problem, find_problems

NOW = datetime(2026, 11, 30, 12, 0, 10, tzinfo=timezone.utc)
FEEDS = [["city_a", "vehicle_positions"], ["city_a", "trip_updates"]]


def s3_file(time, feed="vehicle_positions", size=5000, etag=None):
    key = f"raw/city=city_a/feed={feed}/date={time:%Y-%m-%d}/{time:%Y%m%dT%H%M%SZ}.pb.gz"
    return {"Key": key, "Size": size, "ETag": etag or f"{time}"}


def files(newest, count=20, **kwargs):
    return [s3_file(newest - timedelta(seconds=30 * i), **kwargs) for i in reversed(range(count))]


class FakeS3:
    def __init__(self, objects):
        self.objects = sorted(objects, key=lambda o: o["Key"])

    def list_objects_v2(self, Bucket, Prefix, StartAfter):
        found = [o for o in self.objects if o["Key"].startswith(Prefix) and o["Key"] > StartAfter]
        return {"Contents": found[:1000]} if found else {}


@pytest.mark.parametrize("age, expected", [(20, None), (300, None), (301, "stopped")])
def test_stopped_after_five_minutes(age, expected):
    assert feed_problem(files(NOW - timedelta(seconds=age)), NOW) == expected


def test_no_files_is_stopped():
    assert feed_problem([], NOW) == "stopped"


@pytest.mark.parametrize("size, expected", [(20, "empty"), (99, "empty"), (371, None)])
def test_empty_file(size, expected):
    assert feed_problem(files(NOW, size=size), NOW) == expected


@pytest.mark.parametrize("count, expected", [(9, None), (10, "frozen")])
def test_frozen_after_ten_identical_files(count, expected):
    assert feed_problem(files(NOW, count=count, etag="same"), NOW) == expected


def test_one_different_file_is_not_frozen():
    recent = files(NOW, count=10, etag="same")
    recent[5]["ETag"] = "other"
    assert feed_problem(recent, NOW) is None


def test_only_the_broken_feed_is_reported():
    s3 = FakeS3(files(NOW) + files(NOW - timedelta(hours=1), feed="trip_updates"))
    assert find_problems(s3, "bucket", FEEDS, NOW) == {"city_a/trip_updates": "stopped"}


@pytest.mark.parametrize("etag, expected", [(None, {}), ("same", {"city_a/vehicle_positions": "frozen"})])
def test_midnight_reads_both_dates(etag, expected):
    midnight = datetime(2026, 12, 1, 0, 1, tzinfo=timezone.utc)
    assert find_problems(FakeS3(files(midnight, etag=etag)), "bucket", FEEDS[:1], midnight) == expected


@pytest.mark.parametrize("age_minutes, expected", [(0, 0), (60, 1)])
def test_package_and_handler_send_the_metric(tmp_path, monkeypatch, age_minutes, expected):
    cities = {"city_a": {"realtime_feeds": {"vehicle_positions": "https://a.example"}}}
    build_lambda.build(tmp_path, cities)
    assert (tmp_path / "collector_check.py").exists() and (tmp_path / "static_archive.py").exists()
    assert json.loads((tmp_path / "cities.json").read_text()) == cities

    sent = []

    class FakeCloudWatch:
        def put_metric_data(self, **kwargs):
            sent.append(kwargs)

    newest = datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
    clients = {"s3": FakeS3(files(newest)), "cloudwatch": FakeCloudWatch()}
    monkeypatch.setattr(collector_check.boto3, "client", clients.__getitem__)
    monkeypatch.setattr(collector_check, "__file__", str(tmp_path / "collector_check.py"))
    monkeypatch.setenv("BUCKET", "bucket")
    monkeypatch.setenv("METRIC_NAMESPACE", "Test")
    collector_check.handler({}, None)

    assert sent[0]["Namespace"] == "Test"
    assert sent[0]["MetricData"][0]["Value"] == expected
