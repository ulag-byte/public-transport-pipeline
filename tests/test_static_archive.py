"""Tests for the static GTFS archive Lambda, with a fake S3 and fake downloads."""

import json
from datetime import datetime, timezone

import pytest

from collector import static_archive
from collector.static_archive import archive_city

NOW = datetime(2026, 12, 8, 19, 0, 5, tzinfo=timezone.utc)
LATER = datetime(2026, 12, 8, 20, 0, 5, tzinfo=timezone.utc)
URL_SOURCE = {"source": "url", "url": "https://a.example/gtfs.zip"}


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, ContentType, Metadata):
        self.objects[Key] = (Body, Metadata)

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        return {"Contents": [{"Key": k} for k in keys]} if keys else {}

    def head_object(self, Bucket, Key):
        return {"Metadata": self.objects[Key][1]}


class FakeServer:
    """Answers like a web server with conditional GET (304 when the ETag matches)."""

    def __init__(self, body, etag='"v1"'):
        self.body, self.etag, self.requests = body, etag, []

    def __call__(self, url, headers=None):
        self.requests.append(headers or {})
        if (headers or {}).get("If-None-Match") == self.etag:
            return 304, b"", {}
        return 200, self.body, {"ETag": self.etag, "Last-Modified": "Mon, 07 Dec 2026 22:22:26 GMT"}


def test_first_run_saves_the_zip_unchanged():
    s3, server = FakeS3(), FakeServer(b"PK zip v1")
    result = archive_city(s3, "bucket", "city_a", URL_SOURCE, server, NOW)

    key = "raw/city=city_a/feed=static_gtfs/date=2026-12-08/20261208T190005Z.zip"
    assert result.startswith(f"saved {key}")
    body, metadata = s3.objects[key]
    assert body == b"PK zip v1"
    assert metadata["etag"] == '"v1"' and len(metadata["sha256"]) == 64
    assert server.requests == [{}]


def test_unchanged_timetable_is_not_downloaded_again():
    s3, server = FakeS3(), FakeServer(b"PK zip v1")
    archive_city(s3, "bucket", "city_a", URL_SOURCE, server, NOW)

    assert archive_city(s3, "bucket", "city_a", URL_SOURCE, server, LATER) == "not modified"
    assert server.requests[1]["If-None-Match"] == '"v1"'
    assert len(s3.objects) == 1


def test_same_bytes_with_new_etag_are_not_saved_twice():
    s3 = FakeS3()
    archive_city(s3, "bucket", "city_a", URL_SOURCE, FakeServer(b"PK zip v1"), NOW)

    result = archive_city(s3, "bucket", "city_a", URL_SOURCE, FakeServer(b"PK zip v1", etag='"other"'), LATER)
    assert result == "same bytes, not saved"
    assert len(s3.objects) == 1


def test_new_version_is_saved_next_to_the_old_one():
    s3 = FakeS3()
    archive_city(s3, "bucket", "city_a", URL_SOURCE, FakeServer(b"PK zip v1"), NOW)
    archive_city(s3, "bucket", "city_a", URL_SOURCE, FakeServer(b"PK zip v2", etag='"v2"'), LATER)

    assert [body for body, _ in (s3.objects[k] for k in sorted(s3.objects))] == [b"PK zip v1", b"PK zip v2"]


def test_ckan_source_takes_the_newest_zip():
    resources = {"result": {"resources": [
        {"format": "ZIP", "url": "https://b.example/old.zip", "created": "2026-01-01"},
        {"format": "CSV", "url": "https://b.example/x.csv", "created": "2026-12-01"},
        {"format": "zip", "url": "https://b.example/new.zip", "created": "2026-11-01"},
    ]}}

    def fetch(url, headers=None):
        if url.startswith("https://api.example"):
            return 200, json.dumps(resources).encode(), {}
        assert url == "https://b.example/new.zip"
        return 200, b"PK riga", {}

    source = {"source": "ckan", "ckan_api": "https://api.example/package_show", "dataset": "d"}
    assert archive_city(FakeS3(), "bucket", "city_b", source, fetch, NOW).startswith("saved")


def test_one_failing_city_does_not_stop_the_others(tmp_path, monkeypatch, capsys):
    (tmp_path / "cities.json").write_text(json.dumps({
        "city_a": {"static_gtfs": {"source": "url", "url": "https://a.example/broken"}},
        "city_b": {"static_gtfs": URL_SOURCE},
    }))
    s3 = FakeS3()

    def fetch(url, headers=None):
        return 200, (b"<html>error page" if "broken" in url else b"PK zip"), {}

    monkeypatch.setattr(static_archive, "__file__", str(tmp_path / "static_archive.py"))
    monkeypatch.setattr(static_archive, "http_get", fetch)
    monkeypatch.setattr(static_archive.boto3, "client", lambda name: s3)
    monkeypatch.setenv("BUCKET", "bucket")

    with pytest.raises(RuntimeError, match="city_a"):
        static_archive.handler({}, None)
    assert [k.split("/")[1] for k in s3.objects] == ["city=city_b"]
    assert "did not return a zip" in capsys.readouterr().out
