"""Tests for the one-off timetable back-fill; fake S3 and fake downloads."""

from datetime import date

from botocore.exceptions import ClientError

from ingestion.backfill_static_gtfs import archived_versions, backfill_city

LIST = (b"\xef\xbb\xbffeed_start_date,feed_end_date,feed_version,archive_url,archive_note\n"
        b"20261020,20261022,old,https://x/20261020.zip,\n"
        b"20261023,20261026,v1,https://x/20261023.zip,\n"
        b"20261027,20261101,v2,https://x/20261027.zip,\n")


class FakeS3:
    def __init__(self, keys=()):
        self.objects = {k: None for k in keys}

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {}

    def put_object(self, Bucket, Key, Body, ContentType, Metadata):
        self.objects[Key] = Metadata


def fetch(url, headers=None):
    return 200, (LIST if url.endswith(".txt") else b"PK zip of " + url.encode()), {}


def test_only_versions_overlapping_the_range():
    versions = archived_versions(LIST, date(2026, 10, 26), date(2026, 12, 12))
    assert [(v["feed_version"], v["valid_from"], v["valid_to"]) for v in versions] == [
        ("v1", date(2026, 10, 23), date(2026, 10, 26)), ("v2", date(2026, 10, 27), date(2026, 11, 1))]


def test_saves_new_versions_with_their_dates_and_skips_saved_ones():
    s3 = FakeS3(["raw/city=a/feed=static_gtfs_backfill/20261023.zip"])
    lines = backfill_city(s3, "b", "a", "https://x/list.txt", date(2026, 10, 26), date(2026, 12, 12), fetch=fetch)

    assert lines[0].endswith("already saved")
    saved = s3.objects["raw/city=a/feed=static_gtfs_backfill/20261027.zip"]
    assert (saved["valid-from"], saved["valid-to"], saved["feed-version"]) == ("2026-10-27", "2026-11-01", "v2")
    assert saved["source-url"] == "https://x/20261027.zip"


def test_dry_run_downloads_and_saves_nothing():
    s3, fetched = FakeS3(), []

    def counting_fetch(url, headers=None):
        fetched.append(url)
        return fetch(url)

    backfill_city(s3, "b", "a", "https://x/list.txt", date(2026, 10, 26), date(2026, 12, 12),
                  fetch=counting_fetch, dry_run=True)
    assert fetched == ["https://x/list.txt"] and s3.objects == {}
