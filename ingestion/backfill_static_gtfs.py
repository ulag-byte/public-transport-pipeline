"""One-off: copy the agency's archived timetables for a date range into S3.

The hourly Lambda only saves timetables from the day it was deployed. Older
versions come from the agency's archived_feeds.txt (columns feed_start_date,
feed_end_date, feed_version, archive_url) and are saved unchanged as
raw/city=<city>/feed=static_gtfs_backfill/<feed_start_date>.zip
with the validity dates as metadata. Existing keys are skipped.

Usage:
    python -m ingestion.backfill_static_gtfs --since 2026-10-26 --dry-run
    python -m ingestion.backfill_static_gtfs --since 2026-10-26
"""

import argparse
import csv
import hashlib
import io
import sys
from datetime import date, datetime, timezone

import boto3
from botocore.exceptions import ClientError

from collector.static_archive import http_get
from ingestion.config import load_enabled_cities
from ingestion.decode_archive import ARCHIVE_BUCKET


def prefix(city):
    return f"raw/city={city}/feed=static_gtfs_backfill/"


def archived_versions(list_body, since, until):
    """Rows of archived_feeds.txt whose validity overlaps [since, until]."""
    rows = csv.DictReader(io.StringIO(list_body.decode("utf-8-sig")))
    wanted = []
    for row in rows:
        start = datetime.strptime(row["feed_start_date"], "%Y%m%d").date()
        end = datetime.strptime(row["feed_end_date"], "%Y%m%d").date()
        if start <= until and end >= since:
            wanted.append({"valid_from": start, "valid_to": end,
                           "feed_version": row["feed_version"], "url": row["archive_url"]})
    return sorted(wanted, key=lambda r: r["valid_from"])


def exists(s3, bucket, key):
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as error:
        if error.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return False
        raise


def backfill_city(s3, bucket, city, list_url, since, until, fetch=http_get, dry_run=False):
    _, body, _ = fetch(list_url)
    results = []
    for version in archived_versions(body, since, until):
        key = f"{prefix(city)}{version['valid_from']:%Y%m%d}.zip"
        if s3 is not None and exists(s3, bucket, key):
            results.append(f"{key}: already saved")
            continue
        if dry_run:
            results.append(f"{key}: would save {version['url']} "
                           f"({version['valid_from']} to {version['valid_to']}, {version['feed_version']})")
            continue
        _, zip_body, _ = fetch(version["url"])
        if not zip_body.startswith(b"PK"):
            raise ValueError(f"{version['url']} did not return a zip")
        metadata = {
            "sha256": hashlib.sha256(zip_body).hexdigest(),
            "source-url": version["url"],
            "fetched-at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "valid-from": version["valid_from"].isoformat(),
            "valid-to": version["valid_to"].isoformat(),
            # S3 metadata must be ASCII; MBTA's version names are.
            "feed-version": version["feed_version"],
        }
        s3.put_object(Bucket=bucket, Key=key, Body=zip_body,
                      ContentType="application/zip", Metadata=metadata)
        results.append(f"{key}: saved {len(zip_body) / 1e6:.1f} MB")
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--since", type=date.fromisoformat, required=True, help="first service date, YYYY-MM-DD")
    parser.add_argument("--until", type=date.fromisoformat, default=date.today())
    parser.add_argument("--bucket", default=ARCHIVE_BUCKET)
    parser.add_argument("--dry-run", action="store_true", help="only list what would be saved")
    args = parser.parse_args()

    s3 = boto3.client("s3")
    failed = 0
    for city, config in load_enabled_cities().items():
        list_url = config["static_gtfs"].get("archive_list")
        if not list_url:
            print(f"{city}: no archive_list in config, skipped")
            continue
        try:
            for line in backfill_city(s3, args.bucket, city, list_url, args.since, args.until,
                                      dry_run=args.dry_run):
                print(f"{city}: {line}")
        except Exception as error:
            failed += 1
            print(f"{city}: FAILED {type(error).__name__}: {error}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
