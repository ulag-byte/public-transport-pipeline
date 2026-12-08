"""Lambda: save each enabled city's static GTFS zip to S3 when it changes.

Saved unchanged as raw/city=<city>/feed=static_gtfs/date=YYYY-MM-DD/<UTC time>.zip
"""

import hashlib
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import boto3

USER_AGENT = "transit-pipeline (University of Latvia student project)"
TIMEOUT_SECONDS = 120


def http_get(url, headers=None):
    """Return (status, body, response headers); 304 Not Modified is not an error."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, **(headers or {})})
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            return response.status, response.read(), dict(response.headers)
    except urllib.error.HTTPError as error:
        if error.code == 304:
            return 304, b"", {}
        raise


def zip_url(static, fetch):
    if static["source"] == "url":
        return static["url"]
    if static["source"] == "ckan":
        _, body, _ = fetch(f"{static['ckan_api']}?id={static['dataset']}")
        resources = json.loads(body)["result"]["resources"]
        zips = [r for r in resources
                if (r.get("format") or "").upper() == "ZIP" or r.get("url", "").lower().endswith(".zip")]
        if not zips:
            raise ValueError(f"no ZIP in CKAN dataset {static['dataset']}")
        return max(zips, key=lambda r: r.get("created") or "")["url"]
    raise ValueError(f"unknown static_gtfs source: {static['source']}")


def prefix(city):
    return f"raw/city={city}/feed=static_gtfs/"


def newest_copy(s3, bucket, city):
    """Metadata of the newest saved zip, or None."""
    keys, token = [], None
    while True:
        args = {"Bucket": bucket, "Prefix": prefix(city), **({"ContinuationToken": token} if token else {})}
        page = s3.list_objects_v2(**args)
        keys += [o["Key"] for o in page.get("Contents", [])]
        token = page.get("NextContinuationToken")
        if not token:
            break
    if not keys:
        return None
    return s3.head_object(Bucket=bucket, Key=max(keys))["Metadata"]


def archive_city(s3, bucket, city, static, fetch, now):
    url = zip_url(static, fetch)
    previous = newest_copy(s3, bucket, city)
    conditions = {}
    if previous and previous.get("source-url") == url:
        conditions = {"If-None-Match": previous.get("etag", ""), "If-Modified-Since": previous.get("last-modified", "")}
        conditions = {k: v for k, v in conditions.items() if v}

    status, body, headers = fetch(url, conditions)
    if status == 304:
        return "not modified"
    if not body.startswith(b"PK"):
        raise ValueError(f"{url} did not return a zip ({len(body)} bytes)")
    sha256 = hashlib.sha256(body).hexdigest()
    if previous and previous.get("sha256") == sha256:
        return "same bytes, not saved"

    key = f"{prefix(city)}date={now:%Y-%m-%d}/{now:%Y%m%dT%H%M%SZ}.zip"
    metadata = {"sha256": sha256, "source-url": url, "fetched-at": now.isoformat(timespec="seconds"),
                "etag": headers.get("ETag", ""), "last-modified": headers.get("Last-Modified", "")}
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/zip",
                  Metadata={k: v for k, v in metadata.items() if v})
    return f"saved {key} ({len(body) / 1e6:.1f} MB)"


def handler(event, context):
    cities = json.loads((Path(__file__).parent / "cities.json").read_text())
    s3, now = boto3.client("s3"), datetime.now(timezone.utc)
    failed = []
    for city, config in cities.items():
        try:
            result = archive_city(s3, os.environ["BUCKET"], city, config["static_gtfs"], http_get, now)
        except Exception as error:
            failed.append(city)
            result = f"FAILED {type(error).__name__}: {error}"
        print(json.dumps({"city": city, "result": result}))
    if failed:
        raise RuntimeError(f"failed: {', '.join(failed)}")
