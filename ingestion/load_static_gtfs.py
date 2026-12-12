"""Load every timetable version saved in S3 into DuckDB (data/transit.duckdb).

Reads raw/city=<city>/feed=static_gtfs/ (hourly Lambda copies) and
feed=static_gtfs_backfill/ (older agency archive copies), caches the zips under
data/static/, and loads standard GTFS files into gtfs_* tables, each with city
and feed_version. Versions sit side by side; gtfs_version_validity records which
service dates each copy is meant for (see decisions.md, 2026-12-12).

arrival_seconds / departure_seconds = seconds since the service day start
("25:13:00" -> 90780).

Usage:
    python -m ingestion.load_static_gtfs                        load all versions from S3
    python -m ingestion.load_static_gtfs --city X --zip FILE    load one zip from disk
"""

import argparse
import csv
import hashlib
import sys
import tempfile
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import boto3
import duckdb

from ingestion.config import load_enabled_cities
from ingestion.decode_archive import ARCHIVE_BUCKET

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = PROJECT_ROOT / "data" / "transit.duckdb"
STATIC_DIR = PROJECT_ROOT / "data" / "static"
S3_FEEDS = {"static_gtfs": "capture", "static_gtfs_backfill": "backfill"}

# Standard GTFS columns per file (gtfs.org/schedule/reference).
GTFS_COLUMNS = {
    "stops": [
        "stop_id", "stop_code", "stop_name", "tts_stop_name", "stop_desc", "stop_lat",
        "stop_lon", "zone_id", "stop_url", "location_type", "parent_station",
        "stop_timezone", "wheelchair_boarding", "level_id", "platform_code",
    ],
    "routes": [
        "route_id", "agency_id", "route_short_name", "route_long_name", "route_desc",
        "route_type", "route_url", "route_color", "route_text_color", "route_sort_order",
        "continuous_pickup", "continuous_drop_off", "network_id",
    ],
    "trips": [
        "route_id", "service_id", "trip_id", "trip_headsign", "trip_short_name",
        "direction_id", "block_id", "shape_id", "wheelchair_accessible", "bikes_allowed",
    ],
    "stop_times": [
        "trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence",
        "stop_headsign", "pickup_type", "drop_off_type", "continuous_pickup",
        "continuous_drop_off", "shape_dist_traveled", "timepoint",
    ],
    "calendar": [
        "service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
        "saturday", "sunday", "start_date", "end_date",
    ],
    "calendar_dates": ["service_id", "date", "exception_type"],
    # feed_version is the table's own column.
    "feed_info": [
        "feed_publisher_name", "feed_publisher_url", "feed_lang", "default_lang",
        "feed_start_date", "feed_end_date", "feed_contact_email", "feed_contact_url",
    ],
}

# Plus calendar or calendar_dates.
REQUIRED_FILES = ["stops", "routes", "trips", "stop_times"]

GTFS_DATE = "CAST(strptime({col}, '%Y%m%d') AS DATE)"

# {file: {column: (type, SQL)}}. Strict casts: a bad value stops the load.
TYPED_COLUMNS = {
    "stops": {
        "stop_lat": ("DOUBLE", "CAST({col} AS DOUBLE)"),
        "stop_lon": ("DOUBLE", "CAST({col} AS DOUBLE)"),
    },
    "stop_times": {"stop_sequence": ("INTEGER", "CAST({col} AS INTEGER)")},
    "calendar": {
        "start_date": ("DATE", GTFS_DATE),
        "end_date": ("DATE", GTFS_DATE),
    },
    "calendar_dates": {"date": ("DATE", GTFS_DATE)},
}

# "H:MM:SS" (hours may exceed 23) -> seconds.
GTFS_TIME_TO_SECONDS = (
    "CAST(split_part(trim({col}), ':', 1) AS INTEGER) * 3600"
    " + CAST(split_part(trim({col}), ':', 2) AS INTEGER) * 60"
    " + CAST(split_part(trim({col}), ':', 3) AS INTEGER)"
)

# {file: [(new column, type, source column, SQL)]}.
DERIVED_COLUMNS = {
    "stop_times": [
        ("arrival_seconds", "INTEGER", "arrival_time", GTFS_TIME_TO_SECONDS),
        ("departure_seconds", "INTEGER", "departure_time", GTFS_TIME_TO_SECONDS),
    ],
}


def quote(name):
    """Quote an SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def column_type(gtfs_file, column):
    return TYPED_COLUMNS.get(gtfs_file, {}).get(column, ("VARCHAR", None))[0]


def create_tables(con):
    for gtfs_file, columns in GTFS_COLUMNS.items():
        definitions = ["city VARCHAR NOT NULL", "feed_version VARCHAR NOT NULL"]
        definitions += [f"{quote(c)} {column_type(gtfs_file, c)}" for c in columns]
        definitions += [f"{quote(name)} {sql_type}" for name, sql_type, _, _ in DERIVED_COLUMNS.get(gtfs_file, [])]
        con.execute(f"CREATE TABLE IF NOT EXISTS gtfs_{gtfs_file} ({', '.join(definitions)})")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS gtfs_feed_versions (
            city VARCHAR NOT NULL,
            feed_version VARCHAR NOT NULL,
            downloaded_at TIMESTAMPTZ,
            source VARCHAR,
            zip_sha256 VARCHAR,
            loaded_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS gtfs_version_validity (
            city VARCHAR NOT NULL,
            feed_version VARCHAR NOT NULL,
            source_key VARCHAR NOT NULL,
            kind VARCHAR NOT NULL,          -- capture or backfill
            valid_from DATE NOT NULL,
            valid_to DATE                   -- NULL = until a newer copy
        )
        """
    )


def read_header(csv_path):
    """Column names of a CSV file; utf-8-sig drops a leading BOM."""
    with open(csv_path, encoding="utf-8-sig", newline="") as f:
        return [name.strip() for name in next(csv.reader(f))]


def select_expressions(gtfs_file, header):
    """SELECT list mapping one CSV file onto its table."""
    expressions = []
    for column in GTFS_COLUMNS[gtfs_file]:
        sql_type, conversion = TYPED_COLUMNS.get(gtfs_file, {}).get(column, ("VARCHAR", None))
        if column not in header:
            expressions.append(f"CAST(NULL AS {sql_type})")
        elif conversion:
            expressions.append(conversion.format(col=quote(column)))
        else:
            expressions.append(quote(column))
    for _, sql_type, source, conversion in DERIVED_COLUMNS.get(gtfs_file, []):
        if source in header:
            expressions.append(conversion.format(col=quote(source)))
        else:
            expressions.append(f"CAST(NULL AS {sql_type})")
    return expressions


def read_feed_version(extracted_dir, zip_sha256):
    """feed_info.txt's feed_version, else "sha256-" + start of the zip hash."""
    feed_info = extracted_dir / "feed_info.txt"
    if feed_info.exists():
        with open(feed_info, encoding="utf-8-sig", newline="") as f:
            rows = list(csv.DictReader(f))
        if rows:
            version = {k.strip(): v for k, v in rows[0].items()}.get("feed_version", "").strip()
            if version:
                return version
    return f"sha256-{zip_sha256[:12]}"


def zip_feed_version(zip_path):
    """The feed_version load_zip would give this zip, without loading it."""
    with tempfile.TemporaryDirectory() as tmp, zipfile.ZipFile(zip_path) as archive:
        for member in archive.namelist():
            if Path(member).name == "feed_info.txt":
                (Path(tmp) / "feed_info.txt").write_bytes(archive.read(member))
        return read_feed_version(Path(tmp), sha256_of(zip_path))


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_zip(con, city, zip_path, downloaded_at=None, source=None):
    """Load one zip in one transaction, replacing the same version. Returns (feed_version, {table: rows})."""
    zip_sha256 = sha256_of(zip_path)
    with tempfile.TemporaryDirectory() as tmp:
        extracted = Path(tmp)
        with zipfile.ZipFile(zip_path) as archive:
            names = {Path(n).name for n in archive.namelist()}
            wanted = [f"{f}.txt" for f in GTFS_COLUMNS if f"{f}.txt" in names]
            for member in archive.namelist():
                if Path(member).name in wanted:
                    (extracted / Path(member).name).write_bytes(archive.read(member))

        missing = [f for f in REQUIRED_FILES if f"{f}.txt" not in names]
        if not ("calendar.txt" in names or "calendar_dates.txt" in names):
            missing.append("calendar or calendar_dates")
        if missing:
            raise ValueError(f"{zip_path} is not a complete GTFS feed, missing: {', '.join(missing)}")

        feed_version = read_feed_version(extracted, zip_sha256)
        create_tables(con)
        counts = {}
        con.begin()
        try:
            for gtfs_file in GTFS_COLUMNS:
                table = f"gtfs_{gtfs_file}"
                con.execute(f"DELETE FROM {table} WHERE city = ? AND feed_version = ?", [city, feed_version])
                csv_path = extracted / f"{gtfs_file}.txt"
                if not csv_path.exists():
                    counts[table] = 0
                    continue
                header = read_header(csv_path)
                # CSV format set, not guessed (decisions.md, 2026-11-02); text kept exact.
                con.execute(
                    f"""
                    INSERT INTO {table}
                    SELECT ?, ?, {', '.join(select_expressions(gtfs_file, header))}
                    FROM read_csv(?, header = true, all_varchar = true, names = ?,
                                  delim = ',', quote = '"', escape = '"')
                    """,
                    [city, feed_version, str(csv_path), header],
                )
                counts[table] = con.execute(
                    f"SELECT count(*) FROM {table} WHERE city = ? AND feed_version = ?", [city, feed_version]
                ).fetchone()[0]

            con.execute("DELETE FROM gtfs_feed_versions WHERE city = ? AND feed_version = ?", [city, feed_version])
            con.execute(
                "INSERT INTO gtfs_feed_versions VALUES (?, ?, ?, ?, ?, ?)",
                [city, feed_version, downloaded_at, source, zip_sha256, datetime.now(timezone.utc)],
            )
            con.commit()
        except Exception:
            con.rollback()
            raise
    return feed_version, counts


def validity(kind, metadata, city_timezone):
    """(valid_from, valid_to) service dates of one S3 copy.

    backfill: the agency's own dates. capture: from the first local day after
    it was fetched (the version live at that day's start) until a newer copy.
    """
    if kind == "backfill":
        return date.fromisoformat(metadata["valid-from"]), date.fromisoformat(metadata["valid-to"])
    fetched = datetime.fromisoformat(metadata["fetched-at"])
    return fetched.astimezone(ZoneInfo(city_timezone)).date() + timedelta(days=1), None


def s3_copies(s3, bucket, city):
    """[(key, kind)] of every saved timetable zip of a city."""
    copies = []
    for feed, kind in S3_FEEDS.items():
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"raw/city={city}/feed={feed}/")
        copies += [(o["Key"], kind) for page in pages for o in page.get("Contents", []) if o["Key"].endswith(".zip")]
    return sorted(copies)


def cached_zip(s3, bucket, key, sha256, static_dir=STATIC_DIR):
    """Local copy of an S3 zip, downloaded once and checked against its hash."""
    path = Path(static_dir) / key.removeprefix("raw/")
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_suffix(".part")
        s3.download_file(bucket, key, str(partial))
        if sha256 and sha256_of(partial) != sha256:
            partial.unlink()
            raise ValueError(f"{key}: SHA-256 does not match its metadata")
        partial.rename(path)
    return path


def load_from_s3(con, s3, bucket, city, city_timezone, static_dir=STATIC_DIR):
    """Load every S3 copy not loaded yet and record its validity. Returns log lines."""
    create_tables(con)
    lines = []
    for key, kind in s3_copies(s3, bucket, city):
        metadata = s3.head_object(Bucket=bucket, Key=key)["Metadata"]
        path = cached_zip(s3, bucket, key, metadata.get("sha256"), static_dir)
        feed_version = zip_feed_version(path)
        loaded = con.execute("SELECT source FROM gtfs_feed_versions WHERE city = ? AND feed_version = ?",
                             [city, feed_version]).fetchone()
        if loaded:
            # Same version name from two copies: keep the first one loaded.
            lines.append(f"{key}: {feed_version} already loaded from {loaded[0]}")
        else:
            fetched_at = datetime.fromisoformat(metadata["fetched-at"]) if "fetched-at" in metadata else None
            feed_version, counts = load_zip(con, city, path, fetched_at, source=key)
            lines.append(f"{key}: loaded {feed_version}, {counts['gtfs_stop_times']:,} stop times")
        valid_from, valid_to = validity(kind, metadata, city_timezone)
        con.execute("DELETE FROM gtfs_version_validity WHERE city = ? AND source_key = ?", [city, key])
        con.execute("INSERT INTO gtfs_version_validity VALUES (?, ?, ?, ?, ?, ?)",
                    [city, feed_version, key, kind, valid_from, valid_to])
    return lines


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default=DEFAULT_DB, help="DuckDB file (default data/transit.duckdb)")
    parser.add_argument("--city", help="only this city (required with --zip)")
    parser.add_argument("--zip", help="load this zip instead of the S3 copies")
    parser.add_argument("--bucket", default=ARCHIVE_BUCKET)
    args = parser.parse_args()

    if args.zip and not args.city:
        parser.error("--zip needs --city")

    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(args.db))

    if args.zip:
        feed_version, counts = load_zip(con, args.city, Path(args.zip), source=str(args.zip))
        print(f"{args.city}: {feed_version}, {counts['gtfs_stop_times']:,} stop times")
        return 0

    cities = load_enabled_cities()
    if args.city:
        cities = {name: c for name, c in cities.items() if name == args.city}
    if not cities:
        print("no enabled cities to load", file=sys.stderr)
        return 1

    s3, failed = boto3.client("s3"), 0
    for city, city_config in cities.items():
        try:
            for line in load_from_s3(con, s3, args.bucket, city, city_config["timezone"]):
                print(f"{city}: {line}")
        except Exception as error:
            failed += 1
            print(f"{city}: FAILED: {type(error).__name__}: {error}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
