"""Load each enabled city's static GTFS timetable into DuckDB.

For every enabled city in config/cities.yaml:
  1. download the GTFS zip and keep it unchanged under
     data/static/city=<city>/<YYYYMMDDTHHMMSSZ>.zip (download time in UTC),
  2. load the standard GTFS files into DuckDB (data/transit.duckdb):
       gtfs_stops, gtfs_routes, gtfs_trips, gtfs_stop_times,
       gtfs_calendar, gtfs_calendar_dates, gtfs_feed_info
     and record the load in gtfs_feed_versions.

Every table has a city and a feed_version column. Timetable versions are kept
side by side: a new version adds rows, loading the same version again replaces
it, so there are never duplicates. feed_version comes from feed_info.txt; if a
feed has none, it is "sha256-" + the start of the zip's SHA-256 hash, so the
same file always gets the same version.

Columns stay text, exactly as in the CSV files, except the few the pipeline
needs typed:
  stop_lat, stop_lon                    DOUBLE
  stop_sequence                         INTEGER
  calendar start_date / end_date, date  DATE
  arrival_seconds, departure_seconds    INTEGER, added next to the original
      arrival_time / departure_time text: seconds since the start of the
      service day, e.g. "25:13:00" -> 90780 (GTFS times can pass 24:00).

Only standard GTFS columns are loaded (design rule 4). Extra columns a city
adds are ignored; optional standard columns a city leaves out become NULL.

Usage (from the project root):
    python -m ingestion.load_static_gtfs                        download and load every enabled city
    python -m ingestion.load_static_gtfs --city X --zip FILE    load a zip already on disk
"""

import argparse
import csv
import hashlib
import json
import sys
import tempfile
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from ingestion.config import load_enabled_cities

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = PROJECT_ROOT / "data" / "transit.duckdb"
STATIC_DIR = PROJECT_ROOT / "data" / "static"
DOWNLOAD_TIMEOUT_SECONDS = 300
USER_AGENT = "transit-pipeline (University of Latvia student project)"

# Standard GTFS columns per file (gtfs.org/schedule/reference), in table order.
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
    # feed_version is left out: it is already the table's own feed_version column.
    "feed_info": [
        "feed_publisher_name", "feed_publisher_url", "feed_lang", "default_lang",
        "feed_start_date", "feed_end_date", "feed_contact_email", "feed_contact_url",
    ],
}

# Files a GTFS feed must contain. (calendar and calendar_dates are each
# optional as long as one exists; feed_info is optional.)
REQUIRED_FILES = ["stops", "routes", "trips", "stop_times"]

GTFS_DATE = "CAST(strptime({col}, '%Y%m%d') AS DATE)"

# Columns converted on load: {file: {column: (DuckDB type, SQL expression)}}.
# {col} is replaced by the quoted CSV column. Casts are strict on purpose: a
# malformed value stops the load with an error instead of silently becoming NULL.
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

# "HH:MM:SS" (hours may be 1 digit or above 23) -> seconds since service day start.
GTFS_TIME_TO_SECONDS = (
    "CAST(split_part(trim({col}), ':', 1) AS INTEGER) * 3600"
    " + CAST(split_part(trim({col}), ':', 2) AS INTEGER) * 60"
    " + CAST(split_part(trim({col}), ':', 3) AS INTEGER)"
)

# Extra columns computed from another column: {file: [(new column, type, source column, expression)]}.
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
    """Create the timetable tables if they don't exist yet (fixed schema)."""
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


def read_header(csv_path):
    """Return the column names of a GTFS CSV file.

    GTFS files are UTF-8 and some start with a byte order mark (BOM);
    utf-8-sig removes it so the first column name is clean.
    """
    with open(csv_path, encoding="utf-8-sig", newline="") as f:
        return [name.strip() for name in next(csv.reader(f))]


def select_expressions(gtfs_file, header):
    """Build the SELECT list mapping one CSV file onto its table's columns."""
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
    """feed_version from feed_info.txt, or a hash-based version if missing."""
    feed_info = extracted_dir / "feed_info.txt"
    if feed_info.exists():
        with open(feed_info, encoding="utf-8-sig", newline="") as f:
            rows = list(csv.DictReader(f))
        if rows:
            version = {k.strip(): v for k, v in rows[0].items()}.get("feed_version", "").strip()
            if version:
                return version
    return f"sha256-{zip_sha256[:12]}"


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_zip(con, city, zip_path, downloaded_at=None, source=None):
    """Load one GTFS zip into the tables. Returns (feed_version, {table: rows}).

    Runs in one transaction: either the whole version is loaded or nothing is.
    """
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
                # GTFS is standard CSV (RFC 4180), so the format is set, not guessed:
                # DuckDB's guess comes from a sample, and a file whose first rows
                # have no quotes would otherwise be read as having no quoting at all.
                # all_varchar keeps every value as the exact text from the file;
                # names= replaces the header so a BOM can't end up in a column name.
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


def http_get(url):
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    return urllib.request.urlopen(request, timeout=DOWNLOAD_TIMEOUT_SECONDS)


def resolve_ckan_zip_url(ckan_api, dataset, get_json=None):
    """Find the newest ZIP resource of a CKAN dataset and return its URL.

    The dataset lists one zip per timetable period; the newest by creation time
    is the current timetable.
    """
    if get_json is None:
        def get_json(url):
            with http_get(url) as response:
                return json.load(response)

    package = get_json(f"{ckan_api}?id={dataset}")
    zips = [
        r for r in package["result"]["resources"]
        if (r.get("format") or "").upper() == "ZIP" or r.get("url", "").lower().endswith(".zip")
    ]
    if not zips:
        raise ValueError(f"CKAN dataset {dataset} has no ZIP resources")
    return max(zips, key=lambda r: r.get("created") or "")["url"]


def static_gtfs_url(city_config):
    static = city_config["static_gtfs"]
    if static["source"] == "url":
        return static["url"]
    if static["source"] == "ckan":
        return resolve_ckan_zip_url(static["ckan_api"], static["dataset"])
    raise ValueError(f"unknown static_gtfs source: {static['source']}")


def download_zip(city, url, static_dir=STATIC_DIR):
    """Download a GTFS zip into static_dir/city=<city>/. Returns (path, downloaded_at UTC)."""
    downloaded_at = datetime.now(timezone.utc)
    target_dir = Path(static_dir) / f"city={city}"
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / f"{downloaded_at:%Y%m%dT%H%M%SZ}.zip"
    partial = target.with_suffix(".zip.part")
    with http_get(url) as response, open(partial, "wb") as f:
        while chunk := response.read(1024 * 1024):
            f.write(chunk)
    partial.rename(target)
    return target, downloaded_at


def print_summary(city, feed_version, counts):
    print(f"{city}: feed_version {feed_version!r}")
    for table, rows in counts.items():
        print(f"  {table:<22} {rows:>10,} rows")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default=DEFAULT_DB, help="DuckDB file (default data/transit.duckdb)")
    parser.add_argument("--city", help="only this city (required with --zip)")
    parser.add_argument("--zip", help="load this zip instead of downloading")
    args = parser.parse_args()

    if args.zip and not args.city:
        parser.error("--zip needs --city")

    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(args.db))

    if args.zip:
        feed_version, counts = load_zip(con, args.city, Path(args.zip), source=str(args.zip))
        print_summary(args.city, feed_version, counts)
        return 0

    cities = load_enabled_cities()
    if args.city:
        cities = {name: c for name, c in cities.items() if name == args.city}
    if not cities:
        print("no enabled cities to load", file=sys.stderr)
        return 1

    failed = 0
    for city, city_config in cities.items():
        try:
            url = static_gtfs_url(city_config)
            print(f"{city}: downloading {url}")
            zip_path, downloaded_at = download_zip(city, url)
            print(f"{city}: saved {zip_path} ({zip_path.stat().st_size / 1e6:.1f} MB)")
            feed_version, counts = load_zip(con, city, zip_path, downloaded_at, source=url)
            print_summary(city, feed_version, counts)
        except Exception as error:
            failed += 1
            print(f"{city}: FAILED: {type(error).__name__}: {error}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
