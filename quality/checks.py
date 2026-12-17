"""Data quality checks, one summary row per city, day and check (decisions.md, 2026-12-16).

The heavy work is done in DuckDB; quality/run_quality.py validates the summaries'
observed_value column with Great Expectations.
"""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from ingestion.decode_archive import FEED_TABLES, archive_prefix, fetched_at_from_name

SUMMARY_COLUMNS = ["check_name", "stage", "city", "day", "observed_value", "unexpected_count", "total_count",
                   "details"]
FETCH_INTERVAL_SECONDS = 30
DAY_SECONDS = 24 * 3600


def summary(rows, check_name, stage):
    df = pd.DataFrame(rows, columns=SUMMARY_COLUMNS[2:])
    df.insert(0, "stage", stage)
    df.insert(0, "check_name", check_name)
    return df


# ---------------------------------------------------------------- collection (S3 archive)

def archive_fetch_times(s3, bucket, city, feed, day, cache_dir):
    """Fetch times (UTC) of the archived files of one feed and day. Listings of finished
    days are cached in cache_dir, so a re-run does not list S3 again."""
    cache = Path(cache_dir) / f"city={city}" / f"feed={feed}" / f"{day}.txt"
    if cache.exists():
        names = cache.read_text(encoding="utf-8").split()
    else:
        names = [obj["Key"].rsplit("/", 1)[1]
                 for page in s3.get_paginator("list_objects_v2").paginate(
                     Bucket=bucket, Prefix=archive_prefix(city, feed, day))
                 for obj in page.get("Contents", [])]
        if day < datetime.now(timezone.utc).date():
            cache.parent.mkdir(parents=True, exist_ok=True)
            cache.write_text("\n".join(names), encoding="utf-8")
    return sorted(datetime.fromtimestamp(fetched_at_from_name(n), timezone.utc) for n in names)


def collection_row(city, feed, day, fetch_times, max_gap_seconds):
    """Coverage of one day: 1 - missing time / 24 h. A gap longer than max_gap_seconds
    between two files (or the day's edges) misses its length minus the normal 30 s."""
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    points = [start] + sorted(fetch_times) + [start + timedelta(days=1)]
    long_gaps = [(a, (b - a).total_seconds()) for a, b in zip(points, points[1:])
                 if (b - a).total_seconds() > max_gap_seconds]
    missing = sum(gap - FETCH_INTERVAL_SECONDS for _, gap in long_gaps)
    details = f"{feed}: {len(fetch_times)} files"
    if long_gaps:
        at, gap = max(long_gaps, key=lambda g: g[1])
        details += f"; longest gap {gap / 60:.1f} min from {at:%H:%M} UTC"
    return [city, day, 1 - missing / DAY_SECONDS, len(long_gaps), len(fetch_times), details]


def check_collection(list_fetch_times, city, feeds, start, end, config):
    rows = [collection_row(city, feed, day, list_fetch_times(city, feed, day), config["max_gap_seconds"])
            for feed in feeds for day in days_between(start, end)]
    return summary(rows, "archive coverage", "collection")


# ---------------------------------------------------------------- decoded feeds (Parquet)

def register_parquet(con, input_dirs, table, city, start, end):
    """Temp view `table` over the Parquet files of these UTC dates. False if there are none."""
    files = [str(f) for d in input_dirs
             for f in Path(d).glob(f"{table}/city={city}/date=*/**/*.parquet")
             if start <= date.fromisoformat(f.as_posix().split("date=")[1][:10]) <= end]
    if not files:
        return False
    con.execute(f"CREATE OR REPLACE TEMP VIEW {table} AS "
                f"SELECT * FROM read_parquet({files!r}, hive_partitioning = true, union_by_name = true)")
    return True


def check_freshness(con, city, feed, config):
    """Age of the feed (its header timestamp) when we fetched it."""
    rows = con.execute(f"""
        WITH fetches AS (
            SELECT DISTINCT fetched_at, feed_timestamp FROM {FEED_TABLES[feed][0]} WHERE city = $city
        ),
        aged AS (
            SELECT *,
                   date_diff('second', feed_timestamp, fetched_at) AS age,
                   feed_timestamp = lag(feed_timestamp) OVER (ORDER BY fetched_at) AS unchanged
            FROM fetches
        )
        SELECT $city, CAST(fetched_at AS DATE),
               avg(CASE WHEN age <= $max_age THEN 1.0 ELSE 0.0 END),
               count(*) FILTER (age > $max_age OR age IS NULL),
               count(*),
               printf('%s: oldest %d s; %d fetches unchanged since the previous one',
                      $feed, max(age), count(*) FILTER (unchanged))
        FROM aged GROUP BY ALL ORDER BY 2""",
        {"city": city, "feed": feed, "max_age": config["max_feed_age_seconds"]}).fetchall()
    return summary(rows, f"feed freshness ({feed})", "collection")


# Distinct vehicle reports: one per vehicle and report time, however often it was fetched.
# The day is the UTC day it was first fetched, as in the other checks.
REPORTS = """
    SELECT coalesce(vehicle_id, entity_id) AS vehicle, vehicle_timestamp AS t,
           latitude AS lat, longitude AS lon, CAST(min(fetched_at) AS DATE) AS day
    FROM vehicle_positions WHERE city = $city
    GROUP BY ALL
"""


def check_speed(con, city, config):
    """Speed between a vehicle's consecutive reports (great-circle distance / time)."""
    rows = con.execute(f"""
        WITH reports AS ({REPORTS}),
        pairs AS (
            SELECT day, t, lat, lon,
                   lag(t) OVER w AS prev_t, lag(lat) OVER w AS prev_lat, lag(lon) OVER w AS prev_lon
            FROM reports
            WHERE t IS NOT NULL AND lat IS NOT NULL AND lon IS NOT NULL
            WINDOW w AS (PARTITION BY vehicle ORDER BY t)
        ),
        moves AS (
            SELECT day,
                   2 * 6371 * asin(sqrt(sin(radians(lat - prev_lat) / 2) ^ 2
                       + cos(radians(prev_lat)) * cos(radians(lat)) * sin(radians(lon - prev_lon) / 2) ^ 2))
                   / date_diff('second', prev_t, t) * 3600 AS kmh
            FROM pairs
            WHERE date_diff('second', prev_t, t) >= $min_seconds
        )
        SELECT $city, day,
               avg(CASE WHEN kmh > $max_kmh THEN 1.0 ELSE 0.0 END),
               count(*) FILTER (kmh > $max_kmh),
               count(*),
               printf('fastest move %.0f km/h', max(kmh))
        FROM moves GROUP BY ALL ORDER BY 2""",
        {"city": city, "min_seconds": config["min_move_seconds"], "max_kmh": config["max_speed_kmh"]}).fetchall()
    return summary(rows, "impossible speed", "decoding")


def check_area(con, city, config):
    """Positions outside the city's timetable stops' bounding box plus a margin (or missing)."""
    rows = con.execute(f"""
        WITH box AS (
            SELECT min(stop_lat) - $margin / 111.0 AS min_lat, max(stop_lat) + $margin / 111.0 AS max_lat,
                   min(stop_lon) - $margin / (111.0 * cos(radians(avg(stop_lat)))) AS min_lon,
                   max(stop_lon) + $margin / (111.0 * cos(radians(avg(stop_lat)))) AS max_lon
            FROM gtfs_stops WHERE city = $city AND stop_lat IS NOT NULL AND stop_lon IS NOT NULL
        ),
        reports AS ({REPORTS}),
        checked AS (
            SELECT r.day, r.lat, r.lon,
                   coalesce(r.lat BETWEEN b.min_lat AND b.max_lat AND r.lon BETWEEN b.min_lon AND b.max_lon, false)
                       AS inside
            FROM reports r CROSS JOIN box b
        )
        SELECT $city, day,
               avg(CASE WHEN inside THEN 0.0 ELSE 1.0 END),
               count(*) FILTER (NOT inside),
               count(*),
               CASE WHEN count(*) FILTER (NOT inside) = 0 THEN 'all inside'
                    ELSE coalesce('e.g. ' || round(any_value(lat) FILTER (NOT inside), 4) || ', '
                                  || round(any_value(lon) FILTER (NOT inside), 4), 'e.g. a missing position') END
        FROM checked GROUP BY ALL ORDER BY 2""",
        {"city": city, "margin": config["margin_km"]}).fetchall()
    return summary(rows, "position outside area", "decoding")


# ---------------------------------------------------------------- delays

def check_timetable(con, city, start, end, config):
    """Trips in the trip updates that the day's timetable does not know (added trips excluded)."""
    rows = con.execute("""
        WITH trips AS (
            SELECT service_date,
                   bool_or(match_status = 'trip not in timetable') AS unknown,
                   bool_or(match_status = 'no timetable for date') AS no_timetable,
                   bool_and(match_status = 'added trip') AS added
            FROM stop_delays
            WHERE city = $city AND service_date BETWEEN $start AND $end
            GROUP BY service_date, trip_id, start_time
        )
        SELECT $city, service_date,
               avg(CASE WHEN unknown OR no_timetable THEN 1.0 ELSE 0.0 END),
               count(*) FILTER (unknown OR no_timetable),
               count(*),
               CASE WHEN bool_or(no_timetable) THEN 'no timetable for this date' ELSE 'timetable found' END
        FROM trips WHERE NOT added GROUP BY ALL ORDER BY 2""",
        {"city": city, "start": start, "end": end}).fetchall()
    return summary(rows, "trips not in timetable", "delays")


def days_between(start, end):
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]
