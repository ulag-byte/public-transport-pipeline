"""Load hourly weather per city from Open-Meteo into DuckDB (weather_hourly).

Covers the service dates in stop_delays unless dates are given; a re-run replaces
the same hours. Weather data by Open-Meteo.com (CC BY 4.0), no key needed.

Usage:
    python -m ingestion.load_weather
"""
import argparse
import json
import sys
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb

from ingestion.config import load_enabled_cities

DEFAULT_DB = Path(__file__).resolve().parent.parent / "data" / "transit.duckdb"
API = "https://archive-api.open-meteo.com/v1/archive"
VARIABLES = ["temperature_2m", "precipitation", "snowfall"]
TIMEOUT_SECONDS = 60


def city_centre(con, city):
    """Median stop position of the newest timetable, so no coordinates are configured."""
    row = con.execute("""
        SELECT round(median(stop_lat), 2), round(median(stop_lon), 2) FROM gtfs_stops
        WHERE city = $city AND feed_version = (SELECT max(feed_version) FROM gtfs_stops WHERE city = $city)""",
        {"city": city}).fetchone()
    if row[0] is None:
        raise RuntimeError(f"no stops for {city}: run ingestion.load_static_gtfs first")
    return row


def fetch(latitude, longitude, start, end):
    """The API's hourly block for these UTC dates."""
    query = urllib.parse.urlencode({
        "latitude": latitude, "longitude": longitude, "start_date": start, "end_date": end,
        "hourly": ",".join(VARIABLES), "timezone": "UTC"})
    with urllib.request.urlopen(f"{API}?{query}", timeout=TIMEOUT_SECONDS) as response:
        return json.load(response)["hourly"]


def weather_rows(city, hourly, now):
    """(city, hour_start, temperature, precipitation, snowfall) for hours already past.

    The API gives rain and snow as the sum of the hour BEFORE its time stamp, so the
    value at 08:00 belongs to the hour starting 07:00. Future hours are forecasts: skipped.
    """
    rows = []
    for stamp, temperature, rain, snow in zip(hourly["time"], *(hourly[v] for v in VARIABLES)):
        end = datetime.fromisoformat(stamp)
        if end <= now and rain is not None:
            rows.append((city, end - timedelta(hours=1), temperature, rain, snow))
    return rows


def save(con, rows):
    con.execute("""CREATE TABLE IF NOT EXISTS weather_hourly (
        city VARCHAR, hour_start TIMESTAMP, temperature_c DOUBLE, precipitation_mm DOUBLE, snowfall_cm DOUBLE,
        PRIMARY KEY (city, hour_start))""")
    if rows:
        con.executemany("INSERT OR REPLACE INTO weather_hourly VALUES (?, ?, ?, ?, ?)", rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, help="first UTC day (default: first service date)")
    parser.add_argument("--end", type=date.fromisoformat, help="last UTC day (default: day after the last service date)")
    parser.add_argument("--db", default=DEFAULT_DB)
    args = parser.parse_args()

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    con = duckdb.connect(str(args.db))
    con.execute("SET TimeZone = 'UTC'")
    for city in load_enabled_cities():
        first, last = args.start, args.end
        if not (first and last):
            found = con.execute("SELECT min(service_date), max(service_date) FROM stop_delays WHERE city = ?",
                                [city]).fetchone()
            if found[0] is None:
                print(f"{city}: no stop delays, skipped", file=sys.stderr)
                continue
            # one more day: trips run past midnight
            first, last = first or found[0], last or found[1] + timedelta(days=1)
        latitude, longitude = city_centre(con, city)
        rows = weather_rows(city, fetch(latitude, longitude, first, min(last, now.date())), now)
        save(con, rows)
        print(f"{city}: {len(rows)} hours at {latitude}, {longitude}, {first} to {last}; "
              f"{sum(r[3] > 0 for r in rows)} with precipitation, {sum(r[4] > 0 for r in rows)} with snow")
    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
