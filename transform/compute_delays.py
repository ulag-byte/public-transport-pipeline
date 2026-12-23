"""Compute stop delays for a range of service dates into DuckDB (stop_delays).

Reads the streaming job's trip_update_stop_times Parquet and the timetables
loaded by ingestion.load_static_gtfs. Re-running a date range replaces it.

Usage:
    python -m transform.compute_delays --start 2026-11-01 --end 2026-11-02 --input data/stream_s9
"""

import argparse
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb

from ingestion.config import load_enabled_cities

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = PROJECT_ROOT / "data" / "transit.duckdb"
QUERY = (Path(__file__).parent / "stop_delays.sql").read_text(encoding="utf-8")
MAX_LEAD_SECONDS = 120
MAX_DELAY_SECONDS = 6 * 3600  # decisions.md, 2026-12-23


def connect(db):
    con = duckdb.connect(str(db))
    con.execute("SET TimeZone = 'UTC'")  # timestamps without zone are UTC
    return con


def register_input(con, input_dirs, city, start, end):
    """View trip_update_stop_times over the Parquet of the UTC dates that can
    hold predictions for these service dates (one day either side)."""
    files = [str(f) for d in input_dirs
             for f in Path(d).glob(f"trip_update_stop_times/city={city}/date=*/**/*.parquet")
             if start - timedelta(days=1) <= date.fromisoformat(f.as_posix().split("date=")[1][:10])
             <= end + timedelta(days=1)]
    if not files:
        raise FileNotFoundError(f"no trip update Parquet for {city} around {start}..{end}")
    con.execute(f"CREATE OR REPLACE TEMP VIEW trip_update_stop_times AS "
                f"SELECT * FROM read_parquet({files!r}, hive_partitioning = true, union_by_name = true)")
    return files


def record_city(con, city, timezone):
    """Keep the city's timezone in DuckDB, so dbt can find local times without city names."""
    con.execute("CREATE TABLE IF NOT EXISTS cities (city VARCHAR PRIMARY KEY, timezone VARCHAR NOT NULL)")
    con.execute("INSERT OR REPLACE INTO cities VALUES (?, ?)", [city, timezone])


def compute(con, city, timezone, start, end, max_lead_seconds=MAX_LEAD_SECONDS,
            max_delay_seconds=MAX_DELAY_SECONDS):
    """Replace stop_delays rows of [start, end] for one city."""
    params = {"city": city, "timezone": timezone, "start": start, "end": end,
              "max_lead_seconds": max_lead_seconds, "max_delay_seconds": max_delay_seconds}
    con.execute(f"CREATE TABLE IF NOT EXISTS stop_delays AS SELECT * FROM ({QUERY}) LIMIT 0", params)
    expected = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM ({QUERY})", params).fetchall()]
    existing = [c[0] for c in con.execute("DESCRIBE stop_delays").fetchall()]
    if existing != expected:
        raise RuntimeError("stop_delays has an older layout: DROP TABLE stop_delays, then recompute every date")
    con.begin()
    try:
        con.execute("DELETE FROM stop_delays WHERE city = ? AND service_date BETWEEN ? AND ?", [city, start, end])
        con.execute(f"INSERT INTO stop_delays {QUERY}", params)
        con.commit()
    except Exception:
        con.rollback()
        raise


def summary(con, city, start, end):
    where = "city = ? AND service_date BETWEEN ? AND ?"
    args = [city, start, end]
    print(con.execute(f"""
        SELECT service_date, match_status, count(*) AS stops,
               round(100 * count(*) / sum(count(*)) OVER (PARTITION BY service_date), 2) AS pct
        FROM stop_delays WHERE {where} GROUP BY service_date, match_status
        ORDER BY service_date, stops DESC""", args).df()
          .to_string(index=False))
    print(con.execute(f"""
        SELECT service_date, any_value(feed_version) AS feed_version, count(*) AS observed,
               median(delay_seconds) AS median_s, round(avg(delay_seconds)) AS mean_s,
               quantile_cont(delay_seconds, 0.05) AS p05_s, quantile_cont(delay_seconds, 0.95) AS p95_s
        FROM stop_delays WHERE {where} AND match_status = 'observed' GROUP BY service_date ORDER BY 1""", args).df()
          .to_string(index=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="first service date")
    parser.add_argument("--end", type=date.fromisoformat, help="last service date (default: --start)")
    parser.add_argument("--input", nargs="+", default=["data/stream"], help="streaming output folder(s)")
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--max-lead-seconds", type=int, default=MAX_LEAD_SECONDS,
                        help="a last prediction made earlier than this before its time is not an arrival")
    args = parser.parse_args()
    end = args.end or args.start

    con = connect(args.db)
    for city, config in load_enabled_cities().items():
        files = register_input(con, args.input, city, args.start, end)
        first, last = con.execute("SELECT min(fetched_at), max(fetched_at) FROM trip_update_stop_times").fetchone()
        print(f"{city}: {len(files)} Parquet files, fetched {first} to {last} UTC")
        record_city(con, city, config["timezone"])
        compute(con, city, config["timezone"], args.start, end, args.max_lead_seconds)
        summary(con, city, args.start, end)
    return 0


if __name__ == "__main__":
    sys.exit(main())
