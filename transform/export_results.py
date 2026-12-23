"""Copy the small result tables (marts, quality results, timetable lookups) into
a separate DuckDB file, so the dashboard machine does not need the full data.

Usage:
    python -m transform.export_results --db data/transit.duckdb --out data/results.duckdb
"""
import argparse
from pathlib import Path

import duckdb

# Tables the dashboard and the analysis read; the big ones (stop_delays,
# int_*, gtfs_stop_times, gtfs_trips) stay in the full database.
KEEP = ["cities", "quality_results", "gtfs_routes", "gtfs_stops",
        "gtfs_feed_versions", "gtfs_feed_info", "gtfs_version_validity", "weather_hourly"]
KEEP_PREFIX = "mart_"


def tables_to_keep(con, schema):
    names = [r[0] for r in con.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = ? ORDER BY 1", [schema]).fetchall()]
    return [n for n in names if n in KEEP or n.startswith(KEEP_PREFIX)]


def export(db, out):
    out = Path(out)
    out.unlink(missing_ok=True)
    con = duckdb.connect(str(out))
    con.execute(f"ATTACH '{Path(db).as_posix()}' AS full_db (READ_ONLY)")
    copied = {}
    for name in tables_to_keep(con, "full_db"):
        con.execute(f"CREATE TABLE main.{name} AS SELECT * FROM full_db.main.{name}")
        copied[name] = con.execute(f"SELECT count(*) FROM main.{name}").fetchone()[0]
    con.execute("DETACH full_db")
    con.close()
    return copied


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default="data/transit.duckdb")
    parser.add_argument("--out", default="data/results.duckdb")
    args = parser.parse_args()
    for name, rows in export(args.db, args.out).items():
        print(f"{name}: {rows:,} rows")
    print(f"{args.out}: {Path(args.out).stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
