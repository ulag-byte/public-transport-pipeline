"""Runs `dbt build` on a tiny database with hand-picked delays and checks the marts."""

import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

DBT_DIR = Path(__file__).resolve().parent.parent / "dbt"

# Delays at the edges of the on-time window (1 min early to 5 min late).
DELAYS = [-61, -60, 0, 300, 301]


@pytest.fixture
def db(tmp_path, monkeypatch):
    path = tmp_path / "test.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE TABLE cities (city VARCHAR, timezone VARCHAR)")
    con.execute("INSERT INTO cities VALUES ('a', 'America/New_York')")
    con.execute("CREATE TABLE gtfs_routes (city VARCHAR, feed_version VARCHAR, route_id VARCHAR, "
                "route_short_name VARCHAR, route_long_name VARCHAR, route_type VARCHAR)")
    con.execute("INSERT INTO gtfs_routes VALUES ('a', 'v1', 'R1', '1', 'Route One', '3')")
    con.execute("CREATE TABLE gtfs_stops (city VARCHAR, feed_version VARCHAR, stop_id VARCHAR, "
                "stop_name VARCHAR, stop_lat DOUBLE, stop_lon DOUBLE)")
    con.execute("INSERT INTO gtfs_stops VALUES ('a', 'v1', 'S1', 'Stop One', 42.3, -71.0)")
    con.execute("CREATE TABLE stop_delays (city VARCHAR, service_date DATE, trip_id VARCHAR, start_time VARCHAR, "
                "route_id VARCHAR, direction_id INTEGER, stop_sequence INTEGER, stop_id VARCHAR, "
                "scheduled_stop_id VARCHAR, feed_version VARCHAR, scheduled_time TIMESTAMP, "
                "actual_time TIMESTAMP, last_seen_at TIMESTAMP, predictions BIGINT, delay_seconds INTEGER, "
                "match_status VARCHAR)")
    # Monday 2 Nov 2026, scheduled 12:30 UTC = 07:30 in New York (EST, after the DST change).
    for i, delay in enumerate(DELAYS):
        con.execute("INSERT INTO stop_delays VALUES ('a', '2026-11-02', ?, NULL, 'R1', 0, 1, 'S1', 'S1', 'v1', "
                    "TIMESTAMP '2026-11-02 12:30:00', TIMESTAMP '2026-11-02 12:30:00' + to_seconds(?), "
                    "NULL, 3, ?, 'observed')", [f"T{i}", delay, delay])
    # Not observed: must not count.
    con.execute("INSERT INTO stop_delays VALUES ('a', '2026-11-02', 'T9', NULL, 'R1', 0, 1, 'S1', 'S1', 'v1', "
                "TIMESTAMP '2026-11-02 12:30:00', NULL, NULL, 1, NULL, 'no observed arrival')")
    con.close()
    monkeypatch.setenv("TRANSIT_DUCKDB_PATH", str(path))
    return path


def build(tmp_path, *extra):
    # A separate process: dbt-duckdb keeps the file open until its process ends.
    dbt = shutil.which("dbt", path=str(Path(sys.executable).parent))
    result = subprocess.run([dbt, "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
                             "--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs"),
                             *extra], capture_output=True, text=True)
    assert result.returncode == 0, result.stdout


def query(db, sql):
    con = duckdb.connect(str(db), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_punctuality_shares_and_local_hour(db, tmp_path):
    build(tmp_path)
    assert query(db, "SELECT route_name, mode, stop_events, on_time_share, early_share, late_share, "
                     "median_delay_seconds FROM mart_route_punctuality_daily") == [
        ("1", "bus", 5, 0.6, 0.2, 0.2, 0.0)]
    assert query(db, "SELECT delay_seconds, punctuality FROM int_stop_events ORDER BY 1") == [
        (-61, "early"), (-60, "on time"), (0, "on time"), (300, "on time"), (301, "late")]
    # Weekday and hour are local (Monday, 07:00), not UTC (12:00).
    assert query(db, "SELECT service_weekday, scheduled_local_hour, stop_events FROM mart_delay_by_hour") == [
        (1, 7, 5)]
    assert query(db, "SELECT stop_name, stop_events FROM mart_stop_delays") == [("Stop One", 5)]


def test_on_time_window_is_configurable(db, tmp_path):
    build(tmp_path, "--vars", "{on_time_late_seconds: 301}")
    assert query(db, "SELECT on_time_share, late_share FROM mart_route_punctuality_daily") == [(0.8, 0.0)]
