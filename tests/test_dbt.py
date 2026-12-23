"""Runs `dbt build` on a tiny database with hand-made stops and checks the models.

Each route is one scenario. Monday 2 Nov 2026 is after the DST change: New York = UTC - 5 h,
so 12:00 UTC = 07:00 local (AM peak).
"""

import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pytest

DBT_DIR = Path(__file__).resolve().parent.parent / "dbt"
MONDAY = "2026-11-02"


def stop(con, route, trip, scheduled, delay=None, status="observed", service_date=MONDAY,
         departure_delay="same", pickup_type=None):
    """One stop of a trip; route Rn stops at stop Sn. Trip ids are unique per route, as in GTFS.
    Departure is scheduled at the arrival time and late by `delay` unless given."""
    scheduled = datetime.fromisoformat(scheduled)
    departure_delay = delay if departure_delay == "same" else departure_delay
    actual = scheduled + timedelta(seconds=delay) if delay is not None else None
    departure = scheduled + timedelta(seconds=departure_delay) if departure_delay is not None else None
    con.execute("INSERT INTO stop_delays VALUES ('a', ?, ?, NULL, ?, 0, 1, ?, ?, 'v1', ?, ?, ?, ?, NULL, 1, ?, ?, ?, ?)",
                [service_date, f"{route}{trip}", route, f"S{route[1:]}", f"S{route[1:]}", scheduled, actual,
                 scheduled, departure, delay, departure_delay, pickup_type, status])


def make_db(path):
    con = duckdb.connect(str(path))
    con.execute("CREATE TABLE cities (city VARCHAR, timezone VARCHAR)")
    con.execute("INSERT INTO cities VALUES ('a', 'America/New_York')")
    con.execute("CREATE TABLE gtfs_routes (city VARCHAR, feed_version VARCHAR, route_id VARCHAR, "
                "route_short_name VARCHAR, route_long_name VARCHAR, route_type VARCHAR)")
    con.execute("INSERT INTO gtfs_routes SELECT 'a', 'v1', 'R' || i, i::VARCHAR, NULL, '3' FROM range(1, 7) t(i)")
    con.execute("CREATE TABLE gtfs_stops (city VARCHAR, feed_version VARCHAR, stop_id VARCHAR, "
                "stop_name VARCHAR, stop_lat DOUBLE, stop_lon DOUBLE)")
    con.execute("INSERT INTO gtfs_stops VALUES ('a', 'v1', 'S1', 'Stop One', 42.3, -71.0)")
    con.execute("CREATE TABLE stop_delays (city VARCHAR, service_date DATE, trip_id VARCHAR, start_time VARCHAR, "
                "route_id VARCHAR, direction_id INTEGER, stop_sequence INTEGER, stop_id VARCHAR, "
                "scheduled_stop_id VARCHAR, feed_version VARCHAR, scheduled_time TIMESTAMP, "
                "actual_time TIMESTAMP, scheduled_departure_time TIMESTAMP, actual_departure_time TIMESTAMP, "
                "last_seen_at TIMESTAMP, predictions BIGINT, delay_seconds INTEGER, departure_delay_seconds INTEGER, "
                "pickup_type VARCHAR, match_status VARCHAR)")

    # Rain 07:00-08:00 local on Monday; snow at 16:00; the other hours of the scenarios are dry.
    con.execute("CREATE TABLE weather_hourly (city VARCHAR, hour_start TIMESTAMP, temperature_c DOUBLE, "
                "precipitation_mm DOUBLE, snowfall_cm DOUBLE)")
    con.execute("INSERT INTO weather_hourly VALUES ('a', '2026-11-02 12:00', 5, 0.1, 0), "
                "('a', '2026-11-02 13:00', 5, 0, 0), ('a', '2026-11-02 21:00', 0, 0.3, 0.2), "
                "('a', '2026-11-03 03:00', 0, 0, 0), ('a', '2026-11-07 12:00', 5, 0, 0)")

    # R1: delays at the edges of the on-time window, plus one stop that was never observed.
    for i, delay in enumerate([-61, -60, 0, 300, 301]):
        stop(con, "R1", f"T{i}", "2026-11-02 12:30", delay)
    stop(con, "R1", "T9", "2026-11-02 12:30", status="no observed arrival")

    # R2: every 10 min, the second trip 5 min late, so trips 1 and 2 bunch.
    # Planned gaps 10, 10, 10 min: wait 300 s. Real gaps 15, 5, 10 min: wait 350 s.
    for i, delay in enumerate([0, 300, 0, 0]):
        stop(con, "R2", f"T{i}", f"2026-11-02 12:{i * 10:02d}", delay)

    # R3: every 30 min. 2 min early = missed: wait 30 min for the next; 4 min late; 30 s early.
    for i, (time, delay) in enumerate([("12:00", -120), ("12:30", 240), ("13:00", -30)]):
        stop(con, "R3", f"T{i}", f"2026-11-02 {time}", delay)

    # R4: every 10 min, but the middle trip was never observed.
    stop(con, "R4", "T0", "2026-11-02 12:00", 0)
    stop(con, "R4", "T1", "2026-11-02 12:10", status="no observed arrival")
    stop(con, "R4", "T2", "2026-11-02 12:20", 0)

    # R5: periods. Saturday; Monday 16:30 local; Monday's service at 22:00 local (03:00 UTC next day).
    stop(con, "R5", "T0", "2026-11-07 12:30", 0, service_date="2026-11-07")
    stop(con, "R5", "T1", "2026-11-02 21:30", 0)
    stop(con, "R5", "T2", "2026-11-03 03:00", 0)

    # R6: not missed. Arrives 3 min early but departs on time; leaves 3 min early where no one boards.
    stop(con, "R6", "T0", "2026-11-02 12:00", -180, departure_delay=0)
    stop(con, "R6", "T1", "2026-11-02 12:30", -180, pickup_type="1")
    con.close()


def dbt(db, tmp_path, command, *extra):
    # A separate process: dbt-duckdb keeps the file open until its process ends.
    executable = shutil.which("dbt", path=str(Path(sys.executable).parent))
    return subprocess.run([executable, command, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
                           "--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs"),
                           *extra], capture_output=True, text=True,
                          env={**os.environ, "TRANSIT_DUCKDB_PATH": str(db)})


def build(db, tmp_path, *extra):
    """dbt build = models and every data test; must pass on the clean data."""
    result = dbt(db, tmp_path, "build", *extra)
    assert result.returncode == 0, result.stdout


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp("dbt")
    path = tmp_path / "test.duckdb"
    make_db(path)
    build(path, tmp_path)
    return path


def query(db, sql):
    con = duckdb.connect(str(db), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_punctuality_shares_and_local_hour(db):
    assert query(db, "SELECT route_name, mode, stop_events, on_time_share, early_share, late_share, "
                     "median_delay_seconds FROM mart_route_punctuality_daily WHERE route_id = 'R1'") == [
        ("1", "bus", 5, 0.6, 0.2, 0.2, 0.0)]
    assert query(db, "SELECT delay_seconds, punctuality, severity FROM int_stop_events "
                     "WHERE route_id = 'R1' ORDER BY 1") == [
        (-61, "early", "early (missed)"), (-60, "on time", "not noticed"), (0, "on time", "not noticed"),
        (300, "on time", "noticed"), (301, "late", "disruptive")]
    # Weekday and hour are local (Monday, 07:00), not UTC (12:00).
    assert query(db, "SELECT service_weekday, scheduled_local_hour, stop_events FROM mart_delay_by_hour "
                     "WHERE route_id = 'R1'") == [(1, 7, 5)]
    assert query(db, "SELECT stop_name, stop_events FROM mart_stop_delays WHERE stop_id = 'S1'") == [("Stop One", 5)]


def test_periods_are_local(db):
    assert query(db, "SELECT service_date::VARCHAR, scheduled_local_hour, period FROM int_scheduled_stops "
                     "WHERE route_id = 'R5' ORDER BY scheduled_time") == [
        ("2026-11-02", 16, "weekday PM peak"), ("2026-11-02", 22, "weekday off-peak"),
        ("2026-11-07", 7, "weekend")]


def test_excess_wait_from_bunched_trips(db):
    assert query(db, "SELECT scheduled_wait_seconds, actual_wait_seconds, excess_wait_seconds "
                     "FROM int_wait_windows WHERE route_id = 'R2'") == [(300.0, 350.0, 50.0)]
    assert query(db, "SELECT is_frequent, median_scheduled_headway_minutes, excess_wait_minutes, wait_windows "
                     "FROM mart_route_passenger_impact WHERE route_id = 'R2'") == [(True, 10.0, 50 / 60, 1)]


def test_window_with_unobserved_trip_has_no_excess_wait(db):
    assert query(db, "SELECT excess_wait_minutes, wait_windows, wait_windows_excluded "
                     "FROM mart_route_passenger_impact WHERE route_id = 'R4'") == [(None, 0, 1)]


def test_lost_minutes_early_means_waiting_for_the_next_trip(db):
    assert query(db, "SELECT delay_seconds, severity, lost_minutes FROM int_stop_events "
                     "WHERE route_id = 'R3' ORDER BY scheduled_time") == [
        (-120, "early (missed)", 30.0), (240, "noticed", 4.0), (-30, "not noticed", 0.0)]
    [(frequent, mean_lost, per_day)] = query(db, "SELECT is_frequent, mean_lost_minutes, lost_minutes_per_day "
                                                 "FROM mart_route_passenger_impact WHERE route_id = 'R3'")
    assert (frequent, per_day) == (False, 34.0)
    assert mean_lost == pytest.approx(34 / 3)


def test_early_arrival_is_not_missed_if_it_departs_on_time_or_no_one_boards(db):
    assert query(db, "SELECT delay_seconds, missed, severity, lost_minutes FROM int_stop_events "
                     "WHERE route_id = 'R6' ORDER BY scheduled_time") == [
        (-180, False, "not noticed", 0.0), (-180, False, "not noticed", 0.0)]


def test_arrivals_get_the_weather_of_their_scheduled_hour(db):
    assert query(db, "SELECT period, weather, weather_hours, stop_events FROM mart_weather_delay ORDER BY 1, 2") == [
        ("weekday AM peak", "dry", 1, 1), ("weekday AM peak", "rain", 1, 15),
        ("weekday PM peak", "snow", 1, 1), ("weekday off-peak", "dry", 1, 1), ("weekend", "dry", 1, 1)]


def test_buffer_time(db):
    # Delays -61, -60, 0, 300, 301 s: 95th percentile 300.8 s, median 0 s.
    [(buffer,)] = query(db, "SELECT buffer_minutes FROM mart_route_passenger_impact WHERE route_id = 'R1'")
    assert buffer == pytest.approx(300.8 / 60)


def test_on_time_window_is_configurable(tmp_path):
    path = tmp_path / "test.duckdb"
    make_db(path)
    build(path, tmp_path, "--vars", "{on_time_late_seconds: 301}")
    assert query(path, "SELECT on_time_share, late_share FROM mart_route_punctuality_daily "
                       "WHERE route_id = 'R1'") == [(0.8, 0.0)]


def test_data_tests_catch_planted_faults(tmp_path):
    path = tmp_path / "bad.duckdb"
    make_db(path)
    con = duckdb.connect(str(path))
    stop(con, "R2", "T0", "2026-11-02 12:00", 0)  # duplicate key
    stop(con, "R2", "T8", "2026-11-02 13:00", 0, status="teleported")  # unknown status
    stop(con, "R2", "T9", "2026-11-02 14:00", 25 * 3600)  # 25 h late: wrong service date
    con.execute("UPDATE stop_delays SET city = 'b' WHERE trip_id = 'R3T0'")  # city not in cities
    con.close()

    # Build the models first, so every test runs (dbt build would skip what follows a failed test).
    assert dbt(path, tmp_path, "run").returncode == 0
    result = dbt(path, tmp_path, "test")
    failed = set(re.findall(r"\bFAIL \d+ (\S+)", result.stdout))
    assert result.returncode != 0
    for name in ["source_unique_combination_transit_stop_delays_",
                 "source_accepted_values_transit_stop_delays_match_status__",
                 "assert_delays_under_12_hours",
                 "source_relationships_transit_stop_delays_city__"]:
        assert any(f.startswith(name) for f in failed), (name, sorted(failed))


def test_match_status_and_mode_marts(db):
    assert query(db, "SELECT match_status, sum(stops) FROM mart_match_status_daily GROUP BY 1 ORDER BY 1") == [
        ("no observed arrival", 2), ("observed", 19)]
    # Left early: R1 at -61 s and R3 at -120 s; R6 waits or does not board.
    assert query(db, "SELECT mode, stop_events, round(left_early_share * stop_events) FROM mart_mode_punctuality") == [
        ("bus", 19, 2)]
