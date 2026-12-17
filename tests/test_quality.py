"""Data quality checks on hand-made data: clean data passes, each injected fault is caught."""

from datetime import date, datetime, timedelta, timezone

import duckdb
import pytest
import yaml

from quality.checks import collection_row
from quality.run_quality import CONFIG, report, run_checks, save_results, validate_all

DAY = date(2026, 11, 2)
START = datetime(2026, 11, 2, 12, 0)
FEEDS = ["vehicle_positions", "trip_updates"]
FAULTS = {
    "gap": "archive coverage",
    "stale": "feed freshness (trip_updates)",
    "jump": "impossible speed",
    "outside": "position outside area",
    "unknown trip": "trips not in timetable",
}


@pytest.fixture(scope="module")
def config():
    with open(CONFIG, encoding="utf-8") as f:
        return yaml.safe_load(f)


def make_data(tmp_path, fault=None):
    """Parquet input for one day of city 'a' plus timetable tables, with at most one fault."""
    con = duckdb.connect(":memory:")
    # Timetable stops spanning about 42.2-42.5 N, 71.2-70.9 W.
    con.execute("CREATE TABLE gtfs_stops AS SELECT 'a' AS city, * FROM (VALUES (42.2, -71.2), (42.5, -70.9)) "
                "t(stop_lat, stop_lon)")

    vehicles = []  # (fetched_at, vehicle, lat, lon)
    for i in range(20):  # v1 moves 200 m every 30 s (24 km/h)
        vehicles.append((START + timedelta(seconds=30 * i), "v1", 42.30 + 0.0018 * i, -71.0))
    if fault == "jump":  # 30 km in 30 s
        vehicles += [(START, "v2", 42.21, -71.0), (START + timedelta(seconds=30), "v2", 42.48, -71.0)]
    if fault == "outside":
        vehicles.append((START, "v3", 0.0, 0.0))
    con.execute("CREATE TABLE vehicle_positions (city VARCHAR, fetched_at TIMESTAMP, feed_timestamp TIMESTAMP, "
                "entity_id VARCHAR, vehicle_id VARCHAR, latitude DOUBLE, longitude DOUBLE, vehicle_timestamp TIMESTAMP)")
    for fetched, vehicle, lat, lon in vehicles:
        con.execute("INSERT INTO vehicle_positions VALUES ('a', ?, ?, ?, ?, ?, ?, ?)",
                    [fetched, fetched - timedelta(seconds=10), vehicle, vehicle, lat, lon, fetched - timedelta(seconds=5)])

    con.execute("CREATE TABLE trip_update_stop_times (city VARCHAR, fetched_at TIMESTAMP, feed_timestamp TIMESTAMP)")
    for i in range(20):
        fetched = START + timedelta(seconds=30 * i)
        age = 600 if fault == "stale" and i == 5 else 10  # one feed 10 min old
        con.execute("INSERT INTO trip_update_stop_times VALUES ('a', ?, ?)", [fetched, fetched - timedelta(seconds=age)])

    for table in ["vehicle_positions", "trip_update_stop_times"]:
        folder = tmp_path / table / "city=a" / f"date={DAY}"
        folder.mkdir(parents=True)
        con.execute(f"COPY {table} TO '{(folder / 'part.parquet').as_posix()}' (FORMAT parquet)")
        con.execute(f"DROP TABLE {table}")

    # 100 known trips and one added trip (never counted); the fault adds 5 unknown trips.
    con.execute("CREATE TABLE stop_delays (city VARCHAR, service_date DATE, trip_id VARCHAR, start_time VARCHAR, "
                "match_status VARCHAR)")
    con.execute("INSERT INTO stop_delays SELECT 'a', ?, 'T' || i, NULL, 'observed' FROM range(100) t(i)", [DAY])
    con.execute("INSERT INTO stop_delays VALUES ('a', ?, 'X1', NULL, 'added trip')", [DAY])
    if fault == "unknown trip":
        con.execute("INSERT INTO stop_delays SELECT 'a', ?, 'U' || i, NULL, 'trip not in timetable' "
                    "FROM range(5) t(i)", [DAY])

    def list_fetch_times(city, feed, day):
        """A file every 30 s all day; the fault drops one hour of trip updates."""
        times = [datetime(2026, 11, 2, tzinfo=timezone.utc) + timedelta(seconds=15 + 30 * i) for i in range(2880)]
        if fault == "gap" and feed == "trip_updates":
            times = times[:1000] + times[1120:]
        return times

    return con, list_fetch_times


def run(tmp_path, config, fault=None):
    con, lister = make_data(tmp_path, fault)
    summaries, skipped = run_checks(con, "a", DAY, DAY, config, [tmp_path], lister, FEEDS,
                                    ["collection", "freshness", "speed", "area", "timetable"])
    assert skipped == []
    return con, validate_all(summaries, config)


def test_clean_data_passes_every_check(tmp_path, config):
    _, results = run(tmp_path, config)
    assert sorted(results["check_name"]) == sorted(
        ["archive coverage"] * 2 + ["feed freshness (trip_updates)", "feed freshness (vehicle_positions)",
                                    "impossible speed", "position outside area", "trips not in timetable"])
    assert results["success"].all(), results[["check_name", "observed_value", "details"]]


@pytest.mark.parametrize("fault", FAULTS)
def test_each_injected_fault_fails_only_its_check(tmp_path, config, fault):
    _, results = run(tmp_path, config, fault)
    failed = results[~results["success"]]
    assert list(failed["check_name"]) == [FAULTS[fault]], failed[["check_name", "observed_value", "details"]]


def test_observed_values_of_the_faults(tmp_path, config):
    _, results = run(tmp_path / "jump", config, "jump")
    speed = results[results["check_name"] == "impossible speed"].iloc[0]
    assert (speed["unexpected_count"], speed["total_count"]) == (1, 20)  # 19 moves of v1 + the jump
    _, results = run(tmp_path / "unknown", config, "unknown trip")
    trips = results[results["check_name"] == "trips not in timetable"].iloc[0]
    assert (trips["unexpected_count"], trips["total_count"]) == (5, 105)  # the added trip is not counted


def test_collection_coverage_counts_missing_time():
    day_start = datetime(2026, 11, 2, tzinfo=timezone.utc)
    times = [day_start + timedelta(seconds=15 + 30 * i) for i in range(2880)]
    # 10 min missing: the gap is 630 s instead of 30 s.
    gappy = times[:100] + times[120:]
    city, day, coverage, gaps, files, details = collection_row("a", "vehicle_positions", DAY, gappy, 90)
    assert coverage == pytest.approx(1 - 600 / 86400)
    assert (gaps, files) == (1, 2860)
    assert "longest gap 10.5 min from 00:49 UTC" in details
    assert collection_row("a", "vehicle_positions", DAY, times, 90)[2] == 1.0


def test_results_are_stored_and_reported(tmp_path, config):
    con, results = run(tmp_path, config, "outside")
    run_at = datetime(2026, 12, 16, 18, 0)
    save_results(con, results, "run1", run_at)
    save_results(con, results, "run2", run_at)  # every run is kept
    assert con.execute("SELECT count(DISTINCT run_id), count(*) FILTER (NOT success) FROM quality_results").fetchone() \
        == (2, 2)
    text = report(results, "run1", run_at, DAY, DAY, [])
    assert "## Failed (1)" in text and "position outside area" in text and "e.g. 0.0, 0.0" in text
