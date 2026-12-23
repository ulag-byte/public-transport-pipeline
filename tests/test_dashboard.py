from datetime import date, datetime, time

import duckdb
import pytest
from streamlit.testing.v1 import AppTest

from dashboard import data

TZ = "America/New_York"  # 2 Nov 2026: UTC-5, so 08:15 local = 13:15 UTC
AT = datetime(2026, 11, 2, 13, 15)


@pytest.fixture(scope="module")
def setup(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("dash")
    db = tmp / "transit.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE TABLE cities AS SELECT 'a' AS city, ? AS timezone", [TZ])
    con.execute("""CREATE TABLE gtfs_version_validity AS SELECT 'a' AS city, 'v1' AS feed_version, 'k' AS source_key,
                   'capture' AS kind, DATE '2026-01-01' AS valid_from, NULL::DATE AS valid_to""")
    # trip T1: stop 2 scheduled 08:12 local = 29520 s after the service day start
    con.execute("""CREATE TABLE gtfs_stop_times AS SELECT * FROM (VALUES
                   ('a', 'v1', 'T1', 1, 'S1', 28800, 28800), ('a', 'v1', 'T1', 2, 'S2', 29520, 29520))
                   t(city, feed_version, trip_id, stop_sequence, stop_id, arrival_seconds, departure_seconds)""")
    con.execute("CREATE TABLE gtfs_routes AS SELECT 'a' city, 'v1' feed_version, 'R1' route_id, '42' route_short_name, NULL::VARCHAR route_long_name")
    con.execute("CREATE TABLE gtfs_stops AS SELECT 'a' city, 'v1' feed_version, 'S2' stop_id, 'Main St' stop_name")
    con.execute("""CREATE TABLE mart_route_punctuality_daily AS SELECT * FROM (VALUES
                   ('a', DATE '2026-11-02', 'R1', '42', 'bus', 400, 0.25, 0.05, 0.70, 400.0, 360.0),
                   ('a', DATE '2026-11-02', 'R2', '7', 'bus', 300, 0.90, 0.05, 0.05, 30.0, 20.0))
                   t(city, service_date, route_id, route_name, mode, stop_events, on_time_share, early_share,
                     late_share, mean_delay_seconds, median_delay_seconds)""")
    con.execute("""CREATE TABLE mart_delay_by_hour AS SELECT 'a' city, 'R1' route_id, '42' route_name, 'bus' AS mode,
                   1 service_weekday, 8 scheduled_local_hour, 1 service_dates, 100 stop_events, 0.3 on_time_share,
                   0.1 early_share, 0.6 late_share, 240.0 mean_delay_seconds, 200.0 median_delay_seconds""")
    con.execute("""CREATE TABLE mart_route_passenger_impact AS SELECT 'a' city, 'R1' route_id, '42' route_name,
                   'bus' AS mode, 'weekday AM peak' period, 1 service_dates, 100 stop_events,
                   10.0 median_scheduled_headway_minutes, true is_frequent, 0.3 on_time_share,
                   2.5 excess_wait_minutes, 20 wait_windows, 0 wait_windows_excluded, 4.0 mean_lost_minutes,
                   400.0 lost_minutes_per_day, 9.0 buffer_minutes, 0.1 early_missed_share,
                   0.2 not_noticed_share, 0.3 noticed_share, 0.2 disruptive_share, 0.2 severe_share""")
    # rain is 60 s worse in both periods, but falls mostly in the peak, where delays are longer anyway
    con.execute("""CREATE TABLE mart_weather_delay AS SELECT * FROM (VALUES
                   ('a', 'bus', 'weekday AM peak', 'dry', 5, 3, 100, 0.6, 0.1, 0.3, 300.0, 200.0),
                   ('a', 'bus', 'weekday AM peak', 'rain', 9, 3, 300, 0.5, 0.1, 0.4, 360.0, 260.0),
                   ('a', 'bus', 'weekend', 'dry', 20, 2, 300, 0.8, 0.1, 0.1, 60.0, 30.0),
                   ('a', 'bus', 'weekend', 'rain', 2, 1, 20, 0.7, 0.1, 0.2, 120.0, 90.0))
                   t(city, mode, period, weather, weather_hours, service_dates, stop_events, on_time_share,
                     early_share, late_share, mean_delay_seconds, median_delay_seconds)""")
    con.execute("""CREATE TABLE quality_results AS SELECT * FROM (VALUES
                   ('r1', TIMESTAMP '2026-12-01 10:00', 'a', 'collection', 'archive coverage', DATE '2026-11-02',
                    false, 0.5, 0.99, 1, 1440, 'x', 'vehicle_positions: 1440 files'),
                   ('r1', TIMESTAMP '2026-12-01 10:00', 'a', 'decoding', 'impossible speed', DATE '2026-11-02',
                    true, 0.0, 0.001, 0, 10, 'x', 'fastest move 40 km/h'))
                   t(run_id, run_at, city, stage, check_name, day, success, observed_value, threshold,
                     unexpected_count, total_count, expectation, details)""")

    parquet = tmp / "parquet"
    for table in ["vehicle_positions", "trip_update_stop_times"]:
        (parquet / table / "city=a" / "date=2026-11-02").mkdir(parents=True)
    # V1 on trip T1, reported 20 s ago; V2 reported 3 minutes ago (not reporting any more)
    con.execute(f"""COPY (SELECT * FROM (VALUES
        ('a', TIMESTAMPTZ '2026-11-02 13:15:00+00', 'e1', 'V1', '101', 'T1', 'R1', '20261102', 42.36, -71.06,
         TIMESTAMPTZ '2026-11-02 13:14:40+00'),
        ('a', TIMESTAMPTZ '2026-11-02 13:15:00+00', 'e2', 'V2', '102', 'T9', 'R1', '20261102', 42.37, -71.07,
         TIMESTAMPTZ '2026-11-02 13:12:00+00'))
        t(city, fetched_at, entity_id, vehicle_id, vehicle_label, trip_id, route_id, start_date, latitude, longitude,
          vehicle_timestamp))
        TO '{(parquet / 'vehicle_positions/city=a/date=2026-11-02/p.parquet').as_posix()}'""")
    # newest feed: stop 2 predicted 13:15 UTC (scheduled 13:12) -> 3 min late; an older feed still lists stop 1
    con.execute(f"""COPY (SELECT * FROM (VALUES
        ('a', TIMESTAMPTZ '2026-11-02 13:14:30+00', 'T1', '20261102', 1, 'S1', TIMESTAMPTZ '2026-11-02 13:00:00+00', NULL::TIMESTAMPTZ),
        ('a', TIMESTAMPTZ '2026-11-02 13:15:00+00', 'T1', '20261102', 2, 'S2', TIMESTAMPTZ '2026-11-02 13:15:00+00', NULL::TIMESTAMPTZ))
        t(city, fetched_at, trip_id, start_date, stop_sequence, stop_id, arrival_time, departure_time))
        TO '{(parquet / 'trip_update_stop_times/city=a/date=2026-11-02/p.parquet').as_posix()}'""")
    con.close()
    return db, parquet


def test_vehicle_delay_is_measured_at_its_next_stop(setup):
    db, parquet = setup
    vehicles = data.vehicles_at(parquet, db, "a", TZ, AT)
    assert list(vehicles["vehicle"]) == ["V1"]  # V2's position is older than 2 minutes
    v = vehicles.iloc[0]
    assert (v["next_stop_name"], v["route_name"], v["delay_seconds"], v["band"]) == ("Main St", "42", 180, "noticed")


def test_day_frames_match_the_single_moment_map(setup):
    db, parquet = setup
    frames, start = data.day_frames(parquet, db, "a", TZ, date(2026, 11, 2))
    assert start == datetime(2026, 11, 2, 5, 0)  # local midnight in UTC
    # V1 reported at 13:14:40: shown at 13:15 and 13:16, gone once its position is over 2 min old
    assert list(frames["frame"]) == [495, 496] and set(frames["vehicle"]) == {"V1"}
    assert list(frames["delay_seconds"]) == [180, 180]
    one = data.vehicles_at(parquet, db, "a", TZ, start + (AT - start))
    assert one.iloc[0]["delay_seconds"] == frames.iloc[0]["delay_seconds"]


def test_delay_bands_and_text():
    assert [data.band(s) for s in (-61, -60, 60, 61, 300, 301, 600, 601)] == [
        "early (missed)", "not noticed", "not noticed", "noticed", "noticed", "disruptive", "disruptive", "severe"]
    assert (data.format_delay(-74), data.format_delay(180), data.format_delay(float("nan"))) == (
        "-1 min 14 s", "+3 min 00 s", "–")


def test_local_time_is_converted_to_utc():
    assert data.local_to_utc(date(2026, 11, 2), time(8, 15), TZ) == AT
    assert data.local_to_utc(date(2026, 10, 30), time(8, 15), TZ) == datetime(2026, 10, 30, 12, 15)  # summer time


@pytest.fixture()
def env(setup, monkeypatch):
    db, parquet = setup
    monkeypatch.setenv("RESULTS_DB", str(db))
    monkeypatch.setenv("TIMETABLE_DB", str(db))
    monkeypatch.setenv("MAP_SOURCES", str(parquet))


def run(page):
    app = AppTest.from_file(f"../dashboard/{page}", default_timeout=60).run()
    assert not app.exception, app.exception
    return app


def test_map_page(env):
    app = run("page_map.py")
    assert app.sidebar.selectbox[0].options == ["A"]  # cities come from the cities table only
    assert "2 vehicle positions over 1440 minutes" in app.markdown[-1].value


def test_punctuality_page_ranks_least_punctual_first(env):
    table = run("page_punctuality.py").dataframe[0].value
    assert list(table["Route"]) == ["42", "7"]


def test_impact_page(env):
    app = run("page_impact.py")
    assert app.radio[0].value == "weekday AM peak"
    table = app.dataframe[0].value
    assert table.iloc[0]["Lost per day (min)"] == 400


def test_weather_effect_compares_within_periods(env, setup):
    table = data.query(str(setup[0]), "SELECT * FROM mart_weather_delay")
    [effect] = data.weather_effect(table).to_dict("records")
    assert (effect["mode"], effect["weather"], effect["hours"]) == ("bus", "rain", 11)
    assert effect["extra_delay_seconds"] == pytest.approx(60)  # not 120+, as a plain average would say
    assert effect["on_time_change"] == pytest.approx(-0.1)
    assert data.weather_effect(table[table["weather"] == "dry"]).empty  # only dry hours: nothing to compare
    app = run("page_weather.py")
    assert app.dataframe[0].value.iloc[0]["Extra delay (min)"] == pytest.approx(1)


def test_quality_page_counts_failures(env):
    app = run("page_quality.py")
    assert [m.value for m in app.metric] == ["1", "2", "1"]
