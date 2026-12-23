from datetime import datetime

import duckdb

from ingestion import load_weather as w

HOURLY = {"time": ["2026-11-02T08:00", "2026-11-02T09:00", "2026-11-02T10:00"],
          "temperature_2m": [5.0, 6.0, 7.0], "precipitation": [1.2, 0.0, 3.0], "snowfall": [0.0, 0.0, 0.0]}


def test_rain_belongs_to_the_hour_before_the_time_stamp_and_forecasts_are_skipped():
    rows = w.weather_rows("a", HOURLY, now=datetime(2026, 11, 2, 9, 30))
    assert rows == [("a", datetime(2026, 11, 2, 7), 5.0, 1.2, 0.0), ("a", datetime(2026, 11, 2, 8), 6.0, 0.0, 0.0)]


def test_rerun_replaces_the_same_hours():
    con = duckdb.connect()
    rows = w.weather_rows("a", HOURLY, now=datetime(2026, 11, 3))
    w.save(con, rows)
    w.save(con, [(*rows[0][:3], 9.9, 0.0)])
    assert con.execute("SELECT count(*), max(precipitation_mm) FROM weather_hourly").fetchone() == (3, 9.9)


def test_centre_is_the_median_stop_of_the_newest_timetable():
    con = duckdb.connect()
    con.execute("""CREATE TABLE gtfs_stops AS SELECT * FROM (VALUES ('a', 'v1', 10.0, 10.0), ('a', 'v2', 42.0, -71.0),
                   ('a', 'v2', 42.5, -71.5), ('a', 'v2', 60.0, 0.0), ('b', 'v3', 1.0, 1.0))
                   t(city, feed_version, stop_lat, stop_lon)""")
    assert w.city_centre(con, "a") == (42.5, -71.0)
