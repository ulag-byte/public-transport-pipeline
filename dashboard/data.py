"""Data access for the dashboard: read-only DuckDB connections and the queries.

Sources (environment variables, defaults in brackets):
  RESULTS_DB    marts and quality results [data/results.duckdb, else data/transit.duckdb]
  TIMETABLE_DB  timetables for the vehicle map [data/transit.duckdb]
  MAP_SOURCES   Parquet folders for the vehicle map [data/parquet;data/stream]
All times are stored in UTC; pages convert to the city's local time (design rule 3).
"""
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parent.parent
PERIODS = ["weekday AM peak", "weekday PM peak", "weekday off-peak", "weekend"]  # dbt/macros/period.sql
POSITION_MAX_AGE = timedelta(minutes=2)  # an older position means the vehicle is not reporting

# Delay bands from the dbt vars, so the map uses the same limits as the marts.
_VARS = yaml.safe_load((ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8"))["vars"]
BANDS = ["early (missed)", "not noticed", "noticed", "disruptive", "severe"]
BAND_COLORS = {"early (missed)": "#257de0", "not noticed": "#9c9c9c", "noticed": "#f2a600",
               "disruptive": "#ec4647", "severe": "#9b2c5c"}  # checked for colour-blind readers


def band(delay_seconds):
    if delay_seconds is None:
        return None
    if delay_seconds < -_VARS["noticed_seconds"]:
        return "early (missed)"
    if delay_seconds <= _VARS["noticed_seconds"]:
        return "not noticed"
    if delay_seconds <= _VARS["disruptive_seconds"]:
        return "noticed"
    if delay_seconds <= _VARS["severe_seconds"]:
        return "disruptive"
    return "severe"


def format_delay(seconds):
    """-74 -> '-1 min 14 s'; missing -> '–'."""
    if seconds is None or seconds != seconds:  # NaN != NaN
        return "–"
    s = int(round(seconds))
    return f"{'+' if s >= 0 else '-'}{abs(s) // 60} min {abs(s) % 60:02d} s"


def results_db():
    path = os.environ.get("RESULTS_DB")
    if path:
        return Path(path)
    results = ROOT / "data" / "results.duckdb"
    return results if results.exists() else ROOT / "data" / "transit.duckdb"


def timetable_db():
    return Path(os.environ.get("TIMETABLE_DB", ROOT / "data" / "transit.duckdb"))


def map_sources():
    """Parquet folders that exist, e.g. {"parquet": Path(...)}."""
    raw = os.environ.get("MAP_SOURCES", f"{ROOT / 'data' / 'parquet'};{ROOT / 'data' / 'stream'}")
    folders = [Path(p) for p in raw.split(";") if p]
    return {f.name: f for f in folders if (f / "vehicle_positions").exists()}


def connect(db):
    con = duckdb.connect(str(db), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    return con


def query(db, sql, params=None):
    con = connect(db)
    try:
        return con.execute(sql, params or []).df()
    finally:
        con.close()


def cities(db):
    return query(db, "SELECT city, timezone FROM cities ORDER BY city")


def to_local(series, timezone):
    """Naive UTC timestamps -> the city's local time."""
    return series.dt.tz_localize("UTC").dt.tz_convert(timezone)


def available_days(folder, city):
    days = sorted(p.name.removeprefix("date=") for p in (folder / "vehicle_positions" / f"city={city}").glob("date=*"))
    return [date.fromisoformat(d) for d in days]


def _parquet(folder, table, city, days):
    files = [str(f) for d in sorted(set(days))
             for f in (folder / table / f"city={city}" / f"date={d:%Y-%m-%d}").glob("**/*.parquet")]
    return f"read_parquet({files!r}, hive_partitioning = true, union_by_name = true)" if files else None


VEHICLES_SQL = """
WITH positions AS (       -- each vehicle's newest report up to the chosen moment
    SELECT * FROM {positions}
    WHERE city = $city AND fetched_at <= $at
      AND coalesce(vehicle_timestamp, fetched_at) >= $at - INTERVAL {max_age} SECOND
    QUALIFY row_number() OVER (PARTITION BY coalesce(vehicle_id, entity_id)
                               ORDER BY fetched_at DESC, vehicle_timestamp DESC) = 1
),
latest_fetch AS (         -- the newest trip updates feed up to that moment
    SELECT max(fetched_at) AS fetched_at FROM {updates}
    WHERE city = $city AND fetched_at <= $at AND fetched_at >= $at - INTERVAL {max_age} SECOND
),
next_stop AS (            -- a passed stop leaves the feed, so the lowest sequence left is the next stop
    SELECT u.trip_id, u.start_date, u.stop_sequence, u.stop_id,
           coalesce(u.arrival_time, u.departure_time) AS predicted_time
    FROM {updates} u JOIN latest_fetch f ON u.fetched_at = f.fetched_at
    WHERE u.city = $city AND coalesce(u.arrival_time, u.departure_time) IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY u.trip_id, u.start_date ORDER BY u.stop_sequence) = 1
),
joined AS (
    SELECT p.*, n.stop_sequence AS next_stop_sequence, n.stop_id AS next_stop_id, n.predicted_time,
           CAST(strptime(p.start_date, '%Y%m%d') AS DATE) AS service_date
    FROM positions p
    LEFT JOIN next_stop n ON n.trip_id = p.trip_id AND n.start_date = p.start_date
),
versions AS (             -- the timetable valid on each service date (as in stop_delays.sql)
    SELECT d.service_date, v.feed_version
    FROM (SELECT DISTINCT service_date FROM joined WHERE service_date IS NOT NULL) d
    JOIN tt.gtfs_version_validity v
      ON v.city = $city AND v.valid_from <= d.service_date
     AND (v.valid_to IS NULL OR d.service_date <= v.valid_to)
    QUALIFY row_number() OVER (PARTITION BY d.service_date
                               ORDER BY v.kind = 'capture' DESC, v.valid_from DESC, v.source_key DESC) = 1
)
SELECT j.city, coalesce(j.vehicle_id, j.entity_id) AS vehicle, j.vehicle_label, j.route_id,
       coalesce(r.route_short_name, r.route_long_name, j.route_id) AS route_name, j.trip_id,
       j.latitude, j.longitude, CAST(coalesce(j.vehicle_timestamp, j.fetched_at) AS TIMESTAMP) AS reported_at,
       j.next_stop_id, s.stop_name AS next_stop_name, CAST(j.predicted_time AS TIMESTAMP) AS predicted_time,
       scheduled_time, epoch(j.predicted_time) - epoch(scheduled_time) AS delay_seconds
FROM joined j
LEFT JOIN versions v USING (service_date)
LEFT JOIN tt.gtfs_stop_times st
  ON st.city = j.city AND st.feed_version = v.feed_version
 AND st.trip_id = j.trip_id AND st.stop_sequence = j.next_stop_sequence
LEFT JOIN tt.gtfs_routes r ON r.city = j.city AND r.feed_version = v.feed_version AND r.route_id = j.route_id
LEFT JOIN tt.gtfs_stops s ON s.city = j.city AND s.feed_version = v.feed_version AND s.stop_id = j.next_stop_id,
LATERAL (SELECT timezone('UTC', timezone($timezone, j.service_date + INTERVAL 12 HOUR)) - INTERVAL 12 HOUR
                + to_seconds(coalesce(st.arrival_seconds, st.departure_seconds)) AS scheduled_time)
WHERE j.latitude IS NOT NULL AND j.longitude IS NOT NULL
"""


def vehicles_at(folder, timetable, city, timezone, at):
    """Every reporting vehicle at `at` (naive UTC) with its delay at its next stop.
    Delay = predicted arrival at the next stop minus its scheduled time."""
    # predictions start before midnight and trips run past it: read the day before as well
    days = [(at - POSITION_MAX_AGE).date(), at.date()]
    positions = _parquet(folder, "vehicle_positions", city, days)
    updates = _parquet(folder, "trip_update_stop_times", city, days)
    if positions is None or updates is None:
        return None
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"ATTACH '{Path(timetable).as_posix()}' AS tt (READ_ONLY)")
        df = con.execute(VEHICLES_SQL.format(positions=positions, updates=updates,
                                             max_age=int(POSITION_MAX_AGE.total_seconds())),
                         {"city": city, "timezone": timezone, "at": at}).df()
    finally:
        con.close()
    df["band"] = [band(d) if d == d else None for d in df["delay_seconds"]]  # NaN != NaN
    return df


def local_to_utc(day, clock, timezone):
    """A local date and time in the city -> naive UTC."""
    import pandas as pd
    return (pd.Timestamp(datetime.combine(day, clock)).tz_localize(timezone)
            .tz_convert("UTC").tz_localize(None).to_pydatetime())


FRAMES_SQL = """
WITH frames AS (          -- one frame per minute of the local day
    SELECT range AS frame, $start + range * INTERVAL 1 MINUTE AS at FROM range($frames)
),
positions AS (
    SELECT coalesce(vehicle_id, entity_id) AS vehicle, fetched_at, vehicle_label, trip_id, start_date, route_id,
           latitude, longitude, coalesce(vehicle_timestamp, fetched_at) AS reported_at
    FROM {positions}
    WHERE city = $city AND latitude IS NOT NULL AND longitude IS NOT NULL
      AND fetched_at BETWEEN $start - INTERVAL {max_age} SECOND AND $end
),
frame_vehicles AS (       -- each vehicle's newest report up to each frame (ASOF = latest row before)
    SELECT f.frame, f.at, p.*
    FROM frames f CROSS JOIN (SELECT DISTINCT vehicle FROM positions) v
    ASOF JOIN positions p ON p.vehicle = v.vehicle AND f.at >= p.fetched_at
    WHERE p.reported_at >= f.at - INTERVAL {max_age} SECOND
),
fetches AS (
    SELECT DISTINCT fetched_at FROM {updates}
    WHERE city = $city AND fetched_at BETWEEN $start - INTERVAL {max_age} SECOND AND $end
),
frame_fetch AS (          -- the newest trip updates feed up to each frame
    SELECT f.frame, x.fetched_at FROM frames f ASOF JOIN fetches x ON f.at >= x.fetched_at
    WHERE x.fetched_at >= f.at - INTERVAL {max_age} SECOND
),
next_stop AS (            -- per feed and trip: the lowest stop sequence left is the next stop
    SELECT fetched_at, trip_id, start_date,
           arg_min(stop_sequence, stop_sequence) AS stop_sequence,
           arg_min(stop_id, stop_sequence) AS stop_id,
           arg_min(coalesce(arrival_time, departure_time), stop_sequence) AS predicted_time
    FROM {updates}
    WHERE city = $city AND fetched_at IN (SELECT fetched_at FROM fetches)
      AND coalesce(arrival_time, departure_time) IS NOT NULL
    GROUP BY fetched_at, trip_id, start_date
),
joined AS (
    SELECT fv.*, n.stop_sequence AS next_stop_sequence, n.stop_id AS next_stop_id, n.predicted_time,
           CAST(strptime(fv.start_date, '%Y%m%d') AS DATE) AS service_date
    FROM frame_vehicles fv
    LEFT JOIN frame_fetch ff USING (frame)
    LEFT JOIN next_stop n ON n.fetched_at = ff.fetched_at AND n.trip_id = fv.trip_id AND n.start_date = fv.start_date
),
versions AS (
    SELECT d.service_date, v.feed_version
    FROM (SELECT DISTINCT service_date FROM joined WHERE service_date IS NOT NULL) d
    JOIN tt.gtfs_version_validity v
      ON v.city = $city AND v.valid_from <= d.service_date
     AND (v.valid_to IS NULL OR d.service_date <= v.valid_to)
    QUALIFY row_number() OVER (PARTITION BY d.service_date
                               ORDER BY v.kind = 'capture' DESC, v.valid_from DESC, v.source_key DESC) = 1
)
SELECT j.frame, j.vehicle, j.vehicle_label, coalesce(r.route_short_name, r.route_long_name, j.route_id) AS route_name,
       j.latitude, j.longitude, s.stop_name AS next_stop_name,
       epoch(j.predicted_time) - epoch(
           timezone('UTC', timezone($timezone, j.service_date + INTERVAL 12 HOUR)) - INTERVAL 12 HOUR
           + to_seconds(coalesce(st.arrival_seconds, st.departure_seconds))) AS delay_seconds
FROM joined j
LEFT JOIN versions v USING (service_date)
LEFT JOIN tt.gtfs_stop_times st
  ON st.city = $city AND st.feed_version = v.feed_version
 AND st.trip_id = j.trip_id AND st.stop_sequence = j.next_stop_sequence
LEFT JOIN tt.gtfs_routes r ON r.city = $city AND r.feed_version = v.feed_version AND r.route_id = j.route_id
LEFT JOIN tt.gtfs_stops s ON s.city = $city AND s.feed_version = v.feed_version AND s.stop_id = j.next_stop_id
ORDER BY j.frame, j.vehicle
"""


def day_frames(folder, timetable, city, timezone, day):
    """Every vehicle with its delay at its next stop, for each minute of a local day.
    Returns (frames, start): frame n is `start` + n minutes (naive UTC). Same rules as vehicles_at."""
    start = local_to_utc(day, datetime.min.time(), timezone)
    end = local_to_utc(day + timedelta(days=1), datetime.min.time(), timezone)  # 23 or 25 h on DST days
    count = int((end - start).total_seconds() // 60)
    days = [(start - POSITION_MAX_AGE).date() + timedelta(days=i)
            for i in range((end.date() - (start - POSITION_MAX_AGE).date()).days + 1)]
    positions = _parquet(folder, "vehicle_positions", city, days)
    updates = _parquet(folder, "trip_update_stop_times", city, days)
    if positions is None or updates is None:
        return None, start
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"ATTACH '{Path(timetable).as_posix()}' AS tt (READ_ONLY)")
        df = con.execute(FRAMES_SQL.format(positions=positions, updates=updates,
                                           max_age=int(POSITION_MAX_AGE.total_seconds())),
                         {"city": city, "timezone": timezone, "start": start,
                          "end": end - timedelta(minutes=1), "frames": count}).df()
    finally:
        con.close()
    return df, start


def weather_effect(table):
    """Rain and snow against dry hours, per mode: the difference inside each period, averaged with
    the wet arrivals as weights, so both sides have the same mix of peak and off-peak."""
    keys = ["mode", "period"]
    dry = table.loc[table["weather"] == "dry", keys + ["mean_delay_seconds", "on_time_share"]]
    wet = table[table["weather"] != "dry"].merge(dry, on=keys, suffixes=("", "_dry"))
    rows = []
    for (mode, weather), g in wet.groupby(["mode", "weather"]):
        def mean_change(column):
            return ((g[column] - g[f"{column}_dry"]) * g["stop_events"]).sum() / g["stop_events"].sum()
        rows.append({"mode": mode, "weather": weather, "hours": int(g["weather_hours"].sum()),
                     "arrivals": int(g["stop_events"].sum()),
                     "extra_delay_seconds": mean_change("mean_delay_seconds"),
                     "on_time_change": mean_change("on_time_share")})
    return pd.DataFrame(rows, columns=["mode", "weather", "hours", "arrivals", "extra_delay_seconds", "on_time_change"])
