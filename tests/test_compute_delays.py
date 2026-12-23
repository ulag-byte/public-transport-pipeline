"""Tests for the delay calculation, on a tiny timetable and hand-made predictions."""

from datetime import date, datetime

import pytest

from ingestion.load_static_gtfs import load_zip
from tests.test_load_static_gtfs import make_zip
from transform.compute_delays import compute, connect

TZ = "America/New_York"

TIMETABLE = {
    "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,One,42.3,-71.0\nS2,Two,42.4,-71.1\n",
    "routes.txt": "route_id,route_type\nR1,3\n",
    "trips.txt": "route_id,service_id,trip_id\nR1,ALL,T1\n",
    # The second stop is past midnight: 01:10 the next morning.
    "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                      "T1,08:00:00,08:00:00,S1,1\n"
                      "T1,25:10:00,25:10:00,S2,2\n",
    "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                    "ALL,1,1,1,1,1,1,1,20260101,20271231\n",
    "feed_info.txt": "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\nT,https://x,en,v1\n",
}

COLUMNS = ["city", "trip_id", "route_id", "direction_id", "start_time", "start_date",
           "trip_schedule_relationship", "stop_sequence", "stop_id", "stop_schedule_relationship",
           "arrival_time", "departure_time", "fetched_at"]


def utc(text):
    return datetime.fromisoformat(text)


@pytest.fixture
def con(tmp_path):
    connection = connect(":memory:")
    load_zip(connection, "a", make_zip(tmp_path / "v1.zip", TIMETABLE))
    connection.execute("INSERT INTO gtfs_version_validity VALUES ('a', 'v1', 'k1', 'backfill', '2026-01-01', '2027-12-31')")
    connection.execute("CREATE TEMP TABLE trip_update_stop_times ("
                       "city VARCHAR, trip_id VARCHAR, route_id VARCHAR, direction_id INTEGER, start_time VARCHAR, "
                       "start_date VARCHAR, trip_schedule_relationship VARCHAR, stop_sequence INTEGER, "
                       "stop_id VARCHAR, stop_schedule_relationship VARCHAR, arrival_time TIMESTAMP, "
                       "departure_time TIMESTAMP, fetched_at TIMESTAMP)")
    yield connection
    connection.close()


def predict(con, service_date, stop_sequence, predicted, fetched, trip="T1", trip_status=None, stop_status=None,
            departure=None):
    con.execute(f"INSERT INTO trip_update_stop_times ({', '.join(COLUMNS)}) VALUES "
                "('a', ?, 'R1', 0, NULL, ?, ?, ?, ?, ?, ?, ?, ?)",
                [trip, service_date.replace("-", ""), trip_status, stop_sequence, f"S{stop_sequence}",
                 stop_status, utc(predicted) if predicted else None,
                 utc(departure) if departure else None, utc(fetched)])


def results(con, service_date, max_lead_seconds=120):
    day = date.fromisoformat(service_date)
    compute(con, "a", TZ, day, day, max_lead_seconds)
    return con.execute("SELECT trip_id, stop_sequence, scheduled_time, actual_time, delay_seconds, match_status "
                       "FROM stop_delays WHERE service_date = ? ORDER BY trip_id, stop_sequence", [day]).fetchall()


def test_last_prediction_is_the_arrival(con):
    # 08:00 EDT = 12:00 UTC. The earlier prediction (12:03) is replaced by the last one (12:02).
    predict(con, "2026-10-27", 1, "2026-10-27 12:03:00", "2026-10-27 11:50:00")
    predict(con, "2026-10-27", 1, "2026-10-27 12:02:00", "2026-10-27 12:01:30")
    assert results(con, "2026-10-27") == [
        ("T1", 1, utc("2026-10-27 12:00:00"), utc("2026-10-27 12:02:00"), 120, "observed")]


def test_departure_is_kept_apart_from_the_arrival(con):
    # Arrives 3 min early but waits and departs on time (08:00 EDT = 12:00 UTC).
    predict(con, "2026-10-27", 1, "2026-10-27 11:57:00", "2026-10-27 11:56:30", departure="2026-10-27 12:00:00")
    # Stop 2 (25:10 = 05:10 UTC next day): an earlier prediction had a departure,
    # the last one has none, so the departure stays unknown.
    predict(con, "2026-10-27", 2, "2026-10-28 05:10:00", "2026-10-28 04:50:00", departure="2026-10-28 05:11:00")
    predict(con, "2026-10-27", 2, "2026-10-28 05:10:00", "2026-10-28 05:09:30")
    results(con, "2026-10-27")
    assert con.execute("SELECT stop_sequence, delay_seconds, scheduled_departure_time, departure_delay_seconds "
                       "FROM stop_delays ORDER BY stop_sequence").fetchall() == [
        (1, -180, utc("2026-10-27 12:00:00"), 0), (2, 0, utc("2026-10-28 05:10:00"), None)]


def test_stop_past_midnight_belongs_to_the_previous_service_day(con):
    # 25:10 on 27 Oct = 01:10 EDT on 28 Oct = 05:10 UTC.
    predict(con, "2026-10-27", 2, "2026-10-28 05:11:00", "2026-10-28 05:10:30")
    assert results(con, "2026-10-27")[0][2:5] == (utc("2026-10-28 05:10:00"), utc("2026-10-28 05:11:00"), 60)


def test_fall_back_day(con):
    # 1 Nov 2026: clocks go back at 02:00. 08:00 EST = 13:00 UTC; counting from
    # midnight EDT (04:00 UTC) would give 12:00 UTC, one hour off.
    predict(con, "2026-11-01", 1, "2026-11-01 13:00:00", "2026-11-01 12:59:30")
    assert results(con, "2026-11-01")[0][2:5] == (utc("2026-11-01 13:00:00"), utc("2026-11-01 13:00:00"), 0)


def test_spring_forward_day(con):
    # 14 Mar 2027: clocks go forward at 02:00. 08:00 EDT = 12:00 UTC.
    predict(con, "2027-03-14", 1, "2027-03-14 12:00:00", "2027-03-14 11:59:30")
    assert results(con, "2027-03-14")[0][2:5] == (utc("2027-03-14 12:00:00"), utc("2027-03-14 12:00:00"), 0)


def test_stop_that_left_the_feed_early_has_no_delay(con):
    # Last seen two hours before its predicted time (e.g. the data ended).
    predict(con, "2026-10-27", 1, "2026-10-27 12:00:00", "2026-10-27 10:00:00")
    assert results(con, "2026-10-27")[0][4:] == (None, "no observed arrival")


def test_a_time_hours_off_is_a_feed_fault_not_a_delay(con):
    # Predicted for the day before (wrong service day in the feed): kept, but no delay.
    predict(con, "2026-10-27", 1, "2026-10-26 12:00:00", "2026-10-26 11:59:30")
    # Exactly 6 h late is still a delay (stop 2 is due at 05:10 UTC on 28 Oct).
    predict(con, "2026-10-27", 2, "2026-10-28 11:10:00", "2026-10-28 11:09:30")
    assert [r[4:] for r in results(con, "2026-10-27")] == [(None, "implausible time"), (6 * 3600, "observed")]


def test_unmatched_rows_are_kept_with_a_reason(con):
    predict(con, "2026-10-27", 1, "2026-10-27 12:00:00", "2026-10-27 11:59:30", trip="T1", stop_status="SKIPPED")
    predict(con, "2026-10-27", 1, "2026-10-27 12:00:00", "2026-10-27 11:59:30", trip="T2", trip_status="CANCELED")
    predict(con, "2026-10-27", 1, "2026-10-27 12:00:00", "2026-10-27 11:59:30", trip="T3")
    predict(con, "2026-10-27", 1, "2026-10-27 12:00:00", "2026-10-27 11:59:30", trip="T4", trip_status="ADDED")
    predict(con, "2026-10-27", 7, "2026-10-27 12:00:00", "2026-10-27 11:59:30", trip="T1")
    assert [(r[0], r[1], r[5]) for r in results(con, "2026-10-27")] == [
        ("T1", 1, "skipped"), ("T1", 7, "stop not in timetable"), ("T2", 1, "cancelled"),
        ("T3", 1, "trip not in timetable"), ("T4", 1, "added trip")]


def test_own_copy_wins_over_archive_and_rerun_replaces(con, tmp_path):
    # v2 moves stop 1 to 09:00 and is our own copy, valid from 1 Nov.
    v2 = dict(TIMETABLE, **{"feed_info.txt": TIMETABLE["feed_info.txt"].replace(",v1", ",v2"),
                            "stop_times.txt": TIMETABLE["stop_times.txt"].replace("08:00:00,08:00:00", "09:00:00,09:00:00")})
    load_zip(con, "a", make_zip(tmp_path / "v2.zip", v2))
    con.execute("INSERT INTO gtfs_version_validity VALUES ('a', 'v2', 'k2', 'capture', '2026-11-01', NULL)")
    predict(con, "2026-11-02", 1, "2026-11-02 14:00:00", "2026-11-02 13:59:30")

    assert results(con, "2026-11-02")[0][2] == utc("2026-11-02 14:00:00")  # 09:00 EST
    assert len(results(con, "2026-11-02")) == 1                            # re-run, no duplicates
    assert results(con, "2026-10-27") == []                                 # no data that day
