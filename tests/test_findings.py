"""Hand-worked numbers for the findings tables."""
import pandas as pd
import pytest

from evaluation.analyse_findings import day_types, match_summary, quality_summary, weighted


def test_shares_are_weighted_by_arrivals():
    # 100 arrivals at 50% and 300 at 90%: (50 + 270) / 400 = 80%, not the plain average 70%.
    table = pd.DataFrame({"route_id": ["R1", "R1"], "stop_events": [100, 300], "on_time_share": [0.5, 0.9],
                          "early_share": [0, 0], "late_share": [0.5, 0.1], "mean_delay_seconds": [400, 0]})
    row = weighted(table, ["route_id"]).iloc[0]
    assert (row["stop_events"], row["on_time_share"], row["mean_delay_seconds"]) == (400, pytest.approx(0.8), 100)


def test_a_weekday_with_few_stops_is_unusual_and_added_trips_do_not_hide_it():
    # Mon-Fri 23-27 Nov 2026 (Thursday 60 stops plus 50 added), then a Saturday.
    dates = list(pd.date_range("2026-11-23", "2026-11-28")) + [pd.Timestamp("2026-11-26")]
    match = pd.DataFrame({"service_date": dates, "stops": [100, 101, 100, 60, 95, 50, 50],
                          "match_status": ["observed"] * 6 + ["added trip"]})
    assert list(day_types(match)["day_type"]) == ["weekday"] * 3 + ["unusual weekday", "weekday", "weekend"]


def test_match_shares_add_up_per_group():
    match = pd.DataFrame({"mode": ["bus", "bus", "rail"], "match_status": ["observed", "skipped", "observed"],
                          "stops": [90, 10, 5]})
    assert list(match_summary(match, ["mode"])["share"]) == [0.9, 0.1, 1.0]
    assert list(match_summary(match, [])["share"]) == [pytest.approx(95 / 105), pytest.approx(10 / 105)]


def test_only_the_latest_run_of_a_check_counts():
    rows = [("2026-11-02", 1, False, 0.5), ("2026-11-02", 2, True, 1.0), ("2026-11-03", 2, False, 0.9)]
    quality = pd.DataFrame([{"run_id": str(run), "run_at": run, "stage": "s", "check_name": "coverage", "day": day,
                             "success": ok, "observed_value": value, "threshold": 0.99, "unexpected_count": 0,
                             "total_count": 10, "expectation": "", "details": "vehicle_positions: x"}
                            for day, run, ok, value in rows])
    summary, failures = quality_summary(quality)
    assert summary.loc[0, ["feed", "days", "days_passed", "worst_day_value"]].tolist() == ["vehicle_positions", 2, 1, 0.9]
    assert list(failures["day"]) == ["2026-11-03"]
