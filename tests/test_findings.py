"""Hand-worked numbers for the findings tables."""
import pandas as pd
import pytest

from evaluation.analyse_findings import day_types, match_summary, peak_rankings, quality_summary, route_ranking, weighted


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


def impact_row(route, period, frequent, **values):
    return {"route_id": route, "route_name": route, "mode": "bus", "period": period, "is_frequent": frequent,
            "early_missed_share": 0.0, "stop_events": 100, "lost_minutes_per_day": 0.0, "excess_wait_minutes": None,
            "wait_windows": 0, **values}


def test_a_route_that_arrives_early_but_waits_is_not_ranked_as_bad():
    # F arrives early 70% of the time but never leaves early; B is late 20% and leaves early 10%.
    daily = pd.DataFrame({"route_id": ["F", "B"], "route_name": ["F", "B"], "mode": "bus", "service_date": "2026-11-02",
                          "stop_events": 100, "on_time_share": [0.3, 0.7], "early_share": [0.7, 0.1],
                          "late_share": [0.0, 0.2], "mean_delay_seconds": 0})
    impact = pd.DataFrame([impact_row("F", "weekend", False), impact_row("B", "weekend", False, early_missed_share=0.1)])
    ranking = route_ranking(daily, impact, 1)
    assert list(ranking["route_id"]) == ["B", "F"]
    assert list(ranking["late_or_left_early_share"]) == [pytest.approx(0.3), 0.0]


def test_frequent_and_infrequent_routes_are_ranked_by_their_own_measure():
    am, pm = "weekday AM peak", "weekday PM peak"
    impact = pd.DataFrame([
        impact_row("rare", am, False, lost_minutes_per_day=30.0), impact_row("rare", pm, False, lost_minutes_per_day=50.0),
        impact_row("often", am, True, lost_minutes_per_day=900.0, excess_wait_minutes=1.0, wait_windows=30),
        impact_row("often", pm, True, lost_minutes_per_day=900.0, excess_wait_minutes=3.0, wait_windows=10),
        impact_row("rare", "weekend", False, lost_minutes_per_day=999.0),
        impact_row("one trip", am, None, lost_minutes_per_day=5.0)])
    lost, waits = peak_rankings(impact, pd.DataFrame({"route_id": ["rare", "often", "one trip"]}))
    assert lost[["route_id", "lost_minutes_per_day"]].values.tolist() == [["rare", 80.0], ["one trip", 5.0]]
    assert waits[["route_id", "excess_wait_minutes"]].values.tolist() == [["often", 1.5]]  # (30 + 30) / 40
