"""Completeness and punctuality findings from the results database: tables and charts
in evaluation/results/findings/<city>/ (explained in docs/findings.md).

Usage:
    python -m evaluation.analyse_findings --db data/results.duckdb
"""
import argparse
import sys
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd

from dashboard.data import weather_effect

RESULTS_DIR = Path(__file__).parent / "results" / "findings"
UNUSUAL_WEEKDAY = 0.9  # a weekday with less than this share of the median weekday's stops (e.g. a holiday)
MIN_DATE_SHARE = 0.5   # routes in the rankings ran on at least half of the service dates ...
MIN_ARRIVALS = 20      # ... with at least this many arrivals per date on average
MIN_WEATHER_HOURS = 24 # fewer wet hours are in the table but not in the chart
BLUE, ORANGE = "#257de0", "#c98500"  # checked for colour-blind readers
DAY_COLORS = alt.Scale(domain=["weekday", "weekend"], range=[BLUE, ORANGE])
MEASURES = ["on_time_share", "early_share", "late_share", "mean_delay_seconds"]


def weighted(table, keys):
    """Combine rows of a punctuality mart: shares and means weighted by their stop events."""
    parts = table[keys + ["stop_events"]].join(table[MEASURES].mul(table["stop_events"], axis=0))
    total = parts.groupby(keys, as_index=False).sum()
    total[MEASURES] = total[MEASURES].div(total["stop_events"], axis=0)
    return total


def day_types(match):
    """Service date -> weekday, weekend, or unusual weekday (clearly fewer stops than normal: a holiday)."""
    days = match[match["match_status"] != "added trip"].groupby("service_date", as_index=False)["stops"].sum()
    weekend = pd.to_datetime(days["service_date"]).dt.day_of_week >= 5
    normal = days.loc[~weekend, "stops"].median()
    days["day_type"] = "weekday"
    days.loc[days["stops"] < UNUSUAL_WEEKDAY * normal, "day_type"] = "unusual weekday"
    days.loc[weekend, "day_type"] = "weekend"
    return days


def match_summary(match, keys):
    table = match.groupby([*keys, "match_status"], as_index=False)["stops"].sum()
    group = table.groupby(keys)["stops"] if keys else table["stops"]
    table["share"] = table["stops"] / (group.transform("sum") if keys else group.sum())
    return table.sort_values([*keys, "stops"], ascending=[True] * len(keys) + [False])


def quality_summary(quality):
    """Latest result per check and day, summed up per check."""
    quality = quality.assign(feed=quality["details"].str.extract(r"^(\w+):", expand=False).fillna(""))
    latest = quality.sort_values("run_at").drop_duplicates(["check_name", "feed", "day"], keep="last")
    summary = latest.groupby(["stage", "check_name", "feed"], as_index=False).agg(
        first_day=("day", "min"), last_day=("day", "max"), days=("day", "size"), days_passed=("success", "sum"),
        worst_day_value=("observed_value", lambda v: v.min() if latest.loc[v.index, "threshold"].iloc[0] > 0.5 else v.max()),
        threshold=("threshold", "first"), unexpected=("unexpected_count", "sum"), checked=("total_count", "sum"))
    return summary, latest[~latest["success"]].drop(columns=["run_id", "expectation"])


def route_ranking(daily, impact, service_dates):
    """Routes by the share of arrivals that hurt passengers: late, or left more than 1 min early.
    Arriving early and waiting is not a fault (ferries do it all the time)."""
    routes = weighted(daily, ["route_id"]).merge(
        daily.sort_values("service_date").groupby("route_id", as_index=False).agg(
            route_name=("route_name", "last"), mode=("mode", "last"), service_dates=("service_date", "nunique")))
    left = impact.assign(left=impact["early_missed_share"] * impact["stop_events"]).groupby("route_id")[
        ["left", "stop_events"]].sum()
    routes["left_early_share"] = routes["route_id"].map(left["left"] / left["stop_events"])
    routes["late_or_left_early_share"] = routes["late_share"] + routes["left_early_share"]
    routes = routes[(routes["service_dates"] >= MIN_DATE_SHARE * service_dates)
                    & (routes["stop_events"] >= MIN_ARRIVALS * routes["service_dates"])]
    return routes.sort_values("late_or_left_early_share", ascending=False)


def peak_rankings(impact, routes):
    """Cost to passengers in the weekday peaks: lost minutes for infrequent routes, excess wait for
    frequent ones, where nobody waits for one particular trip (decisions.md, 2026-12-16)."""
    peaks = impact[impact["period"].isin(["weekday AM peak", "weekday PM peak"])
                   & impact["route_id"].isin(routes["route_id"])]
    # Frequent = in every peak it runs in; no planned gap known (one trip) = infrequent.
    frequent = peaks["is_frequent"].eq(True).fillna(False).astype(bool).groupby(peaks["route_id"]).transform("all")
    names = ["route_id", "route_name", "mode"]
    lost = peaks[~frequent].groupby(names, as_index=False).agg(
        lost_minutes_per_day=("lost_minutes_per_day", "sum"), stop_events=("stop_events", "sum"))
    waits = peaks[frequent & peaks["excess_wait_minutes"].notna()]
    waits = waits.assign(product=waits["excess_wait_minutes"] * waits["wait_windows"]).groupby(
        names, as_index=False)[["product", "wait_windows"]].sum()
    waits["excess_wait_minutes"] = waits.pop("product") / waits["wait_windows"]
    return (lost.sort_values("lost_minutes_per_day", ascending=False),
            waits.sort_values("excess_wait_minutes", ascending=False))


def analyse(con, city):
    def read(table):
        return con.execute(f"SELECT * FROM {table} WHERE city = ?", [city]).df().drop(columns="city")

    daily, hourly, impact = (read(t) for t in ("mart_route_punctuality_daily", "mart_delay_by_hour",
                                               "mart_route_passenger_impact"))
    match = read("mart_match_status_daily")
    days = day_types(match)
    daily = daily.merge(days[["service_date", "day_type"]], on="service_date")
    tables = {"modes": read("mart_mode_punctuality").sort_values("stop_events", ascending=False)}
    tables["match_status"] = match_summary(match, [])
    tables["match_status_by_mode"] = match_summary(match, ["mode"])
    tables["quality_checks"], tables["quality_failures"] = quality_summary(read("quality_results"))

    observed = match[match["match_status"] == "observed"].groupby("service_date")["stops"].sum()
    tables["days"] = days.merge(weighted(daily, ["service_date"]), on="service_date")
    tables["days"]["observed_share"] = tables["days"]["service_date"].map(
        observed / match.groupby("service_date")["stops"].sum())

    tables["routes"] = route_ranking(daily, impact, len(days))
    tables["routes_lost_minutes"], tables["routes_excess_wait"] = peak_rankings(impact, tables["routes"])

    hourly["day_type"] = hourly["service_weekday"].ge(6).map({True: "weekend", False: "weekday"})
    tables["hours"] = weighted(hourly, ["day_type", "scheduled_local_hour"])
    tables["day_types"] = weighted(daily, ["mode", "day_type"])
    tables["day_types_all_modes"] = weighted(daily, ["day_type"])
    tables["weather"] = weather_effect(read("mart_weather_delay"))
    return tables


def bars(table, x, y, title, percent=False, labels=None):
    base = alt.Chart(table).encode(x=alt.X(f"{x}:Q", title=title, axis=alt.Axis(format="%" if percent else labels or ",.0f")),
                                   y=alt.Y(f"{y}:N", sort=None, title=None))
    return alt.layer(base.mark_bar(color=BLUE, size=14, cornerRadiusEnd=4),
                     base.mark_text(align="left", dx=4).encode(text=alt.Text(f"{x}:Q", format=labels or (".0%" if percent else ",.0f")))
                     ).properties(width=420, height=alt.Step(22))


def charts(tables):
    days = tables["days"].assign(service_date=lambda d: pd.to_datetime(d["service_date"]))
    line = alt.Chart(days).encode(x=alt.X("service_date:T", title=None, axis=alt.Axis(format="%d %b")))
    yield "on_time_per_day", alt.layer(
        line.mark_line(color="#9c9c9c", strokeWidth=1.5).encode(
            y=alt.Y("on_time_share:Q", title="Arrivals on time", axis=alt.Axis(format="%"), scale=alt.Scale(zero=False))),
        line.mark_circle(size=60, opacity=1).encode(
            y="on_time_share:Q", color=alt.Color("day_type:N", title=None, scale=alt.Scale(
                domain=["weekday", "weekend", "unusual weekday"], range=[BLUE, ORANGE, "#b83280"])))
    ).properties(width=620, height=220)

    yield "match_status", bars(tables["match_status"], "share", "match_status", "Share of stops in the feed", True, ".1%")
    yield "modes", bars(tables["modes"].sort_values("on_time_share"), "on_time_share", "mode", "Arrivals on time", True)
    yield "worst_routes", bars(label(tables["routes"].head(10)), "late_or_left_early_share", "label",
                               "Arrivals more than 5 min late, or left more than 1 min early", True)
    yield "most_lost_minutes", bars(label(tables["routes_lost_minutes"].head(10)), "lost_minutes_per_day", "label",
                                    "Minutes lost per weekday in the peaks, summed over all arrivals (infrequent routes)")
    yield "excess_wait", bars(label(tables["routes_excess_wait"].head(10)), "excess_wait_minutes", "label",
                              "Extra minutes of waiting in the weekday peaks (frequent routes)", labels=",.1f")

    order = [(h + 4) % 24 for h in range(24)]  # a service day runs past midnight
    hours = tables["hours"]
    hours = hours[hours["stop_events"] >= 0.001 * hours["stop_events"].sum()]
    yield "hours", alt.Chart(hours).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=40)).encode(
        x=alt.X("scheduled_local_hour:O", sort=order, title="Scheduled hour (local time)", axis=alt.Axis(labelAngle=0)),
        y=alt.Y("on_time_share:Q", title="Arrivals on time", axis=alt.Axis(format="%"), scale=alt.Scale(zero=False)),
        color=alt.Color("day_type:N", title=None, scale=DAY_COLORS)).properties(width=620, height=240)

    types = tables["day_types"][tables["day_types"]["day_type"].isin(["weekday", "weekend"])]
    yield "weekday_weekend", alt.Chart(types).mark_bar(size=12, cornerRadiusEnd=4).encode(
        x=alt.X("on_time_share:Q", title="Arrivals on time", axis=alt.Axis(format="%")), y=alt.Y("mode:N", title=None),
        yOffset="day_type:N", color=alt.Color("day_type:N", title=None, scale=DAY_COLORS)
    ).properties(width=420, height=alt.Step(18))

    weather = tables["weather"][tables["weather"]["hours"] >= MIN_WEATHER_HOURS]
    if len(weather):
        yield "weather", alt.Chart(weather).mark_bar(color=BLUE, size=14, cornerRadiusEnd=4).encode(
            x=alt.X("extra_delay_seconds:Q", title="Extra mean delay against dry hours of the same period (s)"),
            y=alt.Y("mode:N", title=None), row=alt.Row("weather:N", title=None)).properties(width=420, height=alt.Step(22))


def label(table):
    return table.assign(label=table["route_name"] + " (" + table["mode"] + ")")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default="data/results.duckdb")
    parser.add_argument("--out", type=Path, default=RESULTS_DIR)
    args = parser.parse_args()
    con = duckdb.connect(args.db, read_only=True)
    for (city,) in con.execute("SELECT city FROM cities ORDER BY 1").fetchall():
        folder = args.out / city
        folder.mkdir(parents=True, exist_ok=True)
        tables = analyse(con, city)
        for name, table in tables.items():
            table.round(6).to_csv(folder / f"{name}.csv", index=False)
            print(f"\n{city}: {name}\n{table.head(12).round(3).to_string(index=False)}")
        for name, chart in charts(tables):
            chart.save(folder / f"{name}.png", scale_factor=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
