"""Route punctuality: rankings over a date range, and delay by weekday and hour."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import altair as alt
import streamlit as st

from dashboard import data
from dashboard.common import query, selected_city

city, timezone = selected_city()
db = str(data.results_db())
st.title("Schedule adherence")
st.caption("On time = from 1 minute early to 5 minutes late (configurable in dbt). "
           "Dates are service dates; hours are local scheduled hours.")

daily = query(db, "SELECT * FROM mart_route_punctuality_daily WHERE city = ?", [city])
if daily.empty:
    st.info("No schedule adherence data for this city yet.")
    st.stop()

dates = sorted(daily["service_date"].dt.date.unique())
c1, c2, c3 = st.columns([2, 2, 1])
start, end = c1.select_slider("Service dates", dates, value=(dates[0], dates[-1]),
                              format_func=lambda d: d.strftime("%d %b"))
modes = sorted(daily["mode"].unique())
chosen = c2.multiselect("Modes", modes, default=modes)
min_events = c3.number_input("Min. stop events", 0, 100000, 200, step=100)

part = daily[(daily["service_date"].dt.date.between(start, end)) & daily["mode"].isin(chosen)].copy()
for share in ["on_time_share", "early_share", "late_share"]:
    part[share + "_n"] = part[share] * part["stop_events"]
part["delay_sum"] = part["mean_delay_seconds"] * part["stop_events"]
ranking = (part.groupby(["route_id", "route_name", "mode"], as_index=False)
           .agg(stop_events=("stop_events", "sum"), on=("on_time_share_n", "sum"), early=("early_share_n", "sum"),
                late=("late_share_n", "sum"), delay=("delay_sum", "sum"), days=("service_date", "nunique")))
ranking = ranking[ranking["stop_events"] >= min_events]
for col, name in [("on", "On time"), ("early", "Early"), ("late", "Late")]:
    ranking[name] = ranking[col] / ranking["stop_events"]
ranking["Mean delay (min)"] = ranking["delay"] / ranking["stop_events"] / 60
ranking = ranking.sort_values("On time")

st.subheader("Routes with the lowest on-time share")
if ranking.empty:
    st.info("No route has that many stop events in this selection.")
else:
    top = ranking.head(15)
    chart = alt.Chart(top).mark_bar(color="#257de0", cornerRadiusEnd=4, size=14).encode(
        x=alt.X("On time:Q", axis=alt.Axis(format="%", grid=True), scale=alt.Scale(domain=[0, 1])),
        y=alt.Y("route_name:N", sort=None, title="Route"),
        tooltip=[alt.Tooltip("route_name:N", title="Route"), alt.Tooltip("mode:N", title="Mode"),
                 alt.Tooltip("On time:Q", format=".0%"), alt.Tooltip("Early:Q", format=".0%"),
                 alt.Tooltip("Late:Q", format=".0%"), alt.Tooltip("Mean delay (min):Q", format="+.1f"),
                 alt.Tooltip("stop_events:Q", title="Stop events", format=",")])
    st.altair_chart(chart, use_container_width=True)
    st.dataframe(
        ranking[["route_name", "mode", "stop_events", "days", "On time", "Early", "Late", "Mean delay (min)"]]
        .rename(columns={"route_name": "Route", "mode": "Mode", "stop_events": "Stop events", "days": "Days"}),
        hide_index=True, column_config={
            "On time": st.column_config.NumberColumn(format="percent"),
            "Early": st.column_config.NumberColumn(format="percent"),
            "Late": st.column_config.NumberColumn(format="percent"),
            "Mean delay (min)": st.column_config.NumberColumn(format="%+.1f")})

st.subheader("When delays happen")
hourly = query(db, "SELECT * FROM mart_delay_by_hour WHERE city = ?", [city])
hourly = hourly[hourly["mode"].isin(chosen)]
routes = ["All routes"] + sorted(hourly["route_name"].unique(), key=lambda r: (len(r), r))
route = st.selectbox("Route", routes)
if route != "All routes":
    hourly = hourly[hourly["route_name"] == route]
hourly = hourly.assign(delay_sum=hourly["mean_delay_seconds"] * hourly["stop_events"])
grid = hourly.groupby(["service_weekday", "scheduled_local_hour"], as_index=False).agg(
    stop_events=("stop_events", "sum"), delay_sum=("delay_sum", "sum"))
grid["Mean delay (min)"] = grid["delay_sum"] / grid["stop_events"] / 60
grid["Weekday"] = grid["service_weekday"].map(dict(enumerate(
    ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"], start=1)))
limit = max(1.0, float(grid["Mean delay (min)"].abs().quantile(0.95))) if not grid.empty else 1.0
heat = alt.Chart(grid).mark_rect(stroke="white", strokeWidth=2).encode(
    x=alt.X("scheduled_local_hour:O", title="Local hour"),
    y=alt.Y("Weekday:N", sort=["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"], title=None),
    color=alt.Color("Mean delay (min):Q", scale=alt.Scale(domain=[-limit, 0, limit],
                                                           range=["#257de0", "#efefef", "#ec4647"], clamp=True),
                    legend=alt.Legend(title="Mean delay (min)")),
    tooltip=["Weekday:N", alt.Tooltip("scheduled_local_hour:O", title="Hour"),
             alt.Tooltip("Mean delay (min):Q", format="+.1f"), alt.Tooltip("stop_events:Q", title="Stop events")],
).properties(height=56 * max(1, grid["Weekday"].nunique()))
st.altair_chart(heat, use_container_width=True)
st.caption("Blue = early on average, red = late; grey = on schedule. Only weekdays present in the data appear.")
