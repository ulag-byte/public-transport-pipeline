"""What delays cost passengers (Session 11b metrics), per route and time period."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import altair as alt
import streamlit as st

from dashboard import data
from dashboard.common import query, selected_city

city, timezone = selected_city()
db = str(data.results_db())
st.title("Passenger impact")
st.markdown(
    "The on-time share counts every bus equally. These measures ask what delays **cost a passenger**:\n"
    "- **Lost minutes per arrival**: the delay, or the wait for the next trip when a vehicle left early.\n"
    "- **Lost minutes per day**: the sum over all arrivals, so a busy route with moderate delays can "
    "outweigh a rare route that is often late (the number of trips stands in for ridership).\n"
    "- **Excess waiting time** (frequent routes, every 12 min or more often): how much longer people wait "
    "than the timetable promises, because of bunching and cancellations.\n"
    "- **Buffer time**: how much earlier to leave to arrive on time 19 times out of 20.")

impact = query(db, "SELECT * FROM mart_route_passenger_impact WHERE city = ?", [city])
if impact.empty:
    st.info("No passenger impact data for this city yet.")
    st.stop()

periods = {"weekday_am_peak": "Weekday morning peak", "weekday_pm_peak": "Weekday evening peak",
           "weekday_off_peak": "Weekday off-peak", "weekend": "Weekend"}
present = [p for p in periods if p in set(impact["period"])]
period = st.radio("Period", present, format_func=lambda p: periods[p], horizontal=True)
part = impact[impact["period"] == period].sort_values("lost_minutes_per_day", ascending=False)

st.subheader("Routes that cost passengers the most")
top = part.head(15)
bars = alt.Chart(top).mark_bar(color="#257de0", cornerRadiusEnd=4, size=14).encode(
    x=alt.X("lost_minutes_per_day:Q", title="Lost minutes per day"),
    y=alt.Y("route_name:N", sort=None, title="Route"),
    tooltip=[alt.Tooltip("route_name:N", title="Route"), alt.Tooltip("mode:N", title="Mode"),
             alt.Tooltip("lost_minutes_per_day:Q", title="Lost minutes per day", format=",.0f"),
             alt.Tooltip("mean_lost_minutes:Q", title="Per arrival (min)", format=".1f"),
             alt.Tooltip("on_time_share:Q", title="On time", format=".0%")])
st.altair_chart(bars, use_container_width=True)

st.subheader("How bad the delays felt")
mix = top.melt(id_vars=["route_name"], value_vars=["early_missed_share", "not_noticed_share", "noticed_share",
                                                   "disruptive_share", "severe_share"],
               var_name="band", value_name="share")
mix["band"] = mix["band"].map(dict(zip(["early_missed_share", "not_noticed_share", "noticed_share",
                                        "disruptive_share", "severe_share"], data.BANDS)))
mix["order"] = mix["band"].map({b: i for i, b in enumerate(data.BANDS)})
stack = alt.Chart(mix).mark_bar(size=14, stroke="white", strokeWidth=2).encode(
    x=alt.X("share:Q", stack="normalize", axis=alt.Axis(format="%"), title="Share of arrivals"),
    y=alt.Y("route_name:N", sort=list(top["route_name"]), title="Route"),
    color=alt.Color("band:N", scale=alt.Scale(domain=data.BANDS, range=[data.BAND_COLORS[b] for b in data.BANDS]),
                    legend=alt.Legend(title="Delay", orient="top")),
    order="order:Q",
    tooltip=["route_name:N", "band:N", alt.Tooltip("share:Q", format=".0%")])
st.altair_chart(stack, use_container_width=True)

st.subheader("All routes")
table = part.rename(columns={
    "route_name": "Route", "mode": "Mode", "is_frequent": "Frequent", "stop_events": "Arrivals",
    "median_scheduled_headway_minutes": "Every (min)", "on_time_share": "On time",
    "excess_wait_minutes": "Excess wait (min)", "mean_lost_minutes": "Lost per arrival (min)",
    "lost_minutes_per_day": "Lost per day (min)", "buffer_minutes": "Buffer (min)"})
st.dataframe(table[["Route", "Mode", "Frequent", "Every (min)", "Arrivals", "On time", "Excess wait (min)",
                    "Lost per arrival (min)", "Lost per day (min)", "Buffer (min)"]],
             hide_index=True, column_config={
                 "On time": st.column_config.NumberColumn(format="percent"),
                 "Every (min)": st.column_config.NumberColumn(format="%.0f"),
                 "Excess wait (min)": st.column_config.NumberColumn(format="%.1f"),
                 "Lost per arrival (min)": st.column_config.NumberColumn(format="%.1f"),
                 "Lost per day (min)": st.column_config.NumberColumn(format="%,.0f"),
                 "Buffer (min)": st.column_config.NumberColumn(format="%.1f")})
