"""Punctuality in dry, rainy and snowy hours (Session 16)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import altair as alt
import streamlit as st

from dashboard import data
from dashboard.common import query, selected_city

WEATHER_COLORS = {"dry": "#c98500", "rain": "#257de0", "snow": "#b83280"}

city, timezone = selected_city()
st.title("Weather")
st.caption("Each arrival is matched to the weather of its scheduled hour, at the middle of the city's stops. "
           "Rain = at least 0.1 mm in the hour, snow = any snowfall.")
table = query(str(data.results_db()), "SELECT * FROM mart_weather_delay WHERE city = ?", [city])
if table.empty:
    st.info("No weather data for this city yet (run ingestion.load_weather, then dbt build).")
    st.stop()

st.subheader("Compared with dry hours")
effect = data.weather_effect(table)
if effect.empty:
    st.info("No rainy or snowy hours in these dates, so there is nothing to compare.")
else:
    effect["extra_delay_seconds"] /= 60
    effect["on_time_change"] *= 100
    st.dataframe(effect.rename(columns={
        "mode": "Mode", "weather": "Weather", "hours": "Hours", "arrivals": "Arrivals",
        "extra_delay_seconds": "Extra delay (min)", "on_time_change": "On time (points)"}),
        hide_index=True, column_config={
            "Arrivals": st.column_config.NumberColumn(format="localized"),
            "Extra delay (min)": st.column_config.NumberColumn(format="%+.2f"),
            "On time (points)": st.column_config.NumberColumn(format="%+.1f")})
    st.caption("Wet and dry hours are compared inside the same period (peak, off-peak, weekend), so rain in rush "
               "hour is not blamed for the rush hour. This shows a link, not proof of cause. Few hours = weak evidence.")

st.subheader("Mean delay by period")
modes = table.groupby("mode")["stop_events"].sum().sort_values(ascending=False).index
mode = st.selectbox("Mode", list(modes))
part = table[table["mode"] == mode].assign(minutes=lambda t: t["mean_delay_seconds"] / 60)
bars = alt.Chart(part).mark_bar(cornerRadiusEnd=4, size=14).encode(
    x=alt.X("minutes:Q", title="Mean delay (min)"),
    y=alt.Y("weather:N", title=None, sort=list(WEATHER_COLORS)),
    color=alt.Color("weather:N", scale=alt.Scale(domain=list(WEATHER_COLORS), range=list(WEATHER_COLORS.values())),
                    legend=None),
    row=alt.Row("period:N", sort=data.PERIODS, title=None,
                header=alt.Header(labelAngle=0, labelAlign="left", labelOrient="top")),
    tooltip=["period:N", "weather:N", alt.Tooltip("minutes:Q", title="Mean delay (min)", format=".1f"),
             alt.Tooltip("on_time_share:Q", title="On time", format=".0%"),
             alt.Tooltip("weather_hours:Q", title="Hours"), alt.Tooltip("stop_events:Q", title="Arrivals", format=",")]
).properties(height=70)
st.altair_chart(bars)
st.caption("Weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0).")
