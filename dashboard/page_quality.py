"""Data quality: the latest result of every check per day, and gaps in the collection."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import altair as alt
import streamlit as st

from dashboard import data
from dashboard.common import query, selected_city

city, timezone = selected_city()
db = str(data.results_db())
st.title("Data quality")
st.caption("Thresholds are in config/quality.yaml. Days are UTC days (service dates for the timetable check).")

latest = query(db, """
    SELECT * FROM quality_results WHERE city = ?
    QUALIFY run_at = max(run_at) OVER (PARTITION BY city, check_name, day)
    ORDER BY day, check_name""", [city])
if latest.empty:
    st.info("No quality results for this city yet (run quality.run_quality).")
    st.stop()

latest["Result"] = latest["success"].map({True: "✅ passed", False: "❌ failed"})
failed = latest[~latest["success"]]
c1, c2, c3 = st.columns(3)
c1.metric("Days checked", latest["day"].nunique())
c2.metric("Checks run", len(latest))
c3.metric("Failed", len(failed))

st.subheader("Collection gaps")
coverage = latest[latest["check_name"] == "archive coverage"].copy()
if coverage.empty:
    st.info("The archive coverage check has not run for this city.")
else:
    coverage["Feed"] = coverage["details"].str.split(":").str[0]
    coverage["Missing minutes"] = (1 - coverage["observed_value"]) * 24 * 60
    gaps = alt.Chart(coverage).mark_bar(color="#257de0", cornerRadiusEnd=4, width=6).encode(
        x=alt.X("day:T", title="Day (UTC)"),
        y=alt.Y("Missing minutes:Q", title="Minutes missing"),
        tooltip=[alt.Tooltip("day:T", title="Day"), "Feed:N", alt.Tooltip("Missing minutes:Q", format=",.1f"),
                 alt.Tooltip("observed_value:Q", title="Coverage", format=".2%"), "details:N"],
    ).properties(height=110).facet(row=alt.Row("Feed:N", title=None))  # one row per feed
    st.altair_chart(gaps, use_container_width=True)
    complete = (coverage["observed_value"] >= 0.9999).sum()
    st.caption(f"{complete} of {len(coverage)} feed-days are complete; a gap counts when two archived "
               "files are more than 90 s apart.")

st.subheader("Failed checks" if not failed.empty else "Failed checks: none")
if not failed.empty:
    st.dataframe(failed[["day", "check_name", "observed_value", "threshold", "details"]]
                 .rename(columns={"day": "Day", "check_name": "Check", "observed_value": "Value",
                                  "threshold": "Threshold", "details": "Details"}), hide_index=True)

st.subheader("Every check")
st.dataframe(latest[["day", "stage", "check_name", "Result", "observed_value", "threshold", "details"]]
             .rename(columns={"day": "Day", "stage": "Stage", "check_name": "Check", "observed_value": "Value",
                              "threshold": "Threshold", "details": "Details"}),
             hide_index=True, column_config={"Day": st.column_config.DateColumn(format="YYYY-MM-DD")})
