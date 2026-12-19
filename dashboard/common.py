"""Shared page parts: the city selector and cached queries."""
import streamlit as st

from dashboard import data


@st.cache_data(ttl=300)
def query(db, sql, params=None):
    return data.query(db, sql, params)


def selected_city():
    """(city, timezone) chosen in the sidebar; the first city when a page runs alone."""
    cities = query(str(data.results_db()), "SELECT city, timezone FROM cities ORDER BY city")
    if cities.empty:
        st.error("No cities in the results database yet (run transform.compute_delays).")
        st.stop()
    names = list(cities["city"])
    city = st.sidebar.selectbox("City", names, key="city",
                                format_func=lambda c: c.replace("_", " ").title())
    return city, cities.set_index("city").loc[city, "timezone"]
