"""Schedule adherence dashboard. Run: streamlit run dashboard/app.py"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # so `dashboard` imports work

import streamlit as st

st.set_page_config(page_title="Transit schedule adherence", layout="wide")
here = Path(__file__).parent
page = st.navigation([
    st.Page(here / "page_map.py", title="Vehicle map", default=True),
    st.Page(here / "page_punctuality.py", title="Schedule adherence"),
    st.Page(here / "page_impact.py", title="Passenger impact"),
    st.Page(here / "page_weather.py", title="Weather"),
    st.Page(here / "page_quality.py", title="Data quality"),
])
page.run()
