"""A day of vehicle movements, played minute by minute, coloured by delay at the next stop."""
import base64
import json
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import numpy as np
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

from dashboard import data
from dashboard.common import selected_city

PLAYER = (Path(__file__).parent / "player.html").read_text(encoding="utf-8")
NO_DELAY = -32768  # marks "delay unknown" in the 16-bit delay array


def encoded(values, dtype):
    return base64.b64encode(np.asarray(values, dtype=dtype).tobytes()).decode()


def codes(series):
    """Strings -> (index per row, list of distinct strings); missing -> '–'."""
    cat = pd.Categorical(series.fillna("–").astype(str))
    return cat.codes, list(cat.categories)


@st.cache_data(max_entries=3, show_spinner=False)
def player_payload(folder, timetable, city, timezone, day):
    frames, start = data.day_frames(Path(folder), timetable, city, timezone, day)
    if frames is None or frames.empty:
        return None, 0
    count = int((data.local_to_utc(day + timedelta(days=1), data.datetime.min.time(), timezone) - start)
                .total_seconds() // 60)
    times = data.to_local(pd.Series(pd.date_range(start, periods=count, freq="min")), timezone).dt.strftime("%H:%M")
    delay = frames["delay_seconds"].clip(-32000, 32000).fillna(NO_DELAY)
    route, routes = codes(frames["route_name"])
    stop, stops = codes(frames["next_stop_name"])
    label, labels = codes(frames["vehicle_label"])
    offsets = np.searchsorted(frames["frame"].to_numpy(), np.arange(count + 1))
    payload = {
        "lat": encoded(frames["latitude"], "<f4"), "lon": encoded(frames["longitude"], "<f4"),
        "delay": encoded(delay, "<i2"), "route": encoded(route, "<u2"), "stop": encoded(stop, "<u4"),
        "label": encoded(label, "<u2"), "offsets": encoded(offsets, "<u4"),
        "routes": routes, "stops": stops, "labels": labels, "times": list(times),
        "center": [float(frames["latitude"].median()), float(frames["longitude"].median())],
        "bands": data.BANDS, "colors": [data.BAND_COLORS[b] for b in data.BANDS],
        "limits": [data._VARS["noticed_seconds"], data._VARS["disruptive_seconds"], data._VARS["severe_seconds"]],
    }
    return payload, len(frames)


city, timezone = selected_city()
st.title("Vehicle map")
st.caption("Every vehicle through the day, one frame per minute. Colour = delay at the next stop: the predicted "
           "arrival minus the timetable time. Press play, drag the slider or step a minute at a time. Times are local.")

sources = data.map_sources()
if not sources:
    st.info("No decoded or streamed vehicle data found (data/parquet or data/stream).")
    st.stop()
c1, c2 = st.columns(2)
source = c1.selectbox("Data", list(sources), help="parquet = decoded archive; stream = Spark streaming output")
days = data.available_days(sources[source], city)
if not days:
    st.info(f"No vehicle data for this city in {source}.")
    st.stop()
day = c2.selectbox("Date (local)", days[::-1], format_func=lambda d: d.strftime("%a %d %b %Y"))

with st.spinner("Preparing the day (about 15 s the first time, then cached)..."):
    payload, rows = player_payload(str(sources[source]), str(data.timetable_db()), city, timezone, day)
if payload is None:
    st.info("No vehicle reported on this day.")
    st.stop()
payload["startFrame"] = payload["times"].index("08:00") if "08:00" in payload["times"] else 0
components.html(PLAYER.replace("__PAYLOAD__", json.dumps(payload)), height=660)

st.markdown(
    f"{rows:,} vehicle positions over {len(payload['times'])} minutes. Bands: early = more than 1 min early, so a "
    "passenger may miss it; not noticed = within 1 min; noticed = up to 5 min late; disruptive = up to 10 min; "
    "severe = more. Delay unknown: no prediction or the trip is not in the timetable (e.g. added trips). "
    "The evening is empty when the next UTC day's data is not there (Boston's local day ends at 05:00 UTC).")
