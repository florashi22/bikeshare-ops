"""Streamlit app; consumes an atomic Gold JSON snapshot, no JVM needed."""
import json
from datetime import datetime, timezone
import pandas as pd
import streamlit as st
from bikeshare.config import DASHBOARD

st.set_page_config(page_title="Citi Bike Operations", layout="wide")
st.title("Citi Bike Operations")
st.caption("NYC station availability · Kafka → Spark → Delta Lake")

@st.fragment(run_every="15s")
def dashboard():
    if not DASHBOARD.exists():
        st.info("No data yet. Run `python -m bikeshare.pipeline` from the project directory.")
        return
    try:
        with DASHBOARD.open(encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError) as exc:
        st.error(f"Unable to load Gold snapshot: {exc}")
        return
    latest = data["latest"]
    stamp = pd.to_datetime(latest["event_time"], utc=True)
    age = (datetime.now(timezone.utc) - stamp.to_pydatetime()).total_seconds()
    st.caption(f"Source snapshot: {stamp:%Y-%m-%d %H:%M:%S UTC} · Gold refreshed: {data['generated_at']}")
    if age > 300:
        st.warning(f"Source snapshot is {age / 60:,.0f} minutes old. This is not a current live view.")
    elif age < -300:
        st.warning("Source snapshot is more than five minutes ahead of this clock. Check the source timestamp or local clock.")
    cols = st.columns(5)
    for column, label, key in zip(cols, ["Stations in snapshot", "Available bikes", "Empty rental stations",
                                       "Full return stations", "Available docks"],
                                   ["stations", "available_bikes", "bike_shortages", "dock_shortages", "available_docks"]):
        column.metric(label, f"{latest[key]:,}" if latest.get(key) is not None else "—")
    cols = st.columns(5)
    for column, label, key in zip(cols[:2], ["Rental availability", "Return availability"],
                                   ["rental_availability_pct", "return_availability_pct"]):
        value = latest.get(key)
        column.metric(label, "N/A" if value is None else f"{value:.1f}%")
    cols[2].metric("Matched station metadata", f"{data['metadata_match_count']:,}")
    cols[3].metric("Quarantined events (all time)", f"{data['quarantine_count']:,}")
    latency = latest.get("mean_ingestion_latency_seconds")
    cols[4].metric("Mean ingestion latency", "N/A" if latency is None else f"{latency:.1f} s")
    st.caption("Availability = eligible stations with at least one bike or dock. Counts include only the latest observed snapshot; availability is a snapshot-based proxy, not a contractual SLA.")

    history = pd.DataFrame(data["history"])
    if not history.empty:
        history["bucket"] = pd.to_datetime(history["bucket"], utc=True, format="mixed")
        history = history.set_index("bucket").sort_index()
        st.subheader("Availability trend · 15-minute buckets")
        availability = history.reindex(columns=["rental_availability_pct", "return_availability_pct"]).apply(pd.to_numeric, errors="coerce")
        if availability.notna().any().any():
            st.line_chart(availability)
        else:
            st.info("No eligible rental or return stations in the displayed history.")
        st.line_chart(history.reindex(columns=["bike_shortages", "dock_shortages"]))

    stations = pd.DataFrame(data["stations"])
    if not stations.empty:
        st.subheader("Station operations")
        scope = st.radio("Show stations", ["All", "Bike shortages", "Dock shortages"], horizontal=True)
        if scope == "Bike shortages":
            stations = stations[stations["bike_shortage"]]
        elif scope == "Dock shortages":
            stations = stations[stations["dock_shortage"]]
        mapped = stations.reindex(columns=["latitude", "longitude"]).dropna()
        if not mapped.empty:
            st.map(mapped, latitude="latitude", longitude="longitude", zoom=11)
        else:
            st.info("No matching stations with map coordinates.")
        st.dataframe(stations, hide_index=True, use_container_width=True)
    st.subheader("Operational alerts")
    if data["alerts"]:
        st.dataframe(pd.DataFrame(data["alerts"]), hide_index=True, use_container_width=True)
    else:
        st.success("No empty rental or full return stations in the latest snapshot.")

dashboard()
