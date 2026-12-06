"""
Live dashboard for the two output topics of the Flink job.

    streamlit run dashboard/app.py                         # only new results
    streamlit run dashboard/app.py -- --from-beginning     # everything already in the topics
"""
import json
import sys
import threading
import time
from pathlib import Path

import pandas as pd
import streamlit as st
from kafka import KafkaConsumer

BOOTSTRAP = "localhost:9092"
STATS_TOPIC = "taxi-zone-stats"
ALERTS_TOPIC = "taxi-zone-alerts"
ZONES_CSV = Path(__file__).resolve().parent.parent / "data" / "taxi_zone_lookup.csv"
RETRY_SECONDS = 5


class TopicReader:
    """Reads both output topics in a background thread and keeps the latest results."""

    def __init__(self, from_beginning):
        self.lock = threading.Lock()
        self.windows = {}    # (zone, window_start) -> stats; a re-sent window replaces the old one
        self.alerts = []
        self.error = None
        # "Only new results" is decided by record time, so topics created later are read in full.
        self.since_ms = 0 if from_beginning else int(time.time() * 1000)
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        while True:
            try:
                self._consume()
            except Exception as e:   # keep the dashboard alive while Kafka is down
                self.error = f"Kafka: {e}"
                time.sleep(RETRY_SECONDS)

    def _consume(self):
        # Subscribing (not assigning) also picks up a topic that Flink creates after we start.
        consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=None,
                                 auto_offset_reset="earliest", metadata_max_age_ms=5000)
        consumer.subscribe([STATS_TOPIC, ALERTS_TOPIC])
        self.error = None
        for msg in consumer:
            if msg.timestamp < self.since_ms:
                continue
            try:
                record = json.loads(msg.value)
            except ValueError:
                continue
            with self.lock:
                if msg.topic == STATS_TOPIC:
                    self.windows[(record["zone"], record["window_start"])] = record
                else:
                    self.alerts.append(record)

    def snapshot(self):
        with self.lock:
            return pd.DataFrame(list(self.windows.values())), list(self.alerts)


@st.cache_resource
def reader():
    return TopicReader("--from-beginning" in sys.argv)


@st.cache_data
def zone_names():
    if not ZONES_CSV.exists():
        return {}
    zones = pd.read_csv(ZONES_CSV, keep_default_na=False)   # "N/A" is a real zone name there
    return dict(zip(zones["LocationID"], zones["Zone"] + " (" + zones["Borough"] + ")"))


def name(zone):
    return zone_names().get(zone, f"zone {zone}")


def short_name(zone):
    return name(zone).split(" (")[0]


def active_quiet_zones(alerts):
    """Zones whose latest alert is QUIET, i.e. still without a pickup."""
    latest = {a["zone"]: a for a in alerts}
    return [a for a in latest.values() if a["alert"] == "QUIET"]


def alert_row(a):
    if a["alert"] == "QUIET":
        when, detail = a["alarm_time"], f"since {a['last_pickup'][11:16]}"
    else:
        when, detail = a["pickup_time"], f"{a['quiet_min']:.0f} min quiet"
    return {"alert": a["alert"], "zone": name(a["zone"]), "time": when.replace("T", " "), "detail": detail}


st.set_page_config(page_title="NYC Taxi live", layout="wide")
st.title("NYC Yellow Taxi: live Flink results")


@st.fragment(run_every=2)
def live():
    if reader().error:
        st.error(reader().error)
    stats, alerts = reader().snapshot()
    if stats.empty:
        st.info("Waiting for results from Flink. Start the job and the producer.")
        return

    stats["window_end"] = pd.to_datetime(stats["window_end"])
    per_window = (stats.groupby("window_end")
                  .agg(trips=("trips", "sum"), revenue=("revenue", "sum"))
                  .sort_index())
    latest_end = per_window.index[-1]
    latest = stats[stats["window_end"] == latest_end]
    quiet = active_quiet_zones(alerts)

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Latest window ends", latest_end.strftime("%b %d, %H:%M"))
    c2.metric("Trips in latest window", int(latest["trips"].sum()))
    c3.metric("Revenue in latest window", f"${latest['revenue'].sum():,.0f}")
    c4.metric("Zones quiet right now", len(quiet))

    left, right = st.columns(2)
    with left:
        st.subheader("Trips per 15 minutes (all zones)")
        st.line_chart(per_window["trips"])
    with right:
        st.subheader("Busiest zones in the latest window")
        top = latest.nlargest(10, "trips").assign(zone_name=lambda d: d["zone"].map(short_name))
        st.bar_chart(top, x="zone_name", y="trips", x_label="", y_label="trips",
                     horizontal=True, sort="-trips")

    left, right = st.columns(2)
    with left:
        st.subheader("Quiet zones")
        if not quiet:
            st.write("No zone is quiet right now.")
        else:
            st.dataframe([{"zone": name(a["zone"]),
                           "last pickup": a["last_pickup"][11:16],
                           "usual gap (min)": a["usual_gap_min"]} for a in quiet],
                         hide_index=True)
    with right:
        st.subheader("Latest alerts")
        if not alerts:
            st.write("No alerts yet.")
        else:
            st.dataframe([alert_row(a) for a in reversed(alerts[-15:])], hide_index=True)


live()
