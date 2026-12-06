"""Read-only Streamlit dashboard for the DEPI Cairo Traffic project.

Python 3.11+. Install dependencies:
    python -m pip install "streamlit>=1.50,<2" "azure-eventhub>=5.12,<6" \
        "mssql-python>=1,<2" "plotly>=6,<7" "pydeck>=0.9,<1" pandas

Set these environment variables before running the app:
    TRAFFIC_EVENT_HUB_LISTEN   Listen connection string for the traffic hub
    TRAFFIC_CONSUMER_GROUP     A dedicated reader group, e.g. traffic-streamlit
    TRAFFIC_EVENT_HUB_NAME     Event Hub name, defaults to traffic_events
    TRAFFIC_SQL_SERVER        Azure SQL server, e.g. example.database.windows.net
    TRAFFIC_SQL_DATABASE      SQL database name, defaults to TrafficDB
    TRAFFIC_SQL_USER          Optional Microsoft Entra account for browser sign-in
    TRAFFIC_SQL_CONNECTION_STRING
        Optional complete, private connection string for a different auth mode.

Run: python -m streamlit run cairo_traffic_azure_dashboard.py

Start the simulator separately. Keep the Stream Analytics job running with its
own Event Hubs consumer group and an Azure SQL output mapped to dbo.Anomalies.
Grant the app identity SELECT on that table. This app is intended to run
locally for the project demo. Browser sign-in opens on the Streamlit host.
"""

import asyncio
from collections import OrderedDict
from contextlib import closing, suppress
from datetime import UTC, datetime, timedelta
import math
import os
import re
from threading import Event, Lock, Thread

from azure.eventhub import TransportType
from azure.eventhub.aio import EventHubConsumerClient
import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st


MAX_ROWS = 5_000
LIVE_REFRESH_SECONDS = 5
HISTORY_HOURS = 24
REPLAY_MINUTES = 15
PERIODS = {"Last hour": 1, "Last 6 hours": 6, "Last 24 hours": 24, "Last 7 days": 168}
OBSERVATION_COLUMNS = (
    "ObservedAt", "EnqueuedAt", "LocationID", "LocationName", "Latitude", "Longitude",
    "VehicleCount", "AverageSpeedKMH", "CongestionPercentage", "TrafficIncident",
    "DominantVehicleType", "WeatherCondition",
)
ALERT_COLUMNS = (
    "EventID", "DetectedAt", "LocationID", "LocationName", "Latitude", "Longitude",
    "AnomalyType", "Severity", "Incident", "AvgSpeed", "MaxSpeed", "MinSpeed",
    "MaxCongestion", "Value", "WeatherCondition",
)
COLORS = ["#1672a7", "#075a66", "#b96027", "#8353ac", "#238477", "#b73e56", "#77713b"]
SEVERITIES = ["critical", "high", "medium", "low"]


def setting(name, default=""):
    return os.environ.get(name, default).strip()


def as_utc(value):
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def observation_from_message(message):
    event = message.body_as_json()
    observed = as_utc(datetime.fromisoformat(event["Timestamp"]))
    arrival = as_utc(message.enqueued_time)
    location_id, location = event["LocationID"], event["LocationName"]
    if any(not isinstance(value, str) or not value.strip() for value in (location_id, location)):
        raise ValueError("Missing location ID or name")
    latitude, longitude, speed, congestion = (
        float(event[name]) for name in ("Latitude", "Longitude", "AverageSpeedKMH", "CongestionPercentage")
    )
    if not all(math.isfinite(value) for value in (latitude, longitude, speed, congestion)):
        raise ValueError("Non-finite traffic measurement")
    vehicle_count = event.get("VehicleCount")
    return (
        observed, arrival, location_id, location, latitude, longitude,
        int(vehicle_count) if vehicle_count is not None else None, speed, congestion,
        event.get("TrafficIncident"), event.get("DominantVehicleType"), event.get("WeatherCondition"),
    )


class ObservationReader:
    """One process-wide Event Hubs reader with bounded in-memory history."""

    def __init__(self):
        self.rows = OrderedDict()
        self.lock = Lock()
        self.stop_signal = Event()
        self.thread = None
        self.skipped = 0
        self.status = "Live reader is stopped."

    @property
    def running(self):
        return self.thread is not None and self.thread.is_alive()

    def start(self, connection_string, group, hub):
        with self.lock:
            if self.running:
                return
            self.stop_signal.clear()
            self.status = f"Connecting to {hub}…"
            self.thread = Thread(target=self.run, args=(connection_string, group, hub), daemon=True)
            self.thread.start()

    def stop(self):
        self.stop_signal.set()

    def snapshot(self):
        cutoff = datetime.now(UTC) - timedelta(hours=HISTORY_HOURS)
        with self.lock:
            rows = [row for row in self.rows.values() if row[1] >= cutoff]
            status, skipped = self.status, self.skipped
        frame = pd.DataFrame.from_records(rows, columns=OBSERVATION_COLUMNS)
        return frame.sort_values("EnqueuedAt", ascending=False, kind="stable"), status, skipped

    def run(self, connection_string, group, hub):
        try:
            asyncio.run(self.receive(connection_string, group, hub))
        except Exception as error:
            # Connection details can appear in SDK errors, so only show the error class.
            self.status = f"Event Hubs reader stopped ({type(error).__name__}). Check the Listen connection and consumer group."
        else:
            self.status = "Live reader is stopped."

    async def receive(self, connection_string, group, hub):
        async def on_batch(context, messages):
            readings = []
            invalid = 0
            for message in messages:
                try:
                    row = observation_from_message(message)
                    key = (context.partition_id, message.sequence_number, row[1])
                    readings.append((key, row))
                except (AttributeError, KeyError, OverflowError, TypeError, ValueError):
                    invalid += 1
            with self.lock:
                self.skipped += invalid
                for key, row in readings:
                    self.rows.setdefault(key, row)
                while len(self.rows) > MAX_ROWS:
                    self.rows.popitem(last=False)
                self.status = f"Reading {hub}. Waiting for the next observation."

        async def on_error(_context, error):
            self.status = f"Event Hubs is retrying ({type(error).__name__})."

        async with EventHubConsumerClient.from_connection_string(
            connection_string, consumer_group=group, eventhub_name=hub,
            transport_type=TransportType.AmqpOverWebsocket, auth_timeout=20,
        ) as client:
            receiver = asyncio.create_task(client.receive_batch(
                on_event_batch=on_batch,
                on_error=on_error,
                starting_position=datetime.now(UTC) - timedelta(minutes=REPLAY_MINUTES),
                max_wait_time=2,
                max_batch_size=100,
            ))
            try:
                while not self.stop_signal.is_set():
                    done, _ = await asyncio.wait((receiver,), timeout=1)
                    if done:
                        receiver.result()
                        break
            finally:
                receiver.cancel()
                with suppress(asyncio.CancelledError):
                    await receiver


@st.cache_resource(show_spinner=False)
def live_reader():
    return ObservationReader()


def sql_connection_string():
    configured = setting("TRAFFIC_SQL_CONNECTION_STRING")
    if configured:
        return configured
    server = setting("TRAFFIC_SQL_SERVER")
    database = setting("TRAFFIC_SQL_DATABASE", "TrafficDB")
    user = setting("TRAFFIC_SQL_USER")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*\.database\.windows\.net", server):
        raise ValueError("Set TRAFFIC_SQL_SERVER to your Azure SQL hostname.")
    if not database or re.search(r"[;={}\x00-\x1f]", database):
        raise ValueError("Set TRAFFIC_SQL_DATABASE to a valid database name.")
    if user and not re.fullmatch(r"[^@\s;={}]+@[^@\s;={}]+", user):
        raise ValueError("Set TRAFFIC_SQL_USER to a Microsoft Entra account email.")
    identity = f"UID={user};" if user else ""
    return (
        f"Server=tcp:{server},1433;Database={database};{identity}"
        "Authentication=ActiveDirectoryInteractive;Encrypt=yes;TrustServerCertificate=no;"
    )


def read_alert_rows(cursor, cutoff):
    cursor.execute("SELECT COL_LENGTH(N'dbo.Anomalies', N'WeatherCondition');")
    has_weather = cursor.fetchone()[0] is not None
    weather = "[WeatherCondition]" if has_weather else "CAST(NULL AS nvarchar(50)) AS [WeatherCondition]"
    columns = ", ".join(f"[{name}]" for name in ALERT_COLUMNS[:-1])
    query = f"""
        SELECT TOP ({MAX_ROWS + 1}) {columns}, {weather}
        FROM [dbo].[Anomalies]
        WHERE [DetectedAt] >= ?
        ORDER BY [DetectedAt] DESC, [EventID] DESC;
    """
    cursor.execute(query, (cutoff,))
    rows = cursor.fetchall()
    frame = pd.DataFrame.from_records([tuple(row) for row in rows[:MAX_ROWS]], columns=ALERT_COLUMNS)
    frame["DetectedAt"] = pd.to_datetime(frame["DetectedAt"], utc=True, errors="coerce")
    return frame.dropna(subset=["DetectedAt"]), len(rows) > MAX_ROWS, has_weather


def read_sql_alerts(hours):
    import mssql_python

    cutoff = (datetime.now(UTC) - timedelta(hours=hours)).replace(tzinfo=None)
    options = sql_connection_string()
    with closing(mssql_python.connect(options, timeout=30, autocommit=True)) as connection:
        connection.timeout = 20
        with closing(connection.cursor()) as cursor:
            return read_alert_rows(cursor, cutoff)


def sql_error(error):
    if isinstance(error, ImportError):
        return "Install mssql-python and the driver dependencies for your operating system."
    if isinstance(error, ValueError):
        return "Check the Azure SQL settings. Use the server hostname, database name and your Microsoft Entra account."
    detail = str(error).lower()
    code = str(getattr(error, "native_error", ""))
    if code == "208" or "invalid object name" in detail:
        return "dbo.Anomalies is missing. Check the database name and deploy the project schema."
    if code == "229" or "select permission" in detail:
        return "The SQL sign-in needs SELECT permission on dbo.Anomalies."
    if code == "40615" or "client with ip address" in detail:
        return "Azure SQL rejected this network connection. Use the server’s approved network or firewall rule."
    return "Azure SQL read failed. Check your sign-in, network access and database status, then try again."


def metric(label, value, unit="", places=1):
    if pd.notna(value):
        value = f"{value:,.{places}f}" + unit
    else:
        value = "—"
    st.metric(label, value, border=True)


def location_map(frame, amount, description):
    points = frame.loc[frame["Latitude"].between(-90, 90) & frame["Longitude"].between(-180, 180)].copy()
    if points.empty:
        st.info("No readings with valid map coordinates in this selection.")
        return
    values = pd.to_numeric(points[amount], errors="coerce").fillna(0)
    is_anomaly_map = amount == "Count"
    if is_anomaly_map:
        points["Color"] = [[12, 119, 131, 205]] * len(points)
        points["Radius"] = values.clip(lower=1, upper=150).pow(0.5) * 100
        points["Label"] = values.map(lambda n: f"{n:,.0f} windows")
    else:
        points["Color"] = [
            [188, 63, 56, 225] if value >= 100 else [205, 122, 33, 225] if value >= 80 else [21, 126, 111, 220]
            for value in values
        ]
        points["Radius"] = 225
        points["Label"] = values.map(lambda n: f"{n:,.1f}% of capacity")
    st.caption(description)
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=points[["LocationName", "Longitude", "Latitude", "Color", "Radius", "Label"]],
        get_position="[Longitude, Latitude]", get_fill_color="Color", get_radius="Radius",
        radius_min_pixels=7, radius_max_pixels=34, pickable=True,
    )
    st.pydeck_chart(
        pdk.Deck(
            layers=[layer],
            initial_view_state=pdk.ViewState(
                latitude=float(points["Latitude"].median()),
                longitude=float(points["Longitude"].median()),
                zoom=12.2 if len(points) == 1 else 10.7,
            ),
            map_provider="carto", map_style="light",
            tooltip={"text": "{LocationName}\n{Label}"},
        ),
        height=420,
    )


def overview(observations):
    st.subheader("Live observations")
    if observations.empty:
        st.info("Start the live reader and run your traffic simulator to receive observations.")
        return
    recent = observations.loc[observations["EnqueuedAt"] >= datetime.now(UTC) - timedelta(minutes=5)]
    columns = st.columns(4)
    with columns[0]:
        metric("Loaded observations", len(observations), places=0)
    with columns[1]:
        metric("Observations · last 5 min", len(recent), places=0)
    with columns[2]:
        metric("Mean speed · last 5 min", recent["AverageSpeedKMH"].mean(), " km/h")
    with columns[3]:
        metric("Mean congestion · last 5 min", recent["CongestionPercentage"].mean(), "%")
    st.dataframe(
        observations.head(100), hide_index=True, width="stretch",
        column_config={
            "ObservedAt": st.column_config.DatetimeColumn("Observation time (UTC)", timezone="UTC"),
            "EnqueuedAt": st.column_config.DatetimeColumn("Event Hubs arrival (UTC)", timezone="UTC"),
        },
    )


def raw_analytics(observations):
    if observations.empty:
        st.info("Event Hubs observations will appear here after ingestion.")
        return
    st.subheader("Traffic trends")
    measures = {"Speed": "AverageSpeedKMH", "Vehicles": "VehicleCount", "Congestion": "CongestionPercentage"}
    units = {"AverageSpeedKMH": "Speed (km/h)", "VehicleCount": "Vehicles per reading",
             "CongestionPercentage": "Congestion (%)"}
    selection = st.selectbox("Measure", list(measures), key="raw_measure")
    column = measures[selection]
    trend = observations.dropna(subset=[column]).sort_values("ObservedAt")
    if not trend.empty:
        st.plotly_chart(
            px.line(trend, x="ObservedAt", y=column, color="LocationName",
                    color_discrete_sequence=COLORS,
                    labels={"ObservedAt": "Observation time (UTC)", column: units[column], "LocationName": "Location"}),
            width="stretch", key="raw_trend",
        )
    else:
        st.info("No readings have values for this measure.")
    vehicles = (observations["DominantVehicleType"].dropna().value_counts()
                .rename_axis("Vehicle type").reset_index(name="Readings"))
    if not vehicles.empty:
        st.bar_chart(vehicles, x="Vehicle type", y="Readings", color="#1672a7")


def filter_alerts(frame, key):
    if frame.empty:
        return frame
    filters = st.columns(3)
    with filters[0]:
        types = st.multiselect("Anomaly type", sorted(frame["AnomalyType"].dropna().unique()), key=f"{key}_type")
    with filters[1]:
        known = set(frame["Severity"].dropna().unique())
        levels = [item for item in SEVERITIES if item in known] + sorted(known.difference(SEVERITIES))
        severities = st.multiselect("Severity", levels, key=f"{key}_severity")
    with filters[2]:
        weather_options = sorted(frame["WeatherCondition"].dropna().unique())
        weather = st.multiselect("Weather", weather_options, key=f"{key}_weather", disabled=not weather_options)
    for column, chosen in (("AnomalyType", types), ("Severity", severities), ("WeatherCondition", weather)):
        if chosen:
            frame = frame.loc[frame[column].isin(chosen)]
    return frame


def show_alerts(alerts):
    st.subheader("Saved Stream Analytics alerts")
    data = filter_alerts(alerts, "alerts")
    if data.empty:
        st.info("No alert windows match this selection.")
        return
    st.dataframe(
        data.drop(columns=["Latitude", "Longitude"]), hide_index=True, width="stretch",
        column_config={"DetectedAt": st.column_config.DatetimeColumn("Window end (UTC)", timezone="UTC")},
    )


def interactive_dashboard(alerts):
    st.subheader("Time Traffic Analysis")
    data = filter_alerts(alerts, "analysis")
    if data.empty:
        st.info("No saved anomalies match this selection.")
        return
    columns = st.columns(3)
    with columns[0]:
        metric("Total anomalies", len(data), places=0)
    with columns[1]:
        metric("Avg speed", data["AvgSpeed"].mean(), " km/h")
    with columns[2]:
        metric("Max congestion", data["MaxCongestion"].max(), "%")
    trends, details = st.columns([1.25, 1])

    with trends:
        st.markdown("**Anomaly counts over time**")
        counts = data.groupby(["DetectedAt", "AnomalyType"], as_index=False).size().rename(columns={"size": "Windows"})
        st.plotly_chart(
            px.line(counts, x="DetectedAt", y="Windows", color="AnomalyType", markers=True,
                    labels={"DetectedAt": "Window end (UTC)", "AnomalyType": "Type"},
                    color_discrete_sequence=COLORS),
            width="stretch", key="anomaly_trend",
        )
        st.markdown("**Hourly speed totals**")
        st.caption("Sum of window maximum speeds and sum of window minimum speeds.")
        hourly = data.groupby(data["DetectedAt"].dt.floor("h"))[["MaxSpeed", "MinSpeed"]].sum(min_count=1)
        st.area_chart(hourly.rename(columns={"MaxSpeed": "Sum of max speeds", "MinSpeed": "Sum of min speeds"}),
                      stack=False, x_label="UTC hour", y_label="Summed speeds")

    with details:
        st.markdown("**Severity breakdown**")
        breakdown = (data.groupby(["AnomalyType", "Severity"], as_index=False)
                     .agg(Windows=("EventID", "size"), MeanSpeed=("AvgSpeed", "mean")))
        st.dataframe(
            breakdown, hide_index=True, width="stretch",
            column_config={"MeanSpeed": st.column_config.NumberColumn("Avg km/h", format="%.1f")},
        )
        st.markdown("**Anomalies by location**")
        points = (data.groupby("LocationID", as_index=False)
                  .agg(LocationName=("LocationName", "first"), Latitude=("Latitude", "first"),
                       Longitude=("Longitude", "first"), Count=("EventID", "size")))
        location_map(points, "Count", "Marker size reflects the selected anomaly count.")


def main():
    st.set_page_config(page_title="Cairo Traffic Dashboard", layout="wide", initial_sidebar_state="expanded")
    st.title("Cairo Traffic Dashboard")
    st.caption("Live observations from Event Hubs · Five-minute anomalies from Azure SQL")

    reader = live_reader()
    connection_string = setting("TRAFFIC_EVENT_HUB_LISTEN")
    consumer_group = setting("TRAFFIC_CONSUMER_GROUP")
    hub = setting("TRAFFIC_EVENT_HUB_NAME", "traffic_events")
    with st.sidebar:
        st.header("Live observations")
        st.caption(f"Event Hub · {hub}")
        st.caption(f"Consumer group · {consumer_group}" if consumer_group else "Set a dedicated consumer group.")
        if not connection_string or not consumer_group:
            st.info("Set TRAFFIC_EVENT_HUB_LISTEN and TRAFFIC_CONSUMER_GROUP before starting the reader.")
        start, stop = st.columns(2)
        if start.button("Start live", disabled=not (connection_string and consumer_group)):
            reader.start(connection_string, consumer_group, hub)
        if stop.button("Stop live"):
            reader.stop()
        live_hours = st.selectbox("Live history", (1, 6, HISTORY_HOURS), index=2, format_func=lambda n: f"Last {n} h")
        st.divider()
        st.header("Saved anomalies")
        period = st.selectbox("SQL time range", list(PERIODS), index=2)
        if st.button("Read from Azure SQL", type="primary"):
            try:
                with st.spinner("Reading dbo.Anomalies. Complete Microsoft sign-in if prompted."):
                    frame, limited, has_weather = read_sql_alerts(PERIODS[period])
            except Exception as error:
                st.error(sql_error(error))
            else:
                st.session_state["azure_alerts"] = (period, frame, limited, has_weather, datetime.now(UTC))

    @st.fragment(run_every=LIVE_REFRESH_SECONDS)
    def dashboard():
        traffic, status, skipped = reader.snapshot()
        if not traffic.empty:
            traffic = traffic.loc[traffic["EnqueuedAt"] >= datetime.now(UTC) - timedelta(hours=live_hours)]
        saved = st.session_state.get("azure_alerts")
        sql_loaded = saved is not None and saved[0] == period
        alerts = saved[1] if sql_loaded else pd.DataFrame(columns=ALERT_COLUMNS)
        locations = (pd.concat([traffic[["LocationID", "LocationName"]], alerts[["LocationID", "LocationName"]]])
                     .dropna().drop_duplicates("LocationID").set_index("LocationID")["LocationName"].to_dict())
        location = st.selectbox("Location", [None, *sorted(locations, key=lambda key: (locations[key], key))],
                                format_func=lambda key: "All locations" if key is None else locations[key])
        if location is not None:
            traffic = traffic.loc[traffic["LocationID"] == location]
            alerts = alerts.loc[alerts["LocationID"] == location]

        overview_tab, map_tab, analytics_tab, alerts_tab, interactive_tab = st.tabs(
            ["Overview", "Map", "Analytics", "Alerts", "Interactive Dashboard"]
        )
        with overview_tab:
            st.caption(f"{status} In-memory live history retains up to {MAX_ROWS:,} readings.")
            if skipped:
                st.caption(f"Skipped {skipped:,} malformed observations.")
            overview(traffic)
        with map_tab:
            location_map(traffic.drop_duplicates("LocationID"), "CongestionPercentage",
                         "Latest received reading per road · teal below 80%, amber 80% to below 100%, red 100% and above.")
        with analytics_tab:
            raw_analytics(traffic)
        for tab, view in ((alerts_tab, show_alerts), (interactive_tab, interactive_dashboard)):
            with tab:
                if not sql_loaded:
                    st.info("Choose Read from Azure SQL in the sidebar for this time range.")
                    continue
                _, _, limited, has_weather, checked = saved
                st.caption(f"dbo.Anomalies · {period} · Last successful read {checked:%Y-%m-%d %H:%M:%S} UTC")
                if limited:
                    st.caption(f"Showing the newest {MAX_ROWS:,} SQL anomaly rows before location and category filters.")
                if not has_weather:
                    st.caption("The connected database has no WeatherCondition column on dbo.Anomalies.")
                view(alerts)

    dashboard()


if __name__ == "__main__":
    main()
