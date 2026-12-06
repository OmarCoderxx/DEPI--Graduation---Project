"""Read Cairo traffic from Azure Event Hubs and email alerts from closed windows."""

import asyncio
from contextlib import closing
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from html import escape
from itertools import groupby
import math
import os
from pathlib import Path
import smtplib
import sqlite3
import ssl
from threading import Event, Lock, Thread

from azure.eventhub import TransportType, parse_connection_string
from azure.eventhub.aio import EventHubConsumerClient
from azure.eventhub.exceptions import AuthenticationError, EventHubError
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st


NAMESPACE = "traffic-namespace-spain.servicebus.windows.net"
EVENT_HUB = "traffic_events"
ALERT_EMAIL = "omarbayoud111@gmail.com"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SECOND = 1_000_000
FIVE_MINUTES = 300 * SECOND
WINDOW_GRACE = 15 * SECOND
HISTORY = 24 * 60 * 60 * SECOND
MAX_ROWS = 5000
SEVERITIES = {"low": 1, "medium": 2, "high": 3, "critical": 4}

SCHEMA = """
CREATE TABLE IF NOT EXISTS Traffic (
    PartitionID TEXT NOT NULL,
    SequenceNumber INTEGER NOT NULL,
    EnqueuedAt INTEGER NOT NULL,
    ObservedAt INTEGER NOT NULL,
    WindowEnd INTEGER NOT NULL,
    LocationID TEXT NOT NULL,
    LocationName TEXT NOT NULL,
    Latitude REAL NOT NULL,
    Longitude REAL NOT NULL,
    VehicleCount INTEGER,
    AverageSpeedKMH REAL NOT NULL,
    CongestionPercentage REAL NOT NULL,
    TrafficIncident TEXT NOT NULL,
    DominantVehicleType TEXT,
    PRIMARY KEY (PartitionID, SequenceNumber, EnqueuedAt)
);
CREATE INDEX IF NOT EXISTS Traffic_Windows ON Traffic(WindowEnd);
CREATE INDEX IF NOT EXISTS Traffic_Arrival ON Traffic(EnqueuedAt DESC);
CREATE TABLE IF NOT EXISTS EmailWindows (
    WindowEnd INTEGER PRIMARY KEY,
    LeaseUntil INTEGER NOT NULL,
    SentAt INTEGER
);
"""

# Local translation of the saved TrafficAnomalyJob query. WindowEnd is the UTC
# end of the original TumblingWindow, stored as integer microseconds.
ALERT_QUERY = """
WITH TrafficStats AS (
    SELECT WindowEnd, LocationID, LocationName, Latitude, Longitude,
        AVG(AverageSpeedKMH) AS AvgSpeed,
        MAX(AverageSpeedKMH) AS MaxSpeed,
        MIN(AverageSpeedKMH) AS MinSpeed,
        MAX(CongestionPercentage) AS MaxCongestion,
        MAX(TrafficIncident COLLATE BINARY) AS Incident,
        COUNT(*) AS Readings
    FROM Traffic
    WHERE WindowEnd > ? AND WindowEnd <= ? AND EnqueuedAt <= WindowEnd + ?
    GROUP BY WindowEnd, LocationID, LocationName, Latitude, Longitude
),
AnomalyData AS (
    SELECT 'EVT_' || LocationID || '_' ||
                strftime('%H%M%S', WindowEnd / 1000000, 'unixepoch') AS EventID,
           *,
        CASE
            WHEN Incident IN ('Major Accident', 'Road Closure') THEN 'critical_incident'
            WHEN AvgSpeed < 15 THEN 'severe_congestion'
            WHEN MaxCongestion > 100 THEN 'high_congestion'
            WHEN MaxSpeed > 90 THEN 'high_speed'
            WHEN (MaxSpeed - MinSpeed) > 30 THEN 'volatile_traffic'
            WHEN Incident <> 'None' THEN 'minor_incident'
            ELSE 'normal'
        END AS AnomalyType,
        CASE
            WHEN Incident IN ('Major Accident', 'Road Closure') THEN 'critical'
            WHEN AvgSpeed < 15 OR MaxCongestion > 100 THEN 'high'
            WHEN MaxSpeed > 90 OR (MaxSpeed - MinSpeed) > 30 THEN 'medium'
            WHEN Incident <> 'None' THEN 'low'
            ELSE 'normal'
        END AS Severity,
        CAST(CASE
            WHEN Incident IN ('Major Accident', 'Road Closure') THEN 100
            WHEN AvgSpeed < 15 THEN AvgSpeed
            WHEN MaxCongestion > 100 THEN MaxCongestion
            WHEN MaxSpeed > 90 THEN MaxSpeed
            WHEN (MaxSpeed - MinSpeed) > 30 THEN (MaxSpeed - MinSpeed)
            ELSE NULL
        END AS REAL) AS Value
    FROM TrafficStats
)
SELECT EventID, WindowEnd, LocationID, LocationName, Latitude, Longitude,
    AnomalyType, Severity, Value, Incident, AvgSpeed, MaxSpeed, MinSpeed, MaxCongestion, Readings
FROM AnomalyData
WHERE AnomalyType <> 'normal'
"""


def utc_us(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return (value - EPOCH) // timedelta(microseconds=1)


def utc_label(value: int) -> str:
    return (EPOCH + timedelta(microseconds=value)).strftime("%Y-%m-%d %H:%M:%S UTC")


def normalize_event(partition_id, message):
    event = message.body_as_json()
    observed = utc_us(datetime.fromisoformat(event["Timestamp"]))
    enqueued = utc_us(message.enqueued_time)
    # A reading exactly at the boundary belongs to the window that just ended.
    window_end = (observed + FIVE_MINUTES - 1) // FIVE_MINUTES * FIVE_MINUTES
    latitude, longitude, speed, congestion = (
        float(event[field]) for field in ("Latitude", "Longitude", "AverageSpeedKMH", "CongestionPercentage")
    )
    if not all(math.isfinite(value) for value in (latitude, longitude, speed, congestion)):
        raise ValueError("Traffic metrics must be finite")
    location_id, name, incident = (event[field] for field in ("LocationID", "LocationName", "TrafficIncident"))
    if not all(isinstance(value, str) and value for value in (location_id, name, incident)):
        raise ValueError("Location and incident fields must be strings")
    count = event.get("VehicleCount")
    if count is not None:
        count = int(count)
        if not -(2**63) <= count < 2**63:
            raise ValueError("VehicleCount is outside the supported integer range")
    vehicle_type = event.get("DominantVehicleType")
    return (
        partition_id, int(message.sequence_number), enqueued, observed, window_end,
        location_id, name, latitude, longitude, count,
        speed, congestion, incident, vehicle_type if isinstance(vehicle_type, str) else None,
    )


def send_summary(password, window_end, alerts):
    level = max((row["Severity"] for row in alerts), key=SEVERITIES.get)
    message = EmailMessage()
    message["From"] = ALERT_EMAIL
    message["To"] = ALERT_EMAIL
    message["Subject"] = f"Cairo traffic | {level.upper()} | {utc_label(window_end)}"
    body = [f"Five-minute window ending {utc_label(window_end)}", f"Source: {EVENT_HUB} on {NAMESPACE}", ""]
    for row in alerts:
        body.append(
            f"{row['LocationName']} ({row['LocationID']}) | {row['Severity'].upper()} | {row['AnomalyType']}\n"
            f"Average speed {row['AvgSpeed']:.1f} km/h · Peak congestion {row['MaxCongestion']:.1f}%\n"
            f"Incident: {row['Incident']} · Readings: {row['Readings']}\n"
        )
    message.set_content("\n".join(body))
    smtp = smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=12, context=ssl.create_default_context())
    try:
        smtp.login(ALERT_EMAIL, password)
        smtp.send_message(message)
    finally:
        smtp.close()


class LiveMonitor:
    def __init__(self, database):
        self.database = database
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with closing(self.open_database()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)
        self.thread = None
        self.stop_signal = Event()
        self.start_lock = Lock()
        self.status = "Ready to connect to Event Hubs."
        self.mail_status = "Email sending is off."
        self.closed_through = 0
        self.alerts_through = 0
        self.skipped = 0

    def open_database(self):
        db = sqlite3.connect(self.database, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    @property
    def running(self):
        return self.thread is not None and self.thread.is_alive()

    def start(self, connection_string, consumer_group, email_password):
        with self.start_lock:
            if self.running:
                return
            self.stop_signal.clear()
            self.status = "Connecting to Event Hubs…"
            self.mail_status = "Email ready. Waiting for a new closed window." if email_password else "Email sending is off."
            self.thread = Thread(
                target=self.run, args=(connection_string, consumer_group, email_password), daemon=True,
            )
            self.thread.start()

    def stop(self):
        self.stop_signal.set()

    def run(self, connection_string, consumer_group, email_password):
        try:
            asyncio.run(self.receive(connection_string, consumer_group, email_password))

        except AuthenticationError as error:
            self.status = f"Authentication failed: {error!r}"

        except (EventHubError, OSError, ValueError) as error:
            self.status = f"Event Hub error: {type(error).__name__}: {error}"

        except sqlite3.Error as error:
            self.status = f"Database error: {error!r}"

        except Exception as error:
            self.status = f"Unexpected reader error: {type(error).__name__}: {error!r}"

        else:
            if self.stop_signal.is_set():
                self.status = "Event Hubs reader stopped."
            else:
                self.status = "Event Hubs disconnected. Choose Start / Resume to reconnect."

    async def receive(self, connection_string, consumer_group, email_password):
        started_at = datetime.now(UTC)
        starting_position = started_at - timedelta(minutes=15)
        email_since = utc_us(started_at)
        partition_progress = {}
        next_mail_attempt = 0
        next_prune = 0

        async def receive_batch(context, messages):
            partition_id = context.partition_id
            events = []
            progress = partition_progress.get(partition_id, 0)
            for message in messages:
                try:
                    if message.enqueued_time is not None:
                        progress = max(progress, utc_us(message.enqueued_time))
                    events.append(normalize_event(partition_id, message))
                except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
                    self.skipped += 1
            if events:
                with closing(self.open_database()) as db, db:
                    db.executemany(
                        "INSERT OR IGNORE INTO Traffic VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", events,
                    )
            partition_progress[partition_id] = progress if messages else utc_us(datetime.now(UTC))

        async def on_error(context, error):
            if context is None:
                partition_progress.clear()
            else:
                partition_progress.pop(context.partition_id, None)
            self.status = f"Event Hubs is retrying ({type(error).__name__}). Check the connection or consumer group."

        async with EventHubConsumerClient.from_connection_string(
            connection_string, consumer_group=consumer_group, transport_type=TransportType.AmqpOverWebsocket,
        ) as client:
            partitions = await client.get_partition_ids()
            if not partitions:
                raise ValueError("The Event Hub has no readable partitions")
            self.status = "Connected to Event Hubs. Catching up with recent events…"
            receiver = asyncio.create_task(client.receive_batch(
                on_event_batch=receive_batch,
                on_error=on_error,
                starting_position=starting_position,
                max_wait_time=2,
                max_batch_size=100,
            ))
            try:
                while not self.stop_signal.is_set():
                    done, _ = await asyncio.wait({receiver}, timeout=2)
                    if done:
                        receiver.result()
                        return
                    now = utc_us(datetime.now(UTC))
                    if now >= next_prune:
                        with closing(self.open_database()) as db, db:
                            db.execute("DELETE FROM Traffic WHERE WindowEnd <= ?", (now - HISTORY,))
                            db.execute("DELETE FROM EmailWindows WHERE WindowEnd <= ?", (now - 7 * HISTORY,))
                        next_prune = now + 600 * SECOND
                    if not all(partition in partition_progress for partition in partitions):
                        continue
                    progress = min(now, *(partition_progress[partition] for partition in partitions))
                    self.closed_through = max(self.closed_through, progress - WINDOW_GRACE)
                    if progress >= now - 10 * SECOND:
                        self.status = f"Receiving live events from {EVENT_HUB}."
                    if email_password and now >= next_mail_attempt and not self.stop_signal.is_set():
                        await asyncio.to_thread(self.deliver_windows, email_password, email_since, progress - WINDOW_GRACE)
                        next_mail_attempt = now + (90 if self.mail_status.startswith("Gmail error") else 5) * SECOND
            finally:
                receiver.cancel()
                await asyncio.gather(receiver, return_exceptions=True)

    def deliver_windows(self, password, since, through):
        with closing(self.open_database()) as db:
            rows = db.execute(ALERT_QUERY + " ORDER BY WindowEnd, LocationID", (since, through, WINDOW_GRACE)).fetchall()
            for window_end, entries in groupby(rows, key=lambda row: row["WindowEnd"]):
                if self.stop_signal.is_set():
                    return
                now = utc_us(datetime.now(UTC))
                with db:
                    claimed = db.execute(
                        """INSERT INTO EmailWindows(WindowEnd, LeaseUntil) VALUES (?, ?)
                           ON CONFLICT(WindowEnd) DO UPDATE SET LeaseUntil=excluded.LeaseUntil
                           WHERE EmailWindows.SentAt IS NULL AND EmailWindows.LeaseUntil <= ?""",
                        (window_end, now + 120 * SECOND, now),
                    ).rowcount
                if not claimed:
                    continue
                try:
                    send_summary(password, window_end, list(entries))
                except (OSError, smtplib.SMTPException) as error:
                    self.mail_status = f"Gmail error ({type(error).__name__}). Check your App Password and try again."
                    return
                with db:
                    db.execute("UPDATE EmailWindows SET SentAt = ? WHERE WindowEnd = ?", (now, window_end))
                self.mail_status = f"Gmail accepted the alert for {utc_label(window_end)}."

    def snapshot(self):
        with closing(self.open_database()) as db:
            traffic = pd.read_sql_query(
                "SELECT * FROM Traffic ORDER BY EnqueuedAt DESC, PartitionID, SequenceNumber DESC LIMIT ?", db,
                params=(MAX_ROWS,),
            )
            closed_through = self.closed_through if self.running else 0
            if not closed_through:
                # Not connected to Event Hubs: close windows using the latest data already saved in SQLite.
                latest = db.execute("SELECT MAX(EnqueuedAt) FROM Traffic").fetchone()[0]
                closed_through = latest - WINDOW_GRACE if latest else 0
            self.alerts_through = closed_through
            alerts = pd.read_sql_query(
                ALERT_QUERY + " ORDER BY WindowEnd DESC, LocationID LIMIT ?", db,
                params=(utc_us(datetime.now(UTC)) - HISTORY, closed_through, WINDOW_GRACE, MAX_ROWS),
            )
        for column in ("EnqueuedAt", "ObservedAt"):
            traffic[column] = pd.to_datetime(traffic[column], unit="us", utc=True)
        alerts["WindowEnd"] = pd.to_datetime(alerts["WindowEnd"], unit="us", utc=True)
        return traffic, alerts


@st.cache_resource
def monitor():
    data_dir = Path(os.getenv("LOCALAPPDATA") or Path.home()) / "CairoTrafficMonitor"
    return LiveMonitor(data_dir / "traffic.sqlite3")


GREEN = "#22c55e"
RED = "#ef4444"
SPEED_LIMIT = 90  # same threshold the alert query uses for high_speed (display only)
SEVERITY_COLORS = {"critical": "#ef4444", "high": "#f97316", "medium": "#f59e0b", "low": "#38bdf8"}

CSS = """
<style>
#MainMenu, footer {visibility: hidden;}
[data-testid="stAppDeployButton"] {display: none;}
/* The native header contains the control that reopens the collapsed sidebar. */
header[data-testid="stHeader"] {background: transparent;}
.stApp {
    background-color: #090d16;
    background-image:
        radial-gradient(900px 520px at 6% -6%, rgba(56,189,248,.18), transparent 60%),
        radial-gradient(800px 520px at 96% 0%, rgba(129,140,248,.16), transparent 60%),
        radial-gradient(1000px 600px at 50% 115%, rgba(34,197,94,.08), transparent 60%),
        linear-gradient(rgba(255,255,255,.03) 1px, transparent 1px),
        linear-gradient(90deg, rgba(255,255,255,.03) 1px, transparent 1px);
    background-size: auto, auto, auto, 46px 46px, 46px 46px;
    background-attachment: fixed;
}
.stApp::before {
    content: ""; position: fixed; inset: 0; pointer-events: none; z-index: 0;
    background: radial-gradient(ellipse at center, transparent 55%, rgba(0,0,0,.45) 100%);
}
.block-container {position: relative; z-index: 1; padding-top: 3.8rem; padding-bottom: 1rem; max-width: 1400px;}
section[data-testid="stSidebar"] {background: #0d1322; border-right: 1px solid #263048;}
section[data-testid="stSidebar"] [data-testid="stSidebarCollapseButton"] {visibility: visible;}

.topbar {
    display: flex; align-items: center; justify-content: space-between;
    padding: 14px 20px; margin-bottom: 14px; border-radius: 14px;
    background: linear-gradient(90deg, #172036 0%, #111827 100%); border: 1px solid #263048;
}
.topbar .title {font-size: 1.25rem; font-weight: 700; color: #f3f4f6; letter-spacing: .3px;}
.topbar .sub {font-size: .75rem; color: #94a3b8; margin-top: 2px;}
.live {
    display: flex; align-items: center; gap: 8px;
    font-size: .72rem; font-weight: 700; letter-spacing: 1.5px; color: #22c55e;
    background: rgba(34,197,94,.10); border: 1px solid rgba(34,197,94,.35);
    padding: 6px 12px; border-radius: 999px;
}
.live i {width: 8px; height: 8px; border-radius: 50%; background: #22c55e; animation: pulse 1.6s infinite;}
.live.off {color: #94a3b8; background: rgba(148,163,184,.10); border-color: rgba(148,163,184,.35);}
.live.off i {background: #94a3b8; animation: none;}
@keyframes pulse {
    0% {box-shadow: 0 0 0 0 rgba(34,197,94,.6);}
    70% {box-shadow: 0 0 0 8px rgba(34,197,94,0);}
    100% {box-shadow: 0 0 0 0 rgba(34,197,94,0);}
}

.stTabs [data-baseweb="tab-list"] {gap: 8px; border-bottom: 1px solid #263048;}
.stTabs [data-baseweb="tab"] {height: 42px; padding: 0 18px; border-radius: 10px 10px 0 0; color: #94a3b8; font-weight: 600;}
.stTabs [aria-selected="true"] {color: #f3f4f6 !important; background: rgba(56,189,248,.10);}
.stTabs [data-baseweb="tab-highlight"] {background-color: #38bdf8;}

.section {font-size: .78rem; font-weight: 700; color: #94a3b8; text-transform: uppercase; letter-spacing: 2px; margin: 18px 0 8px 2px;}

.status-card {
    border-radius: 16px; padding: 16px 20px 18px 20px; border: 1.5px solid var(--c);
    background: linear-gradient(135deg, var(--bg) 0%, rgba(17,24,39,.6) 100%); box-shadow: 0 0 24px var(--glow);
}
.status-head {display: flex; align-items: center; gap: 10px; margin-bottom: 14px;}
.status-dot {width: 10px; height: 10px; border-radius: 50%; background: var(--c); box-shadow: 0 0 10px var(--c);}
.status-label {font-size: .8rem; font-weight: 800; letter-spacing: 1.8px; color: var(--c);}
.status-sub {font-size: .72rem; color: #9ca3af; margin-left: auto;}
.grid {display: grid; grid-template-columns: repeat(5, 1fr); gap: 12px;}
.cell {background: rgba(255,255,255,0.04); border: 1px solid rgba(255,255,255,0.07); border-radius: 12px; padding: 10px 14px;}
.cell .k {font-size: .66rem; color: #94a3b8; text-transform: uppercase; letter-spacing: 1.2px;}
.cell .v {font-size: 1.05rem; font-weight: 600; color: #f3f4f6; margin-top: 3px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;}

.kpi {background: linear-gradient(160deg, #1a2133 0%, #131a29 100%); border: 1px solid #263048; border-left: 3px solid var(--a); border-radius: 12px; padding: 12px 16px;}
.kpi .k {font-size: .66rem; color: #94a3b8; text-transform: uppercase; letter-spacing: 1.2px;}
.kpi .v {font-size: 1.3rem; font-weight: 700; color: #f3f4f6; margin-top: 3px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;}

.alert-item {display: flex; align-items: center; gap: 14px; padding: 10px 14px; margin-bottom: 8px; border-radius: 12px; border: 1px solid var(--c); background: var(--bg);}
.alert-item .badge {font-size: .62rem; font-weight: 800; letter-spacing: 1.4px; color: var(--c); border: 1px solid var(--c); border-radius: 999px; padding: 3px 9px;}
.alert-item .main {font-weight: 600; color: #f3f4f6; font-size: .92rem;}
.alert-item .meta {font-size: .72rem; color: #94a3b8; margin-left: auto; white-space: nowrap;}

div[data-testid="stVerticalBlockBorderWrapper"] {border-radius: 14px; border-color: #263048 !important; background: rgba(17,24,39,.55);}
.foot {text-align: center; font-size: .72rem; color: #64748b; margin-top: 14px;}
@media (max-width: 900px) {.grid {grid-template-columns: repeat(2, 1fr);}}
</style>
"""

# uirevision keeps zoom/axes state between refreshes; transition 0 stops animated re-draws (the "shaking").
chart_layout = dict(
    template="plotly_dark", height=320, margin=dict(l=10, r=10, t=10, b=10),
    paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
    font=dict(size=11, color="#cbd5e1"),
    xaxis=dict(gridcolor="rgba(255,255,255,0.05)"), yaxis=dict(gridcolor="rgba(255,255,255,0.05)"),
    uirevision="keep", transition=dict(duration=0),
)
base_layout = {k: v for k, v in chart_layout.items() if k not in ("xaxis", "yaxis")}


def inject_style():
    st.markdown(CSS, unsafe_allow_html=True)


def cell(label, value):
    return f'<div class="cell"><div class="k">{escape(str(label))}</div><div class="v">{escape(str(value))}</div></div>'


def kpi(label, value, accent="#38bdf8"):
    return (f'<div class="kpi" style="--a:{accent}"><div class="k">{escape(str(label))}</div>'
            f'<div class="v">{escape(str(value))}</div></div>')


def section(text):
    st.markdown(f'<div class="section">{escape(text)}</div>', unsafe_allow_html=True)


def plot(fig, key):
    st.plotly_chart(fig, width="stretch", key=key)


def header(service):
    live = service.running
    st.markdown(
        '<div class="topbar"><div><div class="title">🚦 Cairo Traffic Dashboard</div>'
        '<div class="sub">Live Event Hubs readings and five-minute anomaly windows</div></div>'
        f'<div class="live{"" if live else " off"}"><i></i>{"LIVE" if live else "OFFLINE"}</div></div>',
        unsafe_allow_html=True,
    )


COLUMN_NAMES = {}  # table column names are shown as they are in the database
NUMBER_FORMAT = {"AverageSpeedKMH": "{:.1f}", "CongestionPercentage": "{:.1f}"}


def speed_rows(row):
    color = "rgba(239,68,68,0.20)" if row["AverageSpeedKMH"] > SPEED_LIMIT else "rgba(34,197,94,0.08)"
    return [f"background-color: {color}"] * len(row)


def show_map(traffic):
    locations = traffic.sort_values("ObservedAt", ascending=False).drop_duplicates("LocationID").copy()
    locations = locations.loc[locations["Latitude"].between(-90, 90) & locations["Longitude"].between(-180, 180)]
    if locations.empty:
        st.info("Waiting for locations from Event Hubs.")
        return
    locations = locations.assign(
        fill_color=locations["AverageSpeedKMH"].map(
            lambda value: [239, 68, 68, 220] if value > SPEED_LIMIT else [34, 197, 94, 220]
        )
    )
    layer = pdk.Layer(
        "ScatterplotLayer", data=locations[["Latitude", "Longitude", "LocationName", "AverageSpeedKMH",
                                            "CongestionPercentage", "VehicleCount", "fill_color"]],
        get_position="[Longitude, Latitude]", get_fill_color="fill_color",
        get_radius="(CongestionPercentage + 5) * 20", radius_min_pixels=7,
        pickable=True, auto_highlight=True,
    )
    viewpoint = pdk.ViewState(
        latitude=locations["Latitude"].mean(), longitude=locations["Longitude"].mean(), zoom=11, pitch=30,
    )
    deck = pdk.Deck(
        layers=[layer], initial_view_state=viewpoint, map_provider="carto", map_style="dark",
        tooltip={"text": "{LocationName}\nSpeed: {AverageSpeedKMH} km/h\nCongestion: {CongestionPercentage}%\nVehicles: {VehicleCount}"},
    )
    with st.container(border=True):
        st.markdown(
            f'<span style="color:{GREEN}">●</span> Normal &nbsp;&nbsp; '
            f'<span style="color:{RED}">●</span> Over speed limit ({SPEED_LIMIT} km/h) '
            '<span style="color:#94a3b8;font-size:.75rem">&nbsp;(circle size = congestion)</span>',
            unsafe_allow_html=True,
        )
        st.pydeck_chart(deck)

    section("Roads Status")
    table = locations[["LocationName", "VehicleCount", "AverageSpeedKMH", "CongestionPercentage",
                       "TrafficIncident"]].sort_values("AverageSpeedKMH", ascending=False).reset_index(drop=True)
    table = table.rename(columns=COLUMN_NAMES)
    styled = table.style.apply(speed_rows, axis=1).format(NUMBER_FORMAT, na_rep="—")
    st.dataframe(styled, hide_index=True, width="stretch")


PERIODS = {  # label: (minutes back, trend bucket in seconds)
    "Last 5 minutes": (5, 15),
    "Last 15 minutes": (15, 30),
    "Last 1 hour": (60, 60),
    "Last 6 hours": (360, 300),
    "Last 24 hours": (1440, 300),
}


def analytics_data(service, minutes, bucket_seconds, until, locations=(), vehicle_types=()):
    """Everything the Analytics tab shows, queried straight from SQLite for the chosen time window."""
    # Fixed window: only rows from [until - minutes, until]; data arriving later is ignored.
    since = until - minutes * 60 * SECOND
    bucket = bucket_seconds * SECOND
    where = "WHERE EnqueuedAt >= ? AND EnqueuedAt <= ?"
    extra = []  # slicer filters (empty = All)
    if locations:
        where += f" AND LocationName IN ({','.join('?' * len(locations))})"
        extra += list(locations)
    if vehicle_types:
        where += f" AND DominantVehicleType IN ({','.join('?' * len(vehicle_types))})"
        extra += list(vehicle_types)
    with closing(service.open_database()) as db:
        total, warnings, max_speed, avg_speed = db.execute(
            f"SELECT COUNT(*), COALESCE(SUM(AverageSpeedKMH > ?), 0), COALESCE(MAX(AverageSpeedKMH), 0), "
            f"COALESCE(AVG(AverageSpeedKMH), 0) "
            f"FROM Traffic {where}", (SPEED_LIMIT, since, until, *extra)).fetchone()
        histogram = pd.read_sql_query(
            f"SELECT CAST(AverageSpeedKMH / 10 AS INTEGER) * 10 + 5 AS Speed, COUNT(*) AS Readings "
            f"FROM Traffic {where} GROUP BY 1 ORDER BY 1", db, params=(since, until, *extra))
        roads = pd.read_sql_query(
            f"SELECT LocationName, AVG(AverageSpeedKMH) AS AvgSpeed, MAX(AverageSpeedKMH) AS MaxSpeed, "
            f"AVG(CongestionPercentage) AS AvgCongestion, SUM(VehicleCount) AS Vehicles, COUNT(*) AS Readings "
            f"FROM Traffic {where} GROUP BY LocationName", db, params=(since, until, *extra))
        trend = pd.read_sql_query(
            f"SELECT (ObservedAt / ?) * ? AS Bucket, LocationName, AVG(AverageSpeedKMH) AS AvgSpeed, "
            f"AVG(CongestionPercentage) AS AvgCongestion, SUM(VehicleCount) AS Vehicles FROM Traffic {where} GROUP BY 1, LocationName ORDER BY 1",
            db, params=(bucket, bucket, since, until, *extra))
        vehicles = pd.read_sql_query(
            f"SELECT DominantVehicleType AS 'Vehicle type', COUNT(*) AS Count FROM Traffic "
            f"{where} AND DominantVehicleType IS NOT NULL GROUP BY 1 ORDER BY 2 DESC", db, params=(since, until, *extra))
    trend["Bucket"] = pd.to_datetime(trend["Bucket"], unit="us", utc=True)
    return {
        "total": int(total), "warnings": int(warnings), "max_speed": float(max_speed),
        "avg_speed": float(avg_speed),
        "histogram": histogram, "roads": roads,
        "trend": trend, "vehicle_types": vehicles,
    }


@st.cache_data(ttl=60, show_spinner=False)
def analytics_options(_service):
    """Values offered by the Analytics slicers."""
    with closing(_service.open_database()) as db:
        locations = [r[0] for r in db.execute("SELECT DISTINCT LocationName FROM Traffic ORDER BY 1")]
        vehicles = [r[0] for r in db.execute(
            "SELECT DISTINCT DominantVehicleType FROM Traffic WHERE DominantVehicleType IS NOT NULL ORDER BY 1")]
    return {"locations": locations, "vehicles": vehicles}


SLICER_PERIODS = {"All": None, "Last 15 minutes": 15, "Last hour": 60, "Last 6 hours": 360, "Last 24 hours": 1440}


def alert_slicers(alerts):
    """Power BI-style slicers for the Alerts tab. Nothing selected = All."""
    section("Time Traffic Analysis")
    c1, c2, c3, c4 = st.columns(4)
    period = c1.selectbox("DetectedAt", list(SLICER_PERIODS), key="sl_detected")
    picks = {}
    for col, field, key in ((c2, "AnomalyType", "sl_type"), (c3, "LocationName", "sl_location"),
                            (c4, "Severity", "sl_severity")):
        options = sorted(set(alerts[field]) | set(st.session_state.get(key, [])),
                         key=lambda v: (-SEVERITIES.get(v, 0), v))
        picks[field] = col.multiselect(field, options, key=key, placeholder="All")
    result = alerts
    minutes = SLICER_PERIODS[period]
    if minutes:
        result = result[result["WindowEnd"] >= pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=minutes)]
    for field, chosen in picks.items():
        if chosen:
            result = result[result[field].isin(chosen)]
    return result


INTERACTIVE_CSS = """
<style>
.st-key-interactive_dashboard {
    background: #10151e;
    padding: 12px;
    border: 1px solid #303948;
    border-radius: 12px;
    font-variant-numeric: tabular-nums;
}
.st-key-interactive_dashboard .id-title {
    color: #fff; font-size: 1.4rem; font-weight: 750; line-height: 1.12;
    margin: 4px 0 6px;
}
.st-key-interactive_dashboard .id-note {
    color: #acbad0; font-size: .76rem; line-height: 1.45; margin: 0;
}
.st-key-interactive_dashboard [class*="st-key-id_filter_"],
.st-key-interactive_dashboard [class*="st-key-id_panel_"] {
    background: #fff; color: #182230; padding: 9px 11px;
    border-radius: 6px; min-width: 0; height: auto !important;
}
.st-key-interactive_dashboard [class*="st-key-id_filter_"] label p {
    color: #253345 !important; font-weight: 650; font-size: .82rem;
}
.st-key-interactive_dashboard [class*="st-key-id_filter_"] [data-baseweb="select"] > div {
    background: #f3f6fa !important; color: #253345 !important; border-color: #d4dce8 !important;
}
.st-key-interactive_dashboard [class*="st-key-id_filter_"] [data-baseweb="select"] input,
.st-key-interactive_dashboard [class*="st-key-id_filter_"] [data-baseweb="select"] svg {
    color: #253345 !important;
}
.st-key-interactive_dashboard [class*="st-key-id_filter_"] [data-baseweb="select"] [data-baseweb="tag"] {
    background: #ddeafa; color: #183e75; max-width: 100%;
}
.st-key-interactive_dashboard .id-kpis {
    display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 8px; margin-bottom: 8px;
}
.st-key-interactive_dashboard .id-kpi {
    background: #fff; color: #182230; border-top: 3px solid #2676c9;
    border-radius: 6px; padding: 9px 10px 10px; min-width: 0;
}
.st-key-interactive_dashboard .id-kpi-label {
    font-size: .78rem; font-weight: 700; color: #495a70;
}
.st-key-interactive_dashboard .id-kpi-value {
    font-size: clamp(1.2rem, 2.25vw, 2rem); font-weight: 750; line-height: 1.15;
    white-space: nowrap;
}
.st-key-interactive_dashboard .id-kpi-unit {color: #54627a; font-size: .7rem; font-weight: 600;}
.st-key-interactive_dashboard .id-panel-title {
    color: #1b2737; font-size: .92rem; font-weight: 750; margin: 0;
}
.st-key-interactive_dashboard .id-panel-note {
    color: #536276; font-size: .73rem; line-height: 1.35; margin: 0;
}
.st-key-interactive_dashboard .id-table-scroll {overflow: auto; max-height: 230px;}
.st-key-interactive_dashboard table.id-table {
    border-collapse: collapse; width: 100%; font-size: .73rem; white-space: nowrap;
}
.st-key-interactive_dashboard table.id-table :is(th, td) {
    padding: 5px 8px; border-bottom: 1px solid #e1e7ef; text-align: right; color: #263345;
}
.st-key-interactive_dashboard table.id-table th[scope="row"] {text-align: left;}
.st-key-interactive_dashboard table.id-table thead {background: #f0f4f9;}
.st-key-interactive_dashboard table.id-table thead tr:first-child th {text-align: center;}
.st-key-interactive_dashboard table.id-table tbody tr:nth-child(even) {background: #f6f8fb;}
.st-key-interactive_dashboard table.id-table tfoot {background: #eaf1f9; font-weight: 700;}
.st-key-interactive_dashboard [data-testid="stPlotlyChart"] {min-width: 0;}
@media (max-width: 640px) {
    .st-key-interactive_dashboard {padding: 8px;}
    .st-key-interactive_dashboard .id-kpi {padding: 8px 6px;}
    .st-key-interactive_dashboard .id-kpi-label {font-size: .69rem;}
}
</style>
"""

INTERACTIVE_ANOMALY_COLORS = {
    "high_congestion": "#1185eb",
    "high_speed": "#193b97",
    "minor_incident": "#e5783e",
    "volatile_traffic": "#7a2496",
    "severe_congestion": "#ca3e57",
    "critical_incident": "#912640",
}


def interactive_slicers(alerts):
    """Use independent filter state so the existing Alerts tab keeps its selection."""
    with st.container(key="id_filter_date"):
        period = st.selectbox("DetectedAt", [*SLICER_PERIODS, "Custom dates"], key="id_period")
        dates = ()
        if period == "Custom dates":
            today = datetime.now(UTC).date()
            dates = st.date_input("Date range (UTC)", value=(today, today), key="id_dates")

    result = alerts
    if dates:
        start = pd.Timestamp(dates[0], tz="UTC")
        end = pd.Timestamp(dates[-1], tz="UTC") + pd.Timedelta(days=1)
        result = result.loc[(result["WindowEnd"] >= start) & (result["WindowEnd"] < end)]
    elif (minutes := SLICER_PERIODS.get(period)) is not None:
        result = result.loc[result["WindowEnd"] >= pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=minutes)]

    for field in ("AnomalyType", "LocationName", "Severity"):
        key = f"id_value_{field}"
        options = set(alerts[field].dropna()) | set(st.session_state.get(key, []))
        with st.container(key=f"id_filter_{field}"):
            selected = st.multiselect(
                field, sorted(options, key=lambda value: (-SEVERITIES.get(value, 0), value)),
                key=key, placeholder="All",
            )
        if selected:
            result = result.loc[result[field].isin(selected)]
    return result


def interactive_metric(label, value, unit=""):
    return (
        f'<div class="id-kpi"><div class="id-kpi-label">{label}</div>'
        f'<div class="id-kpi-value">{value}</div><div class="id-kpi-unit">{unit}</div></div>'
    )


def interactive_plot(fig, key, y_title, height, empty_message):
    fig.update_layout(
        template="plotly_white", height=height, paper_bgcolor="#ffffff", plot_bgcolor="#ffffff",
        font={"size": 11, "color": "#334155"}, margin={"l": 12, "r": 12, "t": 42, "b": 12},
        legend={"orientation": "h", "x": 0, "y": 1.03, "yanchor": "bottom", "font": {"size": 10}},
        uirevision=key, transition={"duration": 0},
        xaxis={"title": "Detected at (UTC)", "type": "date", "automargin": True, "gridcolor": "#e5ebf3"},
        yaxis={"title": y_title, "rangemode": "tozero", "automargin": True, "gridcolor": "#e5ebf3"},
    )
    if not fig.data:
        fig.update_xaxes(visible=False)
        fig.update_yaxes(visible=False)
        fig.add_annotation(text=empty_message, x=0.5, y=0.5, xref="paper", yref="paper", showarrow=False)
    st.plotly_chart(fig, theme=None, width="stretch", key=key, config={"displaylogo": False})


def interactive_anomaly_trend(alerts):
    counts = alerts.groupby(["WindowEnd", "AnomalyType"], sort=True).size().unstack(fill_value=0)
    fig = go.Figure()
    for anomaly, points in counts.items():
        fig.add_trace(go.Scatter(
            name=anomaly.replace("_", " "), x=points.index, y=points.values, mode="lines+markers",
            line={"color": INTERACTIVE_ANOMALY_COLORS.get(anomaly, "#52679f"), "width": 2.5},
            marker={"size": [5 if count else 0 for count in points]},
            hovertemplate="%{x|%b %d, %H:%M} UTC<br>%{y} anomalies<extra>%{fullData.name}</extra>",
        ))
    fig.update_yaxes(dtick=1)
    return fig


def interactive_speed_totals(alerts):
    hourly = alerts.groupby(alerts["WindowEnd"].dt.floor("h"))[["MaxSpeed", "MinSpeed"]].sum(min_count=1)
    fig = go.Figure()
    for field, label, color, fill in (
        ("MaxSpeed", "Sum of max speeds", "#1185eb", "rgba(17,133,235,0.36)"),
        ("MinSpeed", "Sum of min speeds", "#193b97", "rgba(25,59,151,0.28)"),
    ):
        values = hourly[field].dropna()
        if not values.empty:
            fig.add_trace(go.Scatter(
                name=label, x=values.index, y=values.values, mode="lines+markers", fill="tozeroy",
                fillcolor=fill, line={"color": color, "width": 2.5},
                hovertemplate="%{x|%b %d, %H:%M} UTC<br>%{y:,.1f}<extra>%{fullData.name}</extra>",
            ))
    return fig


def interactive_severity_matrix(alerts):
    if alerts.empty:
        st.markdown('<p class="id-panel-note">No matching anomalies.</p>', unsafe_allow_html=True)
        return
    grouped = alerts.groupby(["AnomalyType", "Severity"]).agg(Count=("EventID", "size"), Avg=("AvgSpeed", "mean"))
    totals = alerts.groupby("Severity").agg(Count=("EventID", "size"), Avg=("AvgSpeed", "mean"))
    levels = sorted(totals.index, key=lambda level: (-SEVERITIES.get(level, 0), level))

    def cells(stat):
        if stat is None:
            return "<td>—</td><td>—</td>"
        average = f"{stat.Avg:.2f}" if pd.notna(stat.Avg) else "—"
        return f"<td>{int(stat.Count):,}</td><td>{average}</td>"

    headings = "".join(f'<th colspan="2" scope="colgroup">{escape(level.title())}</th>' for level in levels)
    measures = "<th scope='col'>Count</th><th scope='col'>Avg km/h</th>" * len(levels)
    rows = []
    for name in grouped.index.get_level_values("AnomalyType").unique():
        values = "".join(cells(grouped.loc[(name, level)] if (name, level) in grouped.index else None)
                         for level in levels)
        rows.append(f'<tr><th scope="row">{escape(name.replace("_", " ").capitalize())}</th>{values}</tr>')
    total_cells = "".join(cells(totals.loc[level]) for level in levels)
    st.markdown(
        '<div class="id-table-scroll" tabindex="0"><table class="id-table" aria-label="Severity breakdown">'
        f'<thead><tr><th rowspan="2" scope="col">Anomaly type</th>{headings}</tr><tr>{measures}</tr></thead>'
        f'<tbody>{"".join(rows)}</tbody><tfoot><tr><th scope="row">Total</th>{total_cells}</tr></tfoot></table></div>',
        unsafe_allow_html=True,
    )


def interactive_location_map(alerts):
    valid = alerts["Latitude"].between(-90, 90) & alerts["Longitude"].between(-180, 180)
    locations = alerts.loc[valid].sort_values("WindowEnd", ascending=False).drop_duplicates("LocationID")
    if locations.empty:
        st.markdown('<p class="id-panel-note">No matching locations with coordinates.</p>', unsafe_allow_html=True)
        return

    totals = alerts.groupby("LocationID").agg(Anomalies=("EventID", "size"), Peak=("MaxCongestion", "max"))
    locations = locations[["LocationID", "LocationName", "Latitude", "Longitude"]].join(totals, on="LocationID")
    locations["Radius"] = locations["Anomalies"].map(lambda count: 100 * math.sqrt(count))
    locations["PeakLabel"] = locations["Peak"].map(lambda peak: f"{peak:.1f}%" if pd.notna(peak) else "—")
    layer = pdk.Layer(
        "ScatterplotLayer", data=locations, get_position="[Longitude, Latitude]",
        get_radius="Radius", radius_min_pixels=7, radius_max_pixels=26,
        get_fill_color=[0, 143, 116, 175], get_line_color=[255, 255, 255], stroked=True,
        line_width_min_pixels=1, pickable=True, auto_highlight=True,
    )
    latitude = locations["Latitude"]
    longitude = locations["Longitude"]
    span = max(latitude.max() - latitude.min(), longitude.max() - longitude.min(), 0.01)
    viewpoint = pdk.ViewState(
        latitude=(latitude.min() + latitude.max()) / 2,
        longitude=(longitude.min() + longitude.max()) / 2,
        zoom=max(1, min(13, math.log2(200 / span))),
    )
    deck = pdk.Deck(
        layers=[layer], initial_view_state=viewpoint, map_provider="carto", map_style="light",
        tooltip={"text": "{LocationName}\nAnomalies: {Anomalies}\nPeak congestion: {PeakLabel}"},
    )
    st.pydeck_chart(deck, height=382, width="stretch", key="id_cairo_map")


def show_interactive_dashboard(alerts):
    with st.container(key="interactive_dashboard"):
        st.markdown(INTERACTIVE_CSS, unsafe_allow_html=True)
        filters, charts, summary = st.columns([1.12, 2.7, 2.2], gap="small")
        with filters:
            st.markdown('<h2 class="id-title">Time Traffic Analysis</h2>', unsafe_allow_html=True)
            selected = interactive_slicers(alerts)
            st.markdown(
                '<p class="id-note">Closed 5-minute anomaly windows from the latest 24 hours. Times are UTC.</p>',
                unsafe_allow_html=True,
            )

        with charts:
            avg_speed = selected["AvgSpeed"].mean()
            max_congestion = selected["MaxCongestion"].max()
            st.markdown(
                '<div class="id-kpis">'
                + interactive_metric("Total Anomalies", f"{len(selected):,}", "windows")
                + interactive_metric("Avg Speed", f"{avg_speed:.2f}" if pd.notna(avg_speed) else "—", "km/h")
                + interactive_metric("Max Congestion", f"{max_congestion:.2f}" if pd.notna(max_congestion) else "—", "% of capacity")
                + "</div>",
                unsafe_allow_html=True,
            )
            with st.container(key="id_panel_trend"):
                st.markdown('<h3 class="id-panel-title">Anomaly counts over time</h3>', unsafe_allow_html=True)
                interactive_plot(interactive_anomaly_trend(selected), "id_count_trend", "Anomalies", 235,
                                 "No matching anomalies")
            with st.container(key="id_panel_speed"):
                st.markdown(
                    '<h3 class="id-panel-title">Hourly speed totals</h3>'
                    '<p class="id-panel-note">Sums of window maximum and minimum speeds.</p>',
                    unsafe_allow_html=True,
                )
                interactive_plot(interactive_speed_totals(selected), "id_speed_area", "Summed speeds", 207,
                                 "No matching speed readings")

        with summary:
            with st.container(key="id_panel_matrix"):
                st.markdown('<h3 class="id-panel-title">Severity breakdown</h3>', unsafe_allow_html=True)
                interactive_severity_matrix(selected)
            with st.container(key="id_panel_map"):
                st.markdown(
                    '<h3 class="id-panel-title">Anomalies by location</h3>'
                    '<p class="id-panel-note">Marker size shows anomaly count.</p>',
                    unsafe_allow_html=True,
                )
                interactive_location_map(selected)


def dashboard(service, shown_tabs):
    st.caption(service.status)
    if service.skipped:
        st.caption(f"Skipped {service.skipped} messages with missing or invalid traffic fields.")
    traffic, alerts = service.snapshot()
    sections = dict(zip(shown_tabs, st.tabs(shown_tabs))) if shown_tabs else {}

    if "Overview" in sections:
        with sections["Overview"]:
            if traffic.empty:
                st.info("Choose Start / Resume and run your traffic simulator to receive events.")
            else:
                latest = traffic.iloc[0]
                over = latest["AverageSpeedKMH"] > SPEED_LIMIT
                color, bg, glow = (RED, "rgba(239,68,68,0.14)", "rgba(239,68,68,0.28)") if over else \
                                  (GREEN, "rgba(34,197,94,0.12)", "rgba(34,197,94,0.20)")
                label = "WARNING • OVER SPEED LIMIT" if over else "NORMAL"

                section("Current Reading")
                st.markdown(
                    f'<div class="status-card" style="--c:{color};--bg:{bg};--glow:{glow};">'
                    f'<div class="status-head"><span class="status-dot"></span>'
                    f'<span class="status-label">{label}</span>'
                    f'<span class="status-sub">Speed limit: {SPEED_LIMIT} km/h</span></div><div class="grid">'
                    + cell("Road / Location", latest["LocationName"])
                    + cell("Speed", f'{latest["AverageSpeedKMH"]:.1f} km/h')
                    + cell("Congestion", f'{latest["CongestionPercentage"]:.1f}%')
                    + cell("Incident", latest["TrafficIncident"])
                    + cell("Observed", latest["ObservedAt"].strftime("%Y-%m-%d %H:%M:%S"))
                    + '</div></div>',
                    unsafe_allow_html=True,
                )

                recent = traffic.loc[traffic["EnqueuedAt"] >= datetime.now(UTC) - timedelta(minutes=5)]
                speed = recent["AverageSpeedKMH"].mean()
                congestion = recent["CongestionPercentage"].mean()
                warnings = int((traffic["AverageSpeedKMH"] > SPEED_LIMIT).sum())

                section("Traffic Overview")
                c1, c2, c3, c4, c5 = st.columns(5)
                c1.markdown(kpi("Loaded events", len(traffic), "#38bdf8"), unsafe_allow_html=True)
                c2.markdown(kpi("Events (last 5 min)", len(recent), "#818cf8"), unsafe_allow_html=True)
                c3.markdown(kpi("Avg speed (last 5 min)", f"{speed:.1f} km/h" if pd.notna(speed) else "—", GREEN),
                            unsafe_allow_html=True)
                c4.markdown(kpi("Avg congestion (last 5 min)", f"{congestion:.1f}%" if pd.notna(congestion) else "—",
                                "#f59e0b"), unsafe_allow_html=True)
                c5.markdown(kpi("Warnings", warnings, RED if warnings else GREEN), unsafe_allow_html=True)

                section("Recent Readings")
                columns = ["EnqueuedAt", "ObservedAt", "LocationName", "VehicleCount", "AverageSpeedKMH",
                           "CongestionPercentage", "TrafficIncident"]
                table = traffic[columns].head(50).copy()
                for column in ("EnqueuedAt", "ObservedAt"):
                    table[column] = table[column].dt.strftime("%Y-%m-%d %H:%M:%S")
                table = table.rename(columns=COLUMN_NAMES)
                styled = table.style.apply(speed_rows, axis=1).format(NUMBER_FORMAT, na_rep="—")
                st.dataframe(styled, hide_index=True, width="stretch")

    if "Map" in sections:
        with sections["Map"]:
            section("Live Traffic Map")
            show_map(traffic)

    if "Analytics" in sections:
        with sections["Analytics"]:
            period = st.radio("Time window", list(PERIODS), index=2, horizontal=True, key="analytics_period")
            minutes, bucket_seconds = PERIODS[period]
            options = analytics_options(service)
            s1, s2 = st.columns(2)
            locations = tuple(s1.multiselect(
                "LocationName", sorted(set(options["locations"]) | set(st.session_state.get("an_loc", []))),
                key="an_loc", placeholder="All"))
            vehicle_types = tuple(s2.multiselect(
                "Vehicle type", sorted(set(options["vehicles"]) | set(st.session_state.get("an_veh", []))),
                key="an_veh", placeholder="All"))
            choice = (period, locations, vehicle_types)
            snap = st.session_state.get("analytics_snap")
            if st.button("Refresh snapshot", key="analytics_refresh") or snap is None or snap["choice"] != choice:
                taken = utc_us(datetime.now(UTC))
                snap = {"choice": choice, "taken": taken,
                        "stats": analytics_data(service, minutes, bucket_seconds, taken, locations, vehicle_types)}
                st.session_state["analytics_snap"] = snap
            stats = snap["stats"]
            st.caption(
                f"Read from SQLite • snapshot at {utc_label(snap['taken'])} • {period.lower()} • trends grouped every "
                f"{bucket_seconds // 60 if bucket_seconds >= 60 else bucket_seconds}"
                f"{' min' if bucket_seconds >= 60 else ' sec'}"
            )
            if stats["total"] == 0:
                st.info("No traffic events in this time range.")
            else:
                section("Traffic")
                left, right = st.columns(2)
                with left:
                    with st.container(border=True):
                        st.markdown("**Speed Trend** (avg of all roads)")
                        overall = stats["trend"].groupby("Bucket", as_index=False)["AvgSpeed"].mean()
                        fig = px.area(overall, x="Bucket", y="AvgSpeed")
                        fig.update_traces(line=dict(color="#38bdf8", width=2), fillcolor="rgba(56,189,248,0.15)")
                        fig.add_hline(y=SPEED_LIMIT, line_dash="dash", line_color=RED,
                                      annotation_text="Limit", annotation_font_size=10)
                        fig.update_layout(**chart_layout, xaxis_title="Time", yaxis_title="Avg speed (km/h)")
                        # Fixed Y range (rounded up to 20) so the axis doesn't jump on every refresh.
                        y_top = max(SPEED_LIMIT * 1.2, math.ceil(float(overall["AvgSpeed"].max()) / 20) * 20)
                        fig.update_yaxes(range=[0, y_top])
                        plot(fig, "an_trend")
                with right:
                    with st.container(border=True):
                        st.markdown("**Traffic by Road**")
                        by_road = stats["roads"].copy()
                        by_road["Vehicles"] = by_road["Vehicles"].fillna(by_road["Readings"])
                        by_road = by_road.sort_values("Vehicles", ascending=False)
                        fig = px.bar(by_road, x="LocationName", y="Vehicles")
                        fig.update_traces(marker_color="#818cf8")
                        fig.update_layout(**chart_layout, xaxis_title="Road", yaxis_title="Vehicles")
                        plot(fig, "an_road")

                section("Monitoring")
                total, warn = stats["total"], stats["warnings"]
                avg_speed = stats["avg_speed"]
                gauge_max = SPEED_LIMIT * 1.5  # fixed, so the gauge scale never changes
                gauge_color = RED if avg_speed > SPEED_LIMIT else GREEN

                g1, g2, g3 = st.columns(3)
                with g1:
                    with st.container(border=True):
                        st.markdown("**Average Speed**")
                        gauge = go.Figure(go.Indicator(
                            mode="gauge+number", value=avg_speed,
                            number={"suffix": " km/h", "font": {"size": 32}},
                            gauge={
                                "axis": {"range": [0, gauge_max]}, "bar": {"color": gauge_color},
                                "steps": [
                                    {"range": [0, SPEED_LIMIT], "color": "rgba(34,197,94,0.20)"},
                                    {"range": [SPEED_LIMIT, gauge_max], "color": "rgba(239,68,68,0.20)"},
                                ],
                                "threshold": {"line": {"color": RED, "width": 3}, "value": SPEED_LIMIT},
                            },
                        ))
                        gauge.update_layout(**{**base_layout, "margin": dict(l=25, r=25, t=30, b=10)})
                        plot(gauge, "an_gauge")
                with g2:
                    with st.container(border=True):
                        st.markdown("**Normal vs Warnings**")
                        donut = go.Figure(go.Pie(
                            labels=["Normal", "Warnings"], values=[total - warn, warn], hole=0.62,
                            marker=dict(colors=[GREEN, RED]), textinfo="percent", sort=False,
                        ))
                        donut.update_layout(**base_layout, legend=dict(orientation="h", y=-0.05, x=0.25))
                        plot(donut, "an_donut")
                with g3:
                    with st.container(border=True):
                        st.markdown("**Speed Distribution**")
                        hist = px.bar(stats["histogram"], x="Speed", y="Readings")
                        hist.update_traces(marker_color="#38bdf8")
                        hist.add_vline(x=SPEED_LIMIT, line_dash="dash", line_color=RED)
                        hist.update_layout(**chart_layout, xaxis_title="Speed (km/h)", yaxis_title="Readings", bargap=0.05)
                        plot(hist, "an_hist")

                h1, h2, h3 = st.columns(3)
                road = stats["roads"]
                with h1:
                    with st.container(border=True):
                        st.markdown("**Average Speed by Road**")
                        r = road.sort_values("AvgSpeed", ascending=False)
                        fig = px.bar(r, x="LocationName", y="AvgSpeed")
                        fig.update_traces(marker_color=[RED if v > SPEED_LIMIT else GREEN for v in r["AvgSpeed"]])
                        fig.add_hline(y=SPEED_LIMIT, line_dash="dash", line_color=RED)
                        fig.update_layout(**chart_layout, xaxis_title="Road", yaxis_title="Avg Speed (km/h)")
                        plot(fig, "an_roadspeed")
                with h2:
                    with st.container(border=True):
                        st.markdown("**Congestion Trend** (avg of all roads)")
                        cong_trend = stats["trend"].groupby("Bucket", as_index=False)["AvgCongestion"].mean()
                        fig = px.area(cong_trend, x="Bucket", y="AvgCongestion")
                        fig.update_traces(line=dict(color="#f59e0b", width=2), fillcolor="rgba(245,158,11,0.15)")
                        fig.update_layout(**chart_layout, xaxis_title="Time", yaxis_title="Avg congestion (%)")
                        plot(fig, "an_congtrend")
                with h3:
                    with st.container(border=True):
                        st.markdown("**Average Congestion by Road**")
                        r = road.sort_values("AvgCongestion", ascending=False)
                        fig = px.bar(r, x="LocationName", y="AvgCongestion")
                        fig.update_traces(marker_color="#f59e0b")
                        fig.update_layout(**chart_layout, xaxis_title="Road", yaxis_title="Avg Congestion (%)")
                        plot(fig, "an_roadcong")

                section("Trends")
                t1, t2, t3 = st.columns(3)
                overall = stats["trend"].groupby("Bucket", as_index=False).agg(
                    Vehicles=("Vehicles", "sum"), AvgSpeed=("AvgSpeed", "mean"))
                for col, field, title, color, fill in (
                    (t1, "Vehicles", "Vehicle count", "#818cf8", "rgba(129,140,248,0.15)"),
                    (t2, "AvgSpeed", "Average speed (km/h)", "#22c55e", "rgba(34,197,94,0.15)"),
                ):
                    if overall[field].notna().any():
                        with col:
                            with st.container(border=True):
                                st.markdown(f"**{title}**")
                                chart = px.area(overall, x="Bucket", y=field)
                                chart.update_traces(line=dict(color=color, width=2), fillcolor=fill)
                                chart.update_layout(**chart_layout, xaxis_title="Time", yaxis_title=title)
                                plot(chart, f"an_line_{field}")
                vehicles = stats["vehicle_types"].sort_values("Count")
                if not vehicles.empty:
                    with t3:
                        with st.container(border=True):
                            st.markdown("**Vehicle types**")
                            bar = px.bar(vehicles, x="Count", y="Vehicle type", orientation="h")
                            bar.update_traces(marker_color="#38bdf8")
                            bar.update_layout(**chart_layout, xaxis_title="Readings", yaxis_title="")
                            plot(bar, "an_vehicle_types")

    if "Interactive Dashboard" in sections:
        with sections["Interactive Dashboard"]:
            show_interactive_dashboard(alerts)

    if "Alerts" in sections:
        with sections["Alerts"]:
            st.caption(f"{service.mail_status} Recipient: {ALERT_EMAIL}")
            if service.mail_status.startswith("Gmail error"):
                st.warning("Live readings and alert classification continue while Gmail is unavailable.")
            if not service.running and service.alerts_through:
                st.caption("Not connected to Event Hubs: showing alerts from the data saved in SQLite.")
            if not service.alerts_through:
                st.info("No saved data yet. Start the reader, or wait for it to catch up across Event Hubs partitions.")
            elif alerts.empty:
                st.markdown(
                    f'<div class="status-card" style="--c:{GREEN};--bg:rgba(34,197,94,0.12);--glow:rgba(34,197,94,0.20);">'
                    f'<div class="status-head"><span class="status-dot"></span>'
                    f'<span class="status-label">ALL CLEAR • NO ANOMALIES IN THE CLOSED FIVE-MINUTE WINDOWS</span>'
                    f'</div></div>', unsafe_allow_html=True)
            else:
                alerts = alert_slicers(alerts)
                if alerts.empty:
                    st.info("No alerts match the selected filters.")
                else:
                    counts = alerts["Severity"].value_counts()
                    latest_alert = alerts.iloc[0]
                    sev_color = SEVERITY_COLORS.get(latest_alert["Severity"], RED)

                    section("Latest Alert")
                    st.markdown(
                        f'<div class="status-card" style="--c:{sev_color};--bg:rgba(239,68,68,0.10);--glow:rgba(239,68,68,0.22);">'
                        f'<div class="status-head"><span class="status-dot"></span>'
                        f'<span class="status-label">{escape(str(latest_alert["Severity"]).upper())} • '
                        f'{escape(str(latest_alert["AnomalyType"]).replace("_", " ").upper())}</span></div><div class="grid">'
                        + cell("Road / Location", latest_alert["LocationName"])
                        + cell("Avg Speed", f'{latest_alert["AvgSpeed"]:.1f} km/h')
                        + cell("Peak Congestion", f'{latest_alert["MaxCongestion"]:.1f}%')
                        + cell("Incident", latest_alert["Incident"])
                        + cell("Window End", latest_alert["WindowEnd"].strftime("%Y-%m-%d %H:%M:%S UTC"))
                        + '</div></div>', unsafe_allow_html=True)

                    section("Alert Summary")
                    worst = alerts["LocationName"].value_counts().idxmax()
                    k1, k2, k3, k4, k5 = st.columns(5)
                    k1.markdown(kpi("Total Alerts", len(alerts), RED), unsafe_allow_html=True)
                    k2.markdown(kpi("Critical", int(counts.get("critical", 0)), SEVERITY_COLORS["critical"]), unsafe_allow_html=True)
                    k3.markdown(kpi("High", int(counts.get("high", 0)), SEVERITY_COLORS["high"]), unsafe_allow_html=True)
                    k4.markdown(kpi("Medium / Low", int(counts.get("medium", 0) + counts.get("low", 0)), "#f59e0b"),
                                unsafe_allow_html=True)
                    k5.markdown(kpi("Most Affected", worst, "#38bdf8"), unsafe_allow_html=True)

                    section("Alert Analytics")
                    a1, a2 = st.columns(2)
                    with a1:
                        with st.container(border=True):
                            st.markdown("**Alerts by Severity**")
                            sev = counts.rename_axis("Severity").reset_index(name="Alerts")
                            fig = px.bar(sev, x="Severity", y="Alerts")
                            fig.update_traces(marker_color=[SEVERITY_COLORS.get(s, "#818cf8") for s in sev["Severity"]])
                            fig.update_layout(**chart_layout, xaxis_title="Severity", yaxis_title="Alerts")
                            plot(fig, "al_sev")
                    with a2:
                        with st.container(border=True):
                            st.markdown("**Alerts by Type**")
                            typ = alerts["AnomalyType"].value_counts().rename_axis("Type").reset_index(name="Alerts")
                            fig = px.bar(typ, x="Type", y="Alerts")
                            fig.update_traces(marker_color="#818cf8")
                            fig.update_layout(**chart_layout, xaxis_title="Type", yaxis_title="Alerts")
                            plot(fig, "al_type")

                    section("Roads Alert Status")
                    road_status = alerts.assign(rank=alerts["Severity"].map(SEVERITIES)).groupby("LocationName").agg(
                        Alerts=("EventID", "count"), rank=("rank", "max"), Latest=("WindowEnd", "max"),
                        MainIssue=("AnomalyType", lambda x: x.value_counts().idxmax()),
                    ).reset_index()
                    road_status["WorstSeverity"] = road_status["rank"].map({v: k for k, v in SEVERITIES.items()})
                    road_status = road_status.sort_values(["rank", "Alerts"], ascending=False)
                    road_status["Latest"] = road_status["Latest"].dt.strftime("%Y-%m-%d %H:%M:%S")
                    road_status = road_status[["LocationName", "Alerts", "WorstSeverity", "MainIssue", "Latest"]]
                    tints = {"critical": "rgba(239,68,68,0.20)", "high": "rgba(249,115,22,0.16)",
                             "medium": "rgba(245,158,11,0.12)", "low": "rgba(56,189,248,0.10)"}
                    st.dataframe(
                        road_status.style.apply(lambda r: [f"background-color: {tints.get(r['WorstSeverity'], '')}"] * len(r), axis=1),
                        hide_index=True, width="stretch",
                    )


def main():
    st.set_page_config(
        page_title="Cairo Traffic Dashboard",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    inject_style()

    service = monitor()

    consumer_group = os.getenv("TRAFFIC_CONSUMER_GROUP", "$Default").strip() or "$Default"

    with st.sidebar:
        st.header("Controls")

        if consumer_group == "$Default":
            st.caption("Uses $Default. Keep TrafficAnomalyJob stopped while this app is reading.")

        refresh = st.slider("Refresh interval (seconds)", 3, 15, 5)

        start, stop = st.columns([2, 1])

        if start.button("Start / Resume", width="stretch"):
            connection_string = (
    "Endpoint=sb://traffic-namespace-spain.servicebus.windows.net/;"
    "SharedAccessKeyName=RootManageSharedAccessKey;"
    "SharedAccessKey=C8Q8CpuM7JKBy8JZzB9O/EAOc7Uws1ur9+AEhF1lFNo=;"
    "EntityPath=traffic_events"
)

            try:
                target = parse_connection_string(connection_string)

                if (
                    target.fully_qualified_namespace != NAMESPACE
                    or target.eventhub_name != EVENT_HUB
                ):
                    raise ValueError("Wrong Event Hub")

            except (ValueError, TypeError):
                st.error(
                    "Set TRAFFIC_EVENT_HUB_LISTEN to the Listen "
                    "connection string for traffic_events, then relaunch."
                )

            else:
                password = 'pkpp xlgj tkus pnss '

                service.start(
                    connection_string,
                    consumer_group,
                    password
                )

        if stop.button("Stop", width="stretch"):
            service.stop()

        st.markdown("Display Tabs")

        tabs = [
            name
            for name in ("Overview", "Map", "Analytics", "Alerts", "Interactive Dashboard")
            if st.checkbox(name, True)
        ]

    # Automatic dashboard refresh
    @st.fragment(run_every=refresh)
    def display():
        header(service)
        dashboard(service, tabs)

    display()


if __name__ == "__main__":
    main()
