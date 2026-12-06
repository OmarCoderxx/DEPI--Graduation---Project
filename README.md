# 🚦 Cairo Real-Time Traffic Monitoring

> **DEPI Graduation Project** — an end-to-end real-time traffic analytics pipeline built on Azure Event Hubs, Azure Stream Analytics, Azure SQL and a Streamlit dashboard.

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/Azure-Event%20Hubs-0078D4?logo=microsoftazure&logoColor=white" alt="Azure Event Hubs">
  <img src="https://img.shields.io/badge/Azure-Stream%20Analytics-0078D4?logo=microsoftazure&logoColor=white" alt="Stream Analytics">
  <img src="https://img.shields.io/badge/Azure-SQL-0078D4?logo=microsoftsqlserver&logoColor=white" alt="Azure SQL">
  <img src="https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white" alt="Streamlit">
</p>

**Instructor:** Eng. Amira Youssef  |  **Program:** Digital Egypt Pioneers Initiative (DEPI / MCIT)  |  **Project window:** 8 Nov – 5 Dec 2026

---

## 📑 Table of Contents

1. [Overview](#-overview)
2. [Architecture](#-architecture)
3. [Tech Stack](#-tech-stack)
4. [Monitored Locations](#-monitored-locations)
5. [Event Format](#-event-format)
6. [Anomaly Detection Rules](#-anomaly-detection-rules)
7. [Database Design](#-database-design)
8. [Streamlit Dashboard](#-streamlit-dashboard)
9. [Getting Started](#-getting-started)
10. [Repository Structure](#-repository-structure)
11. [Project Milestones](#-project-milestones)
12. [Azure Cost Summary](#-azure-cost-summary)
13. [Known Limitations](#-known-limitations)
14. [Team](#-team)

---

## 🎯 Overview

Cities suffer from heavy congestion, slow incident detection and a lack of real-time monitoring. This project builds a prototype that ingests traffic readings as a live stream, detects anomalies in five-minute windows, stores the anomaly history, and presents everything in an interactive dashboard.

**Objectives**

- Provide live traffic insights and automated alerts to support decision-making.
- Enable scalable ingestion and processing of high-volume streaming events.
- Deliver a unified dashboard for traffic visualization and operational monitoring.

> **Note:** The input data is **synthetic**. A Python simulator models seven Cairo locations to demonstrate data-engineering workflows with repeatable inputs and known rule outcomes.

---

## 🏗️ Architecture

The project has two data paths that share the same Event Hubs stream.

**Azure design (target)**

```
Python Simulator → Azure Event Hubs → Azure Stream Analytics → Azure SQL
                          │                                        │
                          └──────────────► Streamlit ◄─────────────┘
                                     (live feed)      (anomaly history – target read path)
```

**Presentation demo (implemented)**

```
Python Simulator → Azure Event Hubs → Streamlit → SQLite cache → closed-window rules → Alerts / Dashboard / Gmail
```

| Path | What it does |
|---|---|
| Python → Event Hubs | Publishes one synthetic JSON observation per loop to the `traffic_events` hub. |
| Event Hubs → Stream Analytics | Groups readings into 5-minute tumbling windows per location and classifies them. |
| Stream Analytics → Azure SQL | Writes only anomalous windows to `dbo.Anomalies`. |
| Event Hubs → Streamlit | Feeds the live Overview, Map and Analytics views directly. |
| Streamlit → SQLite | Caches readings locally and derives alert rows using the same six rules. |

---

## 🧰 Tech Stack

| Layer | Technology |
|---|---|
| Data generation | Python, `azure-eventhub` |
| Ingestion | Azure Event Hubs |
| Stream processing | Azure Stream Analytics (SQL-like query, `TumblingWindow`) |
| Storage | Azure SQL Database, local SQLite cache |
| Dashboard | Streamlit, Pandas, Plotly, PyDeck |
| Notifications | Gmail SMTP (optional) |

---

## 📍 Monitored Locations

| ID | Location | Latitude | Longitude | Capacity |
|---|---|---|---|---|
| LOC001 | Tahrir Square | 30.0444 | 31.2357 | 120 |
| LOC002 | Ramses Square | 30.0626 | 31.2497 | 150 |
| LOC003 | 6th October Bridge | 30.0626 | 31.2444 | 100 |
| LOC004 | Nasr City – Abbas El Akkad | 30.0515 | 31.3381 | 80 |
| LOC005 | Heliopolis – Uruba Street | 30.0808 | 31.3239 | 90 |
| LOC006 | Maadi Corniche | 29.9594 | 31.2584 | 60 |
| LOC007 | Ahmed Orabi Square | 30.0618 | 31.2001 | 110 |

**How the simulator generates data**

- **Time-of-day factor** (machine local time): morning rush 07:00–10:59 → `1.5`, evening rush 18:00–21:59 → `1.4`, overnight 22:00–06:59 → `0.4`, otherwise `1.0`.
- **Volume:** sampled from a capacity-based range scaled by the time factor; a 5% branch can spike congestion up to 150% of capacity.
- **Speed:** baseline random speed adjusted for rush hour and clipped to 5–90 km/h; a separate 5% branch samples 5–15 or 85–110 km/h.
- **Context:** weather and vehicle type are sampled independently; a 10% branch picks an incident (`Minor Accident`, `Major Accident`, `Vehicle Breakdown`, `Road Construction`), otherwise `None`.
- **Rate:** one event every 5 seconds (up to ~720 messages/hour). Timestamps are emitted in **UTC**.

---

## 📦 Event Format

Each message is a single JSON object with 13 properties:

```json
{
  "Timestamp": "2025-11-25T18:20:30+00:00",
  "LocationID": "LOC001",
  "LocationName": "Tahrir Square",
  "Latitude": 30.0444,
  "Longitude": 31.2357,
  "VehicleCount": 95,
  "AverageSpeedKMH": 34,
  "DominantVehicleType": "Car",
  "WeatherCondition": "Light Rain",
  "TrafficIncident": "Minor Accident",
  "CongestionPercentage": 79.2,
  "IsRushHour": true,
  "RushFactor": 1.4
}
```

---

## 🚨 Anomaly Detection Rules

Stream Analytics groups readings by location in **5-minute tumbling windows** and applies the rules below in order — the **first match wins**. Windows classified as `normal` are filtered out before writing to SQL.

| Priority | Anomaly type | Condition | Severity |
|---|---|---|---|
| 1 | `critical_incident` | Incident is *Major Accident* or *Road Closure* | Critical |
| 2 | `severe_congestion` | Mean speed < 15 km/h | High |
| 3 | `high_congestion` | Peak congestion > 100% of capacity | High |
| 4 | `high_speed` | Max speed > 90 km/h | Medium |
| 5 | `volatile_traffic` | Max − min speed > 30 km/h | Medium |
| 6 | `minor_incident` | Incident other than `None` | Low |
| — | `normal` | No rule matches | *(not stored)* |

`DetectedAt` is the **UTC end** of the window. The Streamlit demo applies the same six rules locally, using partition progress and a 15-second grace period before treating a window as closed.

---

## 🗄️ Database Design

Four tables in the `dbo` schema:

| Table | Role |
|---|---|
| `Locations` | Seven modeled Cairo locations (PK `LocationID`). |
| `IncidentReference` | Incident labels and speed-impact factors (PK `IncidentType`). |
| `WeatherReference` | Weather labels and speed-impact factors (PK `WeatherCondition`). |
| `Anomalies` | Anomalous windows keyed by `EventID`, with FKs to the three lookup tables. |

**Indexes:** `IX_Anomalies_DetectedAt` (descending) and `IX_Anomalies_Severity`.

**Deployment order:** create and seed `Locations`, `IncidentReference` and `WeatherReference` **before** `Anomalies`.

![Database design](Source%20Code/Milestone%202/Schema/Traffic_Database_Design.png)

---

## 📊 Streamlit Dashboard

A five-tab monitoring app:

| Tab | What it shows |
|---|---|
| **Overview** | Live counters and last-five-minute event count, average speed and congestion. |
| **Map** | Latest reading per location with congestion-based markers. |
| **Analytics** | Vehicle count and speed trends by location, plus vehicle-type mix. |
| **Alerts** | Closed windows matching a rule, with type, severity and UTC window end; optional Gmail summaries. |
| **Interactive Dashboard** | KPIs, anomaly trends, severity breakdown and location map; filter by date, type, road and severity. |

### 📸 Screenshots

<table>
  <tr>
    <td align="center" width="50%">
      <img src="URL%20Live/Streamlit/1.png" alt="Overview tab"><br>
      <b>Overview</b><br><sub>Current reading, live counters and recent readings table</sub>
    </td>
    <td align="center" width="50%">
      <img src="URL%20Live/Streamlit/2.png" alt="Map tab"><br>
      <b>Map</b><br><sub>Latest reading per road, colored by congestion</sub>
    </td>
  </tr>
  <tr>
    <td align="center" width="50%">
      <img src="URL%20Live/Streamlit/3.png" alt="Analytics tab"><br>
      <b>Analytics</b><br><sub>Speed trend and traffic by road with time-window filters</sub>
    </td>
    <td align="center" width="50%">
      <img src="URL%20Live/Streamlit/4.png" alt="Analytics monitoring"><br>
      <b>Analytics — Monitoring</b><br><sub>Speed gauge, normal vs. warnings, speed distribution</sub>
    </td>
  </tr>
  <tr>
    <td align="center" width="50%">
      <img src="URL%20Live/Streamlit/5.png" alt="Analytics trends"><br>
      <b>Analytics — Trends</b><br><sub>Congestion by road, vehicle count and vehicle types</sub>
    </td>
    <td align="center" width="50%">
      <img src="URL%20Live/Streamlit/6.png" alt="Alerts tab"><br>
      <b>Alerts</b><br><sub>Latest alert, severity summary and filters</sub>
    </td>
  </tr>
</table>

<p align="center">
  <img src="URL%20Live/Streamlit/8.png" width="55%" alt="Alert analytics"><br>
  <b>Alert analytics</b> — alerts by severity and type, plus per-road alert status
</p>

<p align="center">
  <img src="URL%20Live/Dashboard/Dashboard.png" width="85%" alt="Interactive Dashboard"><br>
  <b>Interactive Dashboard</b> — KPIs, anomaly trends, severity breakdown and location map
</p>

More screenshots: [`Source Code/Milestone 3/Streamlit`](Source%20Code/Milestone%203/Streamlit) · [`URL Live/Azure`](URL%20Live/Azure)

---

## 🚀 Getting Started

### Prerequisites

- Python **3.11+**
- An Azure Event Hubs namespace with a hub named `traffic_events`
- Separate **Send** and **Listen** access policies, and a dedicated consumer group per reader (e.g. `traffic-streamlit`, `traffic-asa`)

### 1. Configure credentials (environment variables)

Never commit connection strings or passwords.

```bash
# Linux / macOS
export TRAFFIC_EVENT_HUB_SEND="<send connection string>"
export TRAFFIC_EVENT_HUB_LISTEN="<listen connection string>"
export TRAFFIC_CONSUMER_GROUP="traffic-streamlit"
export TRAFFIC_GMAIL_APP_PASSWORD="<optional gmail app password>"
```

```powershell
# Windows PowerShell
$env:TRAFFIC_EVENT_HUB_SEND = "<send connection string>"
$env:TRAFFIC_EVENT_HUB_LISTEN = "<listen connection string>"
$env:TRAFFIC_CONSUMER_GROUP = "traffic-streamlit"
```

> ⚠️ The original scripts contain inline settings. Replace them with the environment-variable lookups described in `Project Description/Milestone 1/EventHub_Connection_Guide.pdf` before running or publishing the code.

### 2. Run the simulator

```bash
python -m pip install azure-eventhub
python "Source Code/Milestone 1/python_traffic_simulator.py"
```

Press `Ctrl+C` to stop.

### 3. Run the dashboard (second terminal)

```bash
python -m pip install streamlit azure-eventhub pandas plotly pydeck
python -m streamlit run "Source Code/Milestone 3/Streamlit/streamlit_live_alerts.py"
```

In the app, expand **Controls** and click **Start / Resume**. Alerts appear once a five-minute window closes and matches a rule.

### 4. (Optional) Deploy the Azure pipeline

1. Run the SQL scripts in `Source Code/Milestone 2/Schema/` (lookups first, then `Anomalies.sql`).
2. Create a Stream Analytics job with input alias `TrafficInput` (Event Hubs) and output alias `TrafficDB` (Azure SQL → `dbo.Anomalies`).
3. Paste `Source Code/Milestone 2/Stream Analytics/Anomally_Detector.sql` as the job query.

### Verify the pipeline

| Check | Expected result |
|---|---|
| Event Hubs | *Incoming Messages* increases while the simulator runs. |
| Streamlit | Overview shows recent observations. |
| Azure SQL | `dbo.Anomalies` receives classified rows. |

---

## 📁 Repository Structure

```
├── Comprehensive Description/   # Short milestone summaries and dashboard descriptions
├── Documentation/               # Database design, project plan, stakeholder analysis, UI/UX
├── Infographic/                 # Project roadmap infographic (.png / .pptx)
├── Presentation/                # Final presentation (.pdf / .pptx)
├── Project Description/         # Detailed guides per milestone (simulator, Event Hubs, ASA, dashboards)
├── Source Code/
│   ├── Milestone 1/             # python_traffic_simulator.py
│   ├── Milestone 2/
│   │   ├── Schema/              # SQL table scripts + ERD image
│   │   └── Stream Analytics/    # Anomally_Detector.sql
│   └── Milestone 3/Streamlit/   # streamlit_live_alerts.py + screenshots
├── Team Members Info/           # Team details
└── URL Live/                    # Azure portal and dashboard screenshots, legacy dashboard script
```

---

## 🗓️ Project Milestones

| Week | Dates | Focus | Deliverable |
|---|---|---|---|
| 1 | 8–14 Nov | Simulation | **Milestone 1:** Python simulator streaming to Event Hubs |
| 2 | 15–21 Nov | Ingestion | Event Hubs intake verified; five-minute rules tested |
| 3 | 22–28 Nov | SQL & UI | **Milestone 2:** Stream Analytics + Azure SQL schema |
| 4 | 29 Nov–5 Dec | Integration | **Milestone 3:** Streamlit dashboard, alerting, final documentation |

---

## 💰 Azure Cost Summary

Funded by an **Azure for Students** credit ($100). Actual usage for the project window (8 Nov – 5 Dec 2026) was **≈ $17.16**.

| Service (December actual) | Cost |
|---|---|
| SQL Database | $9.71 |
| Event Hubs | $2.04 |
| Stream Analytics | $0.41 |

Review or stop billable resources after testing to avoid unexpected usage.

---

## ⚠️ Known Limitations

- The data is synthetic; the prototype is not connected to real traffic sensors.
- The Streamlit demo computes alerts from its **local SQLite cache**; reading anomaly history from Azure SQL is the target integration, not the current implementation.
- Azure SQL stores **anomalies only**, so it can't provide a full history of normal windows or an anomaly rate.
- The archived query picks the incident with a text `MAX`, so in a mixed window a critical incident can lose to an alphabetically higher label.
- The archived query builds `EventID` from location and time of day only; multi-day runs should include the full UTC date.
- The local cache keeps about 24 hours of data.

---

## 👥 Team

| Member | Responsibility |
|---|---|
| **Omar Hussein Abdelrahman Mohamed** (Team Leader) | Coordination, technical integration, architecture, Event Hubs, Stream Analytics |
| **Moataz Mohamed Ragab** | Simulator, seven-location model, sample JSON event |
| **Islam Ibrahim Metwaly** | Azure output storage and database schema |
| **Alhassan Mohamed Hassan Haggag** | Streamlit Overview, Analytics, Alerting System and Interactive Dashboard |

---

<p align="center">Built for the Digital Egypt Pioneers Initiative (DEPI)</p>
