## SAMSUDIN BATCH 8: STAGE 3
### Team: Vortex E
### Ketua: Celine Nafisa Setiawan
### Anggota:
1. Regina Gunadi
2. Husainah Syamsiah
3. Syakira Aqilah Amru
#### Mahasiswa - Universitas Indonesia

# MedBok Dashboard

A real-time Python monitoring dashboard for **MedBok**, an ESP32-based smart medication box developed by **Team Vortex E (Universitas Indonesia)** for Samsung Innovation Campus Batch 8.

## Overview
`medbok-dashboard` subscribes to live MQTT telemetry from the MedBok ESP32 device (`broker.emqx.io` under `vortexe-ui-2026/medbok/#`), visualizes medication adherence behavior in real time using Matplotlib, and logs structured event and dose history to CSV files for model training and evaluation.

## Key Features
- **Live MQTT Telemetry:** Listens for device online/offline status and timestamped events (`schedule_due`, `box_opened`, `box_closed`, `dose_confirmed`) with duplicate filtering.
- **Real-Time Visualizations:**
  - **7-Day Adherence Timeline:** Compares scheduled times (`08:00`, `12:00`, `18:00`) against compartment openings and confirmations (via physical button or Blynk).
  - **Adherence Breakdown:** Summarizes total doses classified as `tepat_waktu` (< 10 min), `terlambat` (10 min – 2 hours), and `terlewat` (> 2 hours / unconfirmed).
  - **Confirmation Delay Chart:** Tracks confirmation delay in minutes across the last 15 doses against the 10-minute on-time threshold.
  - **Live Status & Event Feed:** Displays device connection state, next scheduled dose countdown, current compartment states (`pagi`, `siang`, `malam`), and recent MQTT events.
- **Automated CSV Logging:** Appends raw events to `medbok_events.csv` and automatically builds/updates the structured per-dose dataset (`medbok_doses.csv`).

## Quick Start
```bash
pip install "paho-mqtt>=2" matplotlib
python medbok_dashboard.py
