"""
WheelyMate Dashboard - Vortex E - Universitas Indonesia

Install:  pip install "paho-mqtt>=2" matplotlib
Run:      python wheelymate_dashboard.py   (while the Wokwi simulation is running)
"""

import csv
import json
import threading
from collections import defaultdict, deque
from datetime import datetime

import matplotlib.animation as animation
import matplotlib.pyplot as plt
import paho.mqtt.client as mqtt
from matplotlib.gridspec import GridSpec

# ===================== CONFIG =====================
HOST = "broker.hivemq.com"  # broker publik (tanpa login, tanpa TLS)
PORT = 1883
USE_TLS = False
USER = "WHEELYMATE"
PASS = "W1LLIAMD'CHAIR"
PREFIX = "vortexe-ui-2026/wheelymate"

MAX_POINTS = 300  # titik data maksimum per topic
WINDOW_S = 120  # lebar grafik (detik terakhir)
LOG_FILE = "wheelymate_log.csv"

# ===================== STATE =====================
lock = threading.Lock()
hist = defaultdict(lambda: deque(maxlen=MAX_POINTS))  # topic -> [(datetime, dict)]
latest = {}  # topic -> dict terbaru
alerts = deque(maxlen=10)
broker_status = {"device": "offline"}

log_f = open(LOG_FILE, "a", newline="", encoding="utf-8")
log_w = csv.writer(log_f)


# ===================== MQTT =====================
def on_connect(client, userdata, flags, reason_code, properties=None):
    print("Connected to HiveMQ:", reason_code)
    client.subscribe(f"vortexe-ui-2026/wheelymate/#")


def on_message(client, userdata, msg):
    # Buang seluruh prefix (bisa lebih dari satu level), sisakan nama topic: distance, env, dst.
    if not msg.topic.startswith(PREFIX + "/"):
        return
    topic = msg.topic[len(PREFIX) + 1 :]
    payload = msg.payload.decode(errors="ignore")
    now = datetime.now()

    with lock:
        log_w.writerow([now.isoformat(timespec="seconds"), topic, payload])
        log_f.flush()

        if topic == "status":
            broker_status["device"] = payload
            return
        try:
            d = json.loads(payload)
        except json.JSONDecodeError:
            return

        if topic == "alert":
            alerts.appendleft(
                f"{now:%H:%M:%S}  {d.get('event')}: {d.get('detail', '')}"
            )
            return

        hist[topic].append((now, d))
        latest[topic] = d


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="wheelymate-dashboard")
if USER:
    client.username_pw_set(USER, PASS)
if USE_TLS:
    client.tls_set()  # pakai CA sistem (HiveMQ Cloud = Let's Encrypt)
client.on_connect = on_connect
client.on_message = on_message
client.connect(HOST, PORT)
client.loop_start()


# ===================== PLOTTING =====================
def series(topic, key):
    now = datetime.now()
    xs, ys = [], []
    with lock:
        for ts, d in hist[topic]:
            age = (ts - now).total_seconds()
            if age < -WINDOW_S:
                continue
            v = d.get(key)
            if v is None or (key == "jarak" and v < 0):  # -1 = tidak ada objek
                v = float("nan")
            xs.append(age)
            ys.append(v)
    return xs, ys


def plot(ax, topic, keys, title, ylabel, hlines=()):
    ax.clear()
    for key, label in keys:
        xs, ys = series(topic, key)
        ax.plot(xs, ys, label=label)
    for y, color in hlines:
        ax.axhline(y, color=color, linestyle="--", linewidth=1)
    ax.set_title(title, fontsize=10)
    ax.set_ylabel(ylabel, fontsize=8)
    ax.set_xlabel("detik lalu", fontsize=8)
    ax.set_xlim(-WINDOW_S, 0)
    ax.grid(alpha=0.3)
    if len(keys) > 1:
        ax.legend(loc="upper left", fontsize=8)


fig = plt.figure(figsize=(14, 8))
fig.suptitle("WheelyMate - Vortex E Dashboard", fontsize=14, fontweight="bold")
gs = GridSpec(3, 3, figure=fig, height_ratios=[1, 1, 0.8], hspace=0.7, wspace=0.3)
axes = [fig.add_subplot(gs[r, c]) for r in range(2) for c in range(3)]
ax_status = fig.add_subplot(gs[2, 0])
ax_alerts = fig.add_subplot(gs[2, 1:])


def update(_):
    plot(
        axes[0],
        "distance",
        [("jarak", "Jarak")],
        "Jarak ke halangan",
        "cm",
        [(40, "red"), (100, "orange")],
    )
    plot(
        axes[1],
        "tilt",
        [("roll", "Roll"), ("pitch", "Pitch")],
        "Sudut kemiringan",
        "derajat",
        [(25, "red"), (-25, "red")],
    )
    plot(axes[2], "env", [("suhu", "Suhu")], "Suhu", "°C", [(30, "red")])
    plot(axes[3], "env", [("rh", "RH")], "Kelembapan udara", "%", [(85, "red")])
    plot(
        axes[4],
        "env",
        [("dp", "Penurunan tekanan")],
        "Penurunan tekanan udara",
        "hPa",
        [(1, "red")],
    )
    plot(
        axes[5],
        "env",
        [("ldr", "LDR")],
        "Intensitas cahaya (ADC)",
        "nilai",
        [(2500, "red")],
    )

    with lock:
        d = latest.get("distance", {})
        c = latest.get("canopy", {})
        t = latest.get("tilt", {})
        dev = broker_status["device"]
        alert_lines = list(alerts)

    status_txt = (
        f"Perangkat : {dev}\n"
        f"Jarak     : {d.get('jarak', '-')} cm ({d.get('level', '-')})\n"
        f"Berhenti  : {'YA' if d.get('berhenti') else 'tidak'}\n"
        f"Orang     : {'YA' if d.get('orang') else 'tidak'}\n"
        f"Kanopi    : {c.get('mode', '-')} / {c.get('kondisi', '-')} / "
        f"{'TERBUKA' if c.get('aktif') else 'tertutup'}\n"
        f"Airbag    : {'AKTIF' if t.get('airbag') else 'off'}\n"
        f"Tombol SOS: {'ON' if t.get('safety_btn') else 'off'}"
    )
    ax_status.clear()
    ax_status.axis("off")
    ax_status.set_title("Status terkini", fontsize=10)
    ax_status.text(0, 1, status_txt, va="top", family="monospace", fontsize=9)

    ax_alerts.clear()
    ax_alerts.axis("off")
    ax_alerts.set_title("Log alert", fontsize=10)
    ax_alerts.text(
        0,
        1,
        "\n".join(alert_lines) or "(belum ada alert)",
        va="top",
        family="monospace",
        fontsize=9,
    )


ani = animation.FuncAnimation(fig, update, interval=1000, cache_frame_data=False)
plt.show()

client.loop_stop()
log_f.close()
