"""
Penguji dashboard MedBok TANPA ESP32: mengirim kejadian palsu 3 hari terakhir.
Run: python medbok_test_publisher.py   (dashboard harus sudah jalan)
HAPUS medbok_events.csv & medbok_doses.csv setelah tes supaya data palsu tidak
tercampur dengan data asli untuk training.
"""

import json
import random
import sys
import threading
import time
from datetime import datetime, timedelta

import paho.mqtt.client as mqtt

HOST = "broker.emqx.io"  # samakan dengan medbok_dashboard.py
USE_WEBSOCKETS = False  # samakan dengan medbok_dashboard.py
PORT = 8083 if USE_WEBSOCKETS else 1883
PREFIX = "vortexe-ui-2026/medbok"
SCHEDULE = {"pagi": (8, 0), "siang": (12, 0), "malam": (18, 0)}

c = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="medbok-fake-esp32",
    transport="websockets" if USE_WEBSOCKETS else "tcp",
)
if USE_WEBSOCKETS:
    c.ws_set_options(path="/mqtt")
connected = threading.Event()


def on_connect(cl, u, f, rc, p=None):
    print("Publisher connect:", rc)
    if not rc.is_failure:
        connected.set()


c.on_connect = on_connect
c.connect_async(HOST, PORT)
c.loop_start()
if not connected.wait(10):
    print("Tidak bisa konek ke broker. Jalankan mqtt_check.py untuk cek jaringan.")
    sys.exit(1)
c.publish(f"{PREFIX}/status", "online")

seq = 0


def pub(event, ruang, ts, source=None):
    global seq
    seq += 1
    payload = {"event": event, "ruang": ruang, "ts": ts.isoformat(timespec="seconds"), "seq": seq}
    if source:
        payload["source"] = source
    c.publish(f"{PREFIX}/event", json.dumps(payload), qos=1).wait_for_publish(5)
    print(payload)
    time.sleep(0.3)


now = datetime.now()
for days_ago in (2, 1, 0):
    day = (now - timedelta(days=days_ago)).replace(hour=0, minute=0, second=0, microsecond=0)
    for ruang, (h, m) in SCHEDULE.items():
        sched = day + timedelta(hours=h, minutes=m)
        if sched > now:
            continue
        pub("schedule_due", ruang, sched)
        kind = random.choices(["tepat", "telat", "lewat"], weights=[6, 3, 1])[0]
        if kind == "lewat":
            continue
        delay = random.uniform(0, 8) if kind == "tepat" else random.uniform(15, 90)
        t_open = sched + timedelta(minutes=delay)
        t_conf = t_open + timedelta(seconds=random.randint(20, 90))
        t_close = t_conf + timedelta(seconds=random.randint(5, 20))
        src = random.choice(["button", "blynk"])
        for ev, t in (("box_opened", t_open), ("dose_confirmed", t_conf), ("box_closed", t_close)):
            if t <= now:
                pub(ev, ruang, t, src if ev == "dose_confirmed" else None)

time.sleep(1)
c.loop_stop()
