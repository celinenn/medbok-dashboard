"""
MedBok Dashboard - Vortex E - Universitas Indonesia

Install:  pip install "paho-mqtt>=2" matplotlib
Run:      python medbok_dashboard.py   (jalankan SEBELUM menyalakan / mengetes ESP32)

Menulis dua file CSV:
  medbok_events.csv : log mentah, 1 baris per kejadian (append, aman di-restart)
  medbok_doses.csv  : tabel siap-latih, 1 baris per dosis (dibangun ulang otomatis)

Format pesan dari ESP32  ->  topic  vortexe-ui-2026/medbok/event
  {"event":"box_opened","ruang":"pagi","ts":"2026-12-02T08:03:12","seq":12}
  {"event":"dose_confirmed","ruang":"pagi","ts":"2026-12-02T08:04:01","seq":13,"source":"blynk"}
  event  : schedule_due | box_opened | box_closed | dose_confirmed
  ruang  : pagi | siang | malam
  ts     : waktu dari RTC ESP32 (ISO 8601, tanpa timezone)
  source : khusus dose_confirmed -> "button" (push button pin 4) | "blynk" (app Blynk)
Status perangkat -> topic vortexe-ui-2026/medbok/status  ("online" / "offline")
"""

import csv
import io
import json
import os
import random
import threading
from collections import Counter, deque
from datetime import datetime, timedelta

import matplotlib.animation as animation
import matplotlib.pyplot as plt
import paho.mqtt.client as mqtt
from matplotlib.gridspec import GridSpec

# ===================== CONFIG =====================
HOST = "broker.emqx.io"  # broker publik (tanpa login, tanpa TLS). HiveMQ diblokir di jaringan ini
USE_WEBSOCKETS = False  # True -> lewat WebSocket port 8083 (kalau port 1883 diblokir/diputus)
PORT = 8083 if USE_WEBSOCKETS else 1883
PREFIX = "vortexe-ui-2026/medbok"

# Jadwal minum obat (jam, menit). Samakan dengan jadwalJam di sketch ESP32.
SCHEDULE = {"pagi": (8, 0), "siang": (12, 0), "malam": (18, 0)}
RUANG = list(SCHEDULE)

TEPAT_MENIT = 10  # konfirmasi <= 10 menit setelah jadwal = tepat_waktu
DAYS_SHOWN = 7  # jumlah hari di grafik timeline
EVENT_FILE = "medbok_events.csv"
DOSE_FILE = "medbok_doses.csv"

EVENTS = ("schedule_due", "box_opened", "box_closed", "dose_confirmed")
CONFIRM_SOURCES = ("button", "blynk")
EVENT_COLS = ["received_at", "device_ts", "event", "ruang", "seq", "source", "raw_payload"]
DOSE_COLS = [
    "user_id",
    "persona",
    "persona_ruang",
    "date",
    "ruang",
    "weekend",
    "scheduled",
    "drink_ts",
    "taken",
    "error_min",
    "weekday",
    "scheduled_time",
    "schedule_event_logged",
    "first_open_time",
    "open_count",
    "confirm_time",
    "confirm_source",  # button | blynk | unknown | "" (belum konfirmasi)
    "confirmed_via_blynk",  # 1 = Blynk, 0 = push button, "" = belum/tidak diketahui
    "confirmed_without_open",
    "delay_open_min",
    "delay_confirm_min",
    "label",
]
LABEL_COLOR = {
    "tepat_waktu": "tab:green",
    "terlambat": "tab:orange",
    "terlewat": "tab:red",
}

# ===================== STATE =====================
lock = threading.Lock()
# (date, ruang) -> {"due": bool, "opens": [datetime], "confirm": datetime|None, "source": str}
doses = {}
seen = set()  # (ts, event, ruang) -> buang pesan duplikat
recent = deque(maxlen=12)  # log kejadian terakhir (untuk ditampilkan)
comp_state = {r: ("-", None) for r in RUANG}  # status terakhir tiap kompartemen
device = {"status": "offline"}
last_doses_csv = {"text": None}


# ===================== HELPER WAKTU =====================
def parse_ts(s, fallback):
    try:
        return datetime.fromisoformat(s).replace(tzinfo=None)
    except (TypeError, ValueError):
        return fallback


def day_start(date):
    return datetime(date.year, date.month, date.day)


def sched_dt(date, ruang):
    h, m = SCHEDULE[ruang]
    return day_start(date) + timedelta(hours=h, minutes=m)


def window_end(date, ruang):
    """Batas dosis: pagi -> jadwal siang, siang -> jadwal malam, malam -> akhir hari."""
    i = RUANG.index(ruang)
    if i < len(RUANG) - 1:
        return sched_dt(date, RUANG[i + 1])
    return day_start(date) + timedelta(days=1)


def minutes(t, ref):
    return None if t is None else round((t - ref).total_seconds() / 60, 1)


def fmt(t):
    return t.strftime("%H:%M:%S") if t else ""


def hour_of(t):
    return t.hour + t.minute / 60 + t.second / 3600


def next_due(now):
    for d in (now.date(), now.date() + timedelta(days=1)):
        for r in RUANG:
            t = sched_dt(d, r)
            if t > now:
                return r, t
    return None, None


# ===================== LOGIKA DATA =====================
def apply_event(ts, ev, ruang, source=""):
    """Masukkan 1 kejadian ke state. Return False kalau duplikat."""
    key = (ts.isoformat(timespec="seconds"), ev, ruang)
    if key in seen:
        return False
    seen.add(key)

    rec = doses.setdefault((ts.date(), ruang), {"due": False, "opens": [], "confirm": None, "source": ""})
    if ev == "schedule_due":
        rec["due"] = True
    elif ev == "box_opened":
        rec["opens"].append(ts)
        comp_state[ruang] = ("TERBUKA", ts)
    elif ev == "box_closed":
        comp_state[ruang] = ("tertutup", ts)
    elif ev == "dose_confirmed":
        if rec["confirm"] is None:  # simpan konfirmasi pertama saja (log mentah menyimpan semua)
            rec["confirm"] = ts
            rec["source"] = source
    via = f" via {source}" if ev == "dose_confirmed" and source else ""
    recent.appendleft(f"{ts:%d/%m %H:%M:%S}  {ev:<14} {ruang}{via}")
    return True


def build_rows(now):
    rows = []
    items = sorted(doses.items(), key=lambda kv: (kv[0][0], RUANG.index(kv[0][1])))
    for (date, ruang), rec in items:
        sched = sched_dt(date, ruang)
        first_open = min(rec["opens"]) if rec["opens"] else None
        conf = rec["confirm"]
        d_open = minutes(first_open, sched)
        d_conf = minutes(conf, sched)
        src = rec["source"] if conf is not None else ""
        via_blynk = int(src == "blynk") if src in CONFIRM_SOURCES else ""
        taken = int(conf is not None)
        wd = date.weekday()

        label = ""
        if conf is not None:
            label = "tepat_waktu" if d_conf < 10 else ("terlambat" if d_conf < 120 else "terlewat")
        elif now >= window_end(date, ruang):
            label = "terlewat"

        rows.append(
            {
                "user_id": "",
                "persona": "",
                "persona_ruang": "",
                "date": date.isoformat(),
                "ruang": ruang,
                "weekend": int(wd in (5, 6)),
                "scheduled": sched.isoformat(),
                "drink_ts": conf.isoformat() if conf is not None else "",
                "taken": taken,
                "error_min": "" if d_conf is None else d_conf,
                "weekday": wd,  # 0 = Senin
                "scheduled_time": fmt(sched),
                "schedule_event_logged": int(rec["due"]),
                "first_open_time": fmt(first_open),
                "open_count": len(rec["opens"]),
                "confirm_time": fmt(conf),
                "confirm_source": src,
                "confirmed_via_blynk": via_blynk,
                "confirmed_without_open": int(conf is not None and not rec["opens"]),
                "delay_open_min": "" if d_open is None else d_open,
                "delay_confirm_min": "" if d_conf is None else d_conf,
                "label": label,
                # field untuk plotting (tidak ditulis ke CSV)
                "_date": date,
                "_opens": rec["opens"],
                "_confirm": conf,
                "_source": src,
            }
        )
    return rows


def write_doses(now):
    """Tulis ulang medbok_doses.csv kalau isinya berubah. Return rows."""
    rows = build_rows(now)
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(DOSE_COLS)
    for r in rows:
        w.writerow([r[c] for c in DOSE_COLS])
    text = buf.getvalue()
    if text == last_doses_csv["text"]:
        return rows
    try:
        tmp = DOSE_FILE + ".tmp"
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp, DOSE_FILE)
        last_doses_csv["text"] = text
    except OSError as e:  # mis. file sedang dibuka di Excel -> coba lagi di tick berikutnya
        print("Gagal menulis", DOSE_FILE, "-", e)
    return rows


# ===================== LOAD LOG LAMA =====================
if os.path.exists(EVENT_FILE) and os.path.getsize(EVENT_FILE) > 0:
    with open(EVENT_FILE, newline="", encoding="utf-8") as f:
        old_header = next(csv.reader(f), [])
    if old_header != EVENT_COLS:  # file lama dari versi sebelumnya -> simpan sebagai cadangan
        os.replace(EVENT_FILE, EVENT_FILE + ".bak")
        print(f"Format {EVENT_FILE} lama, dipindah ke {EVENT_FILE}.bak (mulai file baru)")

if os.path.exists(EVENT_FILE) and os.path.getsize(EVENT_FILE) > 0:
    with open(EVENT_FILE, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ts = parse_ts(row.get("device_ts"), None)
            if ts and row.get("event") in EVENTS and row.get("ruang") in SCHEDULE:
                apply_event(ts, row["event"], row["ruang"], row.get("source") or "")
    print(f"Memuat log lama: {len(seen)} kejadian")

_new_file = not os.path.exists(EVENT_FILE) or os.path.getsize(EVENT_FILE) == 0
ev_f = open(EVENT_FILE, "a", newline="", encoding="utf-8")
ev_w = csv.writer(ev_f)
if _new_file:
    ev_w.writerow(EVENT_COLS)
    ev_f.flush()


# ===================== MQTT =====================
def on_connect(client, userdata, flags, reason_code, properties=None):
    if reason_code.is_failure:
        print("Broker menolak koneksi:", reason_code)
        return
    print(f"Connected to {HOST}:", reason_code)
    client.subscribe(f"{PREFIX}/#", qos=1)


def on_disconnect(client, userdata, flags, reason_code, properties=None):
    print("Terputus dari broker:", reason_code, "(mencoba konek ulang...)")


def on_message(client, userdata, msg):
    if not msg.topic.startswith(PREFIX + "/"):
        return
    topic = msg.topic[len(PREFIX) + 1 :]
    payload = msg.payload.decode(errors="ignore")
    now = datetime.now()

    with lock:
        if topic == "status":
            device["status"] = payload
            return
        if topic != "event":
            return

        try:
            d = json.loads(payload)
        except json.JSONDecodeError:
            print("Payload bukan JSON, dilewati:", payload)
            return
        ev, ruang = d.get("event"), d.get("ruang")
        if ev not in EVENTS or ruang not in SCHEDULE:
            print("Event/ruang tidak dikenal, dilewati:", payload)
            return

        source = ""
        if ev == "dose_confirmed":
            source = str(d.get("source", "")).lower()
            if source not in CONFIRM_SOURCES:
                print("source tidak dikenal, dicatat 'unknown':", payload)
                source = "unknown"

        ts = parse_ts(d.get("ts"), None)
        if ts is None:
            print("ts tidak valid, pakai waktu terima:", payload)
            ts = now

        if apply_event(ts, ev, ruang, source):
            ev_w.writerow(
                [
                    now.isoformat(timespec="seconds"),
                    ts.isoformat(timespec="seconds"),
                    ev,
                    ruang,
                    d.get("seq", ""),
                    source,
                    payload,
                ]
            )
            ev_f.flush()
            write_doses(now)


client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id=f"medbok-dashboard-{random.randint(0, 99999):05d}",
    transport="websockets" if USE_WEBSOCKETS else "tcp",
)
if USE_WEBSOCKETS:
    client.ws_set_options(path="/mqtt")
client.on_connect = on_connect
client.on_disconnect = on_disconnect
client.on_connect_fail = lambda c, u: print(
    f"Gagal konek ke {HOST}:{PORT} (port diblokir / tidak ada internet?) - mencoba lagi..."
)
client.on_message = on_message
client.reconnect_delay_set(min_delay=1, max_delay=30)
client.connect_async(HOST, PORT)  # tidak crash kalau gagal; terus mencoba di background
client.loop_start()


# ===================== PLOTTING =====================
def draw_timeline(ax, rows, now):
    ax.clear()
    days = [now.date() - timedelta(days=i) for i in range(DAYS_SHOWN)]  # hari ini di atas
    ypos = {d: i for i, d in enumerate(days)}

    sx = [hour_of(sched_dt(d, r)) for d in days for r in RUANG]
    sy = [ypos[d] for d in days for r in RUANG]
    ox, oy = [], []
    conf_pts = {"button": ([], []), "blynk": ([], []), "unknown": ([], [])}
    for r in rows:
        y = ypos.get(r["_date"])
        if y is None:
            continue
        for t in r["_opens"]:
            ox.append(hour_of(t))
            oy.append(y)
        if r["_confirm"]:
            xs, ys = conf_pts.get(r["_source"], conf_pts["unknown"])
            xs.append(hour_of(r["_confirm"]))
            ys.append(y)

    ax.scatter(sx, sy, marker="|", s=300, c="black", label="Jadwal")
    ax.scatter(ox, oy, marker="o", s=40, c="tab:blue", label="Kotak dibuka")
    ax.scatter(*conf_pts["button"], marker="*", s=130, c="tab:green", label="Konfirmasi (tombol)")
    ax.scatter(*conf_pts["blynk"], marker="*", s=130, c="tab:purple", label="Konfirmasi (Blynk)")
    if conf_pts["unknown"][0]:
        ax.scatter(*conf_pts["unknown"], marker="*", s=130, c="gray", label="Konfirmasi (?)")
    ax.set_yticks(range(len(days)))
    ax.set_yticklabels([f"{d:%d %b}" for d in days], fontsize=8)
    ax.set_ylim(len(days) - 0.5, -0.5)
    ax.set_xlim(5, 23)
    ax.set_xticks(range(6, 24, 2))
    ax.set_xlabel("jam", fontsize=8)
    ax.set_title("Jadwal vs kotak dibuka vs konfirmasi", fontsize=10)
    ax.grid(alpha=0.3)
    ax.legend(loc="upper right", fontsize=7, framealpha=0.9)


def draw_delay(ax, rows):
    ax.clear()
    done = [r for r in rows if r["_confirm"]][-15:]
    ax.bar(
        range(len(done)),
        [r["delay_confirm_min"] for r in done],
        color=[LABEL_COLOR[r["label"]] for r in done],
    )
    ax.axhline(TEPAT_MENIT, color="red", linestyle="--", linewidth=1)
    ax.set_xticks(range(len(done)))
    ax.set_xticklabels([f"{r['_date']:%d/%m}\n{r['ruang']}" for r in done], fontsize=7)
    ax.set_title("Keterlambatan konfirmasi (15 dosis terakhir)", fontsize=10)
    ax.set_ylabel("menit setelah jadwal", fontsize=8)
    ax.grid(alpha=0.3, axis="y")


def draw_counts(ax, rows):
    ax.clear()
    cnt = Counter(r["label"] for r in rows if r["label"])
    names = list(LABEL_COLOR)
    vals = [cnt.get(n, 0) for n in names]
    ax.bar(names, vals, color=[LABEL_COLOR[n] for n in names])
    for i, v in enumerate(vals):
        ax.text(i, v, str(v), ha="center", va="bottom", fontsize=9)
    ax.set_title("Jumlah dosis per label", fontsize=10)
    ax.tick_params(axis="x", labelsize=7)
    ax.grid(alpha=0.3, axis="y")


fig = plt.figure(figsize=(14, 8))
fig.suptitle("MedBok - Vortex E Dashboard", fontsize=14, fontweight="bold")
gs = GridSpec(3, 3, figure=fig, height_ratios=[1.1, 1, 0.8], hspace=0.7, wspace=0.3)
ax_time = fig.add_subplot(gs[0, 0:2])
ax_cnt = fig.add_subplot(gs[0, 2])
ax_delay = fig.add_subplot(gs[1, 0:2])
ax_status = fig.add_subplot(gs[1, 2])
ax_log = fig.add_subplot(gs[2, :])


def update(_):
    now = datetime.now()
    with lock:
        rows = write_doses(now)
        dev = device["status"]
        states = dict(comp_state)
        log_lines = list(recent)

    draw_timeline(ax_time, rows, now)
    draw_counts(ax_cnt, rows)
    draw_delay(ax_delay, rows)

    nr, nt = next_due(now)
    sisa = int((nt - now).total_seconds() // 60) if nt else 0
    today = {r["ruang"]: r["label"] for r in rows if r["_date"] == now.date() and r["label"]}
    lines = [
        f"Perangkat : {dev}",
        f"Berikutnya: {nr} {nt:%H:%M} ({sisa // 60} jam {sisa % 60} mnt lagi)" if nt else "Berikutnya: -",
        "",
    ]
    for r in RUANG:
        st, t = states[r]
        lines.append(f"{r:<6}: {st:<8} {fmt(t) if t else ''}")
    lines.append("")
    lines.append("Hari ini  : " + ", ".join(f"{r[0].upper()}={today.get(r, '-')}" for r in RUANG))
    ax_status.clear()
    ax_status.axis("off")
    ax_status.set_title("Status terkini", fontsize=10)
    ax_status.text(0, 1, "\n".join(lines), va="top", family="monospace", fontsize=8)

    ax_log.clear()
    ax_log.axis("off")
    ax_log.set_title(f"Log kejadian  ->  {EVENT_FILE} | {DOSE_FILE}", fontsize=10)
    ax_log.text(
        0,
        1,
        "\n".join(log_lines) or "(belum ada kejadian)",
        va="top",
        family="monospace",
        fontsize=8,
    )


ani = animation.FuncAnimation(fig, update, interval=1000, cache_frame_data=False)
plt.show()

client.loop_stop()
ev_f.close()