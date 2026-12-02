"""
Cek koneksi MQTT dari laptop: mencoba beberapa broker/port, lalu tes kirim-terima pesan.
Run: python mqtt_check.py
Pakai hasilnya untuk memilih USE_WEBSOCKETS di medbok_dashboard.py & medbok_test_publisher.py.
"""

import time

import paho.mqtt.client as mqtt

OPTIONS = [
    ("broker.hivemq.com", 1883, "tcp"),
    ("broker.hivemq.com", 8000, "websockets"),
    ("broker.emqx.io", 1883, "tcp"),
    ("broker.emqx.io", 8083, "websockets"),
    ("test.mosquitto.org", 1883, "tcp"),
]
TOPIC = "vortexe-ui-2026/medbok-check/ping"


def check(host, port, transport):
    st = {"connack": False, "got": False, "rc": None}
    c = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"medbok-check-{int(time.time() * 1000) % 100000}",
        transport=transport,
    )
    if transport == "websockets":
        c.ws_set_options(path="/mqtt")

    def on_connect(cl, u, f, rc, p=None):
        st["rc"] = str(rc)
        if not rc.is_failure:
            st["connack"] = True
            cl.subscribe(TOPIC)

    def on_subscribe(cl, u, mid, rcs, p=None):
        cl.publish(TOPIC, "ping")

    def on_message(cl, u, msg):
        st["got"] = True

    c.on_connect, c.on_subscribe, c.on_message = on_connect, on_subscribe, on_message
    try:
        c.connect(host, port, keepalive=20)
    except Exception as e:
        return f"GAGAL (tidak bisa buka koneksi): {e}"
    c.loop_start()
    t0 = time.time()
    while time.time() - t0 < 8 and not st["got"]:
        time.sleep(0.2)
    c.loop_stop()
    c.disconnect()
    if st["got"]:
        return "OK - kirim & terima pesan berhasil"
    if st["connack"]:
        return "Terhubung, tapi pesan tidak kembali"
    return f"Koneksi TCP terbuka tapi diputus sebelum CONNACK (rc={st['rc']}) - kemungkinan diblokir"


for host, port, transport in OPTIONS:
    print(f"{host}:{port} [{transport}] ... ", end="", flush=True)
    print(check(host, port, transport))
