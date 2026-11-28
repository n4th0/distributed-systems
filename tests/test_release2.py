#!/usr/bin/env python3
"""
Test de integración de la Release 2 (un solo proceso, bus en memoria, TLS y cifrado REALES):

  Registry (HTTPS) -> Monitor (alta + TLS) -> Central (auth + clave) -> Engine (AES-GCM sobre el bus)
  + API_Central (roles) + clima (WM_W contra un OpenWeather simulado) + restaurar claves + auditoría + Front (Node)

Ejecutar:   python tests/test_release2.py
"""
import http.server
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
for sub in ("", "central", "registry", "ws", "weather"):
    sys.path.insert(0, os.path.join(ROOT, sub))

import requests                                     # noqa: E402
from werkzeug.serving import make_server            # noqa: E402

import WM_Central                                   # noqa: E402
import WM_Registry                                  # noqa: E402
import WM_W                                         # noqa: E402
import WM_WS_E                                      # noqa: E402
import WM_WS_M                                      # noqa: E402
import api_central                                  # noqa: E402
from central_db import CentralDB                    # noqa: E402
from wm_common import crypto, tlsutil               # noqa: E402
from wm_common import topics as T                   # noqa: E402
from wm_common.bus import get_bus                   # noqa: E402

TMP = tempfile.mkdtemp(prefix="wm-test-")
KEYS = {"admin": "k-admin", "read": "k-read", "weather": "k-weather"}
ENROLL, RADMIN = "enroll-tok", "registry-admin"
passed = 0


def check(cond, label):
    global passed
    if not cond:
        raise AssertionError("FALLO: " + label)
    passed += 1
    print(f"  ok  {label}")


def wait(cond, timeout=20, label=""):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if cond():
                return True
        except Exception:
            pass
        time.sleep(0.1)
    raise AssertionError(f"TIMEOUT esperando: {label}")


def serve_http(app, ctx):
    srv = make_server("127.0.0.1", 0, app, threaded=True, ssl_context=ctx)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, srv.server_port


def main():
    subprocess.run([os.path.join(ROOT, "scripts", "gen_certs.sh"), "127.0.0.1"], check=True, capture_output=True,
                   env={**os.environ})
    cert, key = os.path.join(ROOT, "certs", "server.crt"), os.path.join(ROOT, "certs", "server.key")
    ctx = (cert, key)
    db_path = os.path.join(TMP, "central.db")
    audit_file = os.path.join(TMP, "audit.log")

    # ------------------------------------------------------------------ arranque de la nube
    bus = get_bus("memory-r2", "test")
    central = WM_Central.Central(db_path, bus, ttl=60, operators=("FO-01",), audit_file=audit_file)
    central.start(0, tlsutil.server_context(cert, key))
    api_srv, api_port = serve_http(api_central.create_app(central, api_central.ApiKeys(**KEYS)), ctx)
    reg_db = CentralDB(db_path)       # otra conexión a la MISMA BD, como un proceso distinto
    reg_srv, reg_port = serve_http(WM_Registry.create_app(reg_db, ENROLL, RADMIN), ctx)
    API = f"https://127.0.0.1:{api_port}/api/v1"
    REG = f"https://127.0.0.1:{reg_port}"
    H = lambda role: {"X-API-Key": KEYS[role]}            # noqa: E731
    rq = lambda m, u, **kw: requests.request(m, u, verify=cert, timeout=8, **kw)   # noqa: E731

    print("\n[1] Registry (HTTPS) y canal seguro")
    check(requests.get(REG + "/healthz", verify=cert).text == "ok", "el Registry responde por HTTPS con el certificado autofirmado")
    try:
        requests.get(REG + "/healthz", timeout=3)           # sin la CA -> debe fallar la verificación
        check(False, "sin la CA el cliente debe rechazar el certificado")
    except requests.exceptions.SSLError:
        check(True, "un cliente que no confía en el certificado es rechazado (no hay MITM silencioso)")
    r = rq("POST", REG + "/api/v1/stations", json={"id": "WS-99", "location": "X"})
    check(r.status_code == 403, "alta sin token de enrolamiento -> 403")
    r = rq("POST", REG + "/api/v1/stations", json={"id": "WS-01", "location": "Alicante,ES"}, headers={"X-Enroll-Token": ENROLL})
    check(r.status_code == 201 and len(r.json()["secret"]) >= 24, "alta correcta devuelve credenciales (201)")
    secret01 = r.json()["secret"]
    r = rq("POST", REG + "/api/v1/stations", json={"id": "WS-01", "location": "Z"}, headers={"X-Enroll-Token": ENROLL})
    check(r.status_code == 409, "alta duplicada -> 409")
    check(rq("GET", REG + "/api/v1/stations/WS-01", auth=("WS-01", "mal")).status_code == 401, "GET con credenciales malas -> 401")
    check(rq("GET", REG + "/api/v1/stations/WS-01", auth=("WS-01", secret01)).status_code == 200, "GET con credenciales buenas -> 200")
    check(reg_db.get_ws("WS-01")["secret_hash"] != secret01, "la BD solo guarda el hash del secreto")
    wait(lambda: "WS-01" in central.stations, 8, "CENTRAL sincroniza la alta del Registry")
    check(True, "CENTRAL ve la estación dada de alta en el Registry")

    print("\n[2] Autenticación en CENTRAL (TLS) y clave simétrica única")
    # Estación NO registrada con credenciales inventadas
    os.makedirs(os.path.join(TMP, "fake"), exist_ok=True)
    json.dump({"secret": "inventado"}, open(os.path.join(TMP, "fake", "WS-77.credentials.json"), "w"))
    rogue = WM_WS_M.Monitor("WS-77", "Nowhere", ("127.0.0.1", central.socket_port), 0, registry_url=REG, ca_cert=cert,
                            cred_dir=os.path.join(TMP, "fake"))
    rogue.start()
    wait(lambda: rogue.auth_block_reason is not None, 10, "la WS no registrada recibe denegación")
    check("UNKNOWN_WS" in rogue.auth_block_reason, "WS sin alta en el Registry -> CENTRAL deniega la autenticación")
    rogue.stop()

    # Sockets sin TLS contra el puerto TLS: no se puede ni empezar
    import socket
    s = socket.create_connection(("127.0.0.1", central.socket_port), timeout=3)
    s.sendall(b"\x05")
    s.settimeout(3)
    try:
        data = s.recv(16)
    except OSError:
        data = b""
    check(b"\x06" not in data, "un cliente en claro NO consigue el ACK del handshake (el puerto exige TLS)")
    s.close()

    mon = WM_WS_M.Monitor("WS-01", "Alicante,ES", ("127.0.0.1", central.socket_port), 0, registry_url=REG, ca_cert=cert,
                          enroll_token=ENROLL, cred_dir=os.path.join(TMP, "mon1"), auto_register=True)
    mon.secret = secret01                   # credenciales obtenidas arriba (el alta ya se hizo)
    mon.start(); mon.auth_enabled.set()
    wait(lambda: mon.token and mon.key, 10, "Monitor autenticado")
    check(central.stations["WS-01"].key is not None and central.stations["WS-01"].connected, "CENTRAL: WS-01 autenticada y con clave")
    check(crypto.key_from_str(mon.key) == central.stations["WS-01"].key, "el Monitor recibió exactamente la clave de CENTRAL")

    eng = WM_WS_E.Engine(bus, ("127.0.0.1", mon.engine_port), base_flow=12.0, default_duration=6, ttl=60, grace=0.2)
    eng.start()
    wait(lambda: eng.key is not None and eng.subscribed, 15, "Engine con clave")
    check(eng.key == central.stations["WS-01"].key, "el Engine heredó la clave a través del Monitor")

    # segunda estación (distinta clave)
    r = rq("POST", REG + "/api/v1/stations", json={"id": "WS-02", "location": "Valencia,ES"}, headers={"X-Enroll-Token": ENROLL})
    secret02 = r.json()["secret"]
    wait(lambda: "WS-02" in central.stations, 8, "alta WS-02")
    mon2 = WM_WS_M.Monitor("WS-02", "Valencia,ES", ("127.0.0.1", central.socket_port), 0, registry_url=REG, ca_cert=cert,
                           cred_dir=os.path.join(TMP, "mon2"))
    mon2.secret = secret02
    mon2.start(); mon2.auth_enabled.set()
    wait(lambda: mon2.key, 10, "WS-02 autenticada")
    check(mon2.key != mon.key, "cada WS recibe una clave simétrica DISTINTA")
    wait(lambda: central.stations["WS-01"].engine_state is not None, 10, "STATUS del Engine llega a CENTRAL (descifrado)")
    check(True, "telemetría cifrada del Engine descifrada correctamente por CENTRAL")

    print("\n[3] Todo el tráfico Kafka WS<->CENTRAL va cifrado")
    sniffed = []
    bus.subscribe([T.WS_COMMANDS, T.WS_TELEMETRY], lambda t, k, v: sniffed.append((t, v)), "sniffer")
    time.sleep(0.3)
    check(rq("POST", API + "/stations/WS-01/watering", json={"duration_s": 5}).status_code == 401, "API sin clave -> 401")
    check(rq("POST", API + "/stations/WS-01/watering", json={"duration_s": 5}, headers=H("read")).status_code == 403, "API con clave de solo lectura no puede dar órdenes -> 403")
    r = rq("POST", API + "/stations/WS-01/watering", json={"duration_s": 5}, headers=H("admin"))
    check(r.status_code == 200, "orden de riego con clave admin aceptada")
    wait(lambda: central.stations["WS-01"].active is not None, 10, "riego en curso")
    wait(lambda: any(v.get("ws_id") == "WS-01" for t, v in sniffed if t == T.WS_COMMANDS), 3, "orden capturada")
    check(all(set(v) <= {"ws_id", "enc", "ts"} for t, v in sniffed), "en el bus solo viajan {ws_id, enc, ts}: ni cmd, ni token, ni volúmenes en claro")
    check(any(t == T.WS_TELEMETRY for t, v in sniffed) and any(t == T.WS_COMMANDS for t, v in sniffed), "se observaron órdenes y telemetría (ambas cifradas)")
    try:
        crypto.decrypt_json(central.stations["WS-02"].key, next(v for t, v in sniffed if v["ws_id"] == "WS-01"), crypto.W2C)
        check(False, "la clave de WS-02 no debe abrir mensajes de WS-01")
    except crypto.CryptoError:
        check(True, "la clave de otra WS no descifra los mensajes de WS-01 (clave única por WS)")

    print("\n[4] Mensajes falsificados / sin cifrar son rechazados y auditados")
    n_before = len(central.db.recent_audit(500, action="MSG_REJECTED"))
    bus.publish(T.WS_TELEMETRY, "WS-01", {"type": "ENDED", "ws_id": "WS-01", "token": "x", "req_id": "forged", "reason": "TIMEOUT"})
    st = central.stations["WS-01"]; st.bad_msg_warned = 0
    wait(lambda: len(central.db.recent_audit(500, action="MSG_REJECTED")) > n_before, 5, "rechazo auditado")
    check(True, "telemetría SIN cifrar -> MSG_REJECTED en la auditoría")
    forged = crypto.encrypt_json(crypto.new_key(), "WS-01", {"type": "ENDED", "ws_id": "WS-01", "token": st.token}, crypto.W2C)
    n_before = len(central.db.recent_audit(500, action="MSG_REJECTED")); st.bad_msg_warned = 0
    bus.publish(T.WS_TELEMETRY, "WS-01", forged)
    wait(lambda: len(central.db.recent_audit(500, action="MSG_REJECTED")) > n_before, 5, "rechazo clave falsa")
    check(st.active is not None, "un atacante con otra clave no puede cortar el riego de WS-01")
    wait(lambda: central.stations["WS-01"].active is None and central.stations["WS-01"].last_watering, 15, "fin del riego")
    check(True, "el riego legítimo terminó con normalidad (resumen cifrado recibido)")

    print("\n[5] Alerta climática vía API_Central (riego en curso termina, luego Fuera de Servicio)")
    wait(lambda: central.state_of(st) == "AVAILABLE", 8, "disponible")
    check(rq("PUT", API + "/stations/WS-01/weather", json={"alert": True}, headers=H("read")).status_code == 403, "la clave de lectura no puede notificar clima")
    rq("POST", API + "/stations/WS-01/watering", json={"duration_s": 6}, headers=H("admin"))
    wait(lambda: central.state_of(st) == "WATERING", 10, "regando")
    r = rq("PUT", API + "/stations/WS-01/weather", json={"alert": True, "city": "Oymyakon", "temp_c": -41.2, "condition": "Clear",
                                                     "reason": "temperatura -41.2 ºC por debajo de 0"}, headers=H("weather"))
    check(r.status_code == 200, "WM_W notifica la alerta")
    time.sleep(1.5)
    check(central.state_of(st) == "WATERING" and eng.watering is not None, "con riego en curso la alerta NO lo corta")
    wait(lambda: central.state_of(st) == "OUT_OF_SERVICE", 15, "fuera de servicio tras el riego")
    check(True, "al terminar el riego la WS pasa a Fuera de Servicio")
    wait(lambda: eng.blocked, 12, "el Engine recibe BLOCK cifrado")
    check(True, "CENTRAL ordenó (cifrado) el bloqueo al Engine")
    ok, msg = central.handle_activation("FO-01", "WS-01", 5, origin="FO", ip="10.1.2.3")
    check(not ok and "clim" in msg, "una petición de riego durante la alerta es DENEGADA (motivo: alerta climática)")
    rq("PUT", API + "/stations/WS-01/weather", json={"alert": False, "city": "Alicante", "temp_c": 18.0, "condition": "Clear"}, headers=H("weather"))
    wait(lambda: central.state_of(st) == "AVAILABLE" and not eng.blocked, 15, "restaurada")
    check(True, "al cancelar la alerta la WS se restaura (CENTRAL manda UNBLOCK)")

    print("\n[6] Restaurar claves (revocación) y reautenticación manual")
    old_key = st.key
    r = rq("POST", API + "/stations/WS-01/keys/reset", headers=H("admin"))
    check(r.status_code == 200, "CENTRAL restaura (borra) las claves de WS-01")
    check(central.state_of(st) == "OUT_OF_SERVICE" and st.key is None, "WS-01 queda Fuera de Servicio sin clave")
    wait(lambda: mon.auth_block_reason and "REVOC" in mon.auth_block_reason, 8, "el Monitor se entera")
    check(not mon.auth_enabled.is_set(), "el Monitor NO reconecta solo: exige la opción de menú")
    wait(lambda: eng.key is None, 6, "Engine sin clave")
    check(True, "el Engine pierde la clave revocada")
    time.sleep(3)
    check(st.keys_revoked and st.key is None, "tras esperar sigue revocada (no hay reautenticación automática)")
    mon.authenticate()                                   # = opción 3 del menú
    wait(lambda: mon.key and central.state_of(st) in ("AVAILABLE", "OUT_OF_SERVICE") and not st.keys_revoked, 10, "reautenticada")
    check(crypto.key_from_str(mon.key) != old_key, "la reautenticación entrega una clave NUEVA")
    wait(lambda: eng.key == st.key, 6, "Engine con la nueva clave")
    wait(lambda: central.state_of(st) == "AVAILABLE" and not eng.blocked, 12, "disponible otra vez")
    check(True, "WS-01 vuelve a estar Disponible (UNBLOCK cifrado con la clave nueva)")
    r = rq("POST", API + "/stations/WS-01/watering", json={"duration_s": 3}, headers=H("admin"))
    wait(lambda: central.stations["WS-01"].active is not None, 10, "riego tras reautenticar")
    check(True, "se puede regar de nuevo con las claves nuevas")
    wait(lambda: central.stations["WS-01"].active is None, 10, "fin")

    print("\n[7] WM_W contra un OpenWeather simulado")
    temp = {"v": -3.0, "main": "Clear"}

    class FakeOW(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"name": "Fakeville", "main": {"temp": temp["v"]}, "weather": [{"main": temp["main"]}]}).encode()
            self.send_response(200); self.send_header("Content-Type", "application/json"); self.end_headers(); self.wfile.write(body)

        def log_message(self, *a):
            pass
    ow = http.server.HTTPServer(("127.0.0.1", 0), FakeOW)
    threading.Thread(target=ow.serve_forever, daemon=True).start()
    cities = os.path.join(TMP, "cities.json")
    json.dump({"WS-01": "Fakeville"}, open(cities, "w"))
    office = WM_W.WeatherOffice(API.replace("/api/v1", ""), KEYS["weather"], "ow-key", f"http://127.0.0.1:{ow.server_port}/w", cities, poll=0.1, ca_cert=cert)
    office.cycle()
    check(central.stations["WS-01"].weather_alert, "temperatura < 0 ºC -> WM_W notifica ALERTA por API_Central")
    check(central.stations["WS-02"].weather is not None and central.stations["WS-02"].weather["city"], "WM_W también consulta la WS-02 (ciudad = localización del Registry)")
    temp.update(v=12.0, main="Rain"); office.cache.clear(); office.cycle()
    check(central.stations["WS-01"].weather_alert, "lluvia -> sigue en alerta")
    temp.update(v=12.0, main="Clear"); office.cache.clear(); office.cycle()
    check(not central.stations["WS-01"].weather_alert, "clima favorable -> WM_W notifica la CANCELACIÓN")
    office.overrides["WS-01"] = -7; office.cycle()
    check(central.stations["WS-01"].weather_alert, "temperatura simulada desde el menú dispara la alerta")
    office.overrides.clear(); office.set_city("WS-01", "Otra"); office.cycle()
    check(json.load(open(cities))["WS-01"] == "Otra" and not central.stations["WS-01"].weather_alert, "cambiar la ciudad en caliente (set) surte efecto sin reiniciar")

    print("\n[8] Baja en el Registry")
    check(mon2.deregister(), "el Monitor se da de baja por HTTPS")
    wait(lambda: "WS-02" not in central.stations, 10, "CENTRAL expulsa la estación")
    check(True, "CENTRAL elimina la estación dada de baja")
    r = rq("DELETE", REG + "/api/v1/stations/WS-01", headers={"X-Admin-Token": "mal"})
    check(r.status_code == 401, "baja con token admin falso -> 401")
    check(rq("GET", REG + "/api/v1/stations", headers={"X-Admin-Token": RADMIN}).status_code == 200, "listado con token admin -> 200")

    print("\n[9] Auditoría estructurada")
    mon.stop()                                           # corta la sesión de WS-01 -> WS_DISCONNECT
    wait(lambda: not central.stations["WS-01"].connected, 8, "WS-01 desconectada")
    rows = rq("GET", API + "/audit?limit=500", headers=H("admin")).json()
    check(rq("GET", API + "/audit", headers=H("read")).status_code == 403, "la auditoría exige clave admin")
    actions = {r["action"] for r in rows}
    need = {"AUTH", "KEYS_RESET", "WATERING_REQUEST", "WATERING_START", "WATERING_END", "WEATHER_ALERT", "WEATHER_CLEAR",
            "MSG_REJECTED", "STATION_REGISTER", "STATION_DEREGISTER", "API_ACCESS", "WS_DISCONNECT"}
    check(need <= actions, f"la auditoría contiene {sorted(need)} (faltan: {sorted(need - actions)})")
    outcomes = {(r["action"], r["outcome"]) for r in rows}
    check(("AUTH", "OK") in outcomes and ("AUTH", "DENIED_UNREGISTERED") in outcomes, "autenticaciones exitosas y fallidas registradas")
    fo = [r for r in rows if r["action"] == "WATERING_REQUEST" and r["actor"] == "FO-01"]
    check(fo and fo[0]["actor_ip"] == "10.1.2.3", "la petición de FO-01 queda con su IP de origen")
    ws = [r for r in rows if r["action"] == "AUTH" and r["actor"] == "WS-01" and r["outcome"] == "OK"]
    check(ws and ws[0]["actor_ip"] == "127.0.0.1" and ws[0]["ts"] > 0, "AUTH de WS-01 con fecha/hora e IP de la WS")
    lines = [json.loads(line) for line in open(audit_file, encoding="utf-8")]
    check(len(lines) > 10 and {"time", "actor", "ip", "action", "outcome", "params"} <= set(lines[0]), "fichero audit.log en JSON Lines con la misma información")

    print("\n[10] Front (Node.js) como proxy público de solo lectura")
    port = 38123
    env = {**os.environ, "PORT": str(port), "API_CENTRAL_URL": API.replace("/api/v1", ""), "API_READ_KEY": KEYS["read"], "WM_CA_CERT": cert}
    node = subprocess.Popen(["node", os.path.join(ROOT, "front", "server.js")], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        wait(lambda: requests.get(f"http://127.0.0.1:{port}/healthz", timeout=1).text == "ok", 8, "front arriba")
        page = requests.get(f"http://127.0.0.1:{port}/")
        check(page.status_code == 200 and "Panel de CENTRAL" in page.text and page.headers.get("X-Content-Type-Options") == "nosniff", "el Front sirve el dashboard con cabeceras de seguridad")
        d = requests.get(f"http://127.0.0.1:{port}/api/v1/state").json()
        check("stations" in d and "operators" in d and "weather_alerts" in d, "el Front consume API_Central (clave de lectura inyectada en el servidor)")
        check(requests.post(f"http://127.0.0.1:{port}/api/v1/stations/WS-01/watering", json={}).status_code == 401, "desde el navegador sin clave admin no se puede ordenar nada")
        check(requests.get(f"http://127.0.0.1:{port}/api/v1/audit").status_code == 403, "ni leer la auditoría con la clave pública de lectura")
        check(requests.post(f"http://127.0.0.1:{port}/api/v1/stations/WS-01/watering", json={"duration_s": 2}, headers=H("admin")).status_code == 200, "con la clave admin tecleada en el panel sí")
        check(requests.get(f"http://127.0.0.1:{port}/../etc/passwd").status_code == 404, "el Front solo sirve ficheros de su lista blanca")
    finally:
        node.terminate()

    print(f"\n=== {passed} comprobaciones OK ===")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(TMP, ignore_errors=True)
        for f in ("server.crt", "server.key"):
            try:
                os.remove(os.path.join(ROOT, "certs", f))
            except OSError:
                pass
    os._exit(0)
