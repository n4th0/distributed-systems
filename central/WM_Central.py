#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WM_Central - Sistema de monitorización y control de la red de riego.

* Servidor de sockets (STX/ETX/LRC) sobre TLS para los Monitores de las estaciones: autenticación
  con las credenciales emitidas por WM_Registry, latido y avería/reparación (fuga). Al autenticar,
  entrega la clave simétrica ÚNICA de la WS.
* Consumidor/productor Kafka: peticiones de los operarios (FO) y canal CIFRADO (AES-256-GCM) de
  órdenes/telemetría con los Engines.
* Base de datos SQLite (compartida con WM_Registry): estaciones, operarios, riegos, eventos y AUDITORÍA.
* API_Central (REST sobre HTTPS, ver api_central.py): consumida por el Front y por WM_W (clima).

Uso:
    python WM_Central.py --socket-port 9000 --broker kafka:9092
(todos los argumentos tienen valor por defecto leído de variables de entorno)
"""
import argparse
import collections
import hmac
import json
import os
import re
import secrets
import socket
import socketserver
import sys
import threading
import time
import traceback
import uuid

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
sys.path.insert(0, os.path.join(_HERE, ".."))

from wm_common import crypto                     # noqa: E402
from wm_common import protocol as proto          # noqa: E402
from wm_common import tlsutil                    # noqa: E402
from wm_common import topics as T                # noqa: E402
from wm_common.bus import get_bus                # noqa: E402
from wm_common.util import env, is_stale, say, truthy  # noqa: E402
from central_db import CentralDB                 # noqa: E402

AVAILABLE, WATERING, LEAK, OOS, DISCONNECTED = (
    "AVAILABLE", "WATERING", "LEAK", "OUT_OF_SERVICE", "DISCONNECTED")
STATE_ES = {AVAILABLE: "Disponible", WATERING: "Regando", LEAK: "Fuga",
            OOS: "Fuera de servicio", DISCONNECTED: "Desconectada"}
REASON_ES = {
    "TIMEOUT": "tiempo límite alcanzado",
    "MANUAL": "finalizado manualmente en la estación",
    "LEAK": "fuga detectada",
    "BLOCKED_BY_CENTRAL": "estación bloqueada por CENTRAL",
    "BLOCKED": "estación bloqueada",
    "DISCONNECTED": "estación desconectada de CENTRAL",
    "MONITOR_LOST": "la estación perdió su monitor",
    "STOPPED": "detenido por CENTRAL",
    "LEAK_TIMEOUT": "la fuga no se reparó a tiempo",
    "KEYS_REVOKED": "claves de la estación revocadas por CENTRAL",
    "WEATHER": "alerta climática",
}

START_TIMEOUT = 8.0          # s que CENTRAL espera a que el Engine confirme el inicio
FINALIZE_FALLBACK = 4.0      # s que CENTRAL espera al ENDED del Engine antes de cerrar el riego por su cuenta
ENGINE_STATUS_MAX_AGE = 7.0  # s sin STATUS del Engine => no se autoriza el riego
ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,32}$")
AUTH_MAX_FAILS = 5           # fallos de autenticación de una WS (en AUTH_WINDOW s) antes de bloquearla
AUTH_WINDOW = 60.0
AUTH_LOCK_TIME = 30.0


class Station:
    def __init__(self, row):
        self.id = row["id"]
        self.location = row["location"]
        self.blocked = bool(row["blocked"])
        self.last_watering = row["last_watering"]
        self.total_l = row["total_volume_l"] or 0.0   # litros servidos desde el alta de la estación
        self.last_l = row["last_volume_l"] or 0.0     # litros del último riego terminado
        self.paused = None             # riego interrumpido por fuga, pendiente de reanudar (ver _end_request)
        self.last_resume_try = 0.0
        self.connected = False
        self.leak = False
        self.token = None
        self.conn_id = None
        self.peer = None
        self.reserved = None           # {"req_id","operator_id","duration","timer"}
        self.active = None             # {"req_id","operator_id","started","duration","volume","flow","done_s","done_l",...}
        self.flow = 0.0
        self.volume = 0.0
        self.engine_state = None
        self.last_engine_status = 0.0
        self.last_state = None
        self.last_cmd = {}
        self.bad_token_warned = 0.0
        self.key = None                # clave simétrica (bytes) ÚNICA de esta WS; None = sin sesión cifrada
        self.keys_revoked = False      # CENTRAL revocó las claves: fuera de servicio hasta nueva autenticación
        self.peer_ip = None
        self.weather = None            # última lectura notificada por WM_W
        self.weather_alert = False     # alerta climática (helada/lluvia) activa
        self.weather_since = None
        self.bad_msg_warned = 0.0


class Central:
    def __init__(self, db_path, bus, hb_timeout=10.0, default_duration=30, ttl=60.0,
                 operators=("FO-01", "FO-02", "FO-03", "FO-04"),
                 pause_max=900.0, detach_max=300.0, audit_file=None):
        self.db = CentralDB(db_path)
        self.bus = bus
        self.hb_timeout = hb_timeout
        self.default_duration = default_duration
        self.ttl = ttl
        self.audit_file = audit_file    # JSON Lines con los mismos eventos que la tabla `audit`
        self._audit_file_lock = threading.Lock()
        self.auth_fails = {}            # ws_id -> [nº fallos, inicio ventana, bloqueada hasta]
        self.operators_seen = {}        # operator_id -> {"last_seen","ip","last_ws","requests"}
        self.pause_max = pause_max      # s máx. que un riego interrumpido por fuga espera a ser reanudado
        self.detach_max = detach_max    # s máx. que CENTRAL espera el informe de una WS sin Monitor
        self.lock = threading.RLock()
        self.msg_lock = threading.Lock()
        self.messages = collections.deque(maxlen=300)
        self.seen_reqs = collections.OrderedDict()
        self.started_at = time.time()
        self.socket_port = None
        self.server = None
        self.stations = {}
        self.db.ensure_operators(list(operators))
        for row in self.db.list_ws():
            st = Station(row)
            self.stations[st.id] = st
            self.db.set_state(st.id, DISCONNECTED)
            st.last_state = DISCONNECTED
        for ev in self.db.recent_events(30):
            self.messages.append({"ts": ev["ts"], "level": ev["level"], "source": ev["source"], "msg": ev["message"]})
        self.log("INFO", "CENTRAL",
                 f"Arranque. {len(self.stations)} estaciones registradas en BD; todas DESCONECTADAS hasta que su Monitor conecte.",
                 action="CENTRAL_START", actor="CENTRAL", stations=len(self.stations))

    # ------------------------------------------------------------------ utilidades
    def log(self, level, source, msg, action=None, actor=None, ip=None, outcome=None, **params):
        """Mensaje operacional (consola + panel + tabla events). Si se indica `action` se registra además
        como evento de AUDITORÍA estructurado: cuándo, quién, desde dónde, qué, resultado y parámetros."""
        ev = {"ts": time.time(), "level": level, "source": source, "msg": msg}
        with self.msg_lock:
            self.messages.append(ev)
        say(f"{level:<5} {source}", msg)
        try:
            self.db.add_event(ev["ts"], level, source, msg)
        except Exception:
            pass
        if action:
            self.audit(action, outcome or "OK", actor=actor or source, ip=ip, level=level, description=msg, **params)

    def audit(self, action, outcome="OK", actor=None, ip=None, level="INFO", **params):
        ts = time.time()
        try:
            self.db.add_audit(ts, level, actor, ip, action, outcome, params)
        except Exception:
            pass
        if self.audit_file:
            line = {"ts": ts, "time": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(ts)), "level": level,
                    "actor": actor, "ip": ip, "action": action, "outcome": outcome, "params": params}
            try:
                with self._audit_file_lock, open(self.audit_file, "a", encoding="utf-8") as f:
                    f.write(json.dumps(line, ensure_ascii=False) + "\n")
            except OSError:
                pass

    # ------------------------------------------------------------------ sincronización con WM_Registry
    def sync_registry(self):
        """WM_Registry da de alta/baja estaciones escribiendo en la BD compartida: se incorporan aquí."""
        with self.lock:
            rows = {r["id"]: r for r in self.db.list_ws()}
            for ws_id, row in rows.items():
                if ws_id not in self.stations:
                    st = Station(row)
                    self.stations[ws_id] = st
                    self.db.set_state(ws_id, DISCONNECTED)
                    st.last_state = DISCONNECTED
                    self.log("INFO", "REGISTRY", f"Nueva estación {ws_id} ('{st.location}') dada de alta en el Registry",
                             action="STATION_REGISTERED", actor=ws_id, outcome="OK", location=st.location)
                else:
                    st = self.stations[ws_id]
                    if row["location"] != st.location:
                        st.location = row["location"]
            for ws_id in [i for i in self.stations if i not in rows]:
                st = self.stations.pop(ws_id)
                self._release(st)
                self.log("WARN", "REGISTRY", f"Estación {ws_id} dada de BAJA en el Registry: se expulsa del sistema",
                         action="STATION_REMOVED", actor=ws_id, outcome="OK", ip=st.peer_ip)

    def state_of(self, st):
        if st.keys_revoked:
            return OOS                  # claves revocadas: fuera de servicio hasta que se reautentique
        if not st.connected:
            return DISCONNECTED
        if st.leak:
            return LEAK
        if st.blocked:
            return OOS
        if st.active:
            return WATERING             # con alerta climática, el riego en curso termina con normalidad
        if st.weather_alert:
            return OOS
        return AVAILABLE

    def _publish_cmd(self, st, cmd, **kw):
        """Órdenes a la WS: SIEMPRE cifradas con la clave simétrica de esa estación (AES-256-GCM)."""
        if not st.key:
            self.log("WARN", st.id, f"Orden {cmd} NO enviada: la estación no tiene clave de cifrado (sin autenticar)")
            return
        msg = {"cmd": cmd, "ws_id": st.id, **kw}
        self.bus.publish(T.WS_COMMANDS, st.id, crypto.encrypt_json(st.key, st.id, msg, crypto.C2W))

    def notify(self, operator_id, ws_id, req_id, type_, message, **data):
        """Mensaje de CENTRAL hacia el operario (topic wm.fo.events, key = operator_id)."""
        self.bus.publish(T.FO_EVENTS, operator_id, {
            "operator_id": operator_id, "ws_id": ws_id, "req_id": req_id,
            "type": type_, "message": message, **data})
        if type_ != "TICK":
            self.log("INFO", f"→{operator_id}", f"[{type_}] {message}")

    def _publish_status(self, st):
        a = st.active
        self.bus.publish(T.WS_STATUS, st.id, {
            "ws_id": st.id, "location": st.location, "state": self.state_of(st),
            "flow_lpm": round(st.flow, 1) if a else 0.0,
            "volume_l": round(st.volume, 2) if a else 0.0,
            "operator_id": a["operator_id"] if a else None})

    def _state_changed(self, st):
        new = self.state_of(st)
        if new != st.last_state:
            old = st.last_state
            st.last_state = new
            self.db.set_state(st.id, new)
            level = "ERROR" if new == LEAK else "WARN" if new in (OOS, DISCONNECTED) else "INFO"
            self.log(level, st.id, f"Estado: {STATE_ES.get(old, '-')} → {STATE_ES[new]}")
        self._publish_status(st)

    def start(self, socket_port, tls_ctx=None):
        outer = self
        self.tls = tls_ctx is not None

        class Handler(MonitorHandler):
            central = outer

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

            def get_request(self):
                sock, addr = self.socket.accept()
                if tls_ctx is not None:
                    # el handshake TLS se hace en el hilo del cliente (Handler), no aquí, para no bloquear accept()
                    sock = tls_ctx.wrap_socket(sock, server_side=True, do_handshake_on_connect=False)
                return sock, addr

        self.server = Server(("0.0.0.0", socket_port), Handler)
        self.socket_port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.log("INFO", "CENTRAL", f"Servidor de sockets escuchando en el puerto {self.socket_port} "
                                    f"({'TLS' if self.tls else 'SIN CIFRAR'})")
        self.ready = self.bus.subscribe([T.FO_REQUESTS, T.WS_TELEMETRY], self._dispatch,
                                        group_id="wm-central", from_start=True)
        threading.Thread(target=self._broadcast_loop, daemon=True).start()

    def _broadcast_loop(self):
        while True:
            time.sleep(5)
            try:
                self.sync_registry()
                with self.lock:
                    for st in list(self.stations.values()):
                        self._housekeeping(st)
                        self._publish_status(st)
            except Exception:
                pass

    # ------------------------------------------------------------------ sockets (Monitor)
    def socket_message(self, ctx, msg):
        parts = msg.split("#")
        op = parts[0]
        if op == "REG":
            return self._sock_reg(ctx, parts)
        with self.lock:
            st0 = self.stations.get(parts[1]) if len(parts) > 1 else None
            if st0 is not None and st0.keys_revoked:
                return "KO#REVOKED"       # el Monitor debe reautenticarse manualmente para obtener nuevas claves
            st = self._auth(parts)
            if st is None or st.conn_id != ctx["conn_id"]:
                return "KO#REAUTH"
            if op == "HB":
                return "HB_OK"
            if op == "LEAK":
                self._set_leak(st, True)
                return "OK"
            if op == "FIX":
                self._set_leak(st, False)
                return "OK"
        return "KO#UNKNOWN_OP"

    def _auth(self, parts):
        if len(parts) < 3:
            return None
        st = self.stations.get(parts[1])
        if st and st.connected and st.token and hmac.compare_digest(st.token, parts[2]):
            return st
        return None

    def _auth_throttled(self, ws_id):
        f = self.auth_fails.get(ws_id)
        return bool(f and f[2] > time.time())

    def _auth_failed(self, ws_id):
        now = time.time()
        f = self.auth_fails.get(ws_id)
        if not f or now - f[1] > AUTH_WINDOW:
            f = self.auth_fails[ws_id] = [0, now, 0.0]
        f[0] += 1
        if f[0] >= AUTH_MAX_FAILS:
            f[2] = now + AUTH_LOCK_TIME
            f[0], f[1] = 0, now
            return True
        return False

    def _sock_reg(self, ctx, parts):
        """REG#<id>#<secreto> -> REG_OK#<token de sesión>#<clave simétrica>. Solo estaciones dadas de alta
        en WM_Registry (con las credenciales que este les devolvió) pueden autenticarse."""
        if len(parts) != 3:
            return "REG_KO#BAD_FORMAT"
        _, ws_id, secret = parts
        ip = ctx.get("ip")
        if not ID_RE.match(ws_id) or not secret:
            return "REG_KO#BAD_FORMAT"
        with self.lock:
            self.sync_registry()
            if self._auth_throttled(ws_id):
                self.log("WARN", "AUTH", f"{ws_id} desde {ip}: autenticación BLOQUEADA temporalmente (demasiados fallos)",
                         action="AUTH", actor=ws_id, ip=ip, outcome="LOCKED")
                return "REG_KO#TOO_MANY_ATTEMPTS"
            row = self.db.get_ws(ws_id)
            if row is None:
                self.log("WARN", "AUTH", f"Autenticación DENEGADA a {ws_id} desde {ip}: estación no registrada en el Registry",
                         action="AUTH", actor=ws_id, ip=ip, outcome="DENIED_UNREGISTERED")
                return "REG_KO#UNKNOWN_WS"
            if not self.db.verify_secret(row, secret):
                locked = self._auth_failed(ws_id)
                self.log("WARN", "AUTH", f"Autenticación FALLIDA de {ws_id} desde {ip} (credenciales incorrectas)"
                         + (" -> estación bloqueada 30 s" if locked else ""),
                         action="AUTH", actor=ws_id, ip=ip, outcome="FAIL_BAD_CREDENTIALS", locked=locked)
                return "REG_KO#BAD_CREDENTIALS"
            st = self.stations.get(ws_id)
            if st is None:
                st = Station(row)
                self.stations[ws_id] = st
            if st.connected and st.conn_id != ctx["conn_id"]:
                self.log("WARN", "AUTH", f"{ws_id}: autenticación duplicada rechazada (ya hay un Monitor conectado)",
                         action="AUTH", actor=ws_id, ip=ip, outcome="DENIED_ALREADY_CONNECTED")
                return "REG_KO#ALREADY_CONNECTED"
            self.auth_fails.pop(ws_id, None)
            reauth = st.keys_revoked
            st.connected = True
            st.conn_id = ctx["conn_id"]
            st.peer = ctx["peer"]
            st.peer_ip = ip
            st.token = secrets.token_hex(8)
            st.key = crypto.new_key()              # clave simétrica ÚNICA de esta WS (nueva en cada autenticación)
            st.keys_revoked = False
            st.leak = False
            st.engine_state = None
            st.last_engine_status = 0.0
            ctx["ws_id"] = ws_id
            self.log("INFO", "AUTH", f"{ws_id} AUTENTICADA y conectada ({ctx['peer']}); "
                     + ("nuevas claves emitidas tras la revocación" if reauth else "clave de sesión emitida"),
                     action="AUTH", actor=ws_id, ip=ip, outcome="OK", reauth_after_revocation=reauth)
            a = st.active
            if a:       # la estación siguió regando sin Monitor: su Engine informará de lo ocurrido
                a.pop("detached_since", None)
                self.notify(a["operator_id"], ws_id, a["req_id"], "REATTACHED",
                            f"Comunicación con {ws_id} restablecida: CENTRAL recibirá el informe de lo regado sin enlace")
            self._state_changed(st)
            return f"REG_OK#{st.token}#{crypto.key_to_str(st.key)}"

    def on_disconnect(self, ctx, why=""):
        ws_id = ctx.get("ws_id")
        if not ws_id:
            return
        with self.lock:
            st = self.stations.get(ws_id)
            if not st or st.conn_id != ctx["conn_id"]:
                return
            st.connected = False
            st.token = None
            st.key = None
            st.conn_id = None
            self.log("WARN", ws_id, f"Monitor desconectado ({why})",
                     action="WS_DISCONNECT", actor=ws_id, ip=st.peer_ip, outcome="OK", reason=why)
            a = st.active
            if a:       # el riego NO se corta: el Engine sigue sus órdenes y lo informará al reconectar
                a["detached_since"] = time.time()
                self.log("WARN", ws_id, "El riego continúa en la estación (el Engine no depende del Monitor); "
                                        "CENTRAL esperará su informe cuando el Monitor reconecte")
                self.notify(a["operator_id"], ws_id, a["req_id"], "DETACHED",
                            f"Se perdió la comunicación con {ws_id}: la estación sigue regando "
                            "y el informe llegará cuando se restablezca")
            self._state_changed(st)

    # ------------------------------------------------------------------ Kafka
    def _dispatch(self, topic, key, m):
        try:
            if is_stale(m, self.ttl):
                return
            if topic == T.FO_REQUESTS:
                self.on_fo_request(m)
            elif topic == T.WS_TELEMETRY:
                self.on_encrypted_telemetry(m)
        except Exception:
            self.log("ERROR", "CENTRAL", f"Error procesando mensaje de {topic}: {traceback.format_exc()}")

    def on_encrypted_telemetry(self, env_):
        """Descifra la telemetría con la clave de la WS. Lo que no se pueda descifrar/autenticar se descarta y se audita."""
        st = self.stations.get(env_.get("ws_id"))
        if st is None:
            return
        with self.lock:
            key = st.key
            try:
                if not key:
                    raise crypto.CryptoError("la estación no tiene clave en CENTRAL")
                if "enc" not in env_:
                    raise crypto.CryptoError("mensaje SIN CIFRAR")
                m = crypto.decrypt_json(key, env_, crypto.W2C)
            except crypto.CryptoError as e:
                if time.time() - st.bad_msg_warned > 30:
                    st.bad_msg_warned = time.time()
                    self.log("WARN", "SECURITY", f"Mensaje de {st.id} RECHAZADO: {e}",
                             action="MSG_REJECTED", actor=st.id, ip=st.peer_ip, outcome="FAIL",
                             reason=str(e))
                return
        if is_stale(m, self.ttl):
            return
        self.on_telemetry(m)

    def on_fo_request(self, m):
        req_id = str(m.get("req_id") or uuid.uuid4().hex[:8])
        with self.lock:
            if req_id in self.seen_reqs:
                return
            self.seen_reqs[req_id] = time.time()
            while len(self.seen_reqs) > 2000:
                self.seen_reqs.popitem(last=False)
        op = str(m.get("operator_id") or "?")
        ip = str(m.get("ip") or "") or None
        info = self.operators_seen.setdefault(op, {"requests": 0})
        info.update(last_seen=time.time(), ip=ip, last_ws=str(m.get("ws_id") or "?"))
        info["requests"] += 1
        self.handle_activation(op, str(m.get("ws_id") or "?"), m.get("duration_s"), origin="FO",
                               req_id=req_id, ip=ip)

    # ------------------------------------------------------------------ lógica de activación
    def handle_activation(self, operator_id, ws_id, duration, origin="FO", req_id=None, ip=None):
        """Valida y, si procede, ordena el inicio del riego. -> (ok, mensaje)"""
        req_id = req_id or uuid.uuid4().hex[:8]
        try:
            duration = int(duration)
        except (TypeError, ValueError):
            duration = self.default_duration
        duration = max(1, min(3600, duration))

        def info(msg):
            self.notify(operator_id, ws_id, req_id, "INFO", msg)

        def deny(msg):
            self.notify(operator_id, ws_id, req_id, "DENIED", msg)
            self.audit("WATERING_REQUEST", "DENIED", actor=operator_id, ip=ip, level="WARN",
                       ws_id=ws_id, req_id=req_id, origin=origin, duration_s=duration, reason=msg)
            return False, msg

        info(f"Solicitud {req_id} recibida en CENTRAL: {operator_id} → {ws_id} ({duration} s)")
        if origin == "FO":
            if not self.db.operator_active(operator_id):
                return deny(f"Operario '{operator_id}' no registrado o inactivo en CENTRAL")
            info(f"Operario {operator_id} validado")
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None:
                return deny(f"La estación {ws_id} no existe")
            info(f"Comprobando disponibilidad de {ws_id} ...")
            state = self.state_of(st)
            if state != AVAILABLE:
                extra = " por alerta climática" if st.weather_alert else (
                    " por revocación de claves" if st.keys_revoked else "")
                return deny(f"Estación {ws_id} NO disponible (estado: {STATE_ES[state]}{extra})")
            if st.reserved:
                return deny(f"Estación {ws_id} ocupada: hay otra activación en curso")
            if st.paused:
                return deny(f"Estación {ws_id} ocupada: hay un riego interrumpido pendiente de reanudar")
            if time.time() - st.last_engine_status > ENGINE_STATUS_MAX_AGE:
                return deny(f"El Engine de {ws_id} no responde")
            timer = threading.Timer(START_TIMEOUT, self._reservation_timeout, (ws_id, req_id))
            timer.daemon = True
            st.reserved = {"req_id": req_id, "operator_id": operator_id, "duration": duration, "timer": timer}
            timer.start()
        self.audit("WATERING_REQUEST", "ACCEPTED", actor=operator_id, ip=ip, ws_id=ws_id, req_id=req_id,
                   origin=origin, duration_s=duration)
        info(f"{ws_id} disponible. Solicitando autorización/arranque a la estación ...")
        self._publish_cmd(st, "START", req_id=req_id, operator_id=operator_id, duration_s=duration)
        return True, f"Orden de riego enviada a {ws_id} (req {req_id})"

    def _release(self, st):
        if st.reserved:
            st.reserved["timer"].cancel()
            st.reserved = None

    def _reservation_failed(self, st, res, msg):
        """Una reserva no llegó a arrancar. Si era la reanudación de un riego, este sigue pendiente."""
        if res.get("resume"):
            st.paused = res["resume"]
            self.notify(res["operator_id"], st.id, res["req_id"], "INFO",
                        f"{msg}. El riego sigue pendiente y se reintentará")
        else:
            self.notify(res["operator_id"], st.id, res["req_id"], "DENIED", msg)

    def _reservation_timeout(self, ws_id, req_id):
        with self.lock:
            st = self.stations.get(ws_id)
            if not st or not st.reserved or st.reserved["req_id"] != req_id:
                return
            res = st.reserved
            st.reserved = None
            self._reservation_failed(st, res, f"La estación {ws_id} no confirmó el inicio del riego (timeout)")

    # ------------------------------------------------------------------ telemetría de las WS
    def on_telemetry(self, m):
        st = self.stations.get(m.get("ws_id"))
        if st is None:
            return
        with self.lock:
            tok = m.get("token")
            if not st.connected or not st.token or not isinstance(tok, str) or not hmac.compare_digest(st.token, tok):
                if time.time() - st.bad_token_warned > 30:
                    st.bad_token_warned = time.time()
                    self.log("WARN", "AUTH", f"Telemetría rechazada de {st.id}: token inválido o Monitor no autenticado")
                return
            t = m.get("type")
            if t == "STATUS":
                st.engine_state = m.get("engine_state")
                st.last_engine_status = time.time()
                self._reconcile(st)
                self._try_resume(st)
            elif t == "START_REQ":
                self.handle_activation(str(m.get("operator_id") or "LOCAL"), st.id, m.get("duration_s"),
                                       origin="LOCAL")
            elif t == "STARTED":
                self._on_started(st, m)
            elif t == "START_DENIED":
                res = st.reserved
                if res and res["req_id"] == m.get("req_id"):
                    self._release(st)
                    self._reservation_failed(
                        st, res, f"La estación {st.id} rechazó el riego: {REASON_ES.get(m.get('reason'), m.get('reason'))}")
            elif t == "TICK":
                self._on_tick(st, m)
            elif t == "ENDED":
                a = st.active
                if a and a["req_id"] == m.get("req_id"):
                    self._end_request(st, m.get("reason", "?"), m.get("volume_l"), m.get("duration_s"))

    @staticmethod
    def _new_active(req, op, started, duration, done_s=0.0, done_l=0.0):
        """Riego en curso. `done_s`/`done_l` = lo ya servido en tramos anteriores (si se reanudó tras una fuga);
        `volume` es siempre el acumulado de TODA la petición."""
        return {"req_id": req, "operator_id": op, "started": started, "duration": duration,
                "done_s": done_s, "done_l": done_l, "volume": done_l, "flow": 0.0,
                "elapsed": done_s, "seg_started": time.time()}

    def _on_started(self, st, m):
        res = st.reserved
        if res and res["req_id"] == m.get("req_id"):
            self._release(st)
            op, req, dur = res["operator_id"], res["req_id"], res["duration"]
            resume = res.get("resume")
        elif self._adopt(st, m):
            return
        else:
            self._publish_cmd(st, "STOP", reason="STOPPED")
            return
        if resume:
            st.active = self._new_active(req, op, resume["started"], resume["duration"],
                                         resume["done_s"], resume["done_l"])
            st.flow, st.volume = 0.0, resume["done_l"]
            self.notify(op, st.id, req, "RESUMED",
                        f"Riego REANUDADO en {st.id}: faltan {dur} s ({resume['done_l']:.2f} L ya servidos)")
        else:
            st.active = self._new_active(req, op, time.time(), dur)
            st.flow = st.volume = 0.0
            self.db.start_watering(req, st.id, op, st.active["started"])
            self.audit("WATERING_START", "OK", actor=st.id, ip=st.peer_ip, req_id=req, operator_id=op, duration_s=dur)
            self.notify(op, st.id, req, "ACCEPTED",
                        f"Riego AUTORIZADO en {st.id} ({st.location}). Válvula abierta, duración máx. {dur} s")
        self._state_changed(st)

    def _adopt(self, st, m):
        """Un Engine que ya regaba (p. ej. tras reiniciar CENTRAL) se re-incorpora al estado."""
        if st.active or st.paused or st.leak or st.blocked or not m.get("req_id"):
            return False
        op = str(m.get("operator_id") or "?")
        st.active = self._new_active(m["req_id"], op, time.time(), int(m.get("duration_s") or 0))
        st.flow = st.volume = 0.0
        self.db.start_watering(m["req_id"], st.id, op, st.active["started"])
        self.log("WARN", st.id, f"Riego en curso ({m['req_id']}) re-adoptado tras reinicio/reconexión")
        self._state_changed(st)
        return True

    def _on_tick(self, st, m):
        a = st.active
        if not a or a["req_id"] != m.get("req_id"):
            if not self._adopt(st, m):
                self._publish_cmd(st, "STOP", reason="STOPPED")
            return
        a["flow"] = st.flow = float(m.get("flow_lpm", 0))
        a["volume"] = st.volume = a["done_l"] + float(m.get("volume_l", 0))     # acumulado de la petición
        a["elapsed"] = a["done_s"] + float(m.get("elapsed_s") or 0)
        self.notify(a["operator_id"], st.id, a["req_id"], "TICK",
                    f"{st.id} regando", flow_lpm=round(st.flow, 1), volume_l=round(st.volume, 2),
                    elapsed_s=round(a["elapsed"]))

    def _reconcile(self, st):
        """Mantiene el Engine alineado con el bloqueo decidido por CENTRAL (persistente en BD)."""
        must_block = st.blocked or (st.weather_alert and not st.active and not st.reserved
                                    and st.engine_state != "WATERING")
        want = "BLOCK" if must_block else ("UNBLOCK" if st.engine_state == "BLOCKED" else None)
        if want == "BLOCK" and st.engine_state == "BLOCKED":
            want = None
        if want and time.time() - st.last_cmd.get(want, 0) > 5:
            st.last_cmd[want] = time.time()
            self._publish_cmd(st, want, reason="WEATHER" if (want == "BLOCK" and not st.blocked) else "BLOCKED_BY_CENTRAL")

    # ------------------------------------------------------------------ fin de riego / fugas
    def _set_leak(self, st, flag):
        if st.leak == flag:
            return
        st.leak = flag
        if flag:
            self.log("ERROR", st.id, "FUGA/AVERÍA comunicada por el Monitor: no se permite riego",
                     action="LEAK", actor=st.id, ip=st.peer_ip, outcome="OK")
            self._stop_watering(st, "LEAK")
        else:
            self.log("INFO", st.id, "Avería resuelta: la estación vuelve a estar disponible",
                     action="LEAK_FIXED", actor=st.id, ip=st.peer_ip, outcome="OK")
        self._state_changed(st)
        if not flag:
            self._try_resume(st)

    def _stop_watering(self, st, reason):
        """Corta el riego en curso. Una fuga lo deja PAUSADO (se reanuda al repararla);
        cualquier otro motivo (bloqueo, ...) lo da por terminado."""
        why = REASON_ES.get(reason, reason)
        if st.reserved:
            res = st.reserved
            self._release(st)
            if res.get("resume"):
                st.paused = res["resume"]          # se cancela la reanudación; el riego sigue pendiente
            else:
                self.notify(res["operator_id"], st.id, res["req_id"], "DENIED", f"Activación cancelada: {why}")
        if st.paused and reason != "LEAK":
            self._close_paused(st, reason)
        a = st.active
        if a:
            self._publish_cmd(st, "STOP", reason=reason)
            self.notify(a["operator_id"], st.id, a["req_id"], "ALERT", f"Riego INTERRUMPIDO en {st.id}: {why}")
            t = threading.Timer(FINALIZE_FALLBACK, self._end_fallback, (st.id, a["req_id"], reason))
            t.daemon = True
            t.start()

    def _end_fallback(self, ws_id, req_id, reason):
        with self.lock:
            st = self.stations.get(ws_id)
            if st and st.active and st.active["req_id"] == req_id:
                self._end_request(st, reason)

    @staticmethod
    def _totals(a, seg_l=None, seg_s=None):
        """Litros y segundos de TODA la petición: tramos anteriores + el tramo que acaba de terminar."""
        vol = a["done_l"] + (float(seg_l) if seg_l is not None else max(0.0, a["volume"] - a["done_l"]))
        dur = a["done_s"] + (float(seg_s) if seg_s is not None else time.time() - a["seg_started"])
        return vol, dur

    def _end_request(self, st, reason, seg_l=None, seg_s=None):
        """Termina el tramo de riego en curso. Si fue por una fuga y aún falta tiempo de lo pedido,
        la petición queda PAUSADA recordando lo servido; en cualquier otro caso se cierra con su resumen."""
        a = st.active
        if not a:
            return
        vol, dur = self._totals(a, seg_l, seg_s)
        st.active = None
        st.flow = st.volume = 0.0
        remaining = a["duration"] - dur
        if reason == "LEAK" and remaining >= 1:
            st.paused = {"req_id": a["req_id"], "operator_id": a["operator_id"], "duration": a["duration"],
                         "done_s": dur, "done_l": vol, "started": a["started"], "since": time.time()}
            self.notify(a["operator_id"], st.id, a["req_id"], "PAUSED",
                        f"Riego INTERRUMPIDO por fuga en {st.id} tras {vol:.2f} L y {dur:.0f} s. "
                        f"Se reanudará al repararla: faltan {remaining:.0f} s de los {a['duration']} s pedidos")
            self._state_changed(st)
        else:
            self._close_request(st, a["req_id"], a["operator_id"], vol, dur, reason)

    def _close_paused(self, st, reason):
        p, st.paused = st.paused, None
        self._close_request(st, p["req_id"], p["operator_id"], p["done_l"], p["done_s"], reason)

    def _close_request(self, st, req_id, operator_id, vol, dur, reason):
        """Cierra definitivamente una petición: BD, totales de la estación y resumen al operario."""
        st.last_watering = time.time()
        st.last_l = vol
        st.total_l += vol
        self.db.end_watering(req_id, st.last_watering, dur, vol, reason)
        self.db.set_last_watering(st.id, st.last_watering)
        self.db.add_volume(st.id, vol)
        why = REASON_ES.get(reason, reason)
        self.audit("WATERING_END", "OK", actor=st.id, ip=st.peer_ip, req_id=req_id, operator_id=operator_id,
                   reason=reason, volume_l=round(vol, 2), duration_s=round(dur, 1))
        self.notify(operator_id, st.id, req_id, "SUMMARY",
                    f"Riego finalizado en {st.id}: {vol:.2f} L en {dur:.0f} s ({why})",
                    volume_l=round(vol, 2), duration_s=round(dur, 1), reason=reason)
        self._state_changed(st)

    def _try_resume(self, st):
        """Si hay un riego pausado por una fuga ya reparada, ordena a la estación servir lo que faltaba."""
        p = st.paused
        if not p or st.active or st.reserved or not st.connected or st.leak or st.blocked or st.weather_alert \
                or st.keys_revoked:
            return
        if st.engine_state in ("KO", "BLOCKED") or time.time() - st.last_engine_status > ENGINE_STATUS_MAX_AGE:
            return
        if time.time() - st.last_resume_try < 5:
            return
        st.last_resume_try = time.time()
        remaining = int(round(p["duration"] - p["done_s"]))
        if remaining < 1:
            self._close_paused(st, "TIMEOUT")
            return
        timer = threading.Timer(START_TIMEOUT, self._reservation_timeout, (st.id, p["req_id"]))
        timer.daemon = True
        st.reserved = {"req_id": p["req_id"], "operator_id": p["operator_id"], "duration": remaining,
                       "timer": timer, "resume": p}
        st.paused = None
        timer.start()
        self.notify(p["operator_id"], st.id, p["req_id"], "INFO",
                    f"Avería resuelta: reanudando el riego en {st.id} ({remaining} s restantes, "
                    f"{p['done_l']:.2f} L ya servidos)")
        self._publish_cmd(st, "START", req_id=p["req_id"], operator_id=p["operator_id"],
                          duration_s=remaining, resume=True)

    def _housekeeping(self, st):
        """Cada 5 s: evita que un riego pendiente quede abierto para siempre."""
        now = time.time()
        p = st.paused
        if p and now - p["since"] > self.pause_max:
            self.log("WARN", st.id, f"La fuga no se reparó en {self.pause_max:.0f} s: se da por terminado el riego pendiente")
            self._close_paused(st, "LEAK_TIMEOUT")
        a = st.active
        if a and not st.connected and now - a.get("detached_since", now) > self.detach_max:
            self.log("WARN", st.id, f"Sin informe de la estación desde hace {self.detach_max:.0f} s: "
                                    "se cierra el riego con los últimos datos recibidos")
            self._end_request(st, "DISCONNECTED")

    def _carry(self, st):
        """Litros ya servidos de la petición en curso, pausada o pendiente de reanudar (0 si no hay)."""
        if st.active:
            return st.active["volume"]
        if st.paused:
            return st.paused["done_l"]
        if st.reserved and st.reserved.get("resume"):
            return st.reserved["resume"]["done_l"]
        return 0.0

    # ------------------------------------------------------------------ órdenes (API_Central)
    def command(self, action, target, duration=None, actor="CENTRAL", ip=None):
        results = []
        with self.lock:
            ids = sorted(self.stations) if target == "ALL" else [target]
        if not ids:
            return ["No hay estaciones registradas"]
        for ws_id in ids:
            st = self.stations.get(ws_id)
            if st is None:
                results.append(f"{ws_id}: no existe")
                continue
            if action == "start":
                ok, msg = self.handle_activation(actor, ws_id, duration or self.default_duration,
                                                 origin="CENTRAL", ip=ip)
                results.append(f"{ws_id}: {msg}")
            elif action == "stop":
                with self.lock:
                    if st.active or st.paused or st.reserved:
                        self.log("WARN", ws_id, f"{actor} ordena DETENER el riego",
                                 action="WATERING_STOP", actor=actor, ip=ip, outcome="OK", ws_id=ws_id)
                        self._stop_watering(st, "STOPPED")
                        results.append(f"{ws_id}: riego detenido")
                    else:
                        results.append(f"{ws_id}: no hay riego en curso")
            elif action == "block":
                with self.lock:
                    st.blocked = True
                    self.db.set_blocked(ws_id, True)
                    self.log("WARN", ws_id, f"{actor} ordena BLOQUEAR la estación (Fuera de Servicio)",
                             action="BLOCK", actor=actor, ip=ip, outcome="OK", ws_id=ws_id)
                    self._stop_watering(st, "BLOCKED_BY_CENTRAL")
                    self._publish_cmd(st, "BLOCK", reason="BLOCKED_BY_CENTRAL")
                    self._state_changed(st)
                results.append(f"{ws_id}: bloqueada")
            elif action == "activate":
                with self.lock:
                    st.blocked = False
                    self.db.set_blocked(ws_id, False)
                    self.log("INFO", ws_id, f"{actor} ordena ACTIVAR la estación",
                             action="ACTIVATE", actor=actor, ip=ip, outcome="OK", ws_id=ws_id)
                    self._publish_cmd(st, "UNBLOCK", reason="ACTIVATED")
                    self._state_changed(st)
                results.append(f"{ws_id}: activada")
            else:
                results.append(f"acción desconocida: {action}")
        return results

    def reset_keys(self, ws_id, actor="CENTRAL", ip=None):
        """RESTAURAR CLAVES: borra las claves de una WS (posible vulnerabilidad). La estación queda FUERA DE
        SERVICIO y su Monitor tendrá que autenticarse de nuevo (opción de menú) para recibir claves nuevas."""
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None:
                return False, f"{ws_id}: no existe"
            self.log("WARN", ws_id, f"{actor} REVOCA las claves de la estación: queda Fuera de Servicio hasta que "
                                    "su Monitor se autentique de nuevo",
                     action="KEYS_RESET", actor=actor, ip=ip, outcome="OK", ws_id=ws_id,
                     station_ip=st.peer_ip)
            self._stop_watering(st, "KEYS_REVOKED")                # órdenes aún con la clave vieja (última vez)
            self._publish_cmd(st, "BLOCK", reason="KEYS_REVOKED")
            st.keys_revoked = True
            st.key = None
            st.token = None
            st.connected = False
            st.conn_id = None
            self._state_changed(st)
            return True, f"{ws_id}: claves revocadas; la estación está Fuera de Servicio"

    # ------------------------------------------------------------------ clima (WM_W vía API_Central)
    def set_weather(self, ws_id, data, actor="WM_W", ip=None):
        """WM_W notifica la lectura climática de la ubicación de la WS y si hay alerta (helada/lluvia)."""
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None:
                return False, f"{ws_id}: no existe"
            alert = bool(data.get("alert"))
            st.weather = {"city": str(data.get("city") or "")[:64], "temp_c": data.get("temp_c"),
                          "condition": str(data.get("condition") or "")[:64], "alert": alert,
                          "reason": str(data.get("reason") or "")[:160], "error": data.get("error"),
                          "updated": time.time()}
            if alert and not st.weather_alert:
                st.weather_alert, st.weather_since = True, time.time()
                self.log("WARN", "WM_W", f"ALERTA climática en {ws_id} ({st.weather['city']}): {st.weather['reason']}. "
                         + ("El riego en curso terminará con normalidad y luego quedará Fuera de Servicio"
                            if st.active else "La estación pasa a Fuera de Servicio"),
                         action="WEATHER_ALERT", actor=actor, ip=ip, outcome="OK", ws_id=ws_id,
                         city=st.weather["city"], temp_c=st.weather["temp_c"], reason=st.weather["reason"])
                self._state_changed(st)
            elif not alert and st.weather_alert:
                st.weather_alert, st.weather_since = False, None
                self.log("INFO", "WM_W", f"Alerta climática CANCELADA en {ws_id} ({st.weather['city']}): clima favorable",
                         action="WEATHER_CLEAR", actor=actor, ip=ip, outcome="OK", ws_id=ws_id,
                         city=st.weather["city"], temp_c=st.weather["temp_c"])
                self._state_changed(st)
                self._try_resume(st)
            return True, "ok"

    def clear_weather(self, ws_id, actor="WM_W", ip=None):
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None:
                return False, f"{ws_id}: no existe"
            was = st.weather_alert
            st.weather, st.weather_alert, st.weather_since = None, False, None
            if was:
                self.log("INFO", "WM_W", f"Alerta climática CANCELADA en {ws_id} (WM_W dejó de vigilarla)",
                         action="WEATHER_CLEAR", actor=actor, ip=ip, outcome="OK", ws_id=ws_id)
            self._state_changed(st)
            return True, "ok"

    # ------------------------------------------------------------------ panel
    def snapshot(self):
        with self.lock:
            rows, counts = [], {s: 0 for s in STATE_ES}
            for st in sorted(self.stations.values(), key=lambda s: s.id):
                state = self.state_of(st)
                counts[state] += 1
                a, p, res = st.active, st.paused, st.reserved
                resuming = bool(res and res.get("resume"))
                carry = self._carry(st)
                if a:
                    kind = "live" if st.connected else "frozen"      # frozen = regando pero sin Monitor
                elif p or resuming:
                    kind = "paused"
                else:
                    kind = "last" if st.last_watering else None      # volumen del último riego, hasta el siguiente
                op = a["operator_id"] if a else (p["operator_id"] if p else (res["operator_id"] if resuming else None))
                w = st.weather
                rows.append({"id": st.id, "location": st.location, "state": state,
                             "registered": True, "connected": st.connected,
                             "token": (st.token[:4] + "…") if st.token else None,
                             "encrypted": bool(st.key), "keys_revoked": st.keys_revoked,
                             "peer_ip": st.peer_ip, "blocked": st.blocked,
                             "weather": ({**w, "age_s": round(time.time() - w["updated"])} if w else None),
                             "weather_alert": st.weather_alert,
                             "flow_lpm": round(st.flow, 1) if a else None,
                             "volume_l": (round(carry if kind != "last" else st.last_l, 2) if kind else None),
                             "volume_kind": kind,
                             "total_l": round(st.total_l + carry, 2),
                             "operator_id": op,
                             "elapsed_s": round(time.time() - a["started"]) if a else None,
                             "last_watering": st.last_watering})
            connected = sum(1 for s in self.stations.values() if s.connected)
        with self.msg_lock:
            msgs = list(self.messages)[-120:]
        ops = []
        for o in self.db.list_operators():
            seen = self.operators_seen.get(o["id"], {})
            ops.append({**o, "last_seen": seen.get("last_seen"), "ip": seen.get("ip"),
                        "last_ws": seen.get("last_ws"), "requests": seen.get("requests", 0)})
        return {"stations": rows, "summary": counts, "messages": msgs, "operators": ops,
                "weather_alerts": [r["id"] for r in rows if r["weather_alert"]],
                "system": {"uptime_s": round(time.time() - self.started_at), "bus": self.bus.describe(),
                           "socket_port": self.socket_port, "monitors_connected": connected,
                           "stations_registered": len(rows), "now": time.time(),
                           "socket_tls": getattr(self, "tls", False)}}


class MonitorHandler(socketserver.BaseRequestHandler):
    """Una conexión por Monitor (sesión persistente: sirve también para detectar desconexiones)."""
    central = None

    def handle(self):
        c = self.central
        peer = f"{self.client_address[0]}:{self.client_address[1]}"
        try:
            self.request.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        except OSError:
            pass
        ch = proto.Channel(self.request, timeout=c.hb_timeout)
        ctx = {"conn_id": uuid.uuid4().hex[:8], "ws_id": None, "peer": peer, "ip": self.client_address[0]}
        why = "cierre"
        try:
            if getattr(c, "tls", False):
                self.request.settimeout(5.0)
                try:
                    self.request.do_handshake()          # TLS: a partir de aquí nada viaja en claro
                except OSError as e:
                    c.log("WARN", "SECURITY", f"Handshake TLS fallido desde {ctx['ip']}: {e}",
                          action="TLS_HANDSHAKE", actor="?", ip=ctx["ip"], outcome="FAIL")
                    ctx["ws_id"] = None
                    return
                ch.set_timeout(c.hb_timeout)
            proto.accept_handshake(ch)
            while True:
                msg = proto.recv_request(ch)
                proto.send_answer(ch, c.socket_message(ctx, msg))
        except proto.EndOfTransmission:
            why = "EOT"
        except proto.ChannelTimeout:
            why = f"sin latidos durante {c.hb_timeout:.0f} s"
        except (proto.ProtocolError, OSError) as e:
            why = str(e)
        except Exception:
            why = "error interno"
            c.log("ERROR", "CENTRAL", traceback.format_exc())
        finally:
            c.on_disconnect(ctx, why)
            ch.close()


# ---------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(prog="WM_Central", description="Central de la red de riego")
    ap.add_argument("--socket-port", type=int, default=int(env("WM_SOCKET_PORT", 9000)),
                    help="puerto del servidor de sockets (TLS) para los Monitores (WM_WS_M)")
    ap.add_argument("--broker", default=env("KAFKA_BROKER", "localhost:9092"),
                    help="IP:puerto del Broker/Bootstrap-server de Kafka")
    ap.add_argument("--api-port", type=int, default=int(env("API_PORT", 8443)), help="puerto de API_Central (HTTPS)")
    ap.add_argument("--db", default=env("WM_DB_PATH", "central.db"), help="ruta del fichero SQLite (compartido con el Registry)")
    ap.add_argument("--audit-file", default=env("WM_AUDIT_FILE", ""), help="fichero JSON Lines de auditoría")
    args = ap.parse_args()

    cert, key = env("WM_CERT_FILE", "/certs/server.crt"), env("WM_KEY_FILE", "/certs/server.key")
    use_tls = truthy(env("WM_TLS", "true"), True)

    bus = get_bus(args.broker, "wm-central")
    operators = [o.strip() for o in env("WM_OPERATORS", "FO-01,FO-02,FO-03,FO-04").split(",") if o.strip()]
    central = Central(args.db, bus,
                      hb_timeout=float(env("WM_HB_TIMEOUT", 10)),
                      default_duration=int(env("WM_DEFAULT_DURATION", 30)),
                      ttl=float(env("WM_MSG_TTL", 60)),
                      operators=operators,
                      pause_max=float(env("WM_PAUSE_MAX", 900)),
                      detach_max=float(env("WM_DETACH_MAX", 300)),
                      audit_file=args.audit_file or None)
    central.start(args.socket_port, tlsutil.server_context(cert, key) if use_tls else None)
    if not use_tls:
        central.log("WARN", "CENTRAL", "WM_TLS=false: el socket de autenticación viaja SIN CIFRAR (solo para pruebas)")

    from api_central import ApiKeys, create_app, serve
    keys = ApiKeys.from_env(central)
    app = create_app(central, keys)
    central.log("INFO", "CENTRAL", f"API_Central en el puerto {args.api_port} ({'HTTPS' if use_tls else 'HTTP'})")
    serve(app, "0.0.0.0", args.api_port, cert if use_tls else None, key if use_tls else None)


if __name__ == "__main__":
    main()
