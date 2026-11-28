#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WM_WS_M - Monitor de la Watering Station.

Release 2 (seguridad):
* ALTA/BAJA en WM_Registry por HTTPS (API REST, certificado autofirmado verificado): el Registry devuelve
  las credenciales de la estación, que se guardan en un fichero local (permisos 600).
* AUTENTICACIÓN en WM_Central por sockets STX/ETX/LRC SOBRE TLS: los datos de identificación nunca viajan
  en claro. Si es correcta, CENTRAL entrega la clave simétrica ÚNICA de esta WS, que el Monitor pasa al
  Engine (WM_WS_E) para cifrar con AES-256-GCM todo lo que se intercambia con CENTRAL por Kafka.
* Si CENTRAL REVOCA las claves ("restaurar claves"), el Monitor deja de conectar y espera a que se
  elija en el menú la opción de autenticar de nuevo.

Sigue ofreciendo al Engine un servidor de sockets local (HELLO / HEALTH) y comunica la avería (fuga) a CENTRAL.

Menú (si hay teclado/TTY):  1 alta | 2 baja | 3 autenticar en CENTRAL | 4 estado | 5 rotar credenciales | q salir

Uso:
    python WM_WS_M.py --id WS-01 --location "Alicante" --central IP:9000 --registry https://IP:8444 --ca-cert certs/server.crt
"""
import argparse
import json
import os
import socket
import sys
import threading
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, ".."))

from wm_common import protocol as proto      # noqa: E402
from wm_common import tlsutil                # noqa: E402
from wm_common.util import env, parse_hostport, say, truthy  # noqa: E402


class AuthRefused(Exception):
    """CENTRAL rechaza definitivamente la autenticación: hace falta intervención (menú) para continuar."""


class Monitor:
    def __init__(self, ws_id, location, central_addr, engine_port, registry_url=None, ca_cert=None,
                 tls=True, tls_verify=True, enroll_token=None, cred_dir=".", auto_register=False):
        self.ws_id = ws_id
        self.location = location.replace("#", " ")
        self.central_addr = central_addr
        self.engine_port = engine_port
        self.registry_url = (registry_url or "").rstrip("/")
        self.ca_cert = ca_cert
        self.tls_verify = tls_verify
        self.enroll_token = enroll_token
        self.auto_register = auto_register
        self.cred_path = os.path.join(cred_dir, f"{ws_id}.credentials.json")
        self.tls_ctx = tlsutil.client_context(ca_cert, tls_verify) if tls else None
        self.lock = threading.Lock()
        self.running = True
        self.secret = self._load_secret()     # credencial emitida por WM_Registry (None = no registrada)
        self.auth_enabled = threading.Event() # el bucle de CENTRAL solo conecta si está activado
        self.auth_block_reason = None
        self.token = None            # token de sesión entregado por CENTRAL (None = CENTRAL inalcanzable)
        self.key = None              # clave simétrica ÚNICA de esta WS (str base64) entregada por CENTRAL
        self.leak = False            # avería detectada localmente
        self.reported_leak = None    # lo último que CENTRAL sabe
        self.engine_conn = None
        self.engine_connected = False
        self.srv = None

    def say(self, msg):
        say(f"MONITOR {self.ws_id}", msg)

    # ------------------------------------------------------------ credenciales locales
    def _load_secret(self):
        try:
            with open(self.cred_path, encoding="utf-8") as f:
                return json.load(f).get("secret")
        except (OSError, ValueError):
            return None

    def _save_secret(self, secret):
        os.makedirs(os.path.dirname(os.path.abspath(self.cred_path)), exist_ok=True)
        fd = os.open(self.cred_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"id": self.ws_id, "secret": secret, "saved_at": time.time()}, f)
        self.secret = secret

    def _forget_secret(self):
        self.secret = None
        try:
            os.remove(self.cred_path)
        except OSError:
            pass

    # ------------------------------------------------------------ WM_Registry (HTTPS)
    def _http(self, method, path, **kw):
        import requests
        if not self.registry_url:
            raise RuntimeError("WM_REGISTRY_URL no configurada")
        kw.setdefault("timeout", 8)
        kw["verify"] = tlsutil.requests_verify(self.ca_cert, self.tls_verify)
        return requests.request(method, self.registry_url + path, **kw)

    def register(self):
        """ALTA en el Registry: envía ID y localización por HTTPS y recibe las credenciales."""
        headers = {"X-Enroll-Token": self.enroll_token} if self.enroll_token else {}
        try:
            r = self._http("POST", "/api/v1/stations", json={"id": self.ws_id, "location": self.location}, headers=headers)
        except Exception as e:
            self.say(f"No se pudo contactar con el Registry: {e}")
            return False
        if r.status_code == 201:
            self._save_secret(r.json()["secret"])
            self.say(f"ALTA correcta en el Registry. Credenciales guardadas en {self.cred_path}")
            self.auth_block_reason = None
            self.auth_enabled.set()
            return True
        self.say(f"El Registry rechazó el alta ({r.status_code}): {self._err(r)}"
                 + (" -> la estación ya existe; si perdiste las credenciales el administrador debe darla de baja"
                    if r.status_code == 409 else ""))
        return False

    def deregister(self):
        """BAJA en el Registry (autenticada con las credenciales). CENTRAL expulsará la estación."""
        if not self.secret:
            self.say("No hay credenciales: la estación no está registrada")
            return False
        try:
            r = self._http("DELETE", f"/api/v1/stations/{self.ws_id}", auth=(self.ws_id, self.secret))
        except Exception as e:
            self.say(f"No se pudo contactar con el Registry: {e}")
            return False
        if r.status_code == 200:
            self._forget_secret()
            self.auth_enabled.clear()
            self.say("BAJA correcta en el Registry. Credenciales eliminadas")
            return True
        self.say(f"El Registry rechazó la baja ({r.status_code}): {self._err(r)}")
        return False

    def rotate_secret(self):
        if not self.secret:
            self.say("No hay credenciales: regístrate primero")
            return False
        try:
            r = self._http("PUT", f"/api/v1/stations/{self.ws_id}", auth=(self.ws_id, self.secret),
                           json={"rotate_secret": True})
        except Exception as e:
            self.say(f"No se pudo contactar con el Registry: {e}")
            return False
        if r.status_code == 200 and r.json().get("secret"):
            self._save_secret(r.json()["secret"])
            self.say("Credenciales rotadas. Autentícate de nuevo en CENTRAL (opción 3)")
            return True
        self.say(f"El Registry rechazó la rotación ({r.status_code}): {self._err(r)}")
        return False

    @staticmethod
    def _err(r):
        try:
            return r.json().get("error", r.text)
        except ValueError:
            return r.text[:120]

    # ------------------------------------------------------------ ciclo de vida
    def start(self):
        self.srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("0.0.0.0", self.engine_port))
        self.srv.listen(5)
        self.engine_port = self.srv.getsockname()[1]
        self.say(f"Escuchando al Engine en el puerto {self.engine_port}")
        if self.secret:
            self.say("Credenciales del Registry encontradas: autenticando en CENTRAL")
            self.auth_enabled.set()
        elif self.auto_register:
            self.register()
        else:
            self.say("Estación SIN REGISTRAR: usa la opción 1 del menú para darla de alta en el Registry")
        threading.Thread(target=self._engine_accept_loop, daemon=True).start()
        threading.Thread(target=self._central_loop, daemon=True).start()

    def stop(self):
        self.running = False
        for s in (self.srv, self.engine_conn):
            try:
                s.close()
            except Exception:
                pass

    @property
    def central_up(self):
        """CENTRAL se considera disponible mientras haya sesión (token) activa."""
        return self.token is not None

    # ------------------------------------------------------------ enlace con CENTRAL
    def authenticate(self):
        """Opción de menú: (re)autenticar en CENTRAL para obtener claves nuevas."""
        if not self.secret:
            self.say("No hay credenciales del Registry: primero hay que darse de alta (opción 1)")
            return
        self.auth_block_reason = None
        self.auth_enabled.set()
        self.say("Autenticación en CENTRAL solicitada ...")

    def _connect_central(self):
        sock = socket.create_connection(self.central_addr, timeout=5)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if self.tls_ctx is not None:
            sock = self.tls_ctx.wrap_socket(sock, server_hostname=self.central_addr[0])
        return sock

    def _central_loop(self):
        while self.running:
            if not self.auth_enabled.wait(0.5):
                continue
            if not self.secret:
                self.auth_enabled.clear()
                continue
            ch = None
            try:
                ch = proto.Channel(self._connect_central(), timeout=5)
                proto.client_handshake(ch)
                ans = proto.request(ch, f"REG#{self.ws_id}#{self.secret}")
                parts = ans.split("#")
                if parts[0] != "REG_OK" or len(parts) < 3:
                    reason = parts[1] if len(parts) > 1 else ans
                    if reason in ("UNKNOWN_WS", "BAD_CREDENTIALS"):
                        raise AuthRefused(f"CENTRAL denegó la autenticación ({reason}). "
                                          "¿Estación dada de baja o credenciales obsoletas? Usa el menú (1 alta / 5 rotar / 3 autenticar)")
                    self.say(f"CENTRAL rechazó la autenticación: {reason}")
                    raise proto.ProtocolError(ans)
                with self.lock:
                    self.token, self.key = parts[1], parts[2]
                    self.reported_leak = False
                self.say(f"Autenticado en CENTRAL {self.central_addr[0]}:{self.central_addr[1]}"
                         f"{' (TLS)' if self.tls_ctx else ' (SIN CIFRAR)'}; clave de cifrado recibida")
                last_hb = time.time()
                while self.running:
                    with self.lock:
                        want = self.leak
                        token = self.token
                    if want != self.reported_leak:
                        op = "LEAK" if want else "FIX"
                        ans = proto.request(ch, f"{op}#{self.ws_id}#{token}")
                        self._check_answer(ans)
                        self.reported_leak = want
                        self.say("AVERÍA notificada a CENTRAL" if want else "Reparación notificada a CENTRAL")
                    elif time.time() - last_hb >= 2:
                        ans = proto.request(ch, f"HB#{self.ws_id}#{token}")
                        if ans != "HB_OK":
                            self._check_answer(ans)
                            raise proto.ProtocolError(f"latido rechazado: {ans}")
                        last_hb = time.time()
                    time.sleep(0.2)
            except AuthRefused as e:
                self.say(f"*** {e} ***")
                self.auth_block_reason = str(e)
                self.auth_enabled.clear()
            except (proto.ProtocolError, OSError) as e:
                if self.running:
                    self.say(f"Sin enlace con CENTRAL ({e}); reintentando en 3 s")
            finally:
                with self.lock:
                    self.token = None
                    self.key = None
                if ch:
                    proto.send_eot(ch)
                    ch.close()
            for _ in range(15):
                if not self.running:
                    return
                time.sleep(0.2)

    def _check_answer(self, ans):
        if ans == "KO#REVOKED":
            raise AuthRefused("CENTRAL REVOCÓ las claves de esta estación: está Fuera de Servicio. "
                              "Elige la opción 3 del menú para autenticarte de nuevo y recibir claves nuevas")
        if ans != "OK":
            raise proto.ProtocolError(f"CENTRAL respondió {ans}")

    # ------------------------------------------------------------ enlace con el Engine
    def _engine_accept_loop(self):
        while self.running:
            try:
                conn, addr = self.srv.accept()
            except OSError:
                return
            old, self.engine_conn = self.engine_conn, conn
            if old:
                try:
                    old.close()
                except OSError:
                    pass
            threading.Thread(target=self._engine_session, args=(conn, addr), daemon=True).start()

    def _set_health(self, ok, why=""):
        with self.lock:
            if not ok and not self.leak:
                self.leak = True
                self.say(f"AVERÍA detectada: {why}")
            elif ok and self.leak:
                self.leak = False
                self.say("Engine OK: avería resuelta")

    def _engine_session(self, conn, addr):
        ch = proto.Channel(conn, timeout=3.0)
        try:
            proto.accept_handshake(ch)
            msg = proto.recv_request(ch)
            with self.lock:
                token, key = self.token, self.key
            if not msg.startswith("HELLO"):
                proto.send_answer(ch, "HELLO_KO#BAD_REQUEST")
                return
            if not token or not key:
                proto.send_answer(ch, "HELLO_KO#NOT_REGISTERED")
                self.say("Engine rechazado: este Monitor aún no está autenticado en CENTRAL")
                return
            proto.send_answer(ch, f"HELLO_OK#{self.ws_id}#{token}#{key}")
            self.engine_connected = True
            self.say(f"Engine conectado desde {addr[0]}:{addr[1]}")
            while self.running and self.engine_conn is conn:
                t0 = time.time()
                with self.lock:
                    token = self.token or "-"
                    key = self.key or "-"
                    central = "UP" if self.token else "DOWN"
                ans = proto.request(ch, f"HEALTH#{self.ws_id}#{token}#{central}#{key}")
                self._set_health(ans == "OK", "el Engine reporta KO")
                time.sleep(max(0.0, 1.0 - (time.time() - t0)))
        except (proto.ProtocolError, OSError) as e:
            if self.engine_conn is conn:
                self._set_health(False, f"el Engine no responde ({e})")
        finally:
            if self.engine_conn is conn:
                self.engine_connected = False
                self.engine_conn = None
            ch.close()

    # ------------------------------------------------------------ menú
    def status(self):
        auth = ("AUTENTICADA en CENTRAL" if self.token else
                f"SIN SESIÓN ({self.auth_block_reason})" if self.auth_block_reason else "sin sesión (reintentando)")
        self.say(f"Registro: {'sí' if self.secret else 'NO'} | CENTRAL: {auth} | clave de cifrado: "
                 f"{'sí' if self.key else 'no'} | Engine: {'conectado' if self.engine_connected else 'desconectado'} "
                 f"| Registry: {self.registry_url or '-'}")

    def menu_loop(self):
        text = ("\n--- Monitor %s ---\n 1) Alta en el Registry\n 2) Baja en el Registry\n 3) Autenticar en CENTRAL "
                "(obtener claves)\n 4) Estado\n 5) Rotar credenciales del Registry\n q) Salir\n" % self.ws_id)
        print(text, flush=True)
        while self.running:
            try:
                opt = input().strip().lower()
            except EOFError:
                return          # sin teclado (docker sin TTY): el Monitor sigue en modo automático
            if opt == "1":
                self.register()
            elif opt == "2":
                self.deregister()
            elif opt == "3":
                self.authenticate()
            elif opt == "4":
                self.status()
            elif opt == "5":
                self.rotate_secret()
            elif opt == "q":
                self.stop()
                os._exit(0)
            elif opt:
                print(text, flush=True)


def main():
    ap = argparse.ArgumentParser(prog="WM_WS_M", description="Monitor de la estación de riego")
    ap.add_argument("--engine-port", type=int, default=int(env("WM_ENGINE_PORT", 7001)),
                    help="puerto del servidor de sockets que se ofrece a WM_WS_E")
    ap.add_argument("--central", default=env("WM_CENTRAL", "localhost:9000"), help="IP:puerto (TLS) de WM_Central")
    ap.add_argument("--registry", default=env("WM_REGISTRY_URL", ""), help="URL HTTPS de WM_Registry")
    ap.add_argument("--id", default=env("WM_WS_ID"), required=env("WM_WS_ID") is None,
                    help="identificador único de la estación (p. ej. WS-01)")
    ap.add_argument("--location", default=env("WM_WS_LOCATION", "Sin ubicación"), help="ciudad/parque/zona")
    ap.add_argument("--ca-cert", default=env("WM_CA_CERT"), help="certificado (autofirmado) del servidor para verificar TLS")
    ap.add_argument("--insecure", action="store_true", default=not truthy(env("WM_TLS_VERIFY", "true"), True),
                    help="NO verificar el certificado (solo pruebas)")
    ap.add_argument("--no-tls", action="store_true", default=not truthy(env("WM_TLS", "true"), True),
                    help="sockets SIN TLS (solo pruebas)")
    ap.add_argument("--cred-dir", default=env("WM_CRED_DIR", "."), help="carpeta donde se guardan las credenciales")
    ap.add_argument("--auto-register", action="store_true", default=truthy(env("WM_AUTO_REGISTER")),
                    help="darse de alta en el Registry al arrancar si no hay credenciales")
    args = ap.parse_args()
    m = Monitor(args.id, args.location, parse_hostport(args.central), args.engine_port,
                registry_url=args.registry, ca_cert=args.ca_cert, tls=not args.no_tls,
                tls_verify=not args.insecure, enroll_token=env("WM_ENROLL_TOKEN"),
                cred_dir=args.cred_dir, auto_register=args.auto_register)
    m.start()
    threading.Thread(target=m.menu_loop, daemon=True).start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        m.stop()


if __name__ == "__main__":
    main()
