"""
API_Central - API REST de CENTRAL (HTTPS), consumida por el Front web y por WM_W (oficina meteorológica).

Autenticación: clave de API en la cabecera `X-API-Key`. Cada clave tiene un ROL:
    read    -> consulta del estado del sistema (lo usa el Front público)
    weather -> lo anterior + notificar/cancelar alertas climáticas (lo usa WM_W)
    admin   -> todo: órdenes sobre las WS, restaurar claves, auditoría y eventos

Recursos (todos bajo /api/v1):
    GET    /state                           panel completo (estaciones, operarios, mensajes, clima)      read
    GET    /stations                        estaciones                                                   read
    GET    /stations/<id>                   una estación                                                 read
    PUT    /stations/<id>/state             {"action": "block" | "activate"}  (<id> o ALL)               admin
    POST   /stations/<id>/watering          {"duration_s": 30}  inicia un riego (<id> o ALL)             admin
    DELETE /stations/<id>/watering          detiene el riego en curso                                    admin
    PUT    /stations/<id>/weather           {"city","temp_c","condition","alert","reason"}               weather
    DELETE /stations/<id>/weather           cancela la alerta climática y olvida el clima                weather
    POST   /stations/<id>/keys/reset        RESTAURAR CLAVES de la estación                              admin
    GET    /operators                       operarios (FO)                                               read
    GET    /waterings?limit=                histórico de riegos                                          read
    GET    /audit?limit=&action=&actor=     registro de auditoría estructurado                           admin
    GET    /events?limit=                   eventos operacionales                                        admin
"""
import hmac
import os
import secrets
import time

from flask import Flask, jsonify, request

ROLES = {"read": 1, "weather": 2, "admin": 3}


class ApiKeys:
    def __init__(self, admin, read, weather):
        self.keys = {"admin": admin, "read": read, "weather": weather}

    @classmethod
    def from_env(cls, central=None):
        vals = {}
        for role in ("admin", "read", "weather"):
            v = os.environ.get(f"API_{role.upper()}_KEY")
            if not v:
                v = secrets.token_urlsafe(24)
                if central:
                    central.log("WARN", "API", f"API_{role.upper()}_KEY no definida: se genera una temporal "
                                               f"({role}: {v}). Defínela en el .env para que sea estable")
            vals[role] = v
        return cls(vals["admin"], vals["read"], vals["weather"])

    def role_of(self, presented):
        found = None
        for role, key in self.keys.items():            # se recorren todas: tiempo constante respecto a cuál acierta
            if presented and hmac.compare_digest(presented.encode(), key.encode()):
                found = role
        return found


def create_app(central, keys):
    app = Flask(__name__, static_folder=None)
    app.json.sort_keys = False
    fail_log = {}

    def client_ip():
        return request.remote_addr

    def guard(min_role):
        """Devuelve (rol, None) o (None, respuesta de error). Los accesos denegados se auditan."""
        presented = request.headers.get("X-API-Key", "")
        role = keys.role_of(presented)
        if role is None or ROLES[role] < ROLES[min_role]:
            ip = client_ip()
            if time.time() - fail_log.get(ip, 0) > 10:      # evita inundar el log
                fail_log[ip] = time.time()
                central.log("WARN", "API", f"Acceso denegado a {request.method} {request.path} desde {ip}",
                            action="API_ACCESS", actor="api-client", ip=ip, outcome="DENIED",
                            path=request.path, method=request.method, needed=min_role,
                            had=role or "none", forwarded_for=request.headers.get("X-Forwarded-For"))
            code = 401 if role is None else 403
            return None, (jsonify({"ok": False, "error": "unauthorized" if code == 401 else "forbidden"}), code)
        return role, None

    def actor_for(role):
        return {"admin": "CENTRAL", "weather": "WM_W", "read": "front"}.get(role, "api")

    def real_ip():
        # El Front (proxy) añade X-Forwarded-For con la IP del navegador; solo se registra, nunca se usa para autorizar
        xff = request.headers.get("X-Forwarded-For")
        return (xff.split(",")[0].strip() if xff else None) or client_ip()

    @app.get("/healthz")
    def healthz():
        return "ok"

    @app.get("/api/v1/state")
    def state():
        _, err = guard("read")
        return err or jsonify(central.snapshot())

    @app.get("/api/v1/stations")
    def stations():
        _, err = guard("read")
        return err or jsonify(central.snapshot()["stations"])

    @app.get("/api/v1/stations/<ws_id>")
    def station(ws_id):
        _, err = guard("read")
        if err:
            return err
        for s in central.snapshot()["stations"]:
            if s["id"] == ws_id:
                return jsonify(s)
        return jsonify({"ok": False, "error": "not found"}), 404

    @app.put("/api/v1/stations/<ws_id>/state")
    def put_state(ws_id):
        role, err = guard("admin")
        if err:
            return err
        action = (request.get_json(silent=True) or {}).get("action")
        if action not in ("block", "activate"):
            return jsonify({"ok": False, "error": "action must be block|activate"}), 400
        return jsonify({"ok": True, "results": central.command(action, ws_id, actor=actor_for(role), ip=real_ip())})

    @app.post("/api/v1/stations/<ws_id>/watering")
    def start_watering(ws_id):
        role, err = guard("admin")
        if err:
            return err
        dur = (request.get_json(silent=True) or {}).get("duration_s")
        return jsonify({"ok": True, "results": central.command("start", ws_id, dur, actor=actor_for(role), ip=real_ip())})

    @app.delete("/api/v1/stations/<ws_id>/watering")
    def stop_watering(ws_id):
        role, err = guard("admin")
        if err:
            return err
        return jsonify({"ok": True, "results": central.command("stop", ws_id, actor=actor_for(role), ip=real_ip())})

    @app.put("/api/v1/stations/<ws_id>/weather")
    def put_weather(ws_id):
        role, err = guard("weather")
        if err:
            return err
        body = request.get_json(silent=True) or {}
        if "alert" not in body:
            return jsonify({"ok": False, "error": "alert (bool) is required"}), 400
        ok, msg = central.set_weather(ws_id, body, actor="WM_W", ip=real_ip())
        return jsonify({"ok": ok, "message": msg}), (200 if ok else 404)

    @app.delete("/api/v1/stations/<ws_id>/weather")
    def del_weather(ws_id):
        role, err = guard("weather")
        if err:
            return err
        ok, msg = central.clear_weather(ws_id, actor="WM_W", ip=real_ip())
        return jsonify({"ok": ok, "message": msg}), (200 if ok else 404)

    @app.post("/api/v1/stations/<ws_id>/keys/reset")
    def reset_keys(ws_id):
        role, err = guard("admin")
        if err:
            return err
        ok, msg = central.reset_keys(ws_id, actor=actor_for(role), ip=real_ip())
        return jsonify({"ok": ok, "message": msg}), (200 if ok else 404)

    @app.get("/api/v1/operators")
    def operators():
        _, err = guard("read")
        return err or jsonify(central.snapshot()["operators"])

    @app.get("/api/v1/waterings")
    def waterings():
        _, err = guard("read")
        if err:
            return err
        return jsonify(central.db.list_waterings(min(int(request.args.get("limit", 50) or 50), 500)))

    @app.get("/api/v1/audit")
    def audit():
        _, err = guard("admin")
        if err:
            return err
        return jsonify(central.db.recent_audit(int(request.args.get("limit", 100) or 100),
                                               request.args.get("action"), request.args.get("actor")))

    @app.get("/api/v1/events")
    def events():
        _, err = guard("admin")
        if err:
            return err
        return jsonify(central.db.recent_events(min(int(request.args.get("limit", 100) or 100), 500)))

    @app.errorhandler(404)
    def nf(_):
        return jsonify({"ok": False, "error": "not found"}), 404

    @app.errorhandler(405)
    def na(_):
        return jsonify({"ok": False, "error": "method not allowed"}), 405

    return app


def serve(app, host, port, cert=None, key=None):
    """Servidor HTTP(S) con hilos. TLS con el certificado autofirmado del despliegue."""
    import logging
    from werkzeug.serving import make_server
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    ctx = (cert, key) if cert and key else None
    srv = make_server(host, port, app, threaded=True, ssl_context=ctx)
    srv.serve_forever()
