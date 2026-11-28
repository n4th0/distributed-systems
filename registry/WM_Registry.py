#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WM_Registry - Registro de estaciones de riego (alta, baja y credenciales). API REST sobre HTTPS.

Las WS (desde su Monitor, WM_WS_M) deben darse de alta aquí ANTES de poder autenticarse en CENTRAL:
envían su ID y su localización y reciben las credenciales (secreto) que usarán con CENTRAL. El secreto
se devuelve UNA sola vez; en la BD solo se guarda su hash (PBKDF2-HMAC-SHA256 con sal).

Canal seguro: TLS (certificado autofirmado, ver scripts/gen_certs.sh). Los datos de identificación de la
WS nunca viajan en claro.

Recursos (HTTPS, bajo /api/v1):
    POST   /stations                 {"id","location"} -> 201 {"id","location","secret"}   (cabecera X-Enroll-Token)
    GET    /stations/<id>            -> datos de la estación                               (Basic id:secreto)
    PUT    /stations/<id>            {"location"?, "rotate_secret"?: true}                (Basic id:secreto)
    DELETE /stations/<id>            -> baja                                              (Basic id:secreto o X-Admin-Token)
    GET    /stations                 -> listado                                           (X-Admin-Token)
    GET    /healthz

Comparte la BD SQLite con CENTRAL (mismo volumen): CENTRAL ve las altas/bajas en menos de 5 s y deja
traza en la tabla `audit` (IP de quien las pide).

Uso:
    python WM_Registry.py --port 8444 --db /data/central.db --cert /certs/server.crt --key /certs/server.key
"""
import argparse
import hmac
import logging
import os
import re
import secrets
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
sys.path.insert(0, os.path.join(_HERE, ".."))
sys.path.insert(0, os.path.join(_HERE, "..", "central"))

from flask import Flask, jsonify, request            # noqa: E402

from central_db import CentralDB                       # noqa: E402
from wm_common.util import env, say                    # noqa: E402

ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,32}$")


class RateLimiter:
    """Ventana deslizante por IP (anti fuerza bruta / inundación de altas)."""

    def __init__(self, limit, window):
        self.limit, self.window, self.hits = limit, window, {}

    def allow(self, ip):
        now = time.time()
        q = [t for t in self.hits.get(ip, []) if now - t < self.window]
        if len(q) >= self.limit:
            self.hits[ip] = q
            return False
        q.append(now)
        self.hits[ip] = q
        return True


def create_app(db, enroll_token=None, admin_token=None, audit_file=None):
    app = Flask(__name__)
    app.json.sort_keys = False
    limiter = RateLimiter(limit=20, window=60)

    def audit(action, outcome, actor, level="INFO", **params):
        db.add_audit(time.time(), level, actor, request.remote_addr, action, outcome, {"source": "WM_Registry", **params})
        say("REGISTRY", f"{action} {outcome} actor={actor} ip={request.remote_addr} {params or ''}")

    def is_admin():
        t = request.headers.get("X-Admin-Token", "")
        return bool(admin_token and t and hmac.compare_digest(t.encode(), admin_token.encode()))

    def station_auth(ws_id):
        """Basic auth con el ID y el secreto de la WS. -> (row, None) o (None, respuesta)"""
        row = db.get_ws(ws_id)
        a = request.authorization
        if row is None or not a or a.username != ws_id or not a.password or not db.verify_secret(row, a.password):
            audit("REGISTRY_AUTH", "FAIL", ws_id, level="WARN", method=request.method)
            return None, (jsonify({"ok": False, "error": "unauthorized"}), 401,
                          {"WWW-Authenticate": 'Basic realm="WM_Registry"'})
        return row, None

    @app.before_request
    def _limit():
        if request.path != "/healthz" and not limiter.allow(request.remote_addr):
            audit("REGISTRY_RATE_LIMIT", "DENIED", "?", level="WARN", path=request.path)
            return jsonify({"ok": False, "error": "too many requests"}), 429

    @app.after_request
    def _headers(resp):
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["X-Content-Type-Options"] = "nosniff"
        return resp

    @app.get("/healthz")
    def healthz():
        return "ok"

    @app.post("/api/v1/stations")
    def register():
        body = request.get_json(silent=True) or {}
        ws_id, location = str(body.get("id") or ""), str(body.get("location") or "").strip()[:64]
        if enroll_token:
            given = request.headers.get("X-Enroll-Token", "")
            if not hmac.compare_digest(given.encode(), enroll_token.encode()):
                audit("STATION_REGISTER", "DENIED_BAD_ENROLL_TOKEN", ws_id or "?", level="WARN")
                return jsonify({"ok": False, "error": "invalid enrollment token"}), 403
        if not ID_RE.match(ws_id) or not location:
            audit("STATION_REGISTER", "FAIL_BAD_REQUEST", ws_id or "?", level="WARN")
            return jsonify({"ok": False, "error": "id (A-Z a-z 0-9 _ -, max 32) and location are required"}), 400
        if db.get_ws(ws_id) is not None:
            audit("STATION_REGISTER", "DENIED_ALREADY_REGISTERED", ws_id, level="WARN")
            return jsonify({"ok": False, "error": "station already registered"}), 409
        secret = secrets.token_urlsafe(24)                    # credencial generada por el Registry, no elegida por la WS
        db.create_ws(ws_id, location, secret)
        audit("STATION_REGISTER", "OK", ws_id, location=location)
        return jsonify({"ok": True, "id": ws_id, "location": location, "secret": secret}), 201

    @app.get("/api/v1/stations/<ws_id>")
    def get_station(ws_id):
        row, err = station_auth(ws_id)
        if err:
            return err
        return jsonify({"ok": True, "id": row["id"], "location": row["location"], "state": row["state"],
                        "created_at": row["created_at"]})

    @app.put("/api/v1/stations/<ws_id>")
    def update_station(ws_id):
        row, err = station_auth(ws_id)
        if err:
            return err
        body = request.get_json(silent=True) or {}
        out = {"ok": True, "id": ws_id}
        if body.get("location"):
            loc = str(body["location"]).strip()[:64]
            db.update_location(ws_id, loc)
            out["location"] = loc
            audit("STATION_UPDATE", "OK", ws_id, location=loc)
        if body.get("rotate_secret"):
            secret = secrets.token_urlsafe(24)
            db.set_secret(ws_id, secret)
            out["secret"] = secret
            audit("STATION_ROTATE_SECRET", "OK", ws_id)
        return jsonify(out)

    @app.delete("/api/v1/stations/<ws_id>")
    def delete_station(ws_id):
        if is_admin():
            if db.get_ws(ws_id) is None:
                return jsonify({"ok": False, "error": "not found"}), 404
            by = "admin"
        else:
            row, err = station_auth(ws_id)
            if err:
                return err
            by = ws_id
        db.delete_ws(ws_id)
        audit("STATION_DEREGISTER", "OK", ws_id, requested_by=by)
        return jsonify({"ok": True, "id": ws_id})

    @app.get("/api/v1/stations")
    def list_stations():
        if not is_admin():
            audit("REGISTRY_LIST", "DENIED", "?", level="WARN")
            return jsonify({"ok": False, "error": "forbidden"}), 403
        return jsonify([{"id": r["id"], "location": r["location"], "state": r["state"]} for r in db.list_ws()])

    return app


def main():
    ap = argparse.ArgumentParser(prog="WM_Registry", description="Registro de estaciones (API REST/HTTPS)")
    ap.add_argument("--port", type=int, default=int(env("REGISTRY_PORT", 8444)))
    ap.add_argument("--db", default=env("WM_DB_PATH", "central.db"))
    ap.add_argument("--cert", default=env("WM_CERT_FILE", "/certs/server.crt"))
    ap.add_argument("--key", default=env("WM_KEY_FILE", "/certs/server.key"))
    ap.add_argument("--no-tls", action="store_true", help="SOLO PRUEBAS: HTTP sin cifrar")
    args = ap.parse_args()

    db = CentralDB(args.db)
    enroll, admin = env("REGISTRY_ENROLL_TOKEN"), env("REGISTRY_ADMIN_TOKEN")
    if not enroll:
        say("REGISTRY", "AVISO: REGISTRY_ENROLL_TOKEN no definido: cualquiera que llegue al puerto puede registrar estaciones")
    if not admin:
        say("REGISTRY", "AVISO: REGISTRY_ADMIN_TOKEN no definido: listado y baja administrativa deshabilitados")
    app = create_app(db, enroll, admin)
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    from werkzeug.serving import make_server
    ctx = None if args.no_tls else (args.cert, args.key)
    say("REGISTRY", f"Escuchando en el puerto {args.port} ({'HTTP SIN CIFRAR' if args.no_tls else 'HTTPS'})")
    make_server("0.0.0.0", args.port, app, threaded=True, ssl_context=ctx).serve_forever()


if __name__ == "__main__":
    main()
