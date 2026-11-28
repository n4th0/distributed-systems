#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WM_W - Weather Control Office.

Determina la viabilidad de regar en la ubicación de cada estación (WS):
  * Cada 4 s consulta OpenWeather (endpoint "Current weather data") por la ciudad de cada WS.
  * Si la temperatura baja de 0 ºC, o llueve/nieva/hay tormenta -> ALERTA: lo notifica a CENTRAL por
    API_Central (PUT /stations/<id>/weather con alert=true). CENTRAL ordena parar la WS: si está regando,
    el riego termina con normalidad y después la WS pasa a "Fuera de Servicio".
  * Cuando el clima vuelve a ser favorable, notifica la cancelación (alert=false) y la WS se restaura.

Las ciudades de cada WS se pueden cambiar EN CALIENTE, sin reiniciar nada:
  * por el menú de consola:      set WS-01 Oymyakon      |  unset WS-01  |  list
  * editando el fichero JSON de ciudades (se recarga solo):  {"WS-01": "Alicante,ES", ...}
Si una WS no tiene ciudad asignada se usa como ciudad su localización registrada en el Registry.

Para ensayos sin gastar llamadas ni depender del tiempo real: `temp WS-01 -5` fuerza una temperatura
simulada (y `temp WS-01 off` la quita). El panel mostrará "simulado".

Uso:
    OPENWEATHER_API_KEY=xxxx API_CENTRAL_URL=https://IP:8443 API_WEATHER_KEY=yyyy python WM_W.py
"""
import argparse
import json
import os
import sys
import threading
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, ".."))

import requests                                           # noqa: E402

from wm_common import tlsutil                             # noqa: E402
from wm_common.util import env, say, truthy               # noqa: E402

RAIN_GROUPS = {"Rain", "Drizzle", "Thunderstorm", "Snow"}   # condiciones adversas (agua/nieve)
HELP = ("Comandos:  list | set <WS> <ciudad[,PAÍS]> | unset <WS> | temp <WS> <ºC>|off | "
        "help | quit        (la ciudad también se puede cambiar editando el fichero JSON)")


class WeatherOffice:
    def __init__(self, api_url, api_key, ow_key, ow_url, cities_file, poll=4.0, ca_cert=None, verify=True):
        self.api_url = api_url.rstrip("/")
        self.api_key = api_key
        self.ow_key = ow_key
        self.ow_url = ow_url
        self.cities_file = cities_file
        self.poll = poll
        self.verify = tlsutil.requests_verify(ca_cert, verify)
        self.lock = threading.Lock()
        self.cities = {}              # ws_id -> ciudad (manual)
        self.overrides = {}           # ws_id -> temperatura simulada
        self.alerts = {}              # ws_id -> bool (último estado notificado)
        self.cache = {}               # ciudad -> (instante, lectura)
        self.last = {}                # ws_id -> última lectura (para `list`)
        self.stations = {}            # ws_id -> localización registrada
        self.file_mtime = 0.0
        self.running = True
        self.http = requests.Session()
        self.http.headers["X-API-Key"] = api_key
        self._load_cities(force=True)

    def say(self, msg):
        say("WM_W", msg)

    # ------------------------------------------------------------------ ciudades (menú / fichero)
    def _load_cities(self, force=False):
        try:
            mtime = os.path.getmtime(self.cities_file)
        except OSError:
            return
        if not force and mtime == self.file_mtime:
            return
        try:
            with open(self.cities_file, encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.cities = {str(k): str(v) for k, v in data.items() if not str(k).startswith("_")}
            self.file_mtime = mtime
            self.say(f"Ciudades cargadas de {self.cities_file}: {self.cities}")
        except (OSError, ValueError) as e:
            self.say(f"No se pudo leer {self.cities_file}: {e}")

    def _save_cities(self):
        try:
            with open(self.cities_file, "w", encoding="utf-8") as f:
                json.dump(self.cities, f, ensure_ascii=False, indent=2)
            self.file_mtime = os.path.getmtime(self.cities_file)
        except OSError:
            pass

    def set_city(self, ws_id, city):
        with self.lock:
            self.cities[ws_id] = city
            self.cache.pop(city, None)
        self._save_cities()
        self.say(f"{ws_id} -> {city} (efectivo en la próxima consulta, sin reiniciar)")

    def unset_city(self, ws_id):
        with self.lock:
            self.cities.pop(ws_id, None)
        self._save_cities()
        self.say(f"{ws_id}: ciudad manual eliminada (se usará su localización registrada)")

    def city_of(self, ws_id):
        with self.lock:
            return self.cities.get(ws_id) or self.stations.get(ws_id) or ""

    # ------------------------------------------------------------------ OpenWeather
    def fetch(self, city):
        """-> {"city","temp_c","condition","rain","error"?}. Respeta el límite del plan gratuito (60 llamadas/min)."""
        now = time.time()
        with self.lock:
            unique = len({self.cities.get(i) or self.stations.get(i) for i in self.stations} | {city})
            interval = max(self.poll, unique * 1.2)
            hit = self.cache.get(city)
        if hit and now - hit[0] < interval:
            return hit[1]
        try:
            r = requests.get(self.ow_url, params={"q": city, "appid": self.ow_key, "units": "metric"}, timeout=5)
            if r.status_code == 200:
                j = r.json()
                main = (j.get("weather") or [{}])[0].get("main", "")
                reading = {"city": j.get("name") or city, "temp_c": float(j["main"]["temp"]),
                           "condition": main, "rain": main in RAIN_GROUPS or "rain" in j or "snow" in j}
            elif r.status_code == 404:
                reading = {"city": city, "error": f"ciudad '{city}' no encontrada"}
            elif r.status_code == 401:
                reading = {"city": city, "error": "API key de OpenWeather inválida o aún no activada"}
            else:
                reading = {"city": city, "error": f"OpenWeather HTTP {r.status_code}"}
        except (requests.RequestException, ValueError, KeyError) as e:
            reading = {"city": city, "error": f"sin conexión con OpenWeather ({type(e).__name__})"}
        with self.lock:
            self.cache[city] = (now, reading)
        return reading

    # ------------------------------------------------------------------ API_Central
    def api(self, method, path, **kw):
        return self.http.request(method, self.api_url + path, timeout=6, verify=self.verify, **kw)

    def refresh_stations(self):
        r = self.api("GET", "/api/v1/stations")
        r.raise_for_status()
        with self.lock:
            self.stations = {s["id"]: s["location"] for s in r.json()}

    def evaluate(self, ws_id):
        """Lectura + decisión de alerta para una WS."""
        city = self.city_of(ws_id)
        sim = self.overrides.get(ws_id)
        if sim is not None:
            reading = {"city": city or "(simulado)", "temp_c": sim, "condition": "simulado", "rain": False}
        elif not city:
            reading = {"city": "", "error": "sin ciudad asignada"}
        else:
            reading = self.fetch(city)
        alert, reason = self.alerts.get(ws_id, False), ""
        if "error" not in reading:
            if reading["temp_c"] < 0:
                alert, reason = True, f"temperatura {reading['temp_c']:.1f} ºC por debajo de 0 ºC (helada)"
            elif reading["rain"]:
                alert, reason = True, f"condición adversa: {reading['condition']}"
            else:
                alert = False
        else:
            reason = reading["error"]       # sin lectura fiable se mantiene el último estado de alerta (fail-safe)
        return {**reading, "alert": alert, "reason": reason}

    def cycle(self):
        self._load_cities()
        self.refresh_stations()
        for ws_id in sorted(self.stations):
            data = self.evaluate(ws_id)
            r = self.api("PUT", f"/api/v1/stations/{ws_id}/weather", json=data)
            if r.status_code == 401 or r.status_code == 403:
                raise PermissionError("API_Central rechazó la API key de WM_W")
            was = self.alerts.get(ws_id, False)
            if data["alert"] != was:
                self.say(f"{ws_id} ({data.get('city')}): " +
                         (f"ALERTA -> {data['reason']}" if data["alert"] else "clima favorable -> alerta CANCELADA"))
            self.alerts[ws_id] = data["alert"]
            self.last[ws_id] = data

    def run(self):
        self.say(f"Oficina meteorológica en marcha: consulta cada {self.poll:.0f} s -> {self.api_url}")
        down = False
        while self.running:
            t0 = time.time()
            try:
                self.cycle()
                if down:
                    self.say("Comunicación con API_Central restablecida")
                    down = False
            except PermissionError as e:
                self.say(str(e))
            except requests.RequestException as e:
                if not down:
                    self.say(f"API_Central no disponible ({type(e).__name__}); reintentando")
                    down = True
            except Exception as e:                       # nunca morir por un fallo puntual
                self.say(f"Error inesperado: {type(e).__name__}: {e}")
            time.sleep(max(0.2, self.poll - (time.time() - t0)))

    # ------------------------------------------------------------------ menú
    def console(self):
        print(HELP, flush=True)
        while self.running:
            try:
                line = input().strip()
            except EOFError:
                return
            cmd, *a = line.split(None, 2)[:3] if line else [""]
            cmd = cmd.lower()
            if cmd == "list":
                for ws in sorted(self.stations):
                    d = self.last.get(ws, {})
                    t = d.get("temp_c")
                    sim = " [simulado]" if ws in self.overrides else ""
                    print(f"  {ws:8} ciudad={self.city_of(ws) or '-':20} "
                          f"{'%.1f ºC' % t if t is not None else '-':9} {d.get('condition', '')} "
                          f"{'ALERTA: ' + d.get('reason', '') if d.get('alert') else 'ok'}{sim}"
                          f"{' error: ' + d['error'] if d.get('error') else ''}", flush=True)
            elif cmd == "set" and len(a) == 2:
                self.set_city(a[0], a[1])
            elif cmd == "unset" and len(a) >= 1:
                self.unset_city(a[0])
            elif cmd == "temp" and len(a) == 2:
                if a[1].lower() == "off":
                    self.overrides.pop(a[0], None)
                    self.say(f"{a[0]}: temperatura simulada eliminada")
                else:
                    try:
                        self.overrides[a[0]] = float(a[1].replace(",", "."))
                        self.say(f"{a[0]}: temperatura SIMULADA a {a[1]} ºC")
                    except ValueError:
                        print("temperatura no válida", flush=True)
            elif cmd in ("quit", "q", "exit"):
                os._exit(0)
            else:
                print(HELP, flush=True)


def main():
    ap = argparse.ArgumentParser(prog="WM_W", description="Weather Control Office")
    ap.add_argument("--api", default=env("API_CENTRAL_URL", "https://localhost:8443"), help="URL de API_Central")
    ap.add_argument("--cities", default=env("WM_CITIES_FILE", os.path.join(_HERE, "cities.json")))
    ap.add_argument("--poll", type=float, default=float(env("WM_POLL_SECONDS", 4)))
    ap.add_argument("--ca-cert", default=env("WM_CA_CERT"))
    ap.add_argument("--insecure", action="store_true", default=not truthy(env("WM_TLS_VERIFY", "true"), True))
    args = ap.parse_args()
    api_key, ow_key = env("API_WEATHER_KEY"), env("OPENWEATHER_API_KEY", "")
    if not api_key:
        sys.exit("Falta API_WEATHER_KEY (la clave con rol 'weather' de API_Central)")
    if not ow_key:
        say("WM_W", "AVISO: sin OPENWEATHER_API_KEY solo funcionará la temperatura simulada (comando `temp`)")
    office = WeatherOffice(args.api, api_key, ow_key,
                           env("OPENWEATHER_URL", "https://api.openweathermap.org/data/2.5/weather"),
                           args.cities, args.poll, args.ca_cert, not args.insecure)
    threading.Thread(target=office.console, daemon=True).start()
    try:
        office.run()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
