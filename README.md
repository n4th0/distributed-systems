# Distributed system

A subject done by University of Alicante.

## File structure

- p0 (by n4th0)
- p1 (by n4th0 and mcp173)
  - Release 1: sockets + Kafka + SQLite
  - **Release 2: seguridad + API REST** (módulos abajo)

## Release 2 — módulos

| Carpeta      | Módulo                       | Novedad                                                                                                                             |
| ------------ | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `central/`   | WM_Central + **API_Central** | Auth con credenciales del Registry (socket TLS), clave AES-256-GCM única por WS, restaurar claves, clima, auditoría, API REST HTTPS |
| `registry/`  | **WM_Registry** (nuevo)      | Alta/baja/credenciales de WS por HTTPS (REST)                                                                                       |
| `weather/`   | **WM_W** (nuevo)             | OpenWeather cada 4 s → alertas helada/lluvia vía API_Central                                                                        |
| `front/`     | **Front** (nuevo, Node.js)   | Dashboard web público que consume API_Central                                                                                       |
| `ws/`        | WM_WS_M / WM_WS_E            | Monitor: alta en Registry, TLS, menú; Engine: Kafka cifrado                                                                         |
| `fo/`        | WM_FO                        | Sin cambios funcionales (envía su IP para auditoría)                                                                                |
| `wm_common/` | Común                        | `crypto.py` (AES-GCM), `tlsutil.py`                                                                                                 |

Diseño y seguridad: [`docs/ARQUITECTURA.md`](docs/ARQUITECTURA.md). Despliegue en AWS paso a paso: [`docs/DESPLIEGUE_AWS.md`](docs/DESPLIEGUE_AWS.md).

## Practice

Prueba completa en local (sin AWS):

```bash
scripts/gen_certs.sh localhost
docker compose -f docker-compose.local.yml up --build     # Front: http://localhost:8080 · admin: local-admin
```

Monitor / Engine (PC lab 2), FO y WM_W (PC lab 1): ver `docker-compose.lab-ws.yml`, `docker-compose.lab-fo.yml`, `docker-compose.lab-w.yml` y la guía de AWS.

```bash
docker compose -f docker-compose.lab-fo.yml --env-file .env build
docker compose -f docker-compose.lab-fo.yml --env-file .env run --rm fo1
```

## Tests

```bash
pip install flask requests cryptography
python -m unittest discover -s tests -v     # sistema sin Kafka
python tests/test_release2.py               # integración Release 2: TLS, cifrado, clima, claves, auditoría, Front
```

## Colaborators

n4th0 -> nrm69@alu.ua.es
mcp173 -> mcp173@alu.ua.es

# Copiar certs/server.crt de la máquina de Central a ./certs/

docker network create wm-lab

docker build -t wm-monitor -f ws/Dockerfile.monitor .
docker build -t wm-engine -f ws/Dockerfile.engine .
docker network create wm-lab

# 1

docker run -dit \
--name wm-monitor-1 \
--network wm-lab \
--restart unless-stopped \
-e WM_CENTRAL=${CENTRAL_HOST}:9000 \
  -e WM_REGISTRY_URL=https://${CENTRAL_HOST}:8444 \
-e WM_CA_CERT=/certs/server.crt \
-e WM_ENROLL_TOKEN=${REGISTRY_ENROLL_TOKEN} \
  -e WM_AUTO_REGISTER=${WM_AUTO_REGISTER:-true} \
-e WM_WS_ID=WS-01 \
-e WM_WS_LOCATION="Alicante,ES" \
-v "$(pwd)/certs:/certs:ro" \
-v monitor1-data:/data \
wm-monitor

docker run -dit \
--name wm-engine-1 \
--network wm-lab \
--restart unless-stopped \
-e KAFKA_BROKER=${KAFKA_HOST}:${KAFKA_PORT} \
-e WM_MONITOR=wm-monitor-1:7001 \
wm-engine

# 2

docker run -dit \
--name wm-monitor-2 \
--network wm-lab \
--restart unless-stopped \
-e WM_CENTRAL=${CENTRAL_HOST}:9000 \
  -e WM_REGISTRY_URL=https://${CENTRAL_HOST}:8444 \
-e WM_CA_CERT=/certs/server.crt \
-e WM_ENROLL_TOKEN=${REGISTRY_ENROLL_TOKEN} \
  -e WM_AUTO_REGISTER=${WM_AUTO_REGISTER:-true} \
-e WM_WS_ID=WS-02 \
-e WM_WS_LOCATION="Valencia,ES" \
-v "$(pwd)/certs:/certs:ro" \
-v monitor2-data:/data \
wm-monitor

docker run -dit \
--name wm-engine-2 \
--network wm-lab \
--restart unless-stopped \
-e KAFKA_BROKER=${KAFKA_HOST}:${KAFKA_PORT} \
-e WM_MONITOR=wm-monitor-2:7001 \
wm-engine
