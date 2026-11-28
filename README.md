# Distributed system

A subject done by University of Alicante.

## File structure

- p0 (by n4th0)
- p1 (by n4th0 and mcp173)
  - Release 1: sockets + Kafka + SQLite
  - **Release 2: seguridad + API REST** (módulos abajo)

## Release 2 — módulos

| Carpeta | Módulo | Novedad |
|---|---|---|
| `central/` | WM_Central + **API_Central** | Auth con credenciales del Registry (socket TLS), clave AES-256-GCM única por WS, restaurar claves, clima, auditoría, API REST HTTPS |
| `registry/` | **WM_Registry** (nuevo) | Alta/baja/credenciales de WS por HTTPS (REST) |
| `weather/` | **WM_W** (nuevo) | OpenWeather cada 4 s → alertas helada/lluvia vía API_Central |
| `front/` | **Front** (nuevo, Node.js) | Dashboard web público que consume API_Central |
| `ws/` | WM_WS_M / WM_WS_E | Monitor: alta en Registry, TLS, menú; Engine: Kafka cifrado |
| `fo/` | WM_FO | Sin cambios funcionales (envía su IP para auditoría) |
| `wm_common/` | Común | `crypto.py` (AES-GCM), `tlsutil.py` |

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
