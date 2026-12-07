# Despliegue de WaterManagement (Release 2) en AWS

Despliegue mixto exigido por el enunciado:

| Dónde                | Qué corre                                                          |
| -------------------- | ------------------------------------------------------------------ |
| **AWS (EC2)**        | Kafka, WM_Central + API_Central, BD SQLite, WM_Registry, Front web |
| **PC Laboratorio 1** | Varios operarios (WM_FO) y la oficina meteorológica (WM_W)         |
| **PC Laboratorio 2** | Varias estaciones de riego (WM_WS_M + WM_WS_E)                     |

```
Navegador ──HTTP:80──► Front ──HTTPS(interno)──► API_Central ◄──HTTPS:8443── WM_W (Lab 1) ──► OpenWeather
                                                    │ CENTRAL ◄──TLS sockets:9000── WS Monitor (Lab 2)
WS Monitor ──HTTPS:8444──► WM_Registry ── BD SQLite compartida ── CENTRAL
Kafka:9094 ◄── mensajes CIFRADOS AES-256-GCM ──► Engine (Lab 2) · FO (Lab 1, sin cifrar)
```

## 0. Antes de empezar

- Cuenta de AWS (AWS Academy Learner Lab o cuenta normal). Región: la que te dé el Lab (normalmente `us-east-1`).
- API key gratuita de OpenWeather (https://openweathermap.org/api → _Get API key_). Tarda unos minutos en activarse.
- Docker + Docker Compose en los dos PC de laboratorio, y este repositorio clonado en ellos.

## 1. Crear la instancia EC2

1. Consola AWS → **EC2 → Launch instance**.
2. Nombre `wm-cloud`. AMI **Ubuntu Server 24.04 LTS**. Tipo **t3.small** (2 GB; Kafka usa ~512 MB) o t3.medium si va justo.
3. **Key pair**: crea `wm-key` (.pem) y descárgalo. En tu PC: `chmod 400 wm-key.pem`.
4. Almacenamiento: 20 GB gp3.
5. **Network settings → Create security group** `wm-sg` con estas reglas de entrada:

| Puerto | Protocolo | Origen                             | Para qué               |
| ------ | --------- | ---------------------------------- | ---------------------- |
| 22     | TCP       | Mi IP                              | SSH                    |
| 80     | TCP       | 0.0.0.0/0                          | Front público          |
| 8443   | TCP       | IPs de los PC de lab (o 0.0.0.0/0) | API_Central (WM_W)     |
| 8444   | TCP       | IPs de los PC de lab (o 0.0.0.0/0) | WM_Registry            |
| 9000   | TCP       | IPs de los PC de lab (o 0.0.0.0/0) | Sockets TLS de CENTRAL |
| 9094   | TCP       | IPs de los PC de lab (o 0.0.0.0/0) | Kafka (FO y Engines)   |

Restringir el origen a las IPs de los laboratorios es más seguro; si no las conoces, 0.0.0.0/0 funciona (la seAmazon Elastic Container Serviceguridad está en TLS, claves y cifrado). 6. **Launch**.

## 2. IP fija (Elastic IP)

Sin IP fija, la IP pública cambia al parar/arrancar la instancia y habría que regenerar el certificado y reconfigurar los laboratorios.

1. EC2 → **Elastic IPs → Allocate** → **Associate** a `wm-cloud`.
2. Anota la IP, p. ej. `3.250.10.20`. En adelante: `<IP>`. : 13.61.16.242

> En Learner Lab la sesión se apaga a las 4 h; con Elastic IP la IP se conserva. Si aun así cambia, repite el paso 5 (certificado) y actualiza `PUBLIC_HOST`.

## 3. Preparar el servidor

```bash
ssh -i wm-key.pem ubuntu@<IP>

# Docker
sudo apt-get update && sudo apt-get install -y docker.io docker-compose-v2 git openssl
sudo usermod -aG docker ubuntu && newgrp docker

# Código
git clone -b release2 https://github.com/n4th0/distributed-systems.git && cd distributed-systems
```

(Rama `release2`; cuando la fusiones en `master`, usa `master`.)

## 4. Configurar secretos

```bash
cp .env.cloud.example .env
# genera claves aleatorias distintas para cada variable:
for v in API_ADMIN_KEY API_READ_KEY API_WEATHER_KEY REGISTRY_ENROLL_TOKEN REGISTRY_ADMIN_TOKEN; do
  sed -i "s|^$v=.*|$v=$(openssl rand -hex 24)|" .env; done
sed -i "s|^PUBLIC_HOST=.*|PUBLIC_HOST=<IP>|" .env
cat .env        # GUARDA estos valores: los necesitarás en los PC de laboratorio
```

## 5. Certificado TLS autofirmado

Lo usan WM_Registry (HTTPS), API_Central (HTTPS) y el socket de CENTRAL (TLS).

```bash
scripts/gen_certs.sh <IP>
ls certs/        # server.crt  server.key
```

`server.key` **no sale del servidor**. Solo se copia `server.crt` a los laboratorios (paso 8).

## 6. Arrancar la nube

```bash
docker compose -f docker-compose.aws.yml --env-file .env up -d --build
docker compose -f docker-compose.aws.yml ps
docker logs -f wm-central     # debe mostrar: sockets (TLS), "API_Central en el puerto 8443 (HTTPS)", Kafka conectado
```

## 7. Comprobar desde tu portátil

- Front: `http://<IP>/` → debe cargar el panel (sin estaciones todavía).
- `curl -k https://<IP>:8444/healthz` → `ok` (Registry; `-k` porque el certificado es autofirmado).
- `curl -k https://<IP>:8443/healthz` → `ok` (API_Central).
- Panel → **Acceso administrador** → pega `API_ADMIN_KEY` para ver órdenes y auditoría.

## 8. PC de Laboratorio 2: estaciones de riego

```bash
git clone -b release2 https://github.com/n4th0/distributed-systems.git && cd distributed-systems
mkdir -p certs && scp -i wm-key.pem ubuntu@<IP>:~/distributed-systems/certs/server.crt certs/
cp .env.lab.example .env
# editar .env: CLOUD_HOST=<IP>  y  REGISTRY_ENROLL_TOKEN=<el del servidor>
docker compose -f docker-compose.lab-ws.yml --env-file .env up --build -d
```

Con `WM_AUTO_REGISTER=true` cada Monitor se da de alta solo en el Registry, guarda sus credenciales en su volumen y se autentica en CENTRAL (TLS). Para hacerlo a mano (como pide el enunciado: _opción de menú_), pon `WM_AUTO_REGISTER=false` y:

```bash
docker attach wm-monitor-1      # 1 = alta en Registry · 3 = autenticar en CENTRAL · 2 = baja · 4 = estado · 5 = rotar credenciales
# salir sin parar: Ctrl+P, Ctrl+Q
docker attach wm-engine-1       # menú del Engine: s [seg] regar · k fuga · c estado de CENTRAL
```

## 9. PC de Laboratorio 1: operarios y oficina meteorológica

```bash
git clone -b release2 https://github.com/n4th0/distributed-systems.git && cd distributed-systems
mkdir -p certs && scp -i wm-key.pem ubuntu@<IP>:~/distributed-systems/certs/server.crt certs/
cp .env.lab.example .env
# editar .env: CLOUD_HOST, API_WEATHER_KEY (la del servidor), OPENWEATHER_API_KEY, LAB_HOST_IP (IP del PC)

# Operarios
docker compose -f docker-compose.lab-fo.yml --env-file .env build
docker compose -f docker-compose.lab-fo.yml --env-file .env run --rm fo1

# Oficina meteorológica
docker compose -f docker-compose.lab-w.yml --env-file .env up --build -d
docker attach wm-weather        # list | set WS-01 Oymyakon | unset WS-01 | temp WS-01 -5 | temp WS-01 off
```

Las ciudades también se cambian editando `weather/cities.json` (se recarga sola, sin reiniciar).

## 10. Guion de verificación (para la corrección)

1. Panel: WS-01/WS-02 _registrada_, _Disponible_, token visible y cifrado **AES-256-GCM**.
2. Una WS sin alta: arranca un Monitor con otro ID y `WM_AUTO_REGISTER=false` → CENTRAL la **deniega**.
3. FO pide un riego → _Regando_; terminar → resumen al FO.
4. WM_W: `set WS-01 Oymyakon` (o `temp WS-01 -5`) → alerta en el panel; si regaba, termina y pasa a _Fuera de Servicio_; `set WS-01 Alicante,ES` → se restaura.
5. Panel (admin) → elige WS-01 → **Restaurar claves** → _Fuera de Servicio_; en `docker attach wm-monitor-1` opción **3** → claves nuevas y vuelve a estar disponible.
6. Panel (admin) → **Registro de auditoría**: AUTH ok/fallidas, riegos, alertas, claves, con hora, actor e IP.
7. Captura de tráfico: `docker exec wm-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wm.ws.telemetry --from-beginning --max-messages 3` → solo se ve `{"ws_id":..,"enc":"..."}`.

## 11. Operación y problemas típicos

| Síntoma                                | Causa / solución                                                                                                                                              |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Monitor: `certificate verify failed`   | `certs/server.crt` del lab no es el del servidor, o la IP del certificado no coincide con `CLOUD_HOST`. Regenera con `gen_certs.sh <IP>` y vuelve a copiarlo. |
| Engine/FO no conectan a Kafka          | Falta abrir 9094 en el Security Group, o `PUBLIC_HOST` no es la IP pública. Tras cambiarlo: `docker compose ... up -d --force-recreate kafka`.                |
| Monitor: `REG_KO#UNKNOWN_WS`           | La estación no está en el Registry (o se dio de baja): menú opción 1.                                                                                         |
| Monitor: `REG_KO#BAD_CREDENTIALS`      | Credenciales obsoletas: borra el volumen `monitorN-data` y da de alta de nuevo (o `5` rotar). 5 fallos seguidos bloquean 30 s.                                |
| Alta: `409 already registered`         | El ID ya existe: baja administrativa `curl -k -X DELETE -H "X-Admin-Token: $REGISTRY_ADMIN_TOKEN" https://<IP>:8444/api/v1/stations/WS-01`                    |
| WM_W: `401 ... API key de OpenWeather` | La key aún no está activa (esperar ~10 min) o mal copiada.                                                                                                    |
| Panel sin datos                        | `docker logs wm-front` y `wm-central`; comprobar `API_READ_KEY` igual en ambos.                                                                               |

Logs: `docker logs -f wm-central`. Auditoría en fichero: `docker exec wm-central tail -f /data/audit.log`.
Parar la instancia desde la consola cuando no se use (coste); los datos persisten en los volúmenes Docker.
Actualizar: `git pull && docker compose -f docker-compose.aws.yml --env-file .env up -d --build`.

## 12. Prueba previa en local (sin AWS)

```bash
scripts/gen_certs.sh localhost
docker compose -f docker-compose.local.yml up --build     # Front en http://localhost:8080 · admin: local-admin
```
