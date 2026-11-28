# Arquitectura y decisiones de diseño

## 1. Canales de comunicación

| Enlace | Tecnología | Por qué |
|---|---|---|
| Monitor ⇄ CENTRAL | **Sockets** STX/ETX/LRC, sesión persistente | Autenticación y estado; la caída del socket = estación DESCONECTADA |
| Engine ⇄ Monitor | **Sockets** STX/ETX/LRC, sesión persistente | Comprobación de salud cada segundo (hardware/software de la WS) |
| FO, Engine, CENTRAL | **Kafka** (streaming de eventos) | Desacople, asincronía, escalado: N operarios y N estaciones sin tocar CENTRAL |
| CENTRAL ⇄ BD | **SQLite** (`/data/central.db`) | Obligatorio; estaciones, operarios, riegos y auditoría |

## 2. Protocolo de sockets

Trama `<STX><DATA><ETX><LRC>`; `LRC = XOR(bytes de DATA)`; handshake `<ENQ>/<ACK>`; cada trama se confirma con `<ACK>`/`<NACK>`
(hasta 3 reintentos ante LRC erróneo); cierre con `<EOT>`. `DATA = OPERACIÓN#campo1#campo2…`. Implementado en `wm_common/protocol.py`.

**Monitor → CENTRAL**

| Petición | Respuesta | Significado |
|---|---|---|
| `REG#ws_id#secreto` | `REG_OK#token#clave` · `REG_KO#BAD_CREDENTIALS / ALREADY_CONNECTED / UNKNOWN_WS / TOO_MANY_ATTEMPTS / BAD_FORMAT` | **Release 2**: autenticación (sobre TLS) con el secreto que emitió WM_Registry; el alta ya no se hace aquí. `token` identifica la sesión y `clave` es la clave simétrica AES-256 única de la WS. |
| `HB#ws_id#token` | `HB_OK` · `KO#REAUTH` · `KO#REVOKED` | Latido cada 2 s. Sin latidos 10 s ⇒ DESCONECTADA. |
| `LEAK#ws_id#token` | `OK` | Avería (fuga) detectada. |
| `FIX#ws_id#token` | `OK` | Avería resuelta. |

**Engine ⇄ Monitor** (el Engine conecta; luego pregunta el Monitor)

| Petición | Respuesta |
|---|---|
| Engine→Monitor `HELLO#WM_WS_E` | `HELLO_OK#ws_id#token#clave` (identidad y clave validadas por CENTRAL) · `HELLO_KO#NOT_REGISTERED` |
| Monitor→Engine `HEALTH#ws_id#token#central#clave` (cada 1 s) | `OK` · `KO` (o silencio ⇒ avería) |

## 3. Topics de Kafka (mensajes JSON con `ts`)

| Topic | Productor → Consumidor | Clave | Mensajes |
|---|---|---|---|
| `wm.fo.requests` | FO → CENTRAL | operator_id | `{req_id, operator_id, ws_id, duration_s}` |
| `wm.fo.events` | CENTRAL → FO | operator_id | `INFO`, `ACCEPTED`, `DENIED`, `TICK`, `ALERT`, `SUMMARY` (cada FO filtra por su operator_id) |
| `wm.ws.commands` | CENTRAL → Engine | ws_id | **cifrado** `{ws_id, enc}`; contenido: `START{req_id,operator_id,duration_s}`, `STOP{reason}`, `BLOCK`, `UNBLOCK` |
| `wm.ws.telemetry` | Engine → CENTRAL | ws_id | **cifrado** `{ws_id, enc}`; contenido: `STATUS`(2 s), `TICK`(1 s regando), `STARTED`, `START_DENIED`, `ENDED`, `START_REQ`(riego manual); todos con `token` |
| `wm.ws.status` | CENTRAL → todos | ws_id | `{state, location, flow_lpm, volume_l, operator_id}` (los FO ven todas las WS) |

## 4. Estados de una WS (derivados, sin carreras)

```
no conectada            → DESCONECTADA  (gris)
conectada + fuga        → FUGA          (rojo)
conectada + bloqueada   → FUERA DE SERVICIO (naranja)
conectada + regando     → REGANDO       (verde parpadeante: caudal, volumen, operario)
resto                   → DISPONIBLE    (verde)
```

El estado se calcula a partir de banderas (`connected`, `leak`, `blocked`, `active`), por lo que fuga/bloqueo/desconexión
siempre prevalecen y no hay secuencias de eventos que dejen un estado incoherente. `blocked` se persiste en BD.

## 5. Secuencia de un riego

1. FO publica `wm.fo.requests`. CENTRAL → `INFO` (recibida, operario validado, comprobando disponibilidad).
2. CENTRAL valida: operario activo · WS existe · estado DISPONIBLE · sin reserva previa · Engine vivo. Si no ⇒ `DENIED` con el motivo.
3. CENTRAL reserva la WS (evita doble activación) y publica `START`. Timeout de 8 s si el Engine no confirma.
4. Engine abre la válvula, responde `STARTED`; CENTRAL ⇒ `ACCEPTED` y estado REGANDO.
5. Cada segundo `TICK` (caudal, volumen) → panel de CENTRAL y FO del operario.
6. Fin: tiempo límite (`TIMEOUT`) o `e` en el Engine (`MANUAL`) → `ENDED` → CENTRAL guarda en BD y envía `SUMMARY`.
7. Fuga durante el riego: el Engine cierra al instante (`LEAK`) y el Monitor avisa por socket; CENTRAL envía `STOP`
   y, si el Engine no contesta en 4 s, cierra el riego por su cuenta. Bloqueo, desconexión o pérdida del Monitor se tratan igual.

## 6. Resiliencia

* **Reinicio de CENTRAL**: lee las WS de SQLite y las muestra DESCONECTADAS; los Monitores reconectan solos y se re-autentican.
  Un riego en curso se re-adopta al llegar su telemetría. Consumidor Kafka con *group id* fijo.
* **Anti-replay**: todos los mensajes llevan `ts`; se ignoran los más viejos de 60 s (`WM_MSG_TTL`) y se deduplican los `req_id`.
* **Seguridad de operación**: el Engine cierra la válvula si pierde a su Monitor; CENTRAL reconcilia el bloqueo
  (re-envía `BLOCK/UNBLOCK` si el estado reportado por el Engine difiere del de la BD).
* **Concurrencia**: un `RLock` protege el estado de CENTRAL; un hilo por conexión de socket; un hilo consumidor Kafka; temporizadores para timeouts.

## 7. Seguridad (Release 2)

| Pilar | Implementación |
|---|---|
| Canal cifrado WS ⇄ Registry | HTTPS (TLS ≥ 1.2) con certificado autofirmado que el cliente verifica (`scripts/gen_certs.sh`) |
| Autenticación segura | Solo se autentican las WS dadas de alta en **WM_Registry** (secreto aleatorio, hash PBKDF2 en BD). Socket de CENTRAL sobre **TLS**: el secreto no viaja en claro. Bloqueo de 30 s tras 5 fallos. Token de sesión por conexión |
| Cifrado simétrico | **AES-256-GCM** en todo el canal Kafka CENTRAL ⇄ Engine. Clave única por WS, nueva en cada autenticación. AAD `ws_id\|dirección` (no se redirigen ni reflejan mensajes) y `ts` dentro del cifrado (anti-replay por TTL). Los mensajes sin cifrar o con otra clave se descartan y auditan. Justificación: AEAD → confidencialidad + integridad frente a MITM |
| Revocación | "Restaurar claves": CENTRAL borra la clave, la WS queda Fuera de Servicio y su Monitor debe reautenticarse con la opción de menú |
| Auditoría | Tabla `audit` y `audit.log` (JSON Lines): fecha/hora, actor, IP, acción, resultado, parámetros (AUTH, KEYS_RESET, WATERING_*, WEATHER_*, LEAK, BLOCK, MSG_REJECTED, STATION_*, API_ACCESS…) |
| API_Central | HTTPS; claves por rol `read` / `weather` / `admin`. El Front inyecta la de lectura en el servidor; las órdenes y la auditoría exigen la de administrador |

## 8. Componentes nuevos de la Release 2

* **WM_Registry** (`registry/`): `POST/GET/PUT/DELETE /api/v1/stations`. Comparte la BD SQLite con CENTRAL (mismo host); CENTRAL sincroniza altas y bajas cada 5 s.
* **API_Central** (`central/api_central.py`): estado, estaciones, operarios, riegos, clima, restaurar claves, auditoría y eventos.
* **WM_W** (`weather/`): OpenWeather cada 4 s (respetando el límite gratuito); alerta si T < 0 ºC o lluvia/nieve/tormenta. Con alerta, el riego en curso termina y la WS pasa a Fuera de Servicio; al cancelarla se restaura.
* **Front** (`front/`, Node.js): dashboard público; proxy hacia API_Central.

**Límites conocidos:** Kafka sin SSL/SASL/ACL propios (el contenido va cifrado a nivel de aplicación); la identificación por certificado de cliente (opcional) no se ha implementado.
