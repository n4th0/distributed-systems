"""
Cifrado simétrico del canal CENTRAL <-> Engine (Kafka).

Algoritmo: AES-256-GCM (cifrado autenticado, AEAD).
  * Confidencialidad: el contenido del mensaje no es legible en el broker ni en la red.
  * Integridad/autenticidad: GCM añade un tag; cualquier modificación (MITM) hace fallar el descifrado.
  * Clave ÚNICA por estación: CENTRAL la genera en cada autenticación y la entrega por el canal TLS
    de sockets; solo CENTRAL y el Engine de esa WS la conocen.
  * AAD = "<ws_id>|<dirección>": un mensaje no se puede redirigir a otra WS ni reflejarse
    (una orden de CENTRAL no es válida como telemetría y viceversa).
  * Nonce de 96 bits aleatorio por mensaje. El instante de emisión (ts) va DENTRO del cifrado, así
    que no se puede rejuvenecer un mensaje viejo (anti-replay por TTL).

Sobre (lo único que viaja en claro, para poder elegir la clave): {"ws_id": "...", "enc": "<base64>"}
"""
import base64
import json
import os
import time

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

C2W = "C2W"   # CENTRAL -> WS (órdenes)
W2C = "W2C"   # WS -> CENTRAL (telemetría)
KEY_BYTES = 32


class CryptoError(Exception):
    pass


def new_key() -> bytes:
    return os.urandom(KEY_BYTES)


def key_to_str(key: bytes) -> str:
    """Base64 url-safe: no contiene '#', separador del protocolo de sockets."""
    return base64.urlsafe_b64encode(key).decode("ascii")


def key_from_str(text: str) -> bytes:
    try:
        key = base64.urlsafe_b64decode(text.encode("ascii"))
    except Exception as e:
        raise CryptoError(f"clave mal formada: {e}")
    if len(key) != KEY_BYTES:
        raise CryptoError("longitud de clave incorrecta")
    return key


def _aad(ws_id: str, direction: str) -> bytes:
    return f"{ws_id}|{direction}".encode("utf-8")


def encrypt_json(key: bytes, ws_id: str, payload: dict, direction: str) -> dict:
    body = dict(payload)
    body.setdefault("ts", time.time())
    nonce = os.urandom(12)
    ct = AESGCM(key).encrypt(nonce, json.dumps(body, separators=(",", ":")).encode("utf-8"),
                             _aad(ws_id, direction))
    return {"ws_id": ws_id, "enc": base64.b64encode(nonce + ct).decode("ascii")}


def decrypt_json(key: bytes, envelope: dict, direction: str) -> dict:
    try:
        ws_id = envelope["ws_id"]
        raw = base64.b64decode(envelope["enc"])
        nonce, ct = raw[:12], raw[12:]
        plain = AESGCM(key).decrypt(nonce, ct, _aad(ws_id, direction))
        return json.loads(plain.decode("utf-8"))
    except (KeyError, TypeError, ValueError, InvalidTag) as e:
        raise CryptoError(f"mensaje no válido ({type(e).__name__})")
