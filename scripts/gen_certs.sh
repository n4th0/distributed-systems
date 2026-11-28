#!/usr/bin/env bash
# Genera el certificado AUTOFIRMADO del despliegue (lo usan WM_Registry, API_Central y el socket TLS de WM_Central).
#   scripts/gen_certs.sh <IP-o-DNS-público> [días]
# Ejemplo:  scripts/gen_certs.sh 3.250.10.20        |   scripts/gen_certs.sh ec2-3-250-10-20.compute-1.amazonaws.com
# El SAN incluye localhost y los nombres internos de Docker (central, registry) además del host público.
# Copia SOLO certs/server.crt a los PC del laboratorio (clientes). server.key no sale nunca del servidor.
set -euo pipefail
HOST="${1:?Uso: $0 <IP-o-DNS-público> [días]}"
DAYS="${2:-365}"
OUT="$(cd "$(dirname "$0")/.." && pwd)/certs"
mkdir -p "$OUT"
if [[ "$HOST" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then HOST_SAN="IP:$HOST"; else HOST_SAN="DNS:$HOST"; fi
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days "$DAYS" \
  -keyout "$OUT/server.key" -out "$OUT/server.crt" \
  -subj "/O=WaterManagement/CN=$HOST" \
  -addext "subjectAltName=DNS:localhost,DNS:central,DNS:registry,IP:127.0.0.1,$HOST_SAN" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign" \
  -addext "extendedKeyUsage=serverAuth" 2>/dev/null
chmod 600 "$OUT/server.key"; chmod 644 "$OUT/server.crt"
echo "Certificado generado en $OUT (válido para: $HOST, localhost, central, registry)"
openssl x509 -in "$OUT/server.crt" -noout -subject -enddate -fingerprint -sha256
