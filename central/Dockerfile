# Build context = raíz del repositorio (necesita wm_common/)
FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY central/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY wm_common ./wm_common
COPY central/ .
# Estado persistente (SQLite compartida con WM_Registry + auditoría): montar un volumen en /data
# Certificado/clave TLS: montar ./certs en /certs (ver scripts/gen_certs.sh)
ENV WM_DB_PATH=/data/central.db WM_AUDIT_FILE=/data/audit.log WM_SOCKET_PORT=9000 API_PORT=8443
EXPOSE 8443 9000
CMD ["python", "WM_Central.py"]
