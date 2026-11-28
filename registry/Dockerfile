# Build context = raíz del repositorio. Comparte la BD SQLite con CENTRAL (mismo volumen /data).
FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY registry/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY wm_common ./wm_common
COPY central/central_db.py .
COPY registry/WM_Registry.py .
ENV WM_DB_PATH=/data/central.db REGISTRY_PORT=8444
EXPOSE 8444
CMD ["python", "WM_Registry.py"]
