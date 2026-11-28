# Build context = raíz del repositorio. Ejecutar con stdin/tty para usar el menú (set/unset/temp/list).
FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY weather/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY wm_common ./wm_common
COPY weather/WM_W.py .
COPY weather/cities.json ./cities.json
ENV WM_CITIES_FILE=/app/cities.json
CMD ["python", "WM_W.py"]
