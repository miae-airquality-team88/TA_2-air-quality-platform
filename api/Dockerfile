# =============================================================
#  Image de l'API de prédiction (AQ-58)
#  Construite depuis la racine du dépôt :
#    docker compose --profile api up -d --build
# =============================================================
FROM python:3.11-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# 1. Dépendances (couche réutilisée tant que le fichier ne change pas)
COPY api/requirements-api.txt .
RUN pip install --no-cache-dir -r requirements-api.txt

# 2. Le code utilisé par l'API : configuration, construction des variables,
#    Registry MLflow, et l'API elle-même
COPY common ./common
COPY schemas ./schemas
COPY orchestration ./orchestration
COPY mlops ./mlops
COPY api ./api

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health')"

CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
