#!/usr/bin/env bash
# =============================================================
#  Démarrage du serveur MLflow (AQ-46)
# =============================================================
set -euo pipefail

python /opt/mlflow/create_mlflow_db.py      # 1. base des métadonnées

# 2. serveur :
#  --backend-store-uri   : expériences, runs et Registry dans PostgreSQL
#  --artifacts-destination + --serve-artifacts : les clients (Windows, Airflow)
#     envoient leurs modèles AU SERVEUR par HTTP ; lui seul écrit dans le volume
exec mlflow server \
    --backend-store-uri "postgresql://${POSTGRES_USER}:${POSTGRES_PASSWORD}@${POSTGRES_HOST:-postgres}:${POSTGRES_PORT:-5432}/mlflow" \
    --artifacts-destination /mlartifacts \
    --serve-artifacts \
    --host 0.0.0.0 \
    --port 5000 \
    --workers 2
