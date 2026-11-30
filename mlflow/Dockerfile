# =============================================================
#  Serveur MLflow du projet (AQ-46)
#  - métadonnées (expériences, runs, Registry) : base PostgreSQL « mlflow »
#  - artefacts (modèles, fichiers) : volume Docker, servis par le serveur
# =============================================================
FROM python:3.11-slim

# Version FIGÉE et identique à celle des clients (requirements.txt,
# airflow/requirements-airflow.txt) : la 2.22 gère encore les transitions
# de stage Staging -> Production demandées par le sujet.
RUN pip install --no-cache-dir mlflow==2.22.5 sqlalchemy==2.0.58 psycopg2-binary==2.9.10

COPY create_mlflow_db.py start.sh /opt/mlflow/
EXPOSE 5000
CMD ["bash", "/opt/mlflow/start.sh"]
