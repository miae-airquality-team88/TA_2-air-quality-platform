# =============================================================
#  Image Airflow du projet (AQ-25)
#  Image officielle Airflow 2.10 + les bibliothèques dont nos tâches ont besoin.
# =============================================================
FROM apache/airflow:2.10.5-python3.11

# On réinstalle la même version d'Airflow en même temps : pip garde ainsi
# Airflow intact pendant qu'il ajoute nos bibliothèques.
# --constraint (AQ-46) : le fichier officiel d'Airflow fixe les versions de
# toutes ses dépendances ; les nôtres (dont MLflow) s'y adaptent sans casser
# Airflow (protobuf, pydantic, opentelemetry…).
ARG AIRFLOW_CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==2.10.5" -r /tmp/requirements-airflow.txt \
        --constraint "${AIRFLOW_CONSTRAINTS}"

# Scripts de démarrage
COPY start.sh create_airflow_db.py /opt/aq/
