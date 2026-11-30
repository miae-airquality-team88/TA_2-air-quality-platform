"""Crée la base « mlflow » dans PostgreSQL si elle n'existe pas (AQ-46).

Même principe que la base « airflow » (AQ-25) : MLflow range ses métadonnées
(expériences, runs, métriques, versions du Registry) dans sa propre base,
séparée des données du projet.
"""
import os
import time

import psycopg2

params = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
    "port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
    "dbname": os.environ.get("POSTGRES_DB", "airquality"),
}
MLFLOW_DB = "mlflow"

for attempt in range(30):  # attend que PostgreSQL soit prêt
    try:
        conn = psycopg2.connect(**params)
        break
    except psycopg2.OperationalError:
        print("PostgreSQL pas encore prêt, nouvelle tentative dans 2 s…")
        time.sleep(2)
else:
    raise SystemExit("Impossible de joindre PostgreSQL.")

conn.autocommit = True  # CREATE DATABASE interdit dans une transaction
with conn.cursor() as cur:
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (MLFLOW_DB,))
    if cur.fetchone() is None:
        cur.execute(f'CREATE DATABASE "{MLFLOW_DB}"')
        print(f"Base '{MLFLOW_DB}' créée.")
    else:
        print(f"Base '{MLFLOW_DB}' déjà présente.")
conn.close()
