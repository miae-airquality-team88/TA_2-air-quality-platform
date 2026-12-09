"""Rafraîchissement quotidien du catalogue de données (AQ-61).

Une seule tâche : lire catalog/metadata.yml (rôle, responsable, lignée) et
PostgreSQL (colonnes, volumes, fraîcheur, complétude), puis mettre à jour les
tables catalog_*. Le catalogue n'est jamais rempli à la main.
"""
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from orchestration.alerts import task_failure_callback


def _refresh():
    from catalog.refresh import refresh_catalog
    from common.db import get_connection

    conn = get_connection()
    try:
        summary = refresh_catalog(conn)
    finally:
        conn.close()
    print(f"Catalogue : {summary}")
    return summary


with DAG(
    dag_id="catalog_refresh",
    description="Ingestion automatique des métadonnées dans le catalogue",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "equipe-aq",
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=2),
        "on_failure_callback": task_failure_callback,
    },
    tags=["phase4", "dataops", "catalogue"],
    doc_md=__doc__,
) as dag:
    PythonOperator(task_id="refresh_catalog", python_callable=_refresh)
