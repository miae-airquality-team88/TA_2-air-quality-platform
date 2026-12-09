"""Surveillance quotidienne du modèle en production (AQ-55).

    extract ──► monitor ──► alert_on_drift

  extract         copie figée des mesures de la journée (même tâche qu'AQ-27)
  monitor         modèle « Production » du Registry : précision, rappel, F1 réels
                  sur la journée + dérive (PSI) de chaque variable par rapport
                  aux données d'entraînement ; résultats dans model_monitoring
  alert_on_drift  si un PSI dépasse DRIFT_PSI_THRESHOLD : alerte (AQ-38)

Le tableau de bord « performance des modèles » (AQ-64) lit model_monitoring.
Pour une journée précise : Trigger DAG w/ config -> {"day": "2026-11-25"}.
"""
import pendulum
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from orchestration.alerts import task_failure_callback

DAY = "{{ params.day or data_interval_start | ds }}"


def _extract(day):
    from orchestration.tasks import run_extract

    return run_extract(day)


def _monitor(day):
    from common.config import EXTRACTS_DIR
    from common.db import get_connection
    from mlops.monitoring import monitor_day, save_monitoring
    from mlops.scoring import ModelUnavailable, ProductionModel

    try:
        model = ProductionModel().load()
    except ModelUnavailable as exc:
        raise AirflowSkipException(f"Surveillance sautée : {exc}") from exc
    summary = monitor_day(day, EXTRACTS_DIR, model)
    conn = get_connection()
    try:
        save_monitoring(conn, summary)
    finally:
        conn.close()
    print(f"Modèle v{summary['model_version']} le {summary['day']} : F1 réel {summary['f1']}, "
          f"PSI max {summary['max_psi']} ({summary['drift_feature']}), "
          f"dérive : {'OUI' if summary['drift_detected'] else 'non'}")
    return summary


def _alert_on_drift(ti, dag_run, task):
    from mlops.monitoring import drift_alert
    from orchestration.alerts import notify

    summary = ti.xcom_pull(task_ids="monitor")
    alert = drift_alert(summary, {"dag_id": task.dag_id, "task_id": task.task_id,
                                  "run_id": dag_run.run_id})
    if alert is None:
        print("Pas de dérive : aucune alerte")
        return False
    notify(alert)
    return True


with DAG(
    dag_id="model_monitoring",
    description="Performance réelle et dérive (PSI) du modèle en production",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"day": Param(None, type=["null", "string"],
                         description="Journée surveillée (AAAA-MM-JJ). Vide = la veille.")},
    default_args={
        "owner": "equipe-aq",
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=2),
        "on_failure_callback": task_failure_callback,
    },
    tags=["phase3", "mlops", "surveillance"],
    doc_md=__doc__,
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=_extract,
                             op_kwargs={"day": DAY})
    monitor = PythonOperator(task_id="monitor", python_callable=_monitor,
                             op_kwargs={"day": DAY})
    alert_on_drift = PythonOperator(task_id="alert_on_drift", python_callable=_alert_on_drift)

    extract >> monitor >> alert_on_drift
