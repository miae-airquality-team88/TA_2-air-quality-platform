"""DAG quotidien de la plateforme qualité de l'air (Phase 2 AQ-27, Phase 3 AQ-51).

Chaque jour, pour la journée précédente (ou celle choisie au déclenchement) :

  wait_new_data (SqlSensor, AQ-33) ──────┐
                                        ├─► extract (AQ-27) ─► validate_quality (AQ-29)
  wait_streaming_done (PythonSensor, AQ-34)┘                          │
            ┌─────────────────────────────────────────────────────────┤
            ▼                                                         ▼
  aggregate (AQ-31)              train ─► evaluate ─────────► deploy_if_better (AQ-28)
            │                                                   │            │
            │                                          deploy_model    skip_deploy
            └──────────────────────────► end ◄──────────────┴────────────┘

Phase 3 (AQ-51) : le modèle passe par MLflow.
  train          MLflowTrainOperator (opérateur personnalisé, airflow/plugins/) :
                 entraînement + run MLflow (lignée, paramètres, métriques, modèle)
  evaluate       contrôle qualité du modèle (AQ-47), puis version « Staging » (AQ-49)
  deploy_if_better  compare le candidat à la version « Production » du Registry
  deploy_model   MLflowPromoteOperator : la version passe en « Production »
  skip_deploy    la version candidate est archivée, la production ne change pas

Les fonctions métier sont dans les packages orchestration/ et mlops/ (testées sans Airflow).
Ce fichier ne fait que les ENCHAÎNER : c'est la bonne pratique pour garder des
DAGs simples, rapides à charger et faciles à tester.

Déclencher pour une journée précise : bouton ▶ « Trigger DAG w/ config »,
puis saisir la date dans le champ « day » (ex. 2026-11-14).
"""
import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sensors.python import PythonSensor
from mlflow_operators import MLflowPromoteOperator, MLflowTrainOperator  # airflow/plugins (AQ-51)

from orchestration.alerts import task_failure_callback
from orchestration.sensors import new_data_sql, streaming_done_for_sensor

# Journée traitée : le paramètre « day » s'il est rempli, sinon le début de
# l'intervalle de données (= la veille pour une exécution planifiée).
DAY = "{{ params.day or data_interval_start | ds }}"


# --------------------------------------------------------------------------
# Fonctions appelées par les tâches. Extract, qualité et agrégats sont partagés
# avec le DAG de backfill (orchestration/tasks.py, AQ-41). Les imports sont faits
# À L'INTÉRIEUR des fonctions : Airflow relit ce fichier toutes les 30 s.
# --------------------------------------------------------------------------
def _extract(day):
    from orchestration.tasks import run_extract

    return run_extract(day)


def _validate_quality(day, run_id):
    from orchestration.tasks import run_validate_quality

    return run_validate_quality(day, run_id)


def _aggregate(day):
    from orchestration.tasks import run_aggregate

    return run_aggregate(day)


def _evaluate(ti):
    """Contrôle qualité du modèle (AQ-47) puis enregistrement en Staging (AQ-49)."""
    import mlflow

    from common.config import MLFLOW_TRACKING_URI
    from mlops.model_gate import log_gate_result, validate_model
    from mlops.registry import decision_reason, register_candidate

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    candidate = ti.xcom_pull(task_ids="train")
    gate = validate_model(candidate["metrics"])
    log_gate_result(candidate["run_id"], gate)
    for line in gate.reasons:
        print(line)
    if not gate.accepted:
        # Échec volontaire : le candidat n'entre pas dans le Registry et l'alerte part (AQ-38)
        raise ValueError("Modèle candidat refusé par le contrôle qualité : "
                         + " ; ".join(gate.reasons))
    version = register_candidate(candidate["run_id"], candidate["metrics"])
    return {**candidate, "version": version, "reason": decision_reason(candidate["metrics"])}


def _choose_branch(ti):
    import mlflow

    from common.config import MLFLOW_TRACKING_URI
    from mlops.registry import choose_branch

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    return choose_branch(ti.xcom_pull(task_ids="evaluate")["metrics"])


def _skip_deploy(ti):
    import mlflow

    from common.config import MLFLOW_TRACKING_URI
    from mlops.registry import reject

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    candidate = ti.xcom_pull(task_ids="evaluate")
    return reject(candidate["version"], candidate.get("reason", ""))


# --------------------------------------------------------------------------
# Définition du DAG
# --------------------------------------------------------------------------
with DAG(
    dag_id="air_quality_daily",
    description="Pipeline quotidien : extraction, qualité, agrégats, entraînement, déploiement",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,               # le rattrapage de l'historique sera un DAG dédié (Sprint 4)
    max_active_runs=1,
    default_args={
        "owner": "equipe-aq",
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=2),
        "on_failure_callback": task_failure_callback,   # alerte en cas d'échec (AQ-38)
    },
    params={
        "day": Param(None, type=["null", "string"],
                     description="Journée à traiter (AAAA-MM-JJ). Vide = la veille."),
    },
    tags=["phase2", "phase3", "dataops", "mlops"],
    doc_md=__doc__,
) as dag:

    wait_new_data = SqlSensor(
        task_id="wait_new_data",
        conn_id="airquality_db",
        sql=new_data_sql(DAY),
        mode="reschedule",        # libère la place entre deux vérifications
        poke_interval=60,
        timeout=2 * 60 * 60,
    )

    wait_streaming_done = PythonSensor(
        task_id="wait_streaming_done",
        python_callable=streaming_done_for_sensor,
        op_kwargs={"day": DAY},
        mode="reschedule",
        poke_interval=60,
        timeout=2 * 60 * 60,
    )

    extract = PythonOperator(task_id="extract", python_callable=_extract,
                             op_kwargs={"day": DAY})

    validate_quality = PythonOperator(task_id="validate_quality",
                                      python_callable=_validate_quality,
                                      op_kwargs={"day": DAY, "run_id": "{{ run_id }}"})

    aggregate = PythonOperator(task_id="aggregate", python_callable=_aggregate,
                               op_kwargs={"day": DAY})

    train = MLflowTrainOperator(task_id="train", day=DAY,
                                model_family="random_forest",
                                # modèle retenu par AQ-48 (docs/metrics/comparaison-modeles.md)
                                model_params={"n_estimators": 300, "max_depth": 12})

    evaluate = PythonOperator(task_id="evaluate", python_callable=_evaluate)

    deploy_if_better = BranchPythonOperator(task_id="deploy_if_better",
                                            python_callable=_choose_branch)

    deploy_model = MLflowPromoteOperator(task_id="deploy_model", source_task_id="evaluate")

    skip_deploy = PythonOperator(task_id="skip_deploy", python_callable=_skip_deploy)

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    [wait_new_data, wait_streaming_done] >> extract >> validate_quality >> [aggregate, train]
    train >> evaluate >> deploy_if_better >> [deploy_model, skip_deploy]
    [aggregate, deploy_model, skip_deploy] >> end
