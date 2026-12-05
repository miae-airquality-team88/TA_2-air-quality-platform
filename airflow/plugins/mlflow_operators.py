"""Opérateurs Airflow personnalisés pour MLflow (AQ-51).

Tâche 4 de la Phase 3 : « intégrer MLflow avec Airflow (opérateur personnalisé) ».
Un opérateur personnalisé est une classe qui hérite de BaseOperator et dont la
méthode execute() contient le travail de la tâche. Comme les opérateurs
officiels (PythonOperator, SqlSensor…), il se réutilise dans n'importe quel DAG
avec quelques paramètres.

    MLflowTrainOperator   entraîne le modèle sur la fenêtre de données de la
                          journée, trace TOUT dans un run MLflow (lignée des
                          données, paramètres, métriques, modèle) et renvoie
                          {run_id, metrics} en XCom.
    MLflowPromoteOperator fait passer une version du Registry en Production
                          (l'ancienne est archivée).

Le code métier reste dans le package mlops/ (testé sans Airflow) : les
opérateurs ne font que l'assembler. Les imports lourds (MLflow, scikit-learn)
sont faits dans execute() : Airflow relit ce fichier très souvent.

Ce dossier airflow/plugins est monté dans /opt/airflow/plugins : Airflow
l'ajoute automatiquement au chemin d'import des DAGs.
"""
from airflow.exceptions import AirflowSkipException
from airflow.models import BaseOperator


class MLflowTrainOperator(BaseOperator):
    """Entraîne et trace un modèle dans MLflow pour une journée donnée.

    :param day: journée traitée (AAAA-MM-JJ), champ « templaté » (Jinja accepté)
    :param model_family: logreg | random_forest | xgboost
    :param model_params: hyperparamètres du modèle
    :param experiment: expérience MLflow (défaut : MLFLOW_EXPERIMENT du .env)
    """

    template_fields = ("day",)
    ui_color = "#d5e8f7"          # couleur de la tâche dans la vue Graph

    def __init__(self, *, day, model_family="random_forest", model_params=None,
                 experiment=None, **kwargs):
        super().__init__(**kwargs)
        self.day = day
        self.model_family = model_family
        self.model_params = model_params if model_params is not None else {"n_estimators": 100}
        self.experiment = experiment

    def execute(self, context):
        from datetime import date

        import mlflow

        from common.config import EXTRACTS_DIR
        from common.db import get_connection
        from mlops import lineage, tracking
        from orchestration.training import NotEnoughDataError

        day = date.fromisoformat(str(self.day))
        try:
            X, y, df, files = tracking.prepare_dataset(EXTRACTS_DIR, day)
        except NotEnoughDataError as exc:
            # Pas assez de données : on saute l'entraînement au lieu d'échouer
            raise AirflowSkipException(f"Entraînement sauté : {exc}") from exc

        conn = get_connection()
        try:
            checks = lineage.load_quality_checks(conn, lineage.days_from_files(files))
        finally:
            conn.close()

        tracking.setup(experiment=self.experiment)
        tags = {
            "source": "airflow",
            "airflow_dag_id": context["dag"].dag_id,
            "airflow_run_id": context["run_id"],
            "airflow_task_id": self.task_id,
            "day": day.isoformat(),
        }
        with mlflow.start_run(run_name=f"daily-{day}", tags=tags):
            lineage.log_training_data(df, files, quality_checks=checks)
            result = tracking.train_and_log(self.model_family, self.model_params, X, y)
        self.log.info("Run MLflow %s : %s", result["run_id"], result["metrics"])
        return {**result, "day": day.isoformat()}


class MLflowPromoteOperator(BaseOperator):
    """Passe en Production la version enregistrée par une tâche précédente.

    :param source_task_id: tâche dont le XCom contient {"version": ..., "reason": ...}
    :param model_name: modèle du Registry (défaut : MLFLOW_MODEL_NAME du .env)
    """

    ui_color = "#d8f0d2"

    def __init__(self, *, source_task_id, model_name=None, **kwargs):
        super().__init__(**kwargs)
        self.source_task_id = source_task_id
        self.model_name = model_name

    def execute(self, context):
        import mlflow

        from common.config import MLFLOW_MODEL_NAME, MLFLOW_TRACKING_URI
        from mlops import registry

        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        candidate = context["ti"].xcom_pull(task_ids=self.source_task_id)
        if not candidate or "version" not in candidate:
            raise ValueError(f"Aucune version reçue de la tâche {self.source_task_id}")
        return registry.promote(candidate["version"], candidate.get("reason", ""),
                                model_name=self.model_name or MLFLOW_MODEL_NAME)
