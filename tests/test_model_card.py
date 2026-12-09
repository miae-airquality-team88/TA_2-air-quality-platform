"""Tests de la fiche du modèle générée depuis le Registry MLflow (AQ-40, AQ-56)."""
import mlflow
import mlflow.sklearn
import pytest
from sklearn.dummy import DummyClassifier

from mlops import registry
from scripts.model_card import build_card

NAME = "modele_fiche_test"


def promoted_run(f1=0.886, with_lineage=True):
    with mlflow.start_run(tags={"source": "airflow", "airflow_dag_id": "air_quality_daily",
                                "airflow_run_id": "scheduled__2026-11-25",
                                "data_digest": "546348a9", "data_quality": "ok"}) as run:
        model = DummyClassifier().fit([[0], [1]], [0, 1])
        mlflow.sklearn.log_model(model, "model")
        mlflow.log_params({"model_family": "random_forest", "model_n_estimators": 300,
                           "train_rows": 7560, "test_rows": 2520, "data_anomaly_rate": 0.0506})
        mlflow.log_metrics({"f1": f1, "precision": 1.0, "recall": 0.7953,
                            "accuracy": 0.9897, "roc_auc": 0.9243})
        mlflow.log_dict({"pm2_5_ratio_15min": 0.31, "pm2_5": 0.2},
                        "evaluation/feature_importances.json")
        if with_lineage:
            mlflow.log_dict({"files": ["measurements_2026-11-24.csv",
                                       "measurements_2026-11-25.csv"],
                             "period_start": "2026-11-24", "period_end": "2026-11-25"},
                            "lineage/training_data.json")
    version = registry.register_candidate(run.info.run_id, model_name=NAME)
    registry.promote(version, "f1 0.886 > 0.8821 (production) : candidat meilleur", NAME)
    return run.info.run_id


def test_fiche_depuis_le_registry(mlflow_local):
    run_id = promoted_run()
    card = build_card(model_name=NAME)
    assert "**1** (stage « Production »" in card and f"`{run_id}`" in card
    assert "**0.886**" in card and "| Rappel | 0.7953 |" in card
    assert "Forêt aléatoire" in card and "`n_estimators=300`" in card
    assert "du 2026-11-24 au 2026-11-25" in card and "`546348a9`" in card
    assert "7560 / 2520" in card and "5.1%" in card
    assert "`pm2_5_ratio_15min` (0.31)" in card
    assert "DAG `air_quality_daily`" in card and "candidat meilleur" in card


def test_historique_des_versions(mlflow_local):
    promoted_run(f1=0.80)
    promoted_run(f1=0.886, with_lineage=False)
    card = build_card(model_name=NAME)
    assert "| 2 | Production |" in card and "| 1 | Archived |" in card
    assert "non enregistrés pour ce run" in card


def test_sans_version_en_production(mlflow_local):
    with pytest.raises(SystemExit):
        build_card(model_name="modele_absent")


def test_performance_en_production(mlflow_local, db_conn):
    promoted_run()
    with db_conn.cursor() as cur:
        cur.execute("""INSERT INTO model_monitoring (day, model_name, model_version, rows_scored,
                           labeled_rows, f1, precision, recall, max_psi, drift_feature,
                           psi_threshold, drift_detected)
                       VALUES ('2026-11-25', %s, '1', 1440, 1440, 0.8816, 1.0, 0.7882, 0.008,
                               'humidity', 0.25, false)""", (NAME,))
    db_conn.commit()
    card = build_card(model_name=NAME, conn=db_conn)
    assert "| 2026-11-25 | 0.8816 | 1.0 | 0.7882 | 0.008 (humidity) | non |" in card
