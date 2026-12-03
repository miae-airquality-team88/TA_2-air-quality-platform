"""Tests du traçage MLflow et des expérimentations (AQ-48), sur un MLflow local."""
from datetime import date

import numpy as np
import pandas as pd
import pytest

import mlflow
from mlops import tracking
from mlops.experiments import latest_extract_day, run_experiments, to_markdown
from orchestration.training import NotEnoughDataError


def write_extract(directory, day, rows=400, anomaly_rate=0.1, seed=0):
    """Fichier d'extraction synthétique au format de la tâche Extract."""
    rng = np.random.default_rng(seed)
    pm25 = rng.normal(15, 3, rows)
    anomaly = rng.random(rows) < anomaly_rate
    pm25[anomaly] *= 6                                   # pics bien visibles
    df = pd.DataFrame({
        "source": "simulator",
        "pm2_5": pm25, "pm10": rng.normal(30, 5, rows), "no2": rng.normal(40, 8, rows),
        "o3": rng.normal(80, 10, rows), "temperature": rng.normal(20, 2, rows),
        "humidity": rng.normal(60, 5, rows),
        "pm2_5_mean_5min": 15.0, "pm2_5_mean_15min": 15.0,
        "pm10_mean_5min": 30.0, "pm10_mean_15min": 30.0,
        "issue_count": 0,
        "injected_anomaly": np.where(anomaly, "spike", None),
    })
    path = directory / f"measurements_{day}.csv"
    df.to_csv(path, index=False)
    return path


@pytest.fixture
def extracts(tmp_path):
    folder = tmp_path / "extracts"
    folder.mkdir()
    for i, day in enumerate(["2026-11-24", "2026-11-25"]):
        write_extract(folder, day, seed=i)
    return folder


def test_preparation_sur_la_fenetre(extracts):
    X, y, df, files = tracking.prepare_dataset(extracts, date(2026, 11, 25))
    assert len(files) == 2 and len(X) == 800
    assert 0 < y.mean() < 0.3


def test_trop_peu_de_donnees(tmp_path):
    write_extract(tmp_path, "2026-11-25", rows=20)
    with pytest.raises(NotEnoughDataError):
        tracking.prepare_dataset(tmp_path, date(2026, 11, 25))


@pytest.mark.parametrize("family", tracking.FAMILIES)
def test_chaque_famille_se_construit(family):
    model = tracking.make_model(family, {}, pd.Series([0, 0, 0, 1]))
    assert hasattr(model, "fit") and hasattr(model, "predict_proba")


def test_famille_inconnue():
    with pytest.raises(ValueError):
        tracking.make_model("reseau_de_neurones")


def test_un_run_complet_est_trace(mlflow_local, extracts):
    X, y, _, _ = tracking.prepare_dataset(extracts, date(2026, 11, 25))
    result = tracking.train_and_log("random_forest", {"n_estimators": 20}, X, y,
                                    run_name="essai", tags={"source": "test"})

    run = mlflow.get_run(result["run_id"])
    assert set(["f1", "precision", "recall", "accuracy", "roc_auc"]) <= set(run.data.metrics)
    assert run.data.params["model_family"] == "random_forest"
    assert run.data.params["model_n_estimators"] == "20"
    assert run.data.tags["source"] == "test"
    paths = {a.path for a in mlflow.MlflowClient().list_artifacts(result["run_id"])}
    assert {"evaluation", "model"} <= paths
    model = mlflow.sklearn.load_model(f"runs:/{result['run_id']}/model")
    assert len(model.predict(X.head(3))) == 3
    assert result["metrics"]["test_rows"] == 200


def test_ecrit_dans_le_run_deja_ouvert(mlflow_local, extracts):
    X, y, _, _ = tracking.prepare_dataset(extracts, date(2026, 11, 25))
    with mlflow.start_run() as run:
        result = tracking.train_and_log("logreg", {"C": 1.0}, X, y, log_model=False)
    assert result["run_id"] == run.info.run_id


def test_reproductible(mlflow_local, extracts):
    X, y, _, _ = tracking.prepare_dataset(extracts, date(2026, 11, 25))
    first = tracking.train_and_log("random_forest", {"n_estimators": 20}, X, y, log_model=False)
    second = tracking.train_and_log("random_forest", {"n_estimators": 20}, X, y, log_model=False)
    assert first["metrics"] == second["metrics"]


def test_campagne_d_experimentations(mlflow_local, extracts):
    grid = [("logreg", {"C": 1.0}), ("random_forest", {"n_estimators": 20}),
            ("xgboost", {"n_estimators": 20, "max_depth": 3})]
    results = run_experiments(date(2026, 11, 25), extracts, grid=grid, log_models=False)

    assert list(results["rang"]) == [1, 2, 3]
    assert results["f1"].is_monotonic_decreasing
    assert set(results["famille"]) == {"logreg", "random_forest", "xgboost"}
    runs = mlflow.search_runs(filter_string="tags.source = 'experiment'")
    assert len(runs) == 3
    markdown = to_markdown(results)
    assert "| rang | famille |" in markdown and "Meilleur essai" in markdown


def test_derniere_journee_extraite(extracts):
    assert latest_extract_day(extracts) == date(2026, 11, 25)
