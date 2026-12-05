"""Tests du script de vérification MLflow (AQ-46), sur un MLflow local."""
import mlflow

from scripts.mlflow_smoke import smoke_run


def test_le_run_de_test_est_enregistre(mlflow_local):
    run_id = smoke_run(tracking_uri=mlflow_local, experiment="smoke-tests")

    run = mlflow.get_run(run_id)
    assert run.data.metrics["ok"] == 1.0
    assert "origine" in run.data.params
    artefacts = [a.path for a in mlflow.MlflowClient().list_artifacts(run_id, "smoke")]
    assert artefacts == ["smoke/info.json"]
