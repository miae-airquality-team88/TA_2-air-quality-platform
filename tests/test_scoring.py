"""Tests du chargement du modèle en production et des prédictions (AQ-53)."""
import mlflow
import mlflow.sklearn
import numpy as np
import pytest
from sklearn.ensemble import RandomForestClassifier

from mlops import registry
from mlops.scoring import ModelUnavailable, ProductionModel, features, messages_to_frame

NAME = "modele_scoring_test"


def message(pm25, mean15=15.0, sensor="SENSOR_001"):
    return {"sensor_id": sensor, "timestamp": "2026-12-07T10:00:00Z",
            "measurements": {"pm2_5": pm25, "pm10": 30.0, "no2": 40.0, "o3": 80.0,
                             "temperature": 20.0, "humidity": 60.0},
            "windows": {"pm2_5": {"mean_5min": mean15, "mean_15min": mean15},
                        "pm10": {"mean_5min": 30.0, "mean_15min": 30.0}},
            "quality": {"is_valid": True, "issues": []}}


def train_and_promote():
    """Petit modèle entraîné sur des pics de PM2.5, puis mis en Production."""
    rng = np.random.default_rng(0)
    normal = [message(float(v)) for v in rng.normal(15, 2, 300)]
    spikes = [message(float(v)) for v in rng.normal(150, 20, 60)]
    X = features(normal + spikes)
    y = [0] * len(normal) + [1] * len(spikes)
    model = RandomForestClassifier(n_estimators=20, random_state=0).fit(X, y)
    with mlflow.start_run() as run:
        mlflow.sklearn.log_model(model, "model")
        mlflow.log_metrics({"f1": 0.95, "recall": 0.9})
    version = registry.register_candidate(run.info.run_id, model_name=NAME)
    registry.promote(version, "test", model_name=NAME)
    return version


def test_message_vers_variables():
    frame = messages_to_frame([message(40.0), {"sensor_id": "S2", "measurements": {}}])
    assert frame.loc[0, "pm2_5"] == 40.0 and frame.loc[0, "pm2_5_mean_15min"] == 15.0
    X = features([message(40.0)])
    assert X.loc[0, "pm2_5_ratio_15min"] == pytest.approx(40 / 15)
    assert "pm2_5_absent" in X.columns


def test_mesures_absentes_acceptees():
    X = features([{"sensor_id": "S1", "measurements": {"pm2_5": None}}])
    assert X.loc[0, "pm2_5_absent"] == 1 and X.loc[0, "pm2_5"] == -1


def test_sans_modele_en_production(mlflow_local):
    with pytest.raises(ModelUnavailable):
        ProductionModel(NAME).load()


def test_prediction_avec_le_modele_en_production(mlflow_local):
    version = train_and_promote()
    model = ProductionModel(NAME).load()
    assert model.ready and model.version == version
    assert model.info["deployed_at"]

    normal, spike = model.predict([message(15.0), message(160.0)])
    assert normal["is_anomaly"] is False and spike["is_anomaly"] is True
    assert 0 <= normal["probability"] < spike["probability"] <= 1
    assert spike["model_version"] == version


def test_rechargement_quand_la_production_change(mlflow_local):
    train_and_promote()
    model = ProductionModel(NAME).load()
    assert model.refresh_if_changed(min_interval_s=0) is False      # rien n'a changé
    new_version = train_and_promote()
    assert model.refresh_if_changed(min_interval_s=3600) is False   # trop tôt pour vérifier
    assert model.refresh_if_changed(min_interval_s=0) is True
    assert model.version == new_version
