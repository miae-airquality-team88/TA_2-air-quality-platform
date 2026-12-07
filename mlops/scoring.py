"""Utiliser le modèle en production pour prédire (AQ-53).

Partagé par l'API FastAPI (api/) et par le consumer streaming (AQ-54).

Les entrées sont des messages au format de processed_data : le contrat de
données (sensor_id, timestamp, measurements…) plus, si disponibles, les
fenêtres glissantes (« windows ») et le contrôle qualité (« quality »).
Les variables du modèle sont construites par la MÊME fonction que pour
l'entraînement (build_features) : pas de décalage entre entraînement et
prédiction (« training/serving skew »).
"""
import os
import time

import mlflow
import mlflow.sklearn
import pandas as pd
from mlflow import MlflowClient

from common.config import MLFLOW_MODEL_NAME, MLFLOW_TRACKING_URI
from mlops import registry
from orchestration.training import MEASURES, build_features

DECISION_THRESHOLD = 0.5      # probabilité au-delà de laquelle on signale une anomalie


class ModelUnavailable(RuntimeError):
    """Aucun modèle en production, ou MLflow injoignable."""


def messages_to_frame(messages):
    """Messages (dicts) -> DataFrame aux colonnes attendues par build_features."""
    rows = []
    for message in messages:
        measures = message.get("measurements") or {}
        windows = message.get("windows") or {}
        pm25 = windows.get("pm2_5") or {}
        pm10 = windows.get("pm10") or {}
        quality = message.get("quality") or {}
        row = {name: measures.get(name) for name in MEASURES}
        row.update({
            "pm2_5_mean_5min": pm25.get("mean_5min"),
            "pm2_5_mean_15min": pm25.get("mean_15min"),
            "pm10_mean_5min": pm10.get("mean_5min"),
            "pm10_mean_15min": pm10.get("mean_15min"),
            "issue_count": len(quality.get("issues") or []),
            "injected_anomaly": None,      # étiquette inconnue au moment de prédire
        })
        rows.append(row)
    return pd.DataFrame(rows)


def features(messages):
    """Variables du modèle pour une liste de messages."""
    X, _ = build_features(messages_to_frame(messages))
    return X


class ProductionModel:
    """Le modèle actuellement en Production dans le Registry, prêt à prédire."""

    def __init__(self, model_name=MLFLOW_MODEL_NAME, tracking_uri=None):
        # Par défaut : le serveur du .env ; les tests passent par MLFLOW_TRACKING_URI
        mlflow.set_tracking_uri(tracking_uri or os.environ.get("MLFLOW_TRACKING_URI")
                                or MLFLOW_TRACKING_URI)
        self.model_name = model_name
        self.model = None
        self.version = None
        self.info = {}
        self.loaded_at = None
        self._last_check = 0.0

    @property
    def ready(self):
        return self.model is not None

    def load(self):
        """Charge la version en Production (alias « production »). Lève ModelUnavailable."""
        try:
            info = registry.get_production(self.model_name)
            if info is None:
                raise ModelUnavailable(f"Aucune version de {self.model_name} en Production")
            model = mlflow.sklearn.load_model(registry.production_model_uri(self.model_name))
            tags = MlflowClient().get_model_version(self.model_name, info["version"]).tags
            info["deployed_at"] = tags.get("deployed_at")
        except ModelUnavailable:
            raise
        except Exception as exc:          # MLflow arrêté, réseau…
            raise ModelUnavailable(f"MLflow injoignable : {exc}") from exc
        estimator = model.steps[-1][1] if hasattr(model, "steps") else model
        if hasattr(estimator, "n_jobs"):
            estimator.set_params(n_jobs=1)   # une prédiction à la fois : plus rapide sans threads
        self.model, self.version, self.info = model, info["version"], info
        self.loaded_at = time.time()
        self._last_check = self.loaded_at
        return self

    def refresh_if_changed(self, min_interval_s=300):
        """Recharge le modèle si une autre version est passée en Production.

        Vérifie au plus toutes les `min_interval_s` secondes. Renvoie True si
        le modèle a été (re)chargé. N'échoue jamais : en cas de problème, on
        garde le modèle actuel.
        """
        now = time.time()
        if self.ready and now - self._last_check < min_interval_s:
            return False
        self._last_check = now
        try:
            info = registry.get_production(self.model_name)
            if info is None or info["version"] == self.version:
                return False
            self.load()
            return True
        except Exception as exc:
            print(f"Vérification du modèle impossible ({exc}) : on garde la version {self.version}")
            return False

    def predict(self, messages):
        """Prédit pour chaque message : {sensor_id, timestamp, is_anomaly, probability}."""
        if not self.ready:
            raise ModelUnavailable("Modèle non chargé")
        probabilities = self.model.predict_proba(features(messages))[:, 1]
        return [
            {
                "sensor_id": message.get("sensor_id"),
                "timestamp": message.get("timestamp"),
                "is_anomaly": bool(p >= DECISION_THRESHOLD),
                "probability": round(float(p), 4),
                "model_version": self.version,
            }
            for message, p in zip(messages, probabilities)
        ]
