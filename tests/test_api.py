"""Tests de l'API FastAPI (AQ-53), avec un modèle factice : ni MLflow ni réseau."""
import pytest
from fastapi.testclient import TestClient

from api.main import app

MESURE = {"sensor_id": "SENSOR_001", "timestamp": "2026-12-07T10:30:00Z",
          "measurements": {"pm2_5": 180.0, "pm10": 60.0, "no2": 40.0, "o3": 80.0,
                           "temperature": 18.0, "humidity": 55.0}}


class FakeModel:
    """Remplace ProductionModel : anomalie si PM2.5 > 100."""

    model_name = "air_quality_anomaly_model"

    def __init__(self, ready=True):
        self.ready = ready
        self.version = "7" if ready else None
        self.info = {"run_id": "abc", "f1": 0.886, "recall": 0.795, "deployed_at": "2026-12-05"}
        self.calls = 0

    def refresh_if_changed(self, min_interval_s=300):
        return False

    def predict(self, messages):
        self.calls += 1
        return [{"sensor_id": m["sensor_id"], "timestamp": m["timestamp"],
                 "is_anomaly": m["measurements"]["pm2_5"] > 100,
                 "probability": 0.97 if m["measurements"]["pm2_5"] > 100 else 0.02,
                 "model_version": self.version} for m in messages]


@pytest.fixture
def client():
    app.state.model = FakeModel()
    return TestClient(app)       # sans « with » : le démarrage (lifespan) n'est pas exécuté


@pytest.fixture(autouse=True)
def sans_journal(monkeypatch):
    """Ces tests de contrat ne dépendent pas de PostgreSQL."""
    monkeypatch.setattr("api.main.log_predictions", lambda *args, **kwargs: 0)


def test_health(client):
    body = client.get("/health").json()
    assert body["status"] == "ok" and body["model_version"] == "7"


def test_health_sans_modele():
    app.state.model = FakeModel(ready=False)
    body = TestClient(app).get("/health").json()
    assert body["status"] == "degraded" and body["model_loaded"] is False


def test_model_info(client):
    body = client.get("/model-info").json()
    assert body["version"] == "7" and body["stage"] == "Production"
    assert body["metrics"] == {"f1": 0.886, "recall": 0.795}
    assert body["deployed_at"] == "2026-12-05"


def test_prediction_d_une_anomalie(client):
    response = client.post("/predict", json={"measurements": [MESURE]})
    assert response.status_code == 200
    prediction = response.json()["predictions"][0]
    assert prediction["is_anomaly"] is True and prediction["probability"] == 0.97
    assert prediction["model_version"] == "7"


def test_plusieurs_mesures(client):
    normale = {**MESURE, "measurements": {**MESURE["measurements"], "pm2_5": 12.0}}
    body = client.post("/predict", json={"measurements": [MESURE, normale]}).json()
    assert [p["is_anomaly"] for p in body["predictions"]] == [True, False]


@pytest.mark.parametrize("bad", [
    {"measurements": []},                                               # liste vide
    {"measurements": [{**MESURE, "sensor_id": ""}]},                    # capteur vide
    {"measurements": [{**MESURE, "timestamp": "hier"}]},                # date invalide
    {"measurements": [{**MESURE, "measurements": {"pm2_5": "beaucoup"}}]},   # pas un nombre
    {"measurements": [{**MESURE, "measurements": {"co2": 400}}]},       # mesure inconnue
])
def test_entree_mal_formee_422(client, bad):
    response = client.post("/predict", json=bad)
    assert response.status_code == 422
    assert response.json()["detail"]                     # message d'erreur explicite


def test_503_sans_modele():
    app.state.model = FakeModel(ready=False)
    client = TestClient(app)
    assert client.post("/predict", json={"measurements": [MESURE]}).status_code == 503
    assert client.get("/model-info").status_code == 503


def test_documentation_generee(client):
    assert client.get("/docs").status_code == 200
    assert "/predict" in client.get("/openapi.json").json()["paths"]

