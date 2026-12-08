"""Vérifie la corrélation et l'isolation du journal des prédictions (AQ-57)."""
from datetime import datetime, timezone

from fastapi.testclient import TestClient

from api import prediction_log
from api.main import app
from common.db import get_connection
from tests.conftest import TEST_DB
from tests.test_api import MESURE, FakeModel


def test_prediction_journalise_le_lot(db_conn, monkeypatch):
    monkeypatch.setattr(app.state, "model", FakeModel(), raising=False)
    monkeypatch.setattr(prediction_log, "get_connection",
                        lambda **options: get_connection(dbname=TEST_DB, **options))
    normale = {**MESURE, "sensor_id": "SENSOR_002",
               "measurements": {**MESURE["measurements"], "pm2_5": 12.0}}

    response = TestClient(app).post("/predict", json={"measurements": [MESURE, normale]})

    assert response.status_code == 200
    body = response.json()
    assert body["request_id"]
    with db_conn.cursor() as cursor:
        cursor.execute("""SELECT requested_at, request_id, sensor_id, measured_at, input,
                                 is_anomaly, probability, model_version, duration_ms
                          FROM predictions ORDER BY id""")
        rows = cursor.fetchall()
    assert len(rows) == 2
    assert rows[0][0] == rows[1][0]
    assert rows[0][-1] == rows[1][-1] >= 0
    for row, original, result in zip(rows, [MESURE, normale], body["predictions"], strict=True):
        _, request_id, sensor, measured_at, payload, anomaly, probability, version, _ = row
        assert request_id == body["request_id"]
        assert sensor == original["sensor_id"] == result["sensor_id"]
        assert measured_at == datetime.fromisoformat(original["timestamp"])
        assert payload["measurements"] == original["measurements"]
        assert (anomaly, probability) == (result["is_anomaly"], result["probability"])
        assert version == result["model_version"] == body["model_version"]


def test_reponse_envoyee_avant_une_panne_du_journal(monkeypatch, caplog):
    events = []

    def postgres_indisponible(*, connect_timeout):
        events.append(("connexion", connect_timeout))
        raise ConnectionError("PostgreSQL arrêté")

    async def observe_response(scope, receive, send):
        async def observe_send(message):
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body"):
                events.append("réponse envoyée")

        await app(scope, receive, observe_send)

    monkeypatch.setattr(app.state, "model", FakeModel(), raising=False)
    monkeypatch.setattr(prediction_log, "get_connection", postgres_indisponible)

    response = TestClient(observe_response).post("/predict", json={"measurements": [MESURE]})

    assert response.status_code == 200
    body = response.json()
    assert body["predictions"][0]["is_anomaly"] is True
    assert events == ["réponse envoyée", ("connexion", 2)]
    assert body["request_id"] in caplog.text


def test_resultats_manquants_refusent_le_lot_avant_connexion(monkeypatch):
    calls = []
    monkeypatch.setattr(prediction_log, "get_connection", lambda **options: calls.append(options))

    written = prediction_log.log_predictions(
        "req1", [MESURE], [], 1.0, requested_at=datetime.now(timezone.utc),
    )

    assert written == 0
    assert calls == []


def test_echec_d_insertion_n_ecrit_aucune_ligne(db_conn, monkeypatch):
    monkeypatch.setattr(prediction_log, "get_connection",
                        lambda **options: get_connection(dbname=TEST_DB, **options))
    messages = [MESURE, {**MESURE, "timestamp": "date-invalide"}]
    results = FakeModel().predict(messages)
    written = prediction_log.log_predictions(
        "req1", messages, results, 1.0, requested_at=datetime.now(timezone.utc),
    )

    assert written == 0
    with db_conn.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM predictions")
        assert cursor.fetchone() == (0,)
