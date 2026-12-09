"""Tests du score ML dans le streaming (AQ-54), avec un modèle factice."""
import json
import time

from streaming.consumer import PendingBatch, StreamPipeline
from streaming.ml_scoring import StreamScorer
from streaming.storage import MEASUREMENT_COLUMNS, processed_to_row


class FakeModel:
    """Remplace ProductionModel : probabilité = PM2.5 / 200."""

    def __init__(self, ready=True, fail=False):
        self.ready, self.fail = ready, fail
        self.version = "4" if ready else None
        self.batches = []
        self.refresh_calls = 0

    def load(self):
        from mlops.scoring import ModelUnavailable
        raise ModelUnavailable("pas de modèle")

    def refresh_if_changed(self, min_interval_s=300):
        self.refresh_calls += 1
        return False

    def predict(self, messages):
        if self.fail:
            raise RuntimeError("MLflow arrêté")
        self.batches.append(len(messages))
        out = []
        for m in messages:
            p = min((m["measurements"].get("pm2_5") or 0) / 200, 1.0)
            out.append({"probability": p, "is_anomaly": p >= 0.5, "model_version": self.version})
        return out


def processed(pm25, injected=None, sensor="CAP_001"):
    raw = {"sensor_id": sensor, "timestamp": "2026-12-07T10:00:00Z", "source": "simulator",
           "location": {"lat": 30.4, "lon": -9.6}, "status": "active",
           "measurements": {"pm2_5": pm25, "pm10": 30.0, "no2": 20.0, "o3": 40.0,
                            "temperature": 20.0, "humidity": 50.0},
           "injected_anomaly": injected}
    message, _ = StreamPipeline().process(json.dumps(raw).encode())
    return message


def test_un_lot_entier_note_en_une_seule_prediction():
    model = FakeModel()
    scorer = StreamScorer(model=model)
    messages = [processed(20.0), processed(180.0, injected="spike"), None]
    scorer.score_batch(messages)

    assert model.batches == [2]                              # 1 appel pour 2 messages
    assert messages[0]["ml_anomaly_score"] == 0.1 and messages[0]["ml_is_anomaly"] is False
    assert messages[1]["ml_is_anomaly"] is True and messages[1]["ml_model_version"] == "4"
    assert "1/1" in scorer.summary()                         # anomalie injectée vue par le ML


def test_sans_modele_le_streaming_continue():
    scorer = StreamScorer(model=FakeModel(ready=False))
    message = processed(180.0)
    scorer.score_batch([message])
    assert "ml_anomaly_score" not in message
    assert scorer.stats["sans_modele"] == 1


def test_erreur_du_modele_sans_arret():
    scorer = StreamScorer(model=FakeModel(fail=True))
    message = processed(180.0)
    scorer.score_batch([message])
    assert "ml_anomaly_score" not in message and scorer.stats["erreurs"] == 1


def test_score_desactive_par_option():
    model = FakeModel()
    scorer = StreamScorer(model=model, enabled=False)
    scorer.score_batch([processed(180.0)])
    assert model.batches == [] and "désactivé" in scorer.summary()


def test_le_score_est_enregistre_en_base():
    message = processed(100.0)
    StreamScorer(model=FakeModel()).score_batch([message])
    row = dict(zip(MEASUREMENT_COLUMNS, processed_to_row(message)))
    assert row["ml_anomaly_score"] == 0.5 and row["ml_model_version"] == "4"


def test_lot_en_attente_par_taille_ou_par_duree():
    batch = PendingBatch(size=3, max_wait_s=0.05)
    batch.add("a", [], 0, 1)
    assert not batch.due()
    batch.add("b", [], 0, 2)
    batch.add("c", [], 0, 3)
    assert batch.due() and len(batch.take()) == 3 and not batch.items
    batch.add("d", [], 0, 4)
    time.sleep(0.06)
    assert batch.due()


def test_colonnes_ml_en_base(db_conn):
    with db_conn.cursor() as cur:
        cur.execute("""SELECT column_name FROM information_schema.columns
                       WHERE table_name = 'measurements' AND column_name LIKE 'ml_%'""")
        assert {r[0] for r in cur.fetchall()} == {"ml_anomaly_score", "ml_model_version"}


# --------------------------------------------------------------------------
# Boucle complète du consumer, avec un faux Kafka : ordre score -> publication
# -> écriture en base -> validation des offsets (garantie « au moins une fois »).
# --------------------------------------------------------------------------
class FakeKafkaMessage:
    def __init__(self, value, offset):
        self._value, self._offset = value, offset

    def value(self):
        return self._value

    def error(self):
        return None

    def timestamp(self):
        return (1, 1764500000000)

    def partition(self):
        return 0

    def offset(self):
        return self._offset


class FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)
        self.commits = 0

    def subscribe(self, topics):
        pass

    def poll(self, timeout):
        if self.messages:
            return self.messages.pop(0)
        raise KeyboardInterrupt          # fin du test : comme un Ctrl+C

    def commit(self, asynchronous=False):
        self.commits += 1

    def assignment(self):
        return []

    def close(self):
        pass


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key, value, callback=None):
        self.sent.append((topic, json.loads(value)))

    def poll(self, timeout):
        pass

    def flush(self, timeout=None):
        pass


def test_boucle_du_consumer_avec_score_ml(db_conn, monkeypatch):
    import common.db
    import ingestion.producer
    import streaming.consumer as consumer_module
    import streaming.ml_scoring
    from tests.conftest import TEST_DB

    raws = []
    for i, pm25 in enumerate([20.0, 180.0, 25.0]):
        raw = {"sensor_id": "CAP_001", "timestamp": f"2026-12-07T10:00:0{i}Z",
               "source": "simulator", "location": {"lat": 30.4, "lon": -9.6},
               "status": "active", "injected_anomaly": None,
               "measurements": {"pm2_5": pm25, "pm10": 30.0, "no2": 20.0, "o3": 40.0,
                                "temperature": 20.0, "humidity": 50.0}}
        raws.append(FakeKafkaMessage(json.dumps(raw).encode(), offset=100 + i))
    kafka, producer, model = FakeConsumer(raws), FakeProducer(), FakeModel()

    monkeypatch.setattr(consumer_module, "build_consumer", lambda: kafka)
    monkeypatch.setattr(ingestion.producer, "build_producer", lambda client_id=None: producer)
    real_connection = common.db.get_connection
    monkeypatch.setattr(common.db, "get_connection", lambda: real_connection(dbname=TEST_DB))
    monkeypatch.setattr(streaming.ml_scoring, "ProductionModel", lambda: model)

    consumer_module.run(batch_size=50, max_wait_s=60)

    published = [m for topic, m in producer.sent if "ml_anomaly_score" in m]
    assert len(published) == 3 and model.batches == [3]       # un seul lot de 3
    assert kafka.commits >= 1                                   # offsets validés à la fin
    with db_conn.cursor() as cur:
        cur.execute("SELECT kafka_offset, ml_anomaly_score, ml_model_version "
                    "FROM measurements ORDER BY kafka_offset")
        assert cur.fetchall() == [(100, 0.1, "4"), (101, 0.9, "4"), (102, 0.125, "4")]

