"""Tests de la surveillance du modèle en production (AQ-55)."""
from datetime import date

import numpy as np
import pandas as pd
import pytest
from sklearn.ensemble import RandomForestClassifier

from mlops.monitoring import (
    EmptyDayError,
    drift_alert,
    drift_report,
    evaluate_on_day,
    monitor_day,
    psi,
    reference_files,
    save_monitoring,
)
from orchestration.training import build_features


def day_frame(rows=500, humidity=60.0, anomaly_rate=0.1, seed=0):
    rng = np.random.default_rng(seed)
    pm25 = rng.normal(15, 3, rows)
    anomaly = rng.random(rows) < anomaly_rate
    pm25[anomaly] *= 8
    return pd.DataFrame({
        "source": "simulator", "pm2_5": pm25, "pm10": rng.normal(30, 5, rows),
        "no2": rng.normal(40, 8, rows), "o3": rng.normal(80, 10, rows),
        "temperature": rng.normal(20, 2, rows), "humidity": rng.normal(humidity, 5, rows),
        "pm2_5_mean_5min": 15.0, "pm2_5_mean_15min": 15.0,
        "pm10_mean_5min": 30.0, "pm10_mean_15min": 30.0, "issue_count": 0,
        "injected_anomaly": np.where(anomaly, "spike", None),
    })


class FakeProduction:
    """Remplace ProductionModel : un vrai petit modèle, sans MLflow."""

    model_name = "air_quality_anomaly_model"
    version = "4"
    info = {"run_id": None}

    def __init__(self, train_df):
        X, y = build_features(train_df)
        self.model = RandomForestClassifier(n_estimators=30, random_state=0).fit(X, y)


def test_psi_nul_pour_la_meme_distribution():
    values = np.random.default_rng(0).normal(50, 5, 2000)
    assert psi(values, values) == pytest.approx(0, abs=1e-6)


def test_psi_fort_quand_la_distribution_se_decale():
    rng = np.random.default_rng(0)
    reference, shifted = rng.normal(50, 5, 2000), rng.normal(80, 5, 2000)
    assert psi(reference, shifted) > 0.25
    assert psi(reference, rng.normal(50, 5, 2000)) < 0.1


def test_psi_valeurs_absentes_ignorees():
    assert np.isnan(psi([1, 2, 3], [None, None]))
    assert psi([5, 5, 5], [5, 5]) == 0.0


def test_rapport_de_derive_par_variable():
    report = drift_report(day_frame(), day_frame(humidity=85, seed=1))
    assert report["humidity"] > 0.25
    assert report["pm10"] < 0.1


def test_performance_reelle_sur_une_journee():
    model = FakeProduction(day_frame(seed=1)).model
    result = evaluate_on_day(model, day_frame(seed=2))
    assert result["rows_scored"] == 500 and result["labeled_rows"] == 500
    assert result["f1"] > 0.8 and 0.05 < result["anomaly_rate"] < 0.15


def test_reference_fenetre_precedente(tmp_path):
    for d in ("2026-11-23", "2026-11-24"):
        day_frame().to_csv(tmp_path / f"measurements_{d}.csv", index=False)
    files = reference_files(tmp_path, date(2026, 11, 25))
    assert [f.name for f in files] == ["measurements_2026-11-23.csv",
                                        "measurements_2026-11-24.csv"]
    lineage = reference_files(tmp_path, date(2026, 11, 25), ["measurements_2026-11-24.csv"])
    assert [f.name for f in lineage] == ["measurements_2026-11-24.csv"]


def test_journee_avec_derive(tmp_path, monkeypatch):
    monkeypatch.setenv("DRIFT_PSI_THRESHOLD", "0.25")
    day_frame(seed=1).to_csv(tmp_path / "measurements_2026-11-24.csv", index=False)
    day_frame(humidity=90, seed=2).to_csv(tmp_path / "measurements_2026-11-25.csv", index=False)
    model = FakeProduction(day_frame(seed=3))

    summary = monitor_day("2026-11-25", tmp_path, model)
    assert summary["drift_detected"] and summary["drift_feature"] == "humidity"
    assert summary["reference_files"] == ["measurements_2026-11-24.csv"]
    alert = drift_alert(summary)
    assert "humidity" in alert["title"] and alert["day"] == "2026-11-25"


def test_journee_stable_sans_alerte(tmp_path):
    day_frame(seed=1).to_csv(tmp_path / "measurements_2026-11-24.csv", index=False)
    day_frame(seed=2).to_csv(tmp_path / "measurements_2026-11-25.csv", index=False)
    summary = monitor_day("2026-11-25", tmp_path, FakeProduction(day_frame(seed=3)))
    assert not summary["drift_detected"] and drift_alert(summary) is None


def test_extraction_absente(tmp_path):
    with pytest.raises(FileNotFoundError):
        monitor_day("2026-11-25", tmp_path, FakeProduction(day_frame()))


def test_journee_vide_signalee(tmp_path):
    """Plateforme arrêtée un jour : l'extraction existe mais n'a aucune ligne (AQ-78)."""
    day_frame(seed=1).to_csv(tmp_path / "measurements_2026-11-24.csv", index=False)
    day_frame().iloc[0:0].to_csv(tmp_path / "measurements_2026-11-25.csv", index=False)
    with pytest.raises(EmptyDayError, match="Aucune mesure le 2026-11-25"):
        monitor_day("2026-11-25", tmp_path, FakeProduction(day_frame(seed=3)))


def test_enregistrement_idempotent(db_conn, tmp_path):
    day_frame(seed=1).to_csv(tmp_path / "measurements_2026-11-24.csv", index=False)
    day_frame(seed=2).to_csv(tmp_path / "measurements_2026-11-25.csv", index=False)
    summary = monitor_day("2026-11-25", tmp_path, FakeProduction(day_frame(seed=3)))
    save_monitoring(db_conn, summary)
    save_monitoring(db_conn, summary)                 # relancer la journée
    with db_conn.cursor() as cur:
        cur.execute("SELECT count(*), max(f1) FROM model_monitoring")
        count, f1 = cur.fetchone()
        cur.execute("SELECT count(*) FROM model_drift")
        assert (count, cur.fetchone()[0]) == (1, 6)
    assert f1 == summary["f1"]
