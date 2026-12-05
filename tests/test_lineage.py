"""Tests de la lignée des données d'entraînement (AQ-50)."""

import json
from datetime import date
from pathlib import Path

import mlflow
import pandas as pd
import pytest

from mlops.lineage import dataset_summary, days_from_files, load_quality_checks, log_training_data

FILES = ["data/extracts/measurements_2026-11-24.csv", "data/extracts/measurements_2026-11-25.csv"]


def _df():
    return pd.DataFrame({
        "pm2_5": [10.0, 12.0, 300.0, 11.0],
        "injected_anomaly": [None, None, "spike", None],
    })


def test_journees_deduites_des_noms_de_fichiers():
    assert days_from_files(reversed([*FILES, FILES[0]])) == [
        date(2026, 11, 24), date(2026, 11, 25)
    ]


def test_resume_du_jeu_de_donnees():
    summary = dataset_summary(_df(), iter(FILES))
    assert summary["period_start"] == "2026-11-24"
    assert summary["period_end"] == "2026-11-25"
    assert summary["rows"] == 4
    assert summary["anomaly_rate"] == 0.25
    assert summary["files"] == ["measurements_2026-11-24.csv", "measurements_2026-11-25.csv"]


def test_lignee_enregistree_dans_le_run(mlflow_local):
    checks = [
        {"day": day, "check": "volume", "value": 1440, "threshold": 100,
         "passed": True, "detail": ""}
        for day in ("2026-11-24", "2026-11-25")
    ]
    with mlflow.start_run() as run:
        summary = log_training_data(_df(), iter(FILES), quality_checks=checks)

    client = mlflow.MlflowClient()
    run_id = run.info.run_id
    data = client.get_run(run_id)
    assert data.data.params == {
        "data_period_start": "2026-11-24",
        "data_period_end": "2026-11-25",
        "data_rows": "4",
        "data_files": "2",
        "data_anomaly_rate": "0.25",
    }
    assert data.data.tags["data_quality"] == "ok"
    assert data.data.tags["data_digest"] == summary["digest"]
    assert len(data.inputs.dataset_inputs) == 1
    assert data.inputs.dataset_inputs[0].dataset.digest == summary["digest"]
    path = Path(client.download_artifacts(run_id, "lineage/training_data.json"))
    assert json.loads(path.read_text(encoding="utf-8")) == summary
    path = Path(client.download_artifacts(run_id, "lineage/quality_checks.json"))
    assert json.loads(path.read_text(encoding="utf-8")) == checks


def test_meme_donnees_meme_empreinte(mlflow_local):
    with mlflow.start_run():
        first = log_training_data(_df(), FILES)
    with mlflow.start_run():
        second = log_training_data(_df().set_axis([10, 11, 12, 13]), FILES)
    assert first["digest"] == second["digest"]


def test_empreinte_couvre_la_derniere_ligne_et_son_etiquette(mlflow_local):
    original = pd.concat([_df()] * 2501, ignore_index=True)
    changed = original.copy()
    changed.loc[len(changed) - 1, "injected_anomaly"] = "spike"
    with mlflow.start_run():
        first = log_training_data(original, FILES)
    with mlflow.start_run():
        second = log_training_data(changed, FILES)
    assert first["digest"] != second["digest"]


@pytest.mark.parametrize(
    "checks, expected",
    [
        ([], "non contrôlée"),
        ([{"day": "2026-11-24", "passed": True}], "contrôles incomplets"),
        ([{"day": "2026-11-24", "passed": False}], "1 contrôle(s) en échec"),
    ],
)
def test_etat_des_controles_qualite(mlflow_local, checks, expected):
    with mlflow.start_run() as run:
        log_training_data(_df(), FILES, quality_checks=checks)
    assert mlflow.get_run(run.info.run_id).data.tags["data_quality"] == expected


def test_appel_sans_run_ne_cree_pas_de_run(mlflow_local):
    with pytest.raises(RuntimeError, match="Ouvrir un run MLflow"):
        log_training_data(_df(), FILES)
    assert mlflow.active_run() is None


def test_derniers_controles_lus_en_base(db_conn):
    with db_conn.cursor() as cur:
        cur.execute("""
            INSERT INTO quality_checks
                (day, run_id, check_name, value, threshold, passed, checked_at)
            VALUES
                ('2026-11-24', 'r1', 'volume', 50, 100, false, '2026-11-25 00:00Z'),
                ('2026-11-24', 'r2', 'volume', 1440, 100, true, '2026-11-25 00:00Z'),
                ('2026-11-20', 'r1', 'volume', 1440, 100, true, '2026-11-21 00:00Z')
            """)
    db_conn.commit()
    checks = load_quality_checks(db_conn, ["2026-11-24"])
    assert len(checks) == 1
    assert checks[0]["day"] == "2026-11-24"
    assert checks[0]["passed"] is True
    assert checks[0]["value"] == 1440
