"""Tests du réentraînement automatique sur dérive (AQ-59)."""
from mlops.retraining import (
    NO_RETRAIN_TASK,
    RETRAIN_TASK,
    choose_branch,
    record_decision,
    should_retrain,
)

DERIVE = {"day": "2026-11-25", "model_version": "4", "drift_detected": True,
          "drift_feature": "humidity", "max_psi": 1.83, "psi_threshold": 0.25}
STABLE = {**DERIVE, "drift_detected": False, "max_psi": 0.008}


def test_derive_declenche_le_reentrainement():
    triggered, reason = should_retrain(DERIVE, enabled=True)
    assert triggered and "humidity" in reason and "1.83" in reason


def test_pas_de_derive_pas_de_reentrainement():
    triggered, reason = should_retrain(STABLE, enabled=True)
    assert not triggered and "pas de dérive" in reason


def test_reentrainement_desactivable(monkeypatch):
    monkeypatch.setenv("DRIFT_RETRAIN_ENABLED", "false")
    triggered, reason = should_retrain(DERIVE)
    assert not triggered and "désactivé" in reason


def test_bilan_absent():
    assert should_retrain(None, enabled=True) == (False, "pas de bilan de surveillance")


def test_choix_de_branche():
    assert choose_branch(DERIVE, enabled=True) == RETRAIN_TASK
    assert choose_branch(STABLE, enabled=True) == NO_RETRAIN_TASK


def test_decision_tracee_en_base(db_conn):
    with db_conn.cursor() as cur:
        cur.execute("""INSERT INTO model_monitoring (day, model_name, model_version, rows_scored,
                           labeled_rows, psi_threshold, drift_detected)
                       VALUES ('2026-11-25', 'm', '4', 1440, 1440, 0.25, true)""")
    db_conn.commit()
    assert choose_branch(DERIVE, conn=db_conn, enabled=True) == RETRAIN_TASK
    with db_conn.cursor() as cur:
        cur.execute("SELECT retrain_triggered, retrain_reason FROM model_monitoring")
        triggered, reason = cur.fetchone()
    assert triggered is True and "humidity" in reason
    assert record_decision(db_conn, {**DERIVE, "day": "2020-01-01"}, True, "x") == 0
