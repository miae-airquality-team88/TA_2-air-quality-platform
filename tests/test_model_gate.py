"""Tests du contrôle qualité du modèle candidat (AQ-47)."""

import pytest

from mlops.model_gate import GateResult, log_gate_result, thresholds, validate_model

LIMITES = {"min_f1": 0.6, "min_recall": 0.5, "min_test_rows": 100}
METRIQUES = {"f1": 0.80, "recall": 0.71, "test_rows": 360}


@pytest.mark.parametrize("metrics", [METRIQUES, {"f1": 0.60, "recall": 0.50, "test_rows": 100}])
def test_candidat_accepte(metrics):
    result = validate_model(metrics, LIMITES)

    assert result.accepted
    assert len(result.reasons) == 3
    assert all(reason.startswith("[OK]") for reason in result.reasons)


@pytest.mark.parametrize("name, value", [("f1", 0.40), ("recall", 0.30), ("test_rows", 40)])
def test_candidat_refuse_sous_le_seuil(name, value):
    result = validate_model({**METRIQUES, name: value}, LIMITES)

    assert not result.accepted
    assert len(result.reasons) == 3
    assert any(reason.startswith(f"[ÉCHEC] {name} ") for reason in result.reasons)


def test_score_absent_refuse_meme_avec_un_seuil_nul():
    result = validate_model({"recall": 0.71, "test_rows": 360}, {**LIMITES, "min_f1": 0.0})

    assert not result.accepted
    assert result.reasons[0].startswith("[ÉCHEC] f1 ")


@pytest.mark.parametrize(
    "name, value",
    [
        ("f1", float("inf")),
        ("recall", float("nan")),
        ("recall", 1.1),
        ("f1", "0.80"),
        ("test_rows", 100.5),
        ("test_rows", True),
    ],
)
def test_metrique_invalide_refusee(name, value):
    result = validate_model({**METRIQUES, name: value}, LIMITES)

    assert not result.accepted
    assert any(reason.startswith(f"[ÉCHEC] {name} ") for reason in result.reasons)


def test_seuils_reglables_dans_l_environnement(monkeypatch):
    monkeypatch.setenv("MODEL_MIN_F1", "0.9")
    monkeypatch.setenv("MODEL_MIN_RECALL", "0.7")
    monkeypatch.setenv("MODEL_MIN_TEST_ROWS", "10")

    assert thresholds() == {"min_f1": 0.9, "min_recall": 0.7, "min_test_rows": 10}
    assert not validate_model({"f1": 0.85, "recall": 0.9, "test_rows": 50}).accepted


def test_seuil_invalide_signale():
    with pytest.raises(ValueError, match="min_recall"):
        validate_model(METRIQUES, {**LIMITES, "min_recall": float("-inf")})


def test_decision_ecrite_sur_le_run(mlflow_local):
    import mlflow

    with mlflow.start_run() as run:
        log_gate_result(run.info.run_id, GateResult(False, ["[ÉCHEC] f1 = 0.4 (minimum 0.6)"]))

    tags = mlflow.get_run(run.info.run_id).data.tags
    assert tags["model_gate"] == "rejected"
    assert "f1" in tags["model_gate_reasons"]
