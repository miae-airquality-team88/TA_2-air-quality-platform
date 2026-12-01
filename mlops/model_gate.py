"""Contrôle qualité du modèle candidat avant enregistrement dans MLflow."""

import os
from dataclasses import asdict, dataclass, field
from numbers import Integral, Real

import common.config  # noqa: F401 (charge le fichier .env)


@dataclass
class GateResult:
    accepted: bool
    reasons: list[str] = field(default_factory=list)

    def to_dict(self):
        return asdict(self)


def thresholds():
    """Lit les seuils du modèle dans l'environnement après chargement du .env."""
    return {
        "min_f1": float(os.getenv("MODEL_MIN_F1", "0.6")),
        "min_recall": float(os.getenv("MODEL_MIN_RECALL", "0.5")),
        "min_test_rows": int(os.getenv("MODEL_MIN_TEST_ROWS", "100")),
    }


def _is_score(value):
    return isinstance(value, Real) and not isinstance(value, bool) and bool(0 <= value <= 1)


def _is_test_size(value):
    return isinstance(value, Integral) and not isinstance(value, bool) and bool(value > 0)


def validate_model(metrics, limits=None):
    """Évalue les trois métriques de test et donne une raison par contrôle."""
    limits = thresholds() if limits is None else limits
    checks = (
        ("f1", "min_f1", _is_score, "un score entre 0 et 1"),
        ("recall", "min_recall", _is_score, "un score entre 0 et 1"),
        ("test_rows", "min_test_rows", _is_test_size, "un nombre entier positif"),
    )
    result = GateResult(accepted=True)
    for name, threshold_name, is_valid, expected in checks:
        minimum = limits.get(threshold_name)
        if not is_valid(minimum):
            raise ValueError(f"Seuil {threshold_name} invalide, attendu : {expected}")

        value = metrics.get(name)
        if not is_valid(value):
            result.accepted = False
            result.reasons.append(f"[ÉCHEC] {name} = {value!r} (attendu : {expected})")
            continue

        passes = bool(value >= minimum)
        result.accepted = result.accepted and passes
        status = "OK" if passes else "ÉCHEC"
        result.reasons.append(f"[{status}] {name} = {value} (minimum {minimum})")

    return result


def log_gate_result(run_id, result):
    """Écrit la décision et ses raisons sur le run MLflow existant."""
    from mlflow import MlflowClient

    client = MlflowClient()
    client.set_tag(run_id, "model_gate", "accepted" if result.accepted else "rejected")
    client.set_tag(run_id, "model_gate_reasons", " | ".join(result.reasons))
