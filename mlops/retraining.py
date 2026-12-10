"""Réentraînement automatique déclenché par la dérive (AQ-59).

Le DAG model_monitoring (AQ-55) mesure chaque jour la dérive des données
(PSI). Si elle dépasse le seuil, attendre ne sert à rien : le modèle a appris
sur des données qui ne ressemblent plus à celles d'aujourd'hui. On relance
donc tout de suite le DAG air_quality_daily sur la journée surveillée :

    dérive > seuil ─► air_quality_daily : contrôle des données, entraînement sur
                      les 7 derniers jours (qui incluent la nouvelle situation),
                      contrôle du modèle, puis « deploy if better »

Le nouveau modèle ne remplace l'ancien QUE s'il est meilleur : un
réentraînement automatique ne peut donc pas dégrader la production.

Réglages (.env) :
    DRIFT_RETRAIN_ENABLED=true    false pour seulement alerter, sans réentraîner
"""
import os

import common.config  # noqa: F401  (charge le .env)

RETRAIN_TASK = "trigger_retrain"
NO_RETRAIN_TASK = "no_retrain"


def retrain_enabled():
    return os.getenv("DRIFT_RETRAIN_ENABLED", "true").strip().lower() in ("1", "true", "oui", "yes")


def should_retrain(summary, enabled=None):
    """Décide s'il faut réentraîner. Renvoie (oui/non, raison lisible)."""
    enabled = retrain_enabled() if enabled is None else enabled
    if not summary:
        return False, "pas de bilan de surveillance"
    if not summary.get("drift_detected"):
        return False, (f"pas de dérive (PSI max {summary.get('max_psi')} "
                       f"<= {summary.get('psi_threshold')})")
    reason = (f"dérive de {summary['drift_feature']} : PSI {summary['max_psi']} "
              f"> {summary['psi_threshold']}")
    if not enabled:
        return False, reason + " ; réentraînement automatique désactivé (DRIFT_RETRAIN_ENABLED)"
    return True, reason


def record_decision(conn, summary, triggered, reason):
    """Trace la décision dans model_monitoring (lue par le tableau de bord AQ-64)."""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE model_monitoring SET retrain_triggered = %s, retrain_reason = %s "
            "WHERE day = %s AND model_version = %s",
            (triggered, reason, summary["day"], summary["model_version"]))
        updated = cur.rowcount
    conn.commit()
    return updated


def choose_branch(summary, conn=None, enabled=None):
    """Pour le BranchPythonOperator : trigger_retrain ou no_retrain (décision tracée)."""
    triggered, reason = should_retrain(summary, enabled)
    print(f"Réentraînement : {'OUI' if triggered else 'non'} ({reason})")
    if conn is not None and summary:
        record_decision(conn, summary, triggered, reason)
    return RETRAIN_TASK if triggered else NO_RETRAIN_TASK
