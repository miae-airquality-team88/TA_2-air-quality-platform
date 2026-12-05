"""MLflow Model Registry : versions et transitions Staging -> Production (AQ-49).

Le Registry remplace le dossier models/production/ de la Phase 2 (AQ-28).
Cycle de vie d'un modèle candidat :

    run MLflow ──register_candidate()──► version N en « Staging »
                                              │
                    meilleur que la production ? (is_better, AQ-28)
                      │ oui                                 │ non
              promote() : « Production »            reject() : « Archived »
              (l'ancienne version passe en « Archived »)

Le sujet demande des TRANSITIONS DE STAGE. Depuis MLflow 2.9, les stages sont
dépréciés au profit des ALIAS : on fait donc les deux. La version en
production porte le stage « Production » ET l'alias « production ».
Les avertissements de dépréciation sont masqués volontairement (voir _quiet).

En ligne de commande (serveur MLflow démarré) :
    python -m mlops.registry                       # liste des versions et de leur stage
    python -m mlops.registry --promote-run <id>    # enregistre un run, promeut s'il est meilleur
"""
import time
import warnings
from contextlib import contextmanager
from datetime import datetime, timezone

import mlflow
from mlflow import MlflowClient

from common.config import MLFLOW_MODEL_NAME
from orchestration.deploy import DEPLOY_TASK, PRIMARY_METRIC, SKIP_TASK, is_better

PRODUCTION_ALIAS = "production"
METRIC_TAGS = ("f1", "precision", "recall", "roc_auc")


@contextmanager
def _quiet():
    """Masque les FutureWarning des stages (fonctionnalité dépréciée mais demandée)."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        yield


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _wait_ready(client, name, version, timeout=60):
    """Attend que MLflow ait fini de copier le modèle (statut READY)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if client.get_model_version(name, version).status == "READY":
            return
        time.sleep(1)
    raise TimeoutError(f"Version {version} de {name} pas prête après {timeout} s")


def register_candidate(run_id, metrics=None, model_name=MLFLOW_MODEL_NAME, artifact="model"):
    """Crée une nouvelle version à partir du modèle du run et la passe en Staging.

    Renvoie le numéro de version (texte, ex. "3").
    """
    client = MlflowClient()
    model_version = mlflow.register_model(f"runs:/{run_id}/{artifact}", model_name)
    version = model_version.version
    _wait_ready(client, model_name, version)
    with _quiet():
        client.transition_model_version_stage(model_name, version, "Staging")
    client.set_model_version_tag(model_name, version, "registered_at", _now())
    for key in METRIC_TAGS:
        if metrics and key in metrics:
            client.set_model_version_tag(model_name, version, key, str(metrics[key]))
    print(f"Version {version} de {model_name} enregistrée en Staging")
    return str(version)


def get_production(model_name=MLFLOW_MODEL_NAME):
    """Version en production et ses métriques, ou None s'il n'y en a pas encore."""
    client = MlflowClient()
    with _quiet():
        try:
            versions = client.search_model_versions(f"name = '{model_name}'")
        except mlflow.exceptions.MlflowException:
            return None
    production = [v for v in versions if v.current_stage == "Production"]
    if not production:
        return None
    current = max(production, key=lambda v: int(v.version))
    metrics = client.get_run(current.run_id).data.metrics
    return {"version": str(current.version), "run_id": current.run_id, **metrics}


def choose_branch(candidate_metrics, model_name=MLFLOW_MODEL_NAME):
    """Pour le BranchPythonOperator : même règle qu'en Phase 2, production lue dans le Registry."""
    better, reason = is_better(candidate_metrics, get_production(model_name))
    print(f"Décision : {reason}")
    return DEPLOY_TASK if better else SKIP_TASK


def promote(version, reason="", model_name=MLFLOW_MODEL_NAME):
    """Passe la version en Production ; l'ancienne version de production est archivée."""
    client = MlflowClient()
    previous = get_production(model_name)
    with _quiet():
        client.transition_model_version_stage(model_name, version, "Production",
                                              archive_existing_versions=True)
    client.set_registered_model_alias(model_name, PRODUCTION_ALIAS, version)
    client.set_model_version_tag(model_name, version, "deployed_at", _now())
    client.set_model_version_tag(model_name, version, "decision", "deployed")
    if reason:
        client.set_model_version_tag(model_name, version, "deploy_reason", reason)
    old = previous["version"] if previous else None
    print(f"Version {version} en Production (précédente : {old or 'aucune'})")
    return {"version": str(version), "previous_version": old}


def reject(version, reason="", model_name=MLFLOW_MODEL_NAME):
    """Candidat moins bon que la production : version archivée, raison notée."""
    client = MlflowClient()
    with _quiet():
        client.transition_model_version_stage(model_name, version, "Archived")
    client.set_model_version_tag(model_name, version, "decision", "kept_current")
    if reason:
        client.set_model_version_tag(model_name, version, "deploy_reason", reason)
    print(f"Version {version} archivée : {reason or 'production conservée'}")
    return {"version": str(version)}


def decision_reason(candidate_metrics, model_name=MLFLOW_MODEL_NAME):
    """Phrase expliquant la décision (pour les tags), ex. « f1 0.86 > 0.80 (production) »."""
    return is_better(candidate_metrics, get_production(model_name))[1]


def production_model_uri(model_name=MLFLOW_MODEL_NAME):
    """URI à charger par l'API (Sprint 6) : models:/<nom>@production."""
    return f"models:/{model_name}@{PRODUCTION_ALIAS}"


def list_versions(model_name=MLFLOW_MODEL_NAME):
    """Toutes les versions du modèle, de la plus récente à la plus ancienne."""
    client = MlflowClient()
    with _quiet():
        try:
            versions = client.search_model_versions(f"name = '{model_name}'")
        except mlflow.exceptions.MlflowException:
            return []
    rows = []
    for v in sorted(versions, key=lambda v: int(v.version), reverse=True):
        rows.append({"version": str(v.version), "stage": v.current_stage,
                     "f1": v.tags.get("f1", ""), "decision": v.tags.get("decision", ""),
                     "reason": v.tags.get("deploy_reason", ""), "run_id": v.run_id})
    return rows


def main():
    """Petit outil en ligne de commande pour voir et piloter le Registry."""
    import argparse

    from common.config import MLFLOW_TRACKING_URI

    parser = argparse.ArgumentParser(description="MLflow Model Registry du projet (AQ-49)")
    parser.add_argument("--promote-run", metavar="RUN_ID",
                        help="enregistre le modèle de ce run puis le met en Production "
                             "s'il est meilleur que la version actuelle")
    args = parser.parse_args()
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    if args.promote_run:
        metrics = MlflowClient().get_run(args.promote_run).data.metrics
        version = register_candidate(args.promote_run, metrics)
        reason = decision_reason(metrics)
        if choose_branch(metrics) == DEPLOY_TASK:
            promote(version, reason)
        else:
            reject(version, reason)

    print(f"\nModèle {MLFLOW_MODEL_NAME} :")
    for row in list_versions():
        print(f"  v{row['version']:<3} {row['stage']:<11} f1={row['f1']:<7} "
              f"{row['decision']:<13} {row['reason']}")


if __name__ == "__main__":
    main()


__all__ = ["register_candidate", "get_production", "choose_branch", "promote", "reject",
           "decision_reason", "production_model_uri", "list_versions", "PRIMARY_METRIC"]
