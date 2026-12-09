"""Génère la fiche descriptive du modèle en production : docs/model_card.md (AQ-40, AQ-56).

Depuis la Phase 3, la source de vérité est le **MLflow Model Registry** : la
fiche décrit la version qui porte le stage « Production » (alias `production`),
avec les paramètres, métriques, lignée des données et importance des variables
enregistrés dans son run MLflow. Si la base est joignable, elle ajoute aussi la
performance réelle mesurée chaque jour par le DAG model_monitoring (AQ-55).

On la régénère après chaque déploiement : les chiffres ne sont jamais recopiés à la main.

Usage (serveur MLflow démarré) :
    python -m scripts.model_card
"""
import argparse
import json
from pathlib import Path

import mlflow
from mlflow import MlflowClient

from common.config import MLFLOW_MODEL_NAME, MLFLOW_TRACKING_URI, ROOT_DIR

OUTPUT = ROOT_DIR / "docs" / "model_card.md"
FAMILY_LABELS = {
    "random_forest": "Forêt aléatoire (`RandomForestClassifier`, scikit-learn)",
    "logreg": "Régression logistique (`LogisticRegression`, scikit-learn)",
    "xgboost": "XGBoost (`XGBClassifier`)",
}

TEMPLATE = """# Fiche descriptive du modèle (model card)

> Générée automatiquement par `python -m scripts.model_card` à partir du **MLflow Model Registry**.
> Ne pas modifier les chiffres à la main : relancer le script après chaque déploiement.

## 1. Objectif
Détecter automatiquement les **mesures anormales** des capteurs de qualité de l'air
(classification binaire « anomalie / normal », supervisée). Le modèle complète les règles métier
du streaming : il est réentraîné chaque jour par le DAG `air_quality_daily`, contrôlé (AQ-47),
puis promu en Production seulement s'il est meilleur que la version actuelle (AQ-49).

## 2. Version en production
| Élément | Valeur |
|---|---|
| Modèle du Registry | `{model_name}` |
| Version | **{version}** (stage « Production », alias `production`) |
| Déployée le | {deployed_at} |
| Raison du déploiement | {deploy_reason} |
| Algorithme | {family} |
| Hyperparamètres | {hyperparameters} |
| Run MLflow | `{run_id}` |
| Origine | {origin} |

## 3. Données d'entraînement (lignée, AQ-50)
| Élément | Valeur |
|---|---|
| Fichiers utilisés | {training_files} |
| Période | {period} |
| Empreinte du jeu de données | `{digest}` |
| Mesures d'entraînement / de test | {train_rows} / {test_rows} (découpage 75 % / 25 %, stratifié) |
| Taux d'anomalies | {anomaly_rate} |
| Contrôles qualité des journées | {data_quality} |
| Étiquette | `injected_anomaly` non vide : anomalie injectée par le simulateur (vérité terrain) |

**Variables les plus utiles** : {top_features}

## 4. Performances au test (données jamais vues à l'entraînement)
| Métrique | Valeur | Lecture |
|---|---|---|
| **F1** (métrique de décision) | **{f1}** | équilibre entre précision et rappel |
| Précision | {precision} | part des alertes du modèle qui sont de vraies anomalies |
| Rappel | {recall} | part des vraies anomalies retrouvées par le modèle |
| Exactitude | {accuracy} | peu informative : les anomalies sont rares |
| ROC AUC | {roc_auc} | 1 = classement parfait, 0,5 = hasard |

## 5. Performance en production (DAG `model_monitoring`, AQ-55)
{monitoring}

## 6. Historique des versions
| Version | Stage | F1 | Décision | Raison |
|---|---|---|---|---|
{history}

## 7. Choix du modèle
Comparaison de trois familles sur les mêmes données (AQ-48) :
`docs/metrics/comparaison-modeles.md`.

## 8. Limites connues
- **Capteur bloqué peu détecté** : le modèle examine chaque mesure seule, sans la comparer à la
  précédente ; une mesure « bloquée » ressemble à une mesure normale. La règle métier
  `capteur_bloque` du streaming reste nécessaire.
- **Données simulées** : les étiquettes viennent du simulateur. Les performances sur des
  anomalies réelles (OpenAQ) ne sont pas mesurées, faute d'étiquettes.
- **Valeurs absentes** : remplacées par -1 avec un indicateur ; le modèle s'appuie fortement sur
  ces indicateurs, déjà couverts par la validation.
"""


def _artifact_json(client, run_id, path):
    """Contenu d'un artefact JSON du run, ou None s'il n'existe pas."""
    folder = path.rsplit("/", 1)[0]
    if path not in [a.path for a in client.list_artifacts(run_id, folder)]:
        return None
    local = mlflow.artifacts.download_artifacts(run_id=run_id, artifact_path=path)
    return json.loads(Path(local).read_text(encoding="utf-8"))


def _monitoring_table(conn, version):
    """Les 7 derniers jours de surveillance de cette version (Markdown)."""
    if conn is None:
        return "_Base de données non jointe : section non générée._"
    with conn.cursor() as cur:
        cur.execute("""SELECT day, f1, precision, recall, max_psi, drift_feature, drift_detected
                       FROM model_monitoring WHERE model_version = %s
                       ORDER BY day DESC LIMIT 7""", (version,))
        rows = cur.fetchall()
    if not rows:
        return "_Pas encore de surveillance pour cette version._"
    lines = ["| Jour | F1 réel | Précision | Rappel | PSI max | Dérive |",
             "|---|---|---|---|---|---|"]
    for day, f1, precision, recall, max_psi, feature, drift in rows:
        lines.append(f"| {day} | {f1} | {precision} | {recall} | {max_psi} ({feature}) | "
                     f"{'oui' if drift else 'non'} |")
    return "\n".join(lines)


def build_card(model_name=MLFLOW_MODEL_NAME, conn=None):
    """Construit le texte de la fiche à partir du Registry MLflow."""
    from mlops import registry

    production = registry.get_production(model_name)
    if production is None:
        raise SystemExit(f"Aucune version de {model_name} en Production dans le Registry.")
    client = MlflowClient()
    version = client.get_model_version(model_name, production["version"])
    run = client.get_run(production["run_id"])
    params, tags = run.data.params, run.data.tags

    lineage = _artifact_json(client, run.info.run_id, "lineage/training_data.json") or {}
    importances = _artifact_json(client, run.info.run_id,
                                 "evaluation/feature_importances.json") or {}
    files = lineage.get("files", [])
    hyper = {k.removeprefix("model_"): v for k, v in params.items()
             if k.startswith("model_") and k != "model_family"}
    history = "\n".join(
        f"| {r['version']} | {r['stage']} | {r['f1'] or '-'} | {r['decision'] or '-'} | "
        f"{r['reason'] or '-'} |" for r in registry.list_versions(model_name))
    origin = (f"DAG `{tags['airflow_dag_id']}`, run `{tags.get('airflow_run_id')}`"
              if tags.get("airflow_dag_id") else f"source `{tags.get('source', '-')}`")

    return TEMPLATE.format(
        model_name=model_name,
        version=production["version"],
        deployed_at=version.tags.get("deployed_at", "-"),
        deploy_reason=version.tags.get("deploy_reason", "-"),
        family=FAMILY_LABELS.get(params.get("model_family"), params.get("model_family", "-")),
        hyperparameters=", ".join(f"`{k}={v}`" for k, v in hyper.items()) or "-",
        run_id=run.info.run_id,
        origin=origin,
        training_files=", ".join(f"`{f}`" for f in files) or "non enregistrés pour ce run",
        period=(f"du {lineage['period_start']} au {lineage['period_end']}"
                if lineage.get("period_start") else "-"),
        digest=tags.get("data_digest", "-"),
        train_rows=params.get("train_rows", "-"),
        test_rows=params.get("test_rows", "-"),
        anomaly_rate=(f"{float(params['data_anomaly_rate']):.1%}"
                      if "data_anomaly_rate" in params else "-"),
        data_quality=tags.get("data_quality", "-"),
        top_features=", ".join(f"`{name}` ({value})" for name, value in
                               list(importances.items())[:5]) or "-",
        monitoring=_monitoring_table(conn, production["version"]),
        history=history,
        **{k: production.get(k, "-") for k in ["f1", "precision", "recall", "accuracy",
                                                 "roc_auc"]},
    )


def main():
    parser = argparse.ArgumentParser(description="Générer la fiche du modèle en production")
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args()
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    conn = None
    try:
        from common.db import get_connection
        conn = get_connection()
    except Exception as exc:
        print(f"Base non jointe ({exc}) : section « performance en production » omise")
    try:
        card = build_card(conn=conn)
    finally:
        if conn is not None:
            conn.close()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(card, encoding="utf-8")
    print(f"Fiche écrite dans {args.output}")


if __name__ == "__main__":
    main()
