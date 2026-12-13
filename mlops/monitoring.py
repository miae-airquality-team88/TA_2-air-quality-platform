"""Surveillance du modèle en production (AQ-55).

Chaque jour, deux questions :

1. Le modèle est-il toujours BON ?  On le fait prédire sur la journée écoulée
   et on compare avec les anomalies réellement injectées par le simulateur
   (précision, rappel, F1 « en production », pas seulement au moment du test).

2. Les données ont-elles CHANGÉ ?  Pour chaque variable, on compare sa
   distribution du jour à celle des données d'entraînement avec le PSI
   (Population Stability Index) :

       PSI = Σ (p_jour − p_entraînement) × ln(p_jour / p_entraînement)

   calculé sur 10 tranches (déciles des données d'entraînement).
       PSI < 0,10  : stable
       0,10 – 0,25 : dérive modérée, à surveiller
       PSI > 0,25  : dérive forte -> alerte (seuil DRIFT_PSI_THRESHOLD du .env)

Exemple : si l'humidité passe de 50 % en moyenne à 80 % (changement de saison),
le PSI de « humidity » dépasse nettement 0,25, même si le F1 tient encore :
c'est le signal pour réentraîner avant que la performance ne baisse.
"""
import json
import os
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import f1_score, precision_score, recall_score

import common.config  # noqa: F401  (charge le .env)
from common.config import MLFLOW_MODEL_NAME
from orchestration.training import MEASURES, WINDOW_DAYS, build_features, load_training_data

DRIFT_FEATURES = MEASURES            # pm2_5, pm10, no2, o3, temperature, humidity
PSI_BINS = 10
EPSILON = 1e-4                       # évite ln(0) quand une tranche est vide


class EmptyDayError(ValueError):
    """La journée surveillée ne contient aucune mesure (plateforme arrêtée ce jour-là)."""


def psi_threshold():
    return float(os.getenv("DRIFT_PSI_THRESHOLD", "0.25"))


def psi(reference, current, bins=PSI_BINS):
    """Population Stability Index entre deux séries de valeurs (NaN ignorés)."""
    reference = pd.to_numeric(pd.Series(reference), errors="coerce").dropna().to_numpy()
    current = pd.to_numeric(pd.Series(current), errors="coerce").dropna().to_numpy()
    if len(reference) == 0 or len(current) == 0:
        return float("nan")
    edges = np.unique(np.quantile(reference, np.linspace(0, 1, bins + 1)))
    if len(edges) < 2:                         # variable constante
        return 0.0 if np.allclose(current, edges[0]) else float("inf")
    edges[0], edges[-1] = -np.inf, np.inf      # les valeurs hors plage vont aux extrémités
    expected = np.histogram(reference, edges)[0] / len(reference)
    actual = np.histogram(current, edges)[0] / len(current)
    expected = np.clip(expected, EPSILON, None)
    actual = np.clip(actual, EPSILON, None)
    return round(float(np.sum((actual - expected) * np.log(actual / expected))), 4)


def drift_report(reference_df, current_df, features=DRIFT_FEATURES):
    """PSI de chaque variable : {variable: psi}."""
    return {f: psi(reference_df.get(f, []), current_df.get(f, [])) for f in features}


def evaluate_on_day(model, day_df):
    """Performance réelle du modèle sur une journée (mesures étiquetées du simulateur)."""
    labeled = day_df[day_df["source"] == "simulator"] if "source" in day_df else day_df
    X_all, _ = build_features(day_df)
    predicted_all = model.predict(X_all)
    result = {"rows_scored": int(len(day_df)),
              "predicted_rate": round(float(np.mean(predicted_all)), 4) if len(day_df) else None,
              "labeled_rows": int(len(labeled)),
              "anomaly_rate": None, "precision": None, "recall": None, "f1": None}
    if len(labeled):
        X, y = build_features(labeled)
        predicted = model.predict(X)
        result.update(
            anomaly_rate=round(float(y.mean()), 4),
            precision=round(float(precision_score(y, predicted, zero_division=0)), 4),
            recall=round(float(recall_score(y, predicted, zero_division=0)), 4),
            f1=round(float(f1_score(y, predicted, zero_division=0)), 4),
        )
    return result


def reference_files(extracts_dir, day, training_files=None, window_days=WINDOW_DAYS):
    """Fichiers de référence : ceux de l'entraînement (lignée AQ-50) s'ils sont présents,
    sinon les `window_days` jours qui précèdent la journée surveillée."""
    extracts_dir = Path(extracts_dir)
    if training_files:
        files = [extracts_dir / name for name in training_files if (extracts_dir / name).exists()]
        if files:
            return files
    days = [day - timedelta(days=i) for i in range(window_days, 0, -1)]
    return [p for p in (extracts_dir / f"measurements_{d}.csv" for d in days) if p.exists()]


def training_files_of_run(run_id):
    """Noms des fichiers d'entraînement notés par la lignée (AQ-50), ou []."""
    import mlflow
    from mlflow import MlflowClient

    if not run_id:
        return []
    try:
        # On vérifie d'abord que l'artefact existe : sinon MLflow réessaie longuement
        names = [a.path for a in MlflowClient().list_artifacts(run_id, "lineage")]
        if "lineage/training_data.json" not in names:
            return []                  # run sans lignée (ex. une expérimentation)
        path = mlflow.artifacts.download_artifacts(
            run_id=run_id, artifact_path="lineage/training_data.json")
        return json.loads(Path(path).read_text(encoding="utf-8")).get("files", [])
    except Exception as exc:
        print(f"Lignée illisible ({exc}) : référence = jours précédents")
        return []


def monitor_day(day, extracts_dir, production_model):
    """Évalue le modèle en production sur `day` et mesure la dérive. Renvoie le bilan."""
    if isinstance(day, str):
        day = date.fromisoformat(day)
    day_file = Path(extracts_dir) / f"measurements_{day}.csv"
    if not day_file.exists():
        raise FileNotFoundError(f"Extraction absente : {day_file}")
    day_df = pd.read_csv(day_file)
    if day_df.empty:
        # Rien à évaluer ni à comparer : sans ce contrôle, model.predict lève une
        # ValueError de scikit-learn (0 ligne) et la tâche échoue au lieu d'être sautée.
        raise EmptyDayError(f"Aucune mesure le {day} ({day_file.name} est vide)")
    ref_files = reference_files(extracts_dir, day,
                                training_files_of_run(production_model.info.get("run_id")))
    if not ref_files:
        raise FileNotFoundError("Aucune donnée de référence pour mesurer la dérive")
    reference_df = load_training_data(ref_files)

    psis = drift_report(reference_df, day_df)
    valid = {f: v for f, v in psis.items() if not np.isnan(v)}
    drift_feature = max(valid, key=valid.get) if valid else None
    max_psi = valid.get(drift_feature) if drift_feature else None
    threshold = psi_threshold()
    return {
        "day": day.isoformat(),
        "model_name": production_model.model_name,
        "model_version": production_model.version,
        **evaluate_on_day(production_model.model, day_df),
        "psi": psis,
        "max_psi": max_psi,
        "drift_feature": drift_feature,
        "psi_threshold": threshold,
        "drift_detected": bool(max_psi is not None and max_psi > threshold),
        "reference_files": [p.name for p in ref_files],
    }


def save_monitoring(conn, summary):
    """Enregistre le bilan (idempotent : relancer une journée remplace sa ligne)."""
    columns = ["day", "model_name", "model_version", "rows_scored", "labeled_rows",
               "anomaly_rate", "predicted_rate", "precision", "recall", "f1",
               "max_psi", "drift_feature", "psi_threshold", "drift_detected"]
    values = [summary[c] for c in columns]
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns[3:])
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO model_monitoring ({', '.join(columns)}) "
            f"VALUES ({', '.join(['%s'] * len(columns))}) "
            f"ON CONFLICT (day, model_version) DO UPDATE SET {updates}, "
            "computed_at = clock_timestamp()", values)
        for feature, value in summary["psi"].items():
            if np.isnan(value):
                continue
            cur.execute(
                "INSERT INTO model_drift (day, model_version, feature, psi) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (day, model_version, feature) "
                "DO UPDATE SET psi = EXCLUDED.psi",
                (summary["day"], summary["model_version"], feature, value))
    conn.commit()


def drift_alert(summary, context=None):
    """Alerte (format AQ-38) si la dérive dépasse le seuil, sinon None."""
    if not summary.get("drift_detected"):
        return None
    context = context or {}
    return {
        "source": "model_monitoring",
        "severity": "warning",
        "title": f"Dérive des données : {summary['drift_feature']} "
                 f"(PSI {summary['max_psi']} > {summary['psi_threshold']})",
        "message": (f"Journée {summary['day']}, modèle {MLFLOW_MODEL_NAME} "
                    f"v{summary['model_version']} : F1 réel {summary['f1']}, "
                    f"PSI par variable {summary['psi']}"),
        "dag_id": context.get("dag_id"), "task_id": context.get("task_id"),
        "run_id": context.get("run_id"), "day": summary["day"],
    }
