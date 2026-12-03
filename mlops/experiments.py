"""Expérimentations : comparer plusieurs familles de modèles (AQ-48).

Tâche 1 de la Phase 3 : « expérimenter avec différents modèles (régression,
forêts aléatoires) ». On compare, sur EXACTEMENT les mêmes données :
    - régression logistique (logreg),
    - forêt aléatoire (random_forest),
    - XGBoost (xgboost),
avec deux réglages chacune. Chaque essai = un run dans l'expérience MLflow
« air_quality_anomaly », comparables dans l'interface (bouton « Compare »).

Utilisation (serveur MLflow démarré) :
    python -m mlops.experiments                    # dernière journée extraite
    python -m mlops.experiments --day 2026-11-25   # fenêtre de 7 jours finissant le 25
"""
import argparse
import re
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

from common.config import EXTRACTS_DIR, ROOT_DIR
from mlops import tracking

# (famille, réglage) : 3 familles x 2 réglages = 6 runs
GRID = [
    ("logreg", {"C": 0.1}),
    ("logreg", {"C": 1.0}),
    ("random_forest", {"n_estimators": 100, "max_depth": None}),
    ("random_forest", {"n_estimators": 300, "max_depth": 12}),
    ("xgboost", {"n_estimators": 200, "max_depth": 4, "learning_rate": 0.1}),
    ("xgboost", {"n_estimators": 400, "max_depth": 6, "learning_rate": 0.05}),
]
DEFAULT_OUTPUT = ROOT_DIR / "docs" / "metrics" / "comparaison-modeles.csv"
COLUMNS = ["rang", "famille", "reglage", "f1", "precision", "recall", "roc_auc", "accuracy"]


def latest_extract_day(extracts_dir):
    """Journée la plus récente parmi les fichiers measurements_AAAA-MM-JJ.csv."""
    days = [re.search(r"(\d{4}-\d{2}-\d{2})", p.name) for p in Path(extracts_dir).glob(
        "measurements_*.csv")]
    days = sorted(date.fromisoformat(m.group(1)) for m in days if m)
    if not days:
        raise SystemExit(f"Aucune extraction dans {extracts_dir} : lancez d'abord le DAG.")
    return days[-1]


def run_experiments(day, extracts_dir=EXTRACTS_DIR, grid=GRID, log_models=True):
    """Lance tous les essais. Renvoie un DataFrame trié par F1 décroissant."""
    X, y, df, files = tracking.prepare_dataset(extracts_dir, day)
    campaign = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    rows = []
    for number, (family, params) in enumerate(grid, start=1):
        result = tracking.train_and_log(
            family, params, X, y, run_name=f"{family}-{number}",
            tags={"source": "experiment", "campaign": campaign,
                  "data_window_end": day.isoformat()},
            log_model=log_models)
        rows.append({"famille": family, "reglage": params, "run_id": result["run_id"],
                     **result["metrics"]})
        print(f"{family:<14} {str(params):<55} F1 = {result['metrics']['f1']:.3f}")
    results = pd.DataFrame(rows).sort_values(["f1", "recall"], ascending=False)
    results.insert(0, "rang", range(1, len(results) + 1))
    results.attrs.update(day=day.isoformat(), files=[Path(f).name for f in files])
    return results


def to_markdown(results):
    """Tableau Markdown des résultats (pour le dépôt et le rapport)."""
    lines = [f"# Comparaison des modèles ({results.attrs.get('day', '')})", "",
             "Fenêtre de données : " + ", ".join(results.attrs.get("files", [])), "",
             "| " + " | ".join(COLUMNS) + " |", "|" + "---|" * len(COLUMNS)]
    for _, row in results.iterrows():
        lines.append("| " + " | ".join(str(row[c]) for c in COLUMNS) + " |")
    best = results.iloc[0]
    lines += ["", f"Meilleur essai : **{best['famille']}** {best['reglage']} "
              f"(F1 {best['f1']}, rappel {best['recall']}), run MLflow `{best['run_id']}`.", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="Compare plusieurs familles de modèles")
    parser.add_argument("--day", type=date.fromisoformat,
                        help="Dernier jour de la fenêtre (défaut : dernière extraction)")
    parser.add_argument("--extracts-dir", type=Path, default=EXTRACTS_DIR)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    tracking.setup()
    day = args.day or latest_extract_day(args.extracts_dir)
    results = run_experiments(day, args.extracts_dir)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    results.to_csv(args.output, index=False)
    args.output.with_suffix(".md").write_text(to_markdown(results), encoding="utf-8")
    best = results.iloc[0]
    print(f"\nMeilleur : {best['famille']} {best['reglage']} (F1 {best['f1']:.3f}, "
          f"rappel {best['recall']:.3f}) -> tableaux : {args.output} (+ .md)")


if __name__ == "__main__":
    main()
