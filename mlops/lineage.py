"""Lignée et contrôles qualité des données d'entraînement dans MLflow (AQ-50)."""

import json
import re
from datetime import date
from hashlib import blake2b
from pathlib import Path

from pandas.util import hash_pandas_object

import mlflow

DAY_IN_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})")


def days_from_files(files):
    """Déduit les journées des noms des extractions measurements_AAAA-MM-JJ.csv."""
    days = set()
    for file in files:
        match = DAY_IN_NAME.search(Path(file).name)
        if match:
            days.add(date.fromisoformat(match.group(1)))
    return sorted(days)


def dataset_summary(df, files, label_column="injected_anomaly"):
    """Résume le jeu d'entraînement sans y recopier les mesures."""
    files = [Path(file).name for file in files]
    days = [day.isoformat() for day in days_from_files(files)]
    anomaly_rate = float(df[label_column].notna().mean()) if len(df) else 0.0
    return {
        "period_start": days[0] if days else None,
        "period_end": days[-1] if days else None,
        "days": days,
        "files": files,
        "rows": len(df),
        "anomaly_rate": round(anomaly_rate, 4),
    }


def _dataset_digest(df):
    """Hache le schéma et toutes les lignes, sans l'index technique de pandas."""
    schema = [(str(name), str(dtype)) for name, dtype in df.dtypes.items()]
    digest = blake2b(digest_size=16)  # MLflow accepte au plus 36 caractères hexadécimaux.
    digest.update(json.dumps(schema, ensure_ascii=False).encode("utf-8"))
    row_hashes = hash_pandas_object(df, index=False).to_numpy(dtype="<u8")
    digest.update(row_hashes.tobytes())
    return digest.hexdigest()


def load_quality_checks(conn, days):
    """Lit le dernier résultat de chaque contrôle pour les journées demandées."""
    dates = [day if isinstance(day, date) else date.fromisoformat(day) for day in days]
    if not dates:
        return []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (day, check_name)
                   day, check_name, value, threshold, passed, detail
            FROM quality_checks
            WHERE day = ANY(%s)
            ORDER BY day, check_name, checked_at DESC, id DESC
            """,
            (dates,),
        )
        rows = cur.fetchall()
    return [
        {
            "day": day.isoformat(), "check": check, "value": value,
            "threshold": threshold, "passed": passed, "detail": detail,
        }
        for day, check, value, threshold, passed, detail in rows
    ]


def _quality_status(checks, days):
    if not checks:
        return "non contrôlée"
    failures = sum(not check["passed"] for check in checks)
    if failures:
        return f"{failures} contrôle(s) en échec"
    if set(days) - {check["day"] for check in checks}:
        return "contrôles incomplets"
    return "ok"


def log_training_data(df, files, quality_checks=None, name="extracts"):
    """Enregistre le jeu de données et ses contrôles dans le run MLflow actif."""
    if mlflow.active_run() is None:
        raise RuntimeError("Ouvrir un run MLflow avant de journaliser les données.")

    files = list(files)
    summary = dataset_summary(df, files)
    checks = list(quality_checks) if quality_checks is not None else []
    status = _quality_status(checks, summary["days"])
    digest = _dataset_digest(df)
    dataset = mlflow.data.from_pandas(
        df,
        source=str(Path(files[0]).parent) if files else None,
        name=f"{name}_{summary['period_start']}_{summary['period_end']}",
        digest=digest,
    )
    summary["digest"] = digest
    mlflow.log_input(dataset, context="training")
    mlflow.log_params({
        "data_period_start": summary["period_start"],
        "data_period_end": summary["period_end"],
        "data_rows": summary["rows"],
        "data_files": len(summary["files"]),
        "data_anomaly_rate": summary["anomaly_rate"],
    })
    mlflow.log_dict(summary, "lineage/training_data.json")
    mlflow.log_dict(checks, "lineage/quality_checks.json")
    mlflow.set_tags({"data_digest": digest, "data_quality": status})
    return summary
