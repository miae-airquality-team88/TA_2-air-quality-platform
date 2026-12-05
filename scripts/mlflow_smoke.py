"""Vérifie que le serveur MLflow répond et enregistre un run de test (AQ-46).

Depuis Windows :          python -m scripts.mlflow_smoke
Depuis le conteneur Airflow :
    docker exec aq-airflow python /opt/airflow/project/scripts/mlflow_smoke.py

Le run apparaît dans l'interface (http://localhost:5000), expérience « smoke-tests ».
"""
import argparse
import platform
import socket
from datetime import datetime, timezone

import mlflow

from common.config import MLFLOW_TRACKING_URI

SMOKE_EXPERIMENT = "smoke-tests"


def smoke_run(tracking_uri=MLFLOW_TRACKING_URI, experiment=SMOKE_EXPERIMENT):
    """Crée un run minimal (paramètre, métrique, petit artefact). Renvoie son identifiant."""
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(experiment)
    origin = f"{platform.system()}-{socket.gethostname()}"
    with mlflow.start_run(run_name=f"smoke-{origin}") as run:
        mlflow.log_param("origine", origin)
        mlflow.log_metric("ok", 1.0)
        mlflow.log_dict({"date": datetime.now(timezone.utc).isoformat(), "origine": origin},
                        "smoke/info.json")
    return run.info.run_id


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tracking-uri", default=MLFLOW_TRACKING_URI)
    args = parser.parse_args()
    run_id = smoke_run(args.tracking_uri)
    print(f"Run de test enregistré sur {args.tracking_uri} : {run_id}")


if __name__ == "__main__":
    main()
