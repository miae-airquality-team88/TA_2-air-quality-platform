"""Recette de bout en bout de la plateforme (AQ-68).

Vérifie en une commande que tout ce qui sera montré dans la vidéo et à la
soutenance fonctionne, du capteur jusqu'aux tableaux de bord :

    python -m scripts.check_platform                       # tous les profils
    python -m scripts.check_platform --profils base app api # seulement ceux-là

Chaque contrôle affiche OK ou ÉCHEC, avec un détail chiffré, et une piste de
correction en cas d'échec. Code de sortie : 0 si tout est vert, 1 sinon, ce
qui permet de l'enchaîner dans un script avant un enregistrement.

Profils (les mêmes que dans docker-compose.yml) :
    base        PostgreSQL, tables, topics Kafka, catalogue
    app         streaming : consumer actif, mesures récentes, score du modèle
    mlflow      serveur MLflow
    api         API de prédiction : /health, /model-info, /catalog
    airflow     Airflow : base et planificateur, surveillance du modèle
    dashboards  Grafana
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field

API_URL = os.getenv("CHECK_API_URL", "http://localhost:8000")
MLFLOW_URL = os.getenv("CHECK_MLFLOW_URL", "http://localhost:5000")
AIRFLOW_URL = os.getenv("CHECK_AIRFLOW_URL", "http://localhost:8080")
GRAFANA_URL = os.getenv("CHECK_GRAFANA_URL", "http://localhost:3000")

PROFILES = ["base", "app", "mlflow", "api", "airflow", "dashboards"]

EXPECTED_TABLES = [
    "measurements", "anomalies", "daily_aggregates", "quality_checks",
    "pipeline_heartbeats", "pipeline_alerts", "model_monitoring", "predictions",
    "catalog_datasets", "catalog_columns", "catalog_lineage", "catalog_quality",
]
EXPECTED_TOPICS = ["raw_data", "processed_data", "anomalies"]


class CheckFailed(Exception):
    """Échec attendu d'un contrôle : le message est affiché tel quel."""


@dataclass
class Check:
    profile: str
    name: str
    run: object                      # fonction sans argument qui renvoie le détail
    hint: str = ""


@dataclass
class Result:
    check: Check
    ok: bool
    detail: str
    seconds: float = 0.0


@dataclass
class Report:
    results: list = field(default_factory=list)

    @property
    def failed(self):
        return [r for r in self.results if not r.ok]

    @property
    def exit_code(self):
        return 1 if self.failed else 0


# --------------------------------------------------------------------------
# Outils
# --------------------------------------------------------------------------
def http_get(url, timeout=5):
    """(code HTTP, corps décodé) ; lève CheckFailed si le service ne répond pas."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, ""
    except Exception as exc:  # connexion refusée, délai dépassé…
        raise CheckFailed(f"{url} ne répond pas ({exc.__class__.__name__})") from exc


def http_json(url):
    code, body = http_get(url)
    if code != 200:
        raise CheckFailed(f"{url} répond {code}")
    return json.loads(body)


def query(sql, params=None):
    """Exécute une requête de lecture sur la base airquality."""
    from common.db import get_connection

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        conn.close()


# --------------------------------------------------------------------------
# Contrôles
# --------------------------------------------------------------------------
def check_postgres():
    version = query("SHOW server_version")[0][0]
    return f"PostgreSQL {version} joignable"


def check_tables():
    rows = query("SELECT table_name FROM information_schema.tables "
                 "WHERE table_schema = 'public'")
    present = {r[0] for r in rows}
    missing = [t for t in EXPECTED_TABLES if t not in present]
    if missing:
        raise CheckFailed("tables absentes : " + ", ".join(missing))
    return f"{len(EXPECTED_TABLES)} tables attendues présentes"


def check_kafka_topics():
    from confluent_kafka.admin import AdminClient

    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topics = AdminClient({"bootstrap.servers": servers}).list_topics(timeout=5).topics
    missing = [t for t in EXPECTED_TOPICS if t not in topics]
    if missing:
        raise CheckFailed("topics absents : " + ", ".join(missing))
    parts = ", ".join(f"{t} ({len(topics[t].partitions)} part.)" for t in EXPECTED_TOPICS)
    return parts


def check_catalog():
    datasets = query("SELECT count(*) FROM catalog_datasets")[0][0]
    lineage = query("SELECT count(*) FROM catalog_lineage")[0][0]
    if datasets < 16 or lineage < 16:
        raise CheckFailed(f"{datasets} jeux de données, {lineage} liens de lignée (16 attendus)")
    return f"{datasets} jeux de données, {lineage} liens de lignée"


def check_consumer():
    rows = query("SELECT status, extract(epoch FROM now() - last_seen), consumer_lag "
                 "FROM pipeline_heartbeats WHERE component = 'aq-streaming'")
    if not rows:
        raise CheckFailed("aucun signal d'activité du consumer")
    status, age, lag = rows[0]
    if status != "running" or age > 120:
        raise CheckFailed(f"consumer « {status} », dernier signal il y a {age:.0f} s")
    return f"actif, dernier signal il y a {age:.0f} s, retard Kafka {lag}"


def check_recent_measurements():
    count, sensors = query("SELECT count(*), count(DISTINCT sensor_id) FROM measurements "
                           "WHERE measured_at > now() - interval '5 minutes'")[0]
    if count == 0:
        raise CheckFailed("aucune mesure enregistrée dans les 5 dernières minutes")
    return f"{count} mesures en 5 min, {sensors} capteurs actifs"


def check_ml_score():
    rows = query("SELECT count(*), max(ml_model_version) FROM measurements "
                 "WHERE measured_at > now() - interval '5 minutes' "
                 "AND ml_anomaly_score IS NOT NULL")
    count, version = rows[0]
    if count == 0:
        raise CheckFailed("aucune mesure récente notée par le modèle")
    return f"{count} mesures notées, modèle version {version}"


def check_mlflow():
    code, _ = http_get(f"{MLFLOW_URL}/health")
    if code != 200:
        raise CheckFailed(f"/health répond {code}")
    return f"serveur joignable sur {MLFLOW_URL}"


def check_api_health():
    health = http_json(f"{API_URL}/health")
    if health.get("status") != "ok" or not health.get("model_loaded"):
        raise CheckFailed(f"état « {health.get('status')} », modèle chargé : "
                          f"{health.get('model_loaded')}")
    return f"état ok, modèle version {health.get('model_version')}"


def check_api_model_info():
    info = http_json(f"{API_URL}/model-info")
    f1 = (info.get("metrics") or {}).get("f1")
    if info.get("stage") != "Production":
        raise CheckFailed(f"stage « {info.get('stage')} » au lieu de Production")
    return f"{info.get('model_name')} v{info.get('version')}, F1 {f1}"


def check_api_catalog_page():
    code, body = http_get(f"{API_URL}/catalog")
    if code != 200 or not body:
        raise CheckFailed(f"/catalog répond {code}")
    return "page /catalog affichée"


def check_airflow():
    health = http_json(f"{AIRFLOW_URL}/health")
    db = health.get("metadatabase", {}).get("status")
    scheduler = health.get("scheduler", {}).get("status")
    if db != "healthy" or scheduler != "healthy":
        raise CheckFailed(f"base « {db} », planificateur « {scheduler} »")
    return "base et planificateur en bonne santé"


def check_monitoring():
    rows = query("SELECT count(*), max(day) FROM model_monitoring")
    count, last_day = rows[0]
    if count == 0:
        raise CheckFailed("aucun bilan de surveillance du modèle")
    return f"{count} bilan(s), dernier jour surveillé : {last_day}"


def check_grafana():
    health = http_json(f"{GRAFANA_URL}/api/health")
    if health.get("database") != "ok":
        raise CheckFailed(f"base interne « {health.get('database')} »")
    return f"Grafana {health.get('version', '')} joignable"


CHECKS = [
    Check("base", "PostgreSQL", check_postgres, "docker compose up -d"),
    Check("base", "Tables", check_tables, "python -m scripts.init_db"),
    Check("base", "Topics Kafka", check_kafka_topics, "python -m scripts.create_topics"),
    Check("base", "Catalogue", check_catalog, "python -m catalog.refresh"),
    Check("app", "Consumer de streaming", check_consumer, "docker start aq-streaming"),
    Check("app", "Mesures récentes", check_recent_measurements,
          "docker compose --profile app up -d (simulateur et consumer)"),
    Check("app", "Score du modèle en temps réel", check_ml_score,
          "MLflow démarré et un modèle en Production, puis docker restart aq-streaming"),
    Check("mlflow", "MLflow", check_mlflow, "docker compose --profile mlflow up -d"),
    Check("api", "API /health", check_api_health, "docker compose --profile api up -d"),
    Check("api", "API /model-info", check_api_model_info,
          "un modèle en Production dans MLflow"),
    Check("api", "Page /catalog", check_api_catalog_page, "docker compose --profile api up -d"),
    Check("airflow", "Airflow", check_airflow, "docker compose --profile airflow up -d"),
    Check("airflow", "Surveillance du modèle", check_monitoring,
          "lancer le DAG model_monitoring dans Airflow"),
    Check("dashboards", "Grafana", check_grafana,
          "docker compose --profile dashboards up -d"),
]


# --------------------------------------------------------------------------
# Exécution
# --------------------------------------------------------------------------
def run_checks(checks, profiles=None):
    report = Report()
    for check in checks:
        if profiles and check.profile not in profiles:
            continue
        started = time.perf_counter()
        try:
            ok, detail = True, check.run()
        except CheckFailed as exc:
            ok, detail = False, str(exc)
        except Exception as exc:  # erreur imprévue : on la montre sans arrêter la recette
            ok, detail = False, f"{exc.__class__.__name__} : {exc}"
        report.results.append(Result(check, ok, detail, time.perf_counter() - started))
    return report


def print_report(report, out=sys.stdout):
    current = None
    for r in report.results:
        if r.check.profile != current:
            current = r.check.profile
            print(f"\n[{current}]", file=out)
        mark = "OK    " if r.ok else "ÉCHEC "
        print(f"  {mark} {r.check.name:<30} {r.detail}", file=out)
        if not r.ok and r.check.hint:
            print(f"         -> {r.check.hint}", file=out)
    total, failed = len(report.results), len(report.failed)
    print(f"\n{total - failed}/{total} contrôles réussis.", file=out)
    if failed:
        print("Plateforme NON prête pour la démonstration.", file=out)
    else:
        print("Plateforme prête pour la démonstration.", file=out)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Recette de bout en bout (AQ-68)")
    parser.add_argument("--profils", nargs="+", choices=PROFILES, default=None,
                        help="profils à vérifier (par défaut : tous)")
    args = parser.parse_args(argv)
    try:
        import common.config  # noqa: F401  (charge le .env)
    except Exception:
        pass
    report = run_checks(CHECKS, args.profils)
    print_report(report)
    return report.exit_code


if __name__ == "__main__":
    sys.exit(main())
