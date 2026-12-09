"""Crée le compte PostgreSQL en LECTURE SEULE utilisé par Grafana (AQ-62).

Grafana exécute du SQL écrit dans ses tableaux de bord : avec un compte qui
peut tout faire, une erreur (ou un DROP TABLE) toucherait nos données. Le
compte grafana_reader ne peut que LIRE, dans les trois bases :
    airquality (nos tables), airflow (exécutions des DAGs), mlflow (Registry).

Idempotent : on peut le relancer, par exemple après la création d'une table.
Mot de passe : GRAFANA_READER_PASSWORD dans le .env.

    python -m scripts.grafana_reader
"""
import os

from psycopg2 import sql

from common.config import POSTGRES_DB
from common.db import get_connection

ROLE = "grafana_reader"
DATABASES = [POSTGRES_DB, "airflow", "mlflow"]


def ensure_role(conn, password):
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (ROLE,))
        verb = "ALTER" if cur.fetchone() else "CREATE"
        cur.execute(sql.SQL(verb + " ROLE {} LOGIN PASSWORD %s").format(sql.Identifier(ROLE)),
                    (password,))
    return verb == "CREATE"


def grant_read_only(conn, dbname):
    """Droits de lecture sur la base : tables actuelles ET futures."""
    role = sql.Identifier(ROLE)
    with conn.cursor() as cur:
        cur.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
            sql.Identifier(dbname), role))
        cur.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role))
        cur.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}").format(role))
        cur.execute(sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA public "
                            "GRANT SELECT ON TABLES TO {}").format(role))


def main():
    password = os.getenv("GRAFANA_READER_PASSWORD")
    if not password:
        raise SystemExit("GRAFANA_READER_PASSWORD manquant dans le .env")
    conn = get_connection()
    conn.autocommit = True
    try:
        created = ensure_role(conn, password)
        print(f"Compte {ROLE} {'créé' if created else 'mis à jour'}")
    finally:
        conn.close()
    for dbname in DATABASES:
        try:
            conn = get_connection(dbname=dbname)
        except Exception as exc:
            print(f"  base {dbname} : absente pour l'instant ({str(exc).splitlines()[0]})")
            continue
        conn.autocommit = True
        try:
            grant_read_only(conn, dbname)
            print(f"  base {dbname} : lecture seule accordée")
        finally:
            conn.close()


if __name__ == "__main__":
    main()
