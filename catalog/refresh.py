"""Ingestion automatique des métadonnées dans le catalogue (AQ-61).

Deux sources d'information :
  - catalog/metadata.yml : ce qu'un humain doit décrire (rôle, responsable, lignée) ;
  - PostgreSQL lui-même  : tout ce qui se mesure (colonnes et types dans
    information_schema, nombre de lignes, fraîcheur, complétude).

Le DAG catalog_refresh appelle refresh_catalog() chaque jour : le catalogue
reste à jour sans que personne ne le remplisse à la main.

    python -m catalog.refresh        # rafraîchir à la main (PostgreSQL démarré)
"""
from datetime import date, datetime, timezone
from pathlib import Path

import yaml
from psycopg2 import sql

from common.db import get_connection
from scripts.init_db import existing_tables

METADATA_FILE = Path(__file__).with_name("metadata.yml")
STALE_RATIO = 0.75        # au-delà de 75 % de max_age_hours : « a_surveiller »


def load_metadata(path=METADATA_FILE):
    """Lit et vérifie le fichier de description (noms uniques, lignée cohérente)."""
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("metadata.yml doit contenir une description de catalogue")
    datasets, lineage = data.get("datasets", []), data.get("lineage", [])
    names = {d["name"] for d in datasets}
    if len(names) != len(datasets):
        raise ValueError("Nom de jeu de données en double dans metadata.yml")
    pairs = {(edge["source"], edge["target"]) for edge in lineage}
    if len(pairs) != len(lineage):
        raise ValueError("Lien de lignée en double dans metadata.yml")
    for edge in lineage:
        for end in ("source", "target"):
            if edge[end] not in names:
                raise ValueError(f"Lignée : « {edge[end]} » n'est pas décrit dans datasets")
    return datasets, lineage


def table_columns(conn, table):
    """Colonnes d'une table, dans l'ordre, lues dans information_schema."""
    with conn.cursor() as cur:
        cur.execute("""SELECT column_name, data_type, is_nullable = 'YES', ordinal_position
                       FROM information_schema.columns
                       WHERE table_schema = 'public' AND table_name = %s
                       ORDER BY ordinal_position""", (table,))
        return cur.fetchall()


def table_profile(conn, dataset):
    """Nombre de lignes, donnée la plus récente et complétude d'une table."""
    table = sql.Identifier("public", dataset["name"])
    time_column = dataset.get("time_column")
    required = dataset.get("required_columns") or []
    parts = [sql.SQL("count(*)")]
    parts.append(sql.SQL("max({})").format(sql.Identifier(time_column)) if time_column
                 else sql.SQL("NULL"))
    if required:
        complete = sql.SQL(" AND ").join(
            sql.SQL("{} IS NOT NULL").format(sql.Identifier(c)) for c in required)
        parts.append(sql.SQL("avg(CASE WHEN {} THEN 1.0 ELSE 0.0 END)").format(complete))
    else:
        parts.append(sql.SQL("NULL"))
    query = sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(parts), table)
    with conn.cursor() as cur:
        cur.execute(query)
        rows, last, completeness = cur.fetchone()
    if isinstance(last, date) and not isinstance(last, datetime):   # colonne de type DATE
        last = datetime(last.year, last.month, last.day, tzinfo=timezone.utc)
    if isinstance(last, datetime) and last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return {"row_count": rows, "last_updated_at": last,
            "completeness": round(float(completeness), 4) if completeness is not None else None}


def quality_status(row_count, freshness_hours, max_age_hours):
    """ok | a_surveiller | en_retard | vide."""
    if not row_count:
        return "vide"
    if max_age_hours is None or freshness_hours is None:
        return "ok"
    if freshness_hours > max_age_hours:
        return "en_retard"
    if freshness_hours > STALE_RATIO * max_age_hours:
        return "a_surveiller"
    return "ok"


def refresh_catalog(conn, metadata_path=METADATA_FILE, now=None):
    """Met tout le catalogue à jour. Renvoie un petit bilan."""
    now = now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
    datasets, lineage = load_metadata(metadata_path)
    summary = {"datasets": 0, "tables_profiled": 0, "columns": 0, "lineage": len(lineage)}
    with conn, conn.cursor() as cur:
        # Sérialise aussi les rafraîchissements lancés hors Airflow.
        cur.execute("LOCK TABLE public.catalog_datasets IN SHARE ROW EXCLUSIVE MODE")
        tables = set(existing_tables(conn))
        for d in datasets:
            profile = {"row_count": None, "last_updated_at": None, "completeness": None}
            is_table = d["kind"] == "table" and d["name"] in tables
            if is_table:
                profile = table_profile(conn, d)
            cur.execute(
                """INSERT INTO public.catalog_datasets (name, kind, description, owner, location,
                                                        row_count, last_updated_at, refreshed_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (name) DO UPDATE SET kind = EXCLUDED.kind,
                       description = EXCLUDED.description, owner = EXCLUDED.owner,
                       location = EXCLUDED.location, row_count = EXCLUDED.row_count,
                       last_updated_at = EXCLUDED.last_updated_at,
                       refreshed_at = EXCLUDED.refreshed_at""",
                (d["name"], d["kind"], d["description"], d.get("owner"),
                 d.get("location") or (f"PostgreSQL, table {d['name']}" if is_table else None),
                 profile["row_count"], profile["last_updated_at"], now))
            summary["datasets"] += 1
            cur.execute("DELETE FROM public.catalog_columns WHERE dataset = %s", (d["name"],))
            if not is_table:
                continue
            summary["tables_profiled"] += 1
            for name, data_type, nullable, position in table_columns(conn, d["name"]):
                cur.execute("""INSERT INTO public.catalog_columns
                                   (dataset, column_name, data_type, is_nullable, position)
                               VALUES (%s, %s, %s, %s, %s)""",
                            (d["name"], name, data_type, nullable, position))
                summary["columns"] += 1
            last = profile["last_updated_at"]
            freshness = round((now - last).total_seconds() / 3600, 2) if last else None
            cur.execute(
                """INSERT INTO public.catalog_quality (dataset, day, row_count, freshness_hours,
                                                       completeness, status, measured_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (dataset, day) DO UPDATE SET row_count = EXCLUDED.row_count,
                       freshness_hours = EXCLUDED.freshness_hours,
                       completeness = EXCLUDED.completeness, status = EXCLUDED.status,
                       measured_at = EXCLUDED.measured_at""",
                (d["name"], now.date(), profile["row_count"], freshness,
                 profile["completeness"],
                 quality_status(profile["row_count"], freshness, d.get("max_age_hours")), now))
        cur.execute("DELETE FROM public.catalog_lineage")
        for edge in lineage:
            cur.execute("""INSERT INTO public.catalog_lineage (source, target, transformation, job)
                           VALUES (%s, %s, %s, %s)""",
                        (edge["source"], edge["target"], edge["transformation"], edge["job"]))
    return summary


def main():
    conn = get_connection()
    try:
        summary = refresh_catalog(conn)
    finally:
        conn.close()
    print(f"Catalogue à jour : {summary['datasets']} jeux de données, "
          f"{summary['tables_profiled']} tables profilées, {summary['columns']} colonnes, "
          f"{summary['lineage']} liens de lignée.")


if __name__ == "__main__":
    main()
