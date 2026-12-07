"""Tests du catalogue de données (AQ-61)."""
from datetime import datetime, timedelta, timezone

import pytest
from psycopg2.errors import UndefinedColumn

from catalog.refresh import load_metadata, quality_status, refresh_catalog


def test_description_du_catalogue_coherente():
    datasets, lineage = load_metadata()
    names = {d["name"] for d in datasets}
    assert {"raw_data", "measurements", "air_quality_anomaly_model"} <= names
    assert all(d["description"] and d["kind"] for d in datasets)
    assert {(e["source"], e["target"]) for e in lineage} >= {("raw_data", "measurements"),
                                                              ("measurements", "extracts")}


def test_lignee_vers_un_jeu_inconnu_refusee(tmp_path):
    bad = tmp_path / "metadata.yml"
    bad.write_text("datasets:\n  - {name: a, kind: table, description: x}\n"
                   "lineage:\n  - {source: a, target: b, transformation: t, job: j}\n")
    with pytest.raises(ValueError, match="« b »"):
        load_metadata(bad)


@pytest.mark.parametrize("rows, freshness, max_age, expected", [
    (0, None, 26, "vide"), (10, 2, 26, "ok"), (10, 22, 26, "a_surveiller"),
    (10, 30, 26, "en_retard"), (10, 500, None, "ok"),
])
def test_statut_de_qualite(rows, freshness, max_age, expected):
    assert quality_status(rows, freshness, max_age) == expected


def test_rafraichissement_complet(db_conn):
    now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
    with db_conn.cursor() as cur:
        cur.execute("""INSERT INTO measurements (sensor_id, source, measured_at, pm2_5, pm10, no2,
                           o3, temperature, humidity, is_valid, kafka_partition, kafka_offset)
                       VALUES ('CAP_001', 'simulator', %s, 10, 20, 30, 40, 20, 50, true, 0, 1),
                              ('CAP_002', 'simulator', %s, NULL, 20, 30, 40, 20, 50, false, 0, 2)
                    """, (now - timedelta(hours=2), now - timedelta(hours=3)))
    db_conn.commit()

    summary = refresh_catalog(db_conn, now=now)
    refresh_catalog(db_conn, now=now)                      # idempotent : relançable

    with db_conn.cursor() as cur:
        cur.execute("SELECT row_count FROM catalog_datasets WHERE name = 'measurements'")
        assert cur.fetchone()[0] == 2
        cur.execute("""SELECT freshness_hours, completeness, status FROM catalog_quality
                       WHERE dataset = 'measurements'""")
        assert cur.fetchone() == (2.0, 0.5, "ok")
        cur.execute("""SELECT data_type FROM catalog_columns
                       WHERE dataset = 'measurements' AND column_name = 'pm2_5'""")
        assert cur.fetchone()[0] == "double precision"
        cur.execute("SELECT count(*) FROM catalog_lineage")
        assert cur.fetchone()[0] == summary["lineage"]
        cur.execute("SELECT count(*) FROM catalog_quality")
        assert cur.fetchone()[0] == summary["tables_profiled"]   # pas de doublon
    assert summary["datasets"] == len(load_metadata()[0])


def test_erreur_annule_le_rafraichissement(db_conn, tmp_path):
    metadata = tmp_path / "metadata.yml"
    metadata.write_text(
        "datasets:\n"
        "  - {name: capteurs, kind: source, description: Mesures}\n"
        "  - name: measurements\n"
        "    kind: table\n"
        "    description: Mesures valides\n"
        "    time_column: colonne_inconnue\n",
        encoding="utf-8",
    )

    with pytest.raises(UndefinedColumn):
        refresh_catalog(db_conn, metadata_path=metadata)

    with db_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM catalog_datasets")
        assert cur.fetchone()[0] == 0
