"""Tests de la page web du catalogue (AQ-63)."""
from datetime import datetime, timezone

from fastapi.testclient import TestClient

import api.main
from api.catalog_page import load_catalog, render_catalog
from catalog.refresh import refresh_catalog

CATALOG = {
    "datasets": [
        {"name": "raw_data", "kind": "topic", "description": "Mesures brutes", "owner": "Ismail",
         "location": "Kafka", "row_count": None, "last_updated_at": None,
         "refreshed_at": datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc),
         "freshness_hours": None, "completeness": None, "status": None},
        {"name": "measurements", "kind": "table", "description": "Mesures <nettoyées>",
         "owner": "Dris", "location": "PostgreSQL", "row_count": 43200, "last_updated_at": None,
         "refreshed_at": datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc),
         "freshness_hours": 30.5, "completeness": 0.9715, "status": "en_retard"},
    ],
    "columns": {"measurements": [("pm2_5", "double precision", True)]},
    "lineage": [{"source": "raw_data", "target": "measurements",
                 "transformation": "Écriture par lots", "job": "streaming.consumer"}],
}


def test_page_complete():
    html = render_catalog(CATALOG)
    assert "2 jeux de données" in html and "1 liens de lignée" in html
    assert "43 200" in html and "97,2%" in html and "30.5 h" in html
    assert "En retard" in html and "<code>pm2_5</code>" in html
    assert "href='#raw_data'" in html and "streaming.consumer" in html


def test_texte_echappe():
    assert "Mesures &lt;nettoyées&gt;" in render_catalog(CATALOG)


def test_catalogue_vide():
    assert "lancez le DAG catalog_refresh" in render_catalog(
        {"datasets": [], "columns": {}, "lineage": []})


def test_lecture_en_base(db_conn):
    refresh_catalog(db_conn)
    catalog = load_catalog(db_conn)
    names = {d["name"] for d in catalog["datasets"]}
    assert {"raw_data", "measurements"} <= names
    assert catalog["columns"]["measurements"][0][0] == "id"
    assert any(e["target"] == "measurements" for e in catalog["lineage"])


def test_route_catalog(db_conn, monkeypatch):
    from common.db import get_connection
    from tests.conftest import TEST_DB

    refresh_catalog(db_conn)
    monkeypatch.setattr("common.db.get_connection", lambda: get_connection(dbname=TEST_DB))
    response = TestClient(api.main.app).get("/catalog")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "Catalogue de données" in response.text and "measurements" in response.text
