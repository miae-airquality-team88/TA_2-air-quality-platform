"""Les tableaux de bord Grafana versionnés sont valides (AQ-62)."""
import json

from scripts.check_dashboards import check_all, check_dashboard, provisioned_uids


def test_tous_les_tableaux_de_bord_sont_valides():
    files, problems = check_all()
    assert files, "aucun tableau de bord dans grafana/dashboards/"
    assert problems == []


def test_trois_sources_provisionnees():
    assert provisioned_uids() == {"aq-postgres", "aq-airflow", "aq-mlflow"}


def test_un_tableau_de_bord_casse_est_detecte(tmp_path):
    bad = tmp_path / "casse.json"
    bad.write_text(json.dumps({"uid": "x", "title": "x", "panels": [
        {"id": 1, "title": "a", "gridPos": {"x": 20, "w": 8},
         "targets": [{"datasource": {"uid": "inconnue"}, "rawSql": "DELETE FROM measurements"}]},
    ]}))
    problems = check_dashboard(bad, {"aq-postgres"})
    assert len(problems) == 3          # grille, source inconnue, requête qui n'est pas une lecture
