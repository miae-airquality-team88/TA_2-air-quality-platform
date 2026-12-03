"""Tests du Model Registry (AQ-49), sur un MLflow local (SQLite)."""
import pytest
from sklearn.dummy import DummyClassifier

import mlflow
import mlflow.sklearn
from mlflow import MlflowClient
from mlops import registry

NAME = "modele_de_test"


def logged_run(f1):
    """Un run avec un petit modèle et sa métrique F1."""
    with mlflow.start_run() as run:
        model = DummyClassifier(strategy="most_frequent").fit([[0], [1]], [0, 1])
        mlflow.sklearn.log_model(model, "model")
        mlflow.log_metrics({"f1": f1, "recall": f1})
    return run.info.run_id


def stage(version):
    return MlflowClient().get_model_version(NAME, version).current_stage


@pytest.fixture
def local(mlflow_local):
    return mlflow_local


def test_nouvelle_version_en_staging(local):
    version = registry.register_candidate(logged_run(0.8), {"f1": 0.8}, model_name=NAME)
    assert version == "1"
    assert stage("1") == "Staging"
    assert MlflowClient().get_model_version(NAME, "1").tags["f1"] == "0.8"


def test_pas_de_production_au_depart(local):
    assert registry.get_production(model_name="modele_inexistant") is None
    registry.register_candidate(logged_run(0.8), model_name=NAME)
    assert registry.get_production(model_name=NAME) is None


def test_promotion_archive_l_ancienne_version(local):
    v1 = registry.register_candidate(logged_run(0.70), model_name=NAME)
    registry.promote(v1, "premier modèle", model_name=NAME)
    v2 = registry.register_candidate(logged_run(0.85), model_name=NAME)
    result = registry.promote(v2, "f1 0.85 > 0.70", model_name=NAME)

    assert result == {"version": "2", "previous_version": "1"}
    assert stage("2") == "Production" and stage("1") == "Archived"
    production = registry.get_production(model_name=NAME)
    assert production["version"] == "2" and production["f1"] == 0.85
    alias = MlflowClient().get_model_version_by_alias(NAME, registry.PRODUCTION_ALIAS)
    assert str(alias.version) == "2"


def test_jamais_deux_versions_en_production(local):
    for f1 in (0.6, 0.7, 0.8):
        registry.promote(registry.register_candidate(logged_run(f1), model_name=NAME),
                         model_name=NAME)
    stages = [v.current_stage for v in MlflowClient().search_model_versions(f"name='{NAME}'")]
    assert stages.count("Production") == 1


def test_choix_de_branche(local):
    assert registry.choose_branch({"f1": 0.5}, model_name=NAME) == "deploy_model"
    registry.promote(registry.register_candidate(logged_run(0.8), model_name=NAME),
                     model_name=NAME)
    assert registry.choose_branch({"f1": 0.9}, model_name=NAME) == "deploy_model"
    assert registry.choose_branch({"f1": 0.7}, model_name=NAME) == "skip_deploy"


def test_candidat_rejete_archive_avec_sa_raison(local):
    version = registry.register_candidate(logged_run(0.5), model_name=NAME)
    registry.reject(version, "f1 0.5 <= 0.8 (production)", model_name=NAME)
    tags = MlflowClient().get_model_version(NAME, version).tags
    assert stage(version) == "Archived"
    assert tags["decision"] == "kept_current"
    assert "0.5" in tags["deploy_reason"]


def test_modele_de_production_chargeable_par_alias(local):
    registry.promote(registry.register_candidate(logged_run(0.8), model_name=NAME),
                     model_name=NAME)
    model = mlflow.sklearn.load_model(registry.production_model_uri(NAME))
    assert list(model.predict([[0], [1]])) in ([0, 0], [1, 1])


def test_liste_des_versions(local):
    v1 = registry.register_candidate(logged_run(0.8), {"f1": 0.8}, model_name=NAME)
    registry.promote(v1, "premier modèle", model_name=NAME)
    v2 = registry.register_candidate(logged_run(0.7), {"f1": 0.7}, model_name=NAME)
    registry.reject(v2, "moins bon", model_name=NAME)

    rows = registry.list_versions(model_name=NAME)
    assert [r["version"] for r in rows] == ["2", "1"]
    assert rows[0]["stage"] == "Archived" and rows[0]["decision"] == "kept_current"
    assert rows[1]["stage"] == "Production" and rows[1]["f1"] == "0.8"
