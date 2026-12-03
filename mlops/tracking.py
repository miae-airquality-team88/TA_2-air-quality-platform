"""Entraîner, évaluer et TRACER un modèle dans MLflow (AQ-48).

Ce module est partagé :
  - par les expérimentations (mlops/experiments.py) qui comparent plusieurs
    familles de modèles ;
  - par l'opérateur Airflow MLflowTrainOperator (AQ-51) qui entraîne le
    modèle quotidien.

Chaque appel à train_and_log() produit UN run MLflow qui contient :
  - les paramètres (famille, hyperparamètres, découpage, taille des données) ;
  - les métriques de test : f1, precision, recall, accuracy, roc_auc ;
  - la matrice de confusion et l'importance des variables (fichiers JSON) ;
  - le modèle lui-même, avec sa signature (format des entrées attendues).

Même découpage que la Phase 2 (25 % de test, graine 42, stratifié) : les
résultats restent comparables avec le modèle de référence (AQ-32).
"""
from contextlib import nullcontext

import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

import mlflow
import mlflow.sklearn
from common.config import MLFLOW_EXPERIMENT, MLFLOW_TRACKING_URI
from mlflow.models import infer_signature
from orchestration.training import (
    MIN_POSITIVES,
    MIN_ROWS,
    RANDOM_STATE,
    TEST_SIZE,
    WINDOW_DAYS,
    NotEnoughDataError,
    build_features,
    extract_files,
    load_training_data,
)

FAMILIES = ("logreg", "random_forest", "xgboost")
MODEL_ARTIFACT = "model"     # chemin du modèle dans le run : runs:/<run_id>/model


def setup(tracking_uri=None, experiment=None):
    """Branche le client sur le serveur MLflow et choisit l'expérience. Renvoie son id."""
    mlflow.set_tracking_uri(tracking_uri or MLFLOW_TRACKING_URI)
    return mlflow.set_experiment(experiment or MLFLOW_EXPERIMENT).experiment_id


def prepare_dataset(extracts_dir, day, window_days=WINDOW_DAYS):
    """Données d'entraînement de la fenêtre se terminant à `day`.

    Renvoie (X, y, df, files). Lève NotEnoughDataError si les données sont
    insuffisantes (mêmes règles que la Phase 2).
    """
    files = extract_files(extracts_dir, day, window_days)
    df = load_training_data(files)
    if len(df) < MIN_ROWS:
        raise NotEnoughDataError(f"{len(df)} mesures étiquetées (minimum {MIN_ROWS})")
    X, y = build_features(df)
    positives = int(y.sum())
    if positives < MIN_POSITIVES or len(y) - positives < MIN_POSITIVES:
        raise NotEnoughDataError(f"{positives} anomalies sur {len(y)} mesures : trop peu "
                                 f"(minimum {MIN_POSITIVES} de chaque classe)")
    return X, y, df, files


def make_model(family, params=None, y_train=None):
    """Construit un modèle non entraîné de la famille demandée."""
    params = dict(params or {})
    if family == "logreg":
        # La régression logistique a besoin de variables à la même échelle
        return make_pipeline(StandardScaler(), LogisticRegression(
            class_weight="balanced", max_iter=2000, random_state=RANDOM_STATE, **params))
    if family == "random_forest":
        return RandomForestClassifier(class_weight="balanced", random_state=RANDOM_STATE,
                                      n_jobs=-1, **params)
    if family == "xgboost":
        from xgboost import XGBClassifier  # import ici : pas nécessaire dans Airflow

        # scale_pos_weight compense le déséquilibre (environ 5 % d'anomalies)
        ratio = 1.0
        if y_train is not None and y_train.sum() > 0:
            ratio = float((len(y_train) - y_train.sum()) / y_train.sum())
        params.setdefault("scale_pos_weight", round(ratio, 2))
        return XGBClassifier(random_state=RANDOM_STATE, eval_metric="logloss",
                             n_jobs=-1, **params)
    raise ValueError(f"Famille inconnue : {family} (choix : {', '.join(FAMILIES)})")


def split(X, y):
    """Découpage identique à la Phase 2 : 25 % de test, stratifié, graine fixe."""
    return train_test_split(X, y, test_size=TEST_SIZE, random_state=RANDOM_STATE, stratify=y)


def compute_metrics(model, X_test, y_test):
    """Les 5 métriques de test (mêmes noms qu'en Phase 2)."""
    y_pred = model.predict(X_test)
    y_score = model.predict_proba(X_test)[:, 1]
    return {
        "f1": round(float(f1_score(y_test, y_pred)), 4),
        "precision": round(float(precision_score(y_test, y_pred, zero_division=0)), 4),
        "recall": round(float(recall_score(y_test, y_pred)), 4),
        "accuracy": round(float(accuracy_score(y_test, y_pred)), 4),
        "roc_auc": round(float(roc_auc_score(y_test, y_score)), 4),
    }


def feature_importances(model, columns):
    """Importance de chaque variable (ou poids absolu pour la régression logistique)."""
    estimator = model.steps[-1][1] if hasattr(model, "steps") else model
    if hasattr(estimator, "feature_importances_"):
        values = estimator.feature_importances_
    elif hasattr(estimator, "coef_"):
        values = np.abs(estimator.coef_[0])
    else:
        return {}
    ranked = sorted(zip(columns, values), key=lambda kv: kv[1], reverse=True)
    return {name: round(float(v), 4) for name, v in ranked}


def train_and_log(family, params, X, y, run_name=None, tags=None, log_model=True):
    """Entraîne, évalue et trace un modèle. Renvoie {run_id, metrics}.

    Si un run MLflow est DÉJÀ ouvert (cas de l'opérateur Airflow, qui y a déjà
    écrit la lignée des données), on écrit dedans ; sinon on en ouvre un.
    """
    active = mlflow.active_run()
    context = nullcontext(active) if active else mlflow.start_run(run_name=run_name)
    with context as run:
        X_train, X_test, y_train, y_test = split(X, y)
        model = make_model(family, params, y_train)

        mlflow.set_tags({"model_family": family, **(tags or {})})
        mlflow.log_params({"model_family": family, **{f"model_{k}": v for k, v in
                                                      (params or {}).items()}})
        mlflow.log_params({"test_size": TEST_SIZE, "random_state": RANDOM_STATE,
                           "n_features": X.shape[1], "train_rows": len(X_train),
                           "test_rows": len(X_test)})

        model.fit(X_train, y_train)
        metrics = compute_metrics(model, X_test, y_test)
        mlflow.log_metrics(metrics)

        tn, fp, fn, tp = confusion_matrix(y_test, model.predict(X_test)).ravel()
        mlflow.log_dict({"vrais_negatifs": int(tn), "faux_positifs": int(fp),
                         "faux_negatifs": int(fn), "vrais_positifs": int(tp)},
                        "evaluation/confusion_matrix.json")
        mlflow.log_dict(feature_importances(model, list(X.columns)),
                        "evaluation/feature_importances.json")
        if log_model:
            example = X_train.head(5)
            mlflow.sklearn.log_model(model, MODEL_ARTIFACT, input_example=example,
                                     signature=infer_signature(example, model.predict(example)))
        metrics["test_rows"] = int(len(X_test))
        return {"run_id": run.info.run_id, "metrics": metrics}
