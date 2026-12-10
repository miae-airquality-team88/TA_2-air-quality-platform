"""API de prédiction de la plateforme qualité de l'air (AQ-53).
    GET  /catalog     page web du catalogue de données (AQ-63)
    GET  /health      état de l'API, de MLflow et version du modèle chargée
    GET  /model-info  version en Production, métriques, date de déploiement
    POST /predict     anomalie oui / non (+ probabilité) pour une ou plusieurs mesures
    GET  /docs        documentation interactive générée par FastAPI

Le modèle est lu dans le Registry MLflow (alias « production ») au démarrage,
puis rechargé automatiquement quand une nouvelle version est promue.

Lancement sur Windows (MLflow démarré) :
    uvicorn api.main:app --reload --port 8000
"""
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import mlflow
from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.responses import HTMLResponse

from api.prediction_log import log_predictions
from api.schemas import PredictRequest, PredictResponse
from common.config import MLFLOW_TRACKING_URI
from mlops.scoring import ModelUnavailable, ProductionModel

API_VERSION = "1.0.0"


def get_model():
    """Modèle partagé par les requêtes (remplacé par un modèle factice dans les tests)."""
    return app.state.model


@asynccontextmanager
async def lifespan(application):
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    application.state.model = ProductionModel()
    try:
        application.state.model.load()
        print(f"Modèle chargé : version {application.state.model.version}")
    except ModelUnavailable as exc:
        # L'API démarre quand même : /health le signale, /predict répond 503
        print(f"Démarrage sans modèle : {exc}")
    yield


app = FastAPI(
    title="API qualité de l'air — équipe TA_2",
    description="Détection d'anomalies avec le modèle en Production du Registry MLflow.",
    version=API_VERSION,
    lifespan=lifespan,
)


@app.get("/health")
def health():
    model = get_model()
    model.refresh_if_changed()
    return {
        "status": "ok" if model.ready else "degraded",
        "api_version": API_VERSION,
        "mlflow_tracking_uri": MLFLOW_TRACKING_URI,
        "model_loaded": model.ready,
        "model_version": model.version,
    }


@app.get("/model-info")
def model_info():
    model = get_model()
    if not model.ready:
        raise HTTPException(status_code=503, detail="Aucun modèle en production chargé")
    info = model.info
    return {
        "model_name": model.model_name,
        "version": model.version,
        "stage": "Production",
        "run_id": info.get("run_id"),
        "metrics": {k: info[k] for k in ("f1", "precision", "recall", "roc_auc", "accuracy")
                    if k in info},
        "deployed_at": info.get("deployed_at"),
    }

@app.get("/catalog", response_class=HTMLResponse)
def catalog():
    """Page web du catalogue de données (AQ-63), lue dans les tables catalog_*."""
    from api.catalog_page import load_catalog, render_catalog
    from common.db import get_connection

    try:
        conn = get_connection()
    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Base de données injoignable : {exc}"
        ) from exc

    try:
        return render_catalog(load_catalog(conn))
    finally:
        conn.close()
@app.post("/predict", response_model=PredictResponse)
def predict(request: PredictRequest, background_tasks: BackgroundTasks):
    requested_at = datetime.now(timezone.utc)
    model = get_model()
    model.refresh_if_changed()
    if not model.ready:
        raise HTTPException(status_code=503, detail="Aucun modèle en production chargé")
    messages = [m.model_dump(mode="json") for m in request.measurements]
    started = time.perf_counter()
    predictions = model.predict(messages)
    duration_ms = (time.perf_counter() - started) * 1000
    request_id = uuid.uuid4().hex
    background_tasks.add_task(
        log_predictions, request_id, messages, predictions, duration_ms, requested_at=requested_at,
    )
    return {
        "model_version": predictions[0]["model_version"] if predictions else model.version,
        "request_id": request_id,
        "predictions": predictions,
    }
