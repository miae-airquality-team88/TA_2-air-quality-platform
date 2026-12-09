"""Format des requêtes et des réponses de l'API (AQ-53).

Les entrées reprennent le contrat de données (schemas/sensor_message.json) :
sensor_id, timestamp, measurements. Les fenêtres glissantes (« windows ») et
le contrôle qualité (« quality ») de processed_data sont facultatifs.
Pydantic refuse automatiquement une entrée mal formée (erreur 422).
"""
from datetime import datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field


class Measures(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pm2_5: Optional[float] = Field(None, description="Particules fines PM2.5, µg/m³")
    pm10: Optional[float] = Field(None, description="Particules PM10, µg/m³")
    no2: Optional[float] = Field(None, description="Dioxyde d'azote, µg/m³")
    o3: Optional[float] = Field(None, description="Ozone, µg/m³")
    temperature: Optional[float] = Field(None, description="Température, °C")
    humidity: Optional[float] = Field(None, description="Humidité relative, %")


class WindowStats(BaseModel):
    mean_5min: Optional[float] = None
    mean_15min: Optional[float] = None


class Windows(BaseModel):
    pm2_5: Optional[WindowStats] = None
    pm10: Optional[WindowStats] = None


class Quality(BaseModel):
    is_valid: bool = True
    issues: list = Field(default_factory=list)


class Measurement(BaseModel):
    sensor_id: str = Field(..., min_length=1, examples=["SENSOR_001"])
    timestamp: datetime = Field(..., examples=["2026-12-07T10:30:00Z"])
    measurements: Measures
    windows: Optional[Windows] = None
    quality: Optional[Quality] = None


class PredictRequest(BaseModel):
    measurements: list[Measurement] = Field(..., min_length=1, max_length=1000)

    # Exemple réel : un pic de PM2.5 du 2026-11-25, détecté par le modèle (probabilité 0,996)
    model_config = ConfigDict(json_schema_extra={"examples": [{"measurements": [{
        "sensor_id": "CAP_003", "timestamp": "2026-11-25T14:05:00Z",
        "measurements": {"pm2_5": 210.9, "pm10": 27.7, "no2": 20.8, "o3": 39.3,
                         "temperature": 32.2, "humidity": 59.0},
        "windows": {"pm2_5": {"mean_5min": 210.9, "mean_15min": 82.23},
                    "pm10": {"mean_5min": 27.7, "mean_15min": 25.53}}}]}]})


class Prediction(BaseModel):
    model_config = ConfigDict(
        protected_namespaces=("model_validate", "model_dump")
    )

    sensor_id: str
    timestamp: datetime
    is_anomaly: bool
    probability: float
    model_version: str


class PredictResponse(BaseModel):
    model_config = ConfigDict(
        protected_namespaces=("model_validate", "model_dump")
    )

    model_version: str
    request_id: str = Field(..., description="Identifiant de l'appel dans le journal (AQ-57)")
    predictions: list[Prediction]
