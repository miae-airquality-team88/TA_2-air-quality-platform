-- Journal des prédictions de l'API (AQ-57) : une ligne par mesure prédite.
CREATE TABLE IF NOT EXISTS predictions (
    id             BIGSERIAL PRIMARY KEY,
    requested_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    request_id     TEXT NOT NULL,
    sensor_id      TEXT NOT NULL,
    measured_at    TIMESTAMPTZ,
    input          JSONB NOT NULL,
    is_anomaly     BOOLEAN NOT NULL,
    probability    DOUBLE PRECISION NOT NULL,
    model_version  TEXT NOT NULL,
    duration_ms    DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS predictions_requested_at_idx ON predictions (requested_at);
CREATE INDEX IF NOT EXISTS predictions_request_id_idx ON predictions (request_id);
CREATE INDEX IF NOT EXISTS predictions_model_version_idx ON predictions (model_version);
