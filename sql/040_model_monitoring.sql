-- =============================================================
--  Surveillance du modèle en production (AQ-55)
--  Une ligne par journée et par version du modèle :
--  performance RÉELLE (sur les étiquettes du simulateur) et dérive (PSI).
--  Lue par le tableau de bord « performance des modèles » (AQ-64).
-- =============================================================
CREATE TABLE IF NOT EXISTS model_monitoring (
    day               DATE        NOT NULL,
    model_name        TEXT        NOT NULL,
    model_version     TEXT        NOT NULL,
    rows_scored       INTEGER     NOT NULL,             -- mesures notées par le modèle
    labeled_rows      INTEGER     NOT NULL,             -- dont étiquetées (simulateur)
    anomaly_rate      DOUBLE PRECISION,                 -- part réelle d'anomalies
    predicted_rate    DOUBLE PRECISION,                 -- part signalée par le modèle
    precision         DOUBLE PRECISION,
    recall            DOUBLE PRECISION,
    f1                DOUBLE PRECISION,
    max_psi           DOUBLE PRECISION,                 -- plus forte dérive du jour
    drift_feature     TEXT,                             -- variable concernée
    psi_threshold     DOUBLE PRECISION NOT NULL,
    drift_detected    BOOLEAN     NOT NULL,
    retrain_triggered BOOLEAN     NOT NULL DEFAULT FALSE,   -- rempli par AQ-59
    retrain_reason    TEXT,
    computed_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (day, model_version)
);

-- Une ligne par variable : plus simple à tracer dans Grafana
CREATE TABLE IF NOT EXISTS model_drift (
    day            DATE  NOT NULL,
    model_version  TEXT  NOT NULL,
    feature        TEXT  NOT NULL,
    psi            DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (day, model_version, feature)
);
