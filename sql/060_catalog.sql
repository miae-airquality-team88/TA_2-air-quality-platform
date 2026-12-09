-- =============================================================
--  Catalogue de données simplifié (AQ-61)
--  Rempli AUTOMATIQUEMENT chaque jour par le DAG catalog_refresh :
--    catalog_datasets : ce qui existe (sources, topics, tables, fichiers, modèle)
--    catalog_columns  : colonnes et types des tables (lus dans information_schema)
--    catalog_lineage  : quelle transformation crée quel jeu de données
--    catalog_quality  : fraîcheur et complétude, une ligne par jour (historique)
--  Lu par la page web du catalogue (AQ-63) et par Grafana.
-- =============================================================
CREATE TABLE IF NOT EXISTS catalog_datasets (
    name             TEXT PRIMARY KEY,                 -- ex. measurements, raw_data
    kind             TEXT NOT NULL,                    -- source | topic | table | fichier | modele
    description      TEXT NOT NULL,
    owner            TEXT,                             -- responsable dans l'équipe
    location         TEXT,                             -- où le trouver
    row_count        BIGINT,
    last_updated_at  TIMESTAMPTZ,                      -- donnée la plus récente
    refreshed_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS catalog_columns (
    dataset      TEXT    NOT NULL REFERENCES catalog_datasets(name) ON DELETE CASCADE,
    column_name  TEXT    NOT NULL,
    data_type    TEXT    NOT NULL,
    is_nullable  BOOLEAN NOT NULL,
    position     INTEGER NOT NULL,
    description  TEXT,
    PRIMARY KEY (dataset, column_name)
);

CREATE TABLE IF NOT EXISTS catalog_lineage (
    source          TEXT NOT NULL,
    target          TEXT NOT NULL,
    transformation  TEXT NOT NULL,                     -- ce que fait l'étape
    job             TEXT NOT NULL,                     -- programme ou tâche Airflow
    PRIMARY KEY (source, target)
);

CREATE TABLE IF NOT EXISTS catalog_quality (
    dataset          TEXT NOT NULL REFERENCES catalog_datasets(name) ON DELETE CASCADE,
    day              DATE NOT NULL,
    row_count        BIGINT,
    freshness_hours  DOUBLE PRECISION,                 -- âge de la donnée la plus récente
    completeness     DOUBLE PRECISION,                 -- part des lignes complètes (0 à 1)
    status           TEXT NOT NULL,                    -- ok | a_surveiller | en_retard | vide
    measured_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dataset, day)
);
