-- =============================================================================
-- Smart Cannery Pipeline — Entrepôt analytique (Star Schema)
-- =============================================================================
-- Ce script crée le schéma warehouse avec un modèle en étoile pour l'analyse.
-- Il est idempotent : peut être rejoué sans erreur.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Extensions
-- -----------------------------------------------------------------------------
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- -----------------------------------------------------------------------------
-- Schema warehouse
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS warehouse;
SET search_path TO warehouse, public;

-- -----------------------------------------------------------------------------
-- Table de dimension : dim_temps
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_temps (
    temps_sk         SERIAL PRIMARY KEY,
    date             DATE NOT NULL,
    heure            INTEGER NOT NULL,
    minute           INTEGER NOT NULL,
    jour_semaine     INTEGER NOT NULL,   -- 1 (lundi) à 7 (dimanche)
    jour_mois        INTEGER NOT NULL,   -- 1 à 31
    mois             INTEGER NOT NULL,   -- 1 à 12
    trimestre        INTEGER NOT NULL,   -- 1 à 4
    annee            INTEGER NOT NULL,
    jour_annee       INTEGER NOT NULL,   -- 1 à 366
    semaine_annee    INTEGER NOT NULL,   -- 1 à 53
    est_weekend      BOOLEAN NOT NULL,
    est_ferie        BOOLEAN             -- À remplir selon calendrier d'entreprise
);

CREATE UNIQUE INDEX IF NOT EXISTS dim_temps_uk ON dim_temps (date, heure, minute);
CREATE INDEX IF NOT EXISTS dim_temps_date_idx ON dim_temps (date);
CREATE INDEX IF NOT EXISTS dim_temps_annee_mois_idx ON dim_temps (annee, mois);

-- -----------------------------------------------------------------------------
-- Table de dimension : dim_capteur
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_capteur (
    capteur_sk      SERIAL PRIMARY KEY,
    sensor_id       TEXT NOT NULL,
    location        TEXT,
    sensor_type     TEXT NOT NULL,        -- cold_chain, autoclave, production_line, machine_vibration
    description     TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS dim_capteur_uk ON dim_capteur (sensor_id);
CREATE INDEX IF NOT EXISTS dim_capteur_type_idx ON dim_capteur (sensor_type);

-- -----------------------------------------------------------------------------
-- Table de dimension : dim_alerte
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_alerte (
    alerte_sk       SERIAL PRIMARY KEY,
    rule_code       TEXT NOT NULL,
    severity        TEXT NOT NULL,        -- INFO, WARNING, CRITICAL
    sensor_type     TEXT NOT NULL,        -- cold_chain, autoclave, production_line, machine_vibration
    description     TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS dim_alerte_uk ON dim_alerte (rule_code, severity, sensor_type);
CREATE INDEX IF NOT EXISTS dim_alerte_severity_idx ON dim_alerte (severity);
CREATE INDEX IF NOT EXISTS dim_alerte_type_idx ON dim_alerte (sensor_type);

-- -----------------------------------------------------------------------------
-- Table de dimension : dim_production
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_production (
    production_sk   SERIAL PRIMARY KEY,
    ligne_production TEXT NOT NULL,       -- ex: 'Ligne A', 'Ligne B'
    cadence         INTEGER              -- unités par heure (peut être NULL)
);

CREATE UNIQUE INDEX IF NOT EXISTS dim_production_uk ON dim_production (ligne_production);
CREATE INDEX IF NOT EXISTS dim_production_ligne_idx ON dim_production (ligne_production);

-- -----------------------------------------------------------------------------
-- Table de faits : fact_mesures
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_mesures (
    mesure_sk       SERIAL PRIMARY KEY,
    temps_sk        INTEGER NOT NULL REFERENCES dim_temps(temps_sk),
    capteur_sk      INTEGER NOT NULL REFERENCES dim_capteur(capteur_sk),
    alerte_sk       INTEGER REFERENCES dim_alerte(alerte_sk),  -- NULL si aucune alerte
    production_sk   INTEGER REFERENCES dim_production(production_sk),
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    sample_count    BIGINT NOT NULL,
    
    -- Métriques cold_chain
    temperature_avg_cold   DOUBLE PRECISION,
    temperature_max_cold   DOUBLE PRECISION,
    temperature_min_cold   DOUBLE PRECISION,
    humidity_avg_cold      DOUBLE PRECISION,
    humidity_max_cold      DOUBLE PRECISION,
    humidity_min_cold      DOUBLE PRECISION,
    excursion_seconds      DOUBLE PRECISION,
    
    -- Métriques autoclave
    temperature_avg_auto   DOUBLE PRECISION,
    temperature_max_auto   DOUBLE PRECISION,
    temperature_min_auto   DOUBLE PRECISION,
    pressure_avg_auto      DOUBLE PRECISION,
    pressure_max_auto      DOUBLE PRECISION,
    pressure_min_auto      DOUBLE PRECISION,
    cycle_count            BIGINT,
    
    -- Métriques OEE
    units_produced         BIGINT,
    defective_units        BIGINT,
    running_samples        BIGINT,
    running_seconds        DOUBLE PRECISION,
    total_seconds          DOUBLE PRECISION,
    availability           DOUBLE PRECISION,
    performance            DOUBLE PRECISION,
    quality                DOUBLE PRECISION,
    oee                    DOUBLE PRECISION,
    classification         TEXT,
    session_broken         BOOLEAN,
    warnings               TEXT,
    
    -- Métriques vibration
    vibration_avg          DOUBLE PRECISION,
    vibration_max          DOUBLE PRECISION,
    vibration_min          DOUBLE PRECISION,
    temperature_avg_vib    DOUBLE PRECISION,
    temperature_max_vib    DOUBLE PRECISION,
    temperature_min_vib    DOUBLE PRECISION,
    frequency_avg          DOUBLE PRECISION,
    
    -- Comptages d'alertes (déjà dans les tables sources, mais gardés pour facilité)
    alert_count            BIGINT,
    critical_count         BIGINT,
    
    -- Métadonnées
    schema_version         TEXT NOT NULL DEFAULT '1.0.0',
    computed_at            TIMESTAMPTZ NOT NULL DEFAULT now()
    
    -- Contraintes de cohérence (facultatives, à actérer selon besoins)
    -- CHECK (oee >= 0 AND oee <= 1)
    -- CHECK (classification IN ('WORLD_CLASS', 'ACCEPTABLE', 'IMPROVEMENT_NEEDED', 'INDETERMINATE'))
);

-- Indexes pour les requêtes fréquentes
CREATE INDEX IF NOT EXISTS fact_mesures_temps_idx ON fact_mesures (temps_sk);
CREATE INDEX IF NOT EXISTS fact_mesures_capteur_idx ON fact_mesures (capteur_sk);
CREATE INDEX IF NOT EXISTS fact_mesures_alerte_idx ON fact_mesures (alerte_sk);
CREATE INDEX IF NOT EXISTS fact_mesures_production_idx ON fact_mesures (production_sk);
CREATE INDEX IF NOT EXISTS fact_mesures_window_idx ON fact_mesures (window_start, window_end);

-- -----------------------------------------------------------------------------
-- Commentaires
-- -----------------------------------------------------------------------------
COMMENT ON SCHEMA warehouse IS 'Entrepôt analytique avec modèle en étoile';
COMMENT ON TABLE warehouse.dim_temps IS 'Dimension temps : attributs granulaires de la date et heure';
COMMENT ON TABLE warehouse.dim_capteur IS 'Dimension capteur : caractéristiques des capteurs IoT';
COMMENT ON TABLE warehouse.dim_alerte IS 'Dimension alerte : types d''alertes générées par le système';
COMMENT ON TABLE warehouse.dim_production IS 'Dimension production : lignes de production et leur cadence';
COMMENT ON TABLE warehouse.fact_mesures IS 'Table de faits centrale : mesures agrégées par fenêtre et capteur';
COMMENT ON COLUMN warehouse.fact_mesures.alerte_sk IS 'Clé étrangère vers dim_alerte : alerte la plus sévère de la fenêtre (NULL si aucune)';

-- -----------------------------------------------------------------------------
-- Fin du script
-- -----------------------------------------------------------------------------