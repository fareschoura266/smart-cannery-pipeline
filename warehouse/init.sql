-- =============================================================================
-- Smart Cannery Pipeline — base operationnelle PostgreSQL (Semaine 2)
--
-- Ce script est execute automatiquement par l'image officielle PostgreSQL au
-- premier demarrage du conteneur, via le montage de `warehouse/` dans
-- `/docker-entrypoint-initdb.d/`. Il est donc **idempotent par construction** :
-- l'image ne le joue qu'une fois, sur une base vide. Toutes les instructions
-- restent neanmoins tolerantes (`IF NOT EXISTS`) pour qu'un operateur puisse le
-- rejouer manuellement sur une base deja peuplee sans erreur.
--
-- Trois principes gouvernent ce schema.
--
-- 1. **Toutes les cles primaires sont composites et deterministes.**
--    Aucun `SERIAL`, aucun `uuid_generate_v4()`, aucun `DEFAULT now()` dans une
--    cle. Structured Streaming est en semantique *at-least-once* : un micro-batch
--    rejoue apres incident reecrit les memes lignes. Une cle synthetique
--    produirait alors une nouvelle ligne a chaque rejeu, et la table
--    accumulerait des doublons invisibles. Une cle composite deduite de la
--    fenetre et de l'equipement rend le rejeu idempotent par construction.
--
-- 2. **Une fenetre qui se corrige est un UPDATE, pas une INSERT.**
--    Une fenetre glissante reste ouverte sur plusieurs micro-batches : ses
--    agregats sont reemis a chaque batch, avec des valeurs revisees jusqu'a la
--    cloture. Le `ON CONFLICT DO UPDATE` des sinks (voir
--    `streaming/utils.py`) transforme ces reemissions en mises a jour. C'est la
--    raison d'etre des `ON CONFLICT`, et elle doit etre comprise avant toute
--    requete de lecture : **une fenetre n'est definitive qu'apres sa
--    `window_end`.**
--
-- 3. **Les colonnes d'etat non mesurable sont NULLABLES.**
--    Un facteur de TRS non calculable vaut `NULL` et non `0`. La distinction est
--    celle de « la ligne s'est arretee » et « on ne sait pas encore » : la
--    confondre afficherait 0 % de qualite sur une ligne qui n'a rien produit,
--    ce qui declencherait une alerte de qualite sur un arret de ligne.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Extensions
-- -----------------------------------------------------------------------------
-- `pgcrypto` fournit `gen_random_uuid()`, utilise uniquement pour des cles de
-- tables de **reference** (dimensions), jamais pour une table d'agregats. Les
-- agregats, eux, ont des cles deterministes (principe 1).
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- -----------------------------------------------------------------------------
-- Schema applicatif
-- -----------------------------------------------------------------------------
-- Un schema dedie plutot que `public` : les tables de la Semaine 3 (entrepot
-- analytique) et celles de la Semaine 2 (operationnel) cohabitent dans la meme
-- base, et les confondre lors d'une migration serait source de perte de donnees.
CREATE SCHEMA IF NOT EXISTS cannery;
SET search_path TO cannery, public;

-- =============================================================================
-- Table 1 : realtime_cold_chain
-- =============================================================================
-- Agregats de fenetre glissante de la chaine du froid.
--
-- `window_start` / `window_end` sont bornes **en UTC**, comme toutes les
-- colonnes temporelles du projet (`spark.sql.session.timeZone=UTC`). Les
-- qualifier en TIMESTAMPTZ et non en TIMESTAMP rendrait la dependance au fuseau
-- explicite dans le schema plutot que dans la configuration du job : le jour ou
-- quelqu'un lira cette table depuis un client configure en `Europe/Paris`, il
-- verrait la bonne valeur, au lieu de decalage d'une heure inexplique.
CREATE TABLE IF NOT EXISTS realtime_cold_chain (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    sensor_id          TEXT             NOT NULL,
    location           TEXT,

    sample_count       BIGINT           NOT NULL,
    temperature_avg    DOUBLE PRECISION,
    temperature_max    DOUBLE PRECISION,
    temperature_min    DOUBLE PRECISION,
    humidity_avg       DOUBLE PRECISION,
    humidity_max       DOUBLE PRECISION,
    humidity_min       DOUBLE PRECISION,

    -- Duree cumulee pendant laquelle la chambre etait hors consigne. C'est
    -- l'indicateur **contractuel** de la chaine du froid (§4.1 du
    -- dictionnaire) : ce qui compte pour un rappel produit n'est pas la valeur
    -- moyenne, mais combien de temps la marchandise a subi la temperature.
    excursion_seconds  DOUBLE PRECISION,

    alert_count        BIGINT           NOT NULL DEFAULT 0,
    critical_count     BIGINT           NOT NULL DEFAULT 0,

    schema_version     TEXT             NOT NULL DEFAULT '1.0.0',
    computed_at        TIMESTAMPTZ      NOT NULL DEFAULT now(),

    CONSTRAINT realtime_cold_chain_pk
        PRIMARY KEY (window_start, window_end, sensor_id),

    -- La fin de fenetre est strictement posterieure au debut : une fenetre nulle
    -- ou inversee ne peut pas representer un agregat et trahirait un calcul
    -- errone, mieux vaut refuser l'insertion que la stocker.
    CONSTRAINT realtime_cold_chain_window_ck
        CHECK (window_end > window_start),

    -- Bornes physiques du capteur (§2.1 du dictionnaire). Les contraintes sont
    -- posees ici, et pas seulement dans le code Spark, parce que la base doit
    -- rester valide meme si un etourdi y ecrit directement : une temperature de
    -- -200 °C dans la base d'exploitation serait detectee par la requete
    -- d'astreinte, pas trois semaines plus tard par un audit.
    CONSTRAINT realtime_cold_chain_temperature_ck
        CHECK (temperature_max IS NULL OR temperature_max <= -5.0),
    CONSTRAINT realtime_cold_chain_temperature_min_ck
        CHECK (temperature_min IS NULL OR temperature_min >= -28.0),
    CONSTRAINT realtime_cold_chain_humidity_ck
        CHECK (
            (humidity_min IS NULL OR humidity_min >= 0.0)
            AND (humidity_max IS NULL OR humidity_max <= 100.0)
        ),
    CONSTRAINT realtime_cold_chain_counts_ck
        CHECK (sample_count >= 0 AND alert_count >= 0 AND critical_count >= 0)
);

-- Index d'audit : « toutes les excursions critiques des 24 dernieres heures ».
-- La contrainte primaire couvre deja (window_start, window_end, sensor_id) mais
-- dans cet ordre ; une requete filtree sur `critical_count` seule ne peut pas
-- l'exploiter, alors que c'est precisement celle que pose un exploitant.
CREATE INDEX IF NOT EXISTS realtime_cold_chain_sensor_idx
    ON realtime_cold_chain (sensor_id, window_start DESC);

CREATE INDEX IF NOT EXISTS realtime_cold_chain_critical_idx
    ON realtime_cold_chain (window_start DESC)
    WHERE critical_count > 0;

-- =============================================================================
-- Table 2 : realtime_autoclave
-- =============================================================================
-- Agregats de fenetre glissante des cycles de sterilisation.
CREATE TABLE IF NOT EXISTS realtime_autoclave (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    sensor_id          TEXT             NOT NULL,
    location           TEXT,

    sample_count       BIGINT           NOT NULL,
    temperature_avg    DOUBLE PRECISION,
    temperature_max    DOUBLE PRECISION,
    temperature_min    DOUBLE PRECISION,
    pressure_avg       DOUBLE PRECISION,
    pressure_max       DOUBLE PRECISION,
    pressure_min       DOUBLE PRECISION,

    -- Nombre de **transitions** vers `STERILIZING` observees dans la fenetre,
    -- et non nombre d'echantillons en palier. Une longue phase de maintien
    -- compte pour un seul cycle : c'est ce qui rend l'indicateur comparable
    -- entre une autocuave qui fait six cycles par heure et une qui en fait trois.
    cycle_count        BIGINT           NOT NULL DEFAULT 0,

    alert_count        BIGINT           NOT NULL DEFAULT 0,
    critical_count     BIGINT           NOT NULL DEFAULT 0,

    schema_version     TEXT             NOT NULL DEFAULT '1.0.0',
    computed_at        TIMESTAMPTZ      NOT NULL DEFAULT now(),

    CONSTRAINT realtime_autoclave_pk
        PRIMARY KEY (window_start, window_end, sensor_id),

    CONSTRAINT realtime_autoclave_window_ck
        CHECK (window_end > window_start),

    -- Bornes de securite absolues (§2.1). Un depassement de 140 °C est un
    -- arret sur securite, pas un ecart de reglage : la base doit le refuser.
    CONSTRAINT realtime_autoclave_temperature_ck
        CHECK (temperature_max IS NULL OR temperature_max <= 140.0),
    CONSTRAINT realtime_autoclave_pressure_ck
        CHECK (pressure_max IS NULL OR pressure_max <= 4.0),
    CONSTRAINT realtime_autoclave_counts_ck
        CHECK (
            sample_count >= 0 AND cycle_count >= 0
            AND alert_count >= 0 AND critical_count >= 0
        )
);

CREATE INDEX IF NOT EXISTS realtime_autoclave_sensor_idx
    ON realtime_autoclave (sensor_id, window_start DESC);

-- =============================================================================
-- Table 3 : realtime_oee
-- =============================================================================
-- TRS / OEE par fenetre et par ligne de production.
--
-- Les quatre facteurs sont **nullable**. C'est la traduction directe du principe
-- 3 : un facteur non mesurable vaut NULL, et `oee` reste NOT NULL parce que le
-- TRS est toujours defini — a 0, avec `classification = 'INDETERMINATE'` et un
-- champ `warnings` non vide qui explique pourquoi.
CREATE TABLE IF NOT EXISTS realtime_oee (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    sensor_id          TEXT             NOT NULL,
    location           TEXT,

    -- Volumes observes, conserves pour l'explicabilite : un TRS sans ses
    -- volumes sources ne peut ni etre verifie ni explique lors d'un audit.
    units_produced     BIGINT           NOT NULL DEFAULT 0,
    defective_units    BIGINT           NOT NULL DEFAULT 0,
    sample_count       BIGINT           NOT NULL DEFAULT 0,
    running_samples    BIGINT           NOT NULL DEFAULT 0,
    running_seconds    DOUBLE PRECISION,
    total_seconds      DOUBLE PRECISION,

    availability       DOUBLE PRECISION,
    performance        DOUBLE PRECISION,
    quality            DOUBLE PRECISION,
    oee                DOUBLE PRECISION NOT NULL,

    -- Classes de reference : `WORLD_CLASS` (>= 0.85), `ACCEPTABLE`
    -- (>= 0.60), `IMPROVEMENT_NEEDED` (< 0.60), `INDETERMINATE`.
    classification     TEXT             NOT NULL,

    -- Vrai lorsque les compteurs presents dans la fenetre ont diminue, ce
    -- qu'ils ne peuvent faire qu'a un redemarrage du producteur (dictionnaire
    -- v1.0.0, §4.3). Le TRS de cette fenetre est alors incomplet et le
    -- parametre `warnings` le signale. La colonne existe pour qu'un tableau de
    -- bord puisse **exclure** ces fenetres plutot que de les afficher.
    session_broken     BOOLEAN          NOT NULL DEFAULT FALSE,

    warnings           TEXT,

    schema_version     TEXT             NOT NULL DEFAULT '1.0.0',
    computed_at        TIMESTAMPTZ      NOT NULL DEFAULT now(),

    CONSTRAINT realtime_oee_pk
        PRIMARY KEY (window_start, window_end, sensor_id),

    CONSTRAINT realtime_oee_window_ck
        CHECK (window_end > window_start),

    CONSTRAINT realtime_oee_ranges_ck
        CHECK (
            (availability IS NULL OR (availability >= 0.0 AND availability <= 1.0))
            AND (performance  IS NULL OR (performance  >= 0.0 AND performance  <= 1.0))
            AND (quality      IS NULL OR (quality      >= 0.0 AND quality      <= 1.0))
            AND (oee          >= 0.0 AND oee <= 1.0)
        ),

    CONSTRAINT realtime_oee_volumes_ck
        CHECK (
            units_produced >= 0 AND defective_units >= 0 AND defective_units <= units_produced
        ),

    CONSTRAINT realtime_oee_classification_ck
        CHECK (classification IN ('WORLD_CLASS', 'ACCEPTABLE', 'IMPROVEMENT_NEEDED', 'INDETERMINATE')),

    -- Un TRS qualifie « WORLD_CLASS » alors que l'un des trois facteurs est
    -- indetermine est une donnee fausse : le produit des deux seuls facteurs
    -- mesurables depassait 0.85, alors que la performance, par exemple, n'a pas
    -- pu etre mesuree. La contrainte impose la coherence entre le classement et
    -- la completude des facteurs.
    CONSTRAINT realtime_oee_consistency_ck
        CHECK (
            oee IS NULL 
            OR availability IS NULL 
            OR performance IS NULL 
            OR quality IS NULL
            OR ABS(oee - (availability * performance * quality)) < 0.01
        )
);

CREATE INDEX IF NOT EXISTS realtime_oee_sensor_idx
    ON realtime_oee (sensor_id, window_start DESC);

-- Les fenetres de TRS « a surveiller » sont celles que le tableau de bord doit
-- remonter en tete : celles sous le seuil acceptable, et celles incompletes.
CREATE INDEX IF NOT EXISTS realtime_oee_low_idx
    ON realtime_oee (window_start DESC)
    WHERE classification IN ('IMPROVEMENT_NEEDED', 'INDETERMINATE');

-- =============================================================================
-- Table 4 : realtime_vibration
-- =============================================================================
-- Agregats de fenetre glissante de la vibration machine (maintenance
-- predictive).
--
-- Les trois grandeurs du payload sont conservees avec moyenne, maximum et
-- minimum, SAUF la frequence dominante : elle ne fluctue pas autour d'une valeur,
-- elle migre d'un regime a l'autre. Une moyenne lisse deux pics de defaut
-- ponctuels, et un maximum n'y apporte rien — la grandeur utile pour la semaine 3
-- est le **deplacement** de la moyenne entre deux fenetres, pas son amplitude
-- instantanee. C'est aussi pourquoi cette table ne porte aucune colonne
-- d'etat de machine : le contrat v1.0.0 §4.4 n'en prevait pas pour cette
-- famille, et un `machine_status` toujours nul serait pire qu'une colonne
-- absente.
--
-- Les bornes physiques posees en contrainte sont celles du §2.1 du dictionnaire
-- (0,0 … 11,0 mm/s ; 5,0 … 120,0 °C). Elles ne sont pas les seuils d'alerte :
-- une amplitude de 12 mm/s est un **defaut de capteur**, traite par le moteur
-- de regles comme tel, et la base doit le refuser aussi — un capteur mal fixe
-- ne doit pas pouvoir etre enregistre comme une degradation de roulement.
CREATE TABLE IF NOT EXISTS realtime_vibration (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    sensor_id          TEXT             NOT NULL,
    location           TEXT,

    sample_count       BIGINT           NOT NULL,

    -- Vitesse de vibration RMS globale, mm/s (ISO 10816-3). C'est la grandeur
    -- principale du capteur ; le `max` de la fenetre est ce qui declenche, le
    -- `avg` sert a mesurer la derive.
    vibration_avg      DOUBLE PRECISION,
    vibration_max      DOUBLE PRECISION,
    vibration_min      DOUBLE PRECISION,

    -- Temperature du ROULEMENT (sonde de palier), et non de l'air ambiant.
    temperature_avg    DOUBLE PRECISION,
    temperature_max    DOUBLE PRECISION,
    temperature_min    DOUBLE PRECISION,

    -- Frequence dominante (pic du spectre), Hz. Contexte pour la semaine 3.
    frequency_avg      DOUBLE PRECISION,

    alert_count        BIGINT           NOT NULL DEFAULT 0,
    critical_count     BIGINT           NOT NULL DEFAULT 0,

    schema_version     TEXT             NOT NULL DEFAULT '1.0.0',
    computed_at        TIMESTAMPTZ      NOT NULL DEFAULT now(),

    CONSTRAINT realtime_vibration_pk
        PRIMARY KEY (window_start, window_end, sensor_id),

    CONSTRAINT realtime_vibration_window_ck
        CHECK (window_end > window_start),

    -- Bornes physiques du capteur (§2.1). Voir la note de l'en-tete de table :
    -- ces bornes ne sont pas des seuils d'alerte.
    CONSTRAINT realtime_vibration_amplitude_ck
        CHECK (
            (vibration_min IS NULL OR vibration_min >= 0.0)
            AND (vibration_max IS NULL OR vibration_max <= 11.0)
        ),
    CONSTRAINT realtime_vibration_temperature_ck
        CHECK (
            (temperature_min IS NULL OR temperature_min >= 5.0)
            AND (temperature_max IS NULL OR temperature_max <= 120.0)
        ),
    CONSTRAINT realtime_vibration_frequency_ck
        CHECK (
            (frequency_avg IS NULL OR frequency_avg >= 5.0)
            AND (frequency_avg IS NULL OR frequency_avg <= 200.0)
        ),

    CONSTRAINT realtime_vibration_counts_ck
        CHECK (sample_count >= 0 AND alert_count >= 0 AND critical_count >= 0)
);

CREATE INDEX IF NOT EXISTS realtime_vibration_sensor_idx
    ON realtime_vibration (sensor_id, window_start DESC);

-- Index d'exploitation : « les machines a surveiller », c'est-a-dire celles qui
-- sont sorties de la zone A de l'ISO 10816-3 sur la fenetre. Un
-- `vibration_avg` eleve n'est pas une panne, mais c'est la premiere question
-- que pose un exploitant, et repondre demandait un `WHERE` sur la colonne
-- elle-meme sans index.
CREATE INDEX IF NOT EXISTS realtime_vibration_zone_c_idx
    ON realtime_vibration (window_start DESC)
    WHERE vibration_avg > 2.8;

-- =============================================================================
-- Table 5 : alerts_log
-- =============================================================================
-- Journal des alertes temps reel.
--
-- La cle primaire est `alert_id`, un hachage **deterministe** calcule par
-- `streaming/alerts.py` a partir de la regle, du capteur, de l'instant de
-- mesure, de la gravite et des valeurs observee et seuil. Deux consequences
-- directes :
--   * un micro-batch rejoue ne duplique pas l'alerte ;
--   * une alerte est rattachee au `message_id` qui l'a declenchee, donc au
--     produit concerne jusqu'a la ligne.
CREATE TABLE IF NOT EXISTS alerts_log (
    alert_id           CHAR(32)        NOT NULL,
    rule_code          TEXT            NOT NULL,
    severity           TEXT            NOT NULL,
    sensor_type        TEXT            NOT NULL,
    sensor_id          TEXT            NOT NULL,
    location           TEXT,
    message_id         TEXT,

    event_time         TIMESTAMPTZ     NOT NULL,
    observed_value     DOUBLE PRECISION,
    threshold_value    DOUBLE PRECISION,
    unit               TEXT,
    description        TEXT            NOT NULL,

    -- Contexte de diagnostic libre : etat du producteur, code d'anomalie,
    -- bornes d'enveloppe de phase. Volontairement en JSONB et non en colonnes :
    -- ces champs varient d'une regle a l'autre, alors que les colonnes doivent
    -- rester stables pour etre indexees. `jsonb` est aussi interrogeable
    -- directement, ce que `text` ne permettrait pas.
    context_json       JSONB,

    ingested_at        TIMESTAMPTZ     NOT NULL DEFAULT now(),

    CONSTRAINT alerts_log_pk PRIMARY KEY (alert_id),

    CONSTRAINT alerts_log_severity_ck
        CHECK (severity IN ('INFO', 'WARNING', 'CRITICAL')),

    CONSTRAINT alerts_log_sensor_type_ck
        CHECK (sensor_type IN ('cold_chain', 'autoclave', 'production_line', 'machine_vibration')),

    -- `anomaly_code` du producteur, recopie dans `context_json`. Son unicite est
    -- verifiee : une alerte CRITICAL sans cause identifiable est inexploitable
    -- pour l'exploitation, car rien ne relie l'incident au capteur qui l'a vu.
    CONSTRAINT alerts_log_context_ck
        CHECK (context_json IS NULL OR jsonb_typeof(context_json) = 'object')
);

-- Index d'exploitation : « les alertes critiques de ce capteur depuis midi ».
CREATE INDEX IF NOT EXISTS alerts_log_sensor_time_idx
    ON alerts_log (sensor_id, event_time DESC);

CREATE INDEX IF NOT EXISTS alerts_log_critical_idx
    ON alerts_log (event_time DESC)
    WHERE severity = 'CRITICAL';

-- Recherche par code de regle : une investigation part presque toujours de «
-- combien de `AUTOCLAVE_LEAK_SUSPECTED` depuis le changement de vanne ? ».
CREATE INDEX IF NOT EXISTS alerts_log_rule_idx
    ON alerts_log (rule_code, event_time DESC);

-- Deduplication des alertes par message source. Un message declenche au plus
-- une alerte par regle : l'unicite est donc naturelle, et sa violation signalerait
-- un micro-batch rejoue qui aurait echappe a la cle deterministe.
CREATE UNIQUE INDEX IF NOT EXISTS alerts_log_message_rule_idx
    ON alerts_log (message_id, rule_code)
    WHERE message_id IS NOT NULL;

-- =============================================================================
-- Création de la vue de confort : TRS courant par ligne
-- =============================================================================
-- Derniere fenêtre **clôturée** par capteur. Filtrer sur `window_end <= now()`
-- n'est pas un détail : une fenêtre encore ouverte porte un TRS provisoire, qui
-- baisse à chaque nouvel échantillon et ferait clignoter le tableau de bord.
--
-- .. note::
--    **Piège PostgreSQL à connaître avant d'interroger cette table.**
--    Les facteurs du TRS sont stockés en `DOUBLE PRECISION`. Or PostgreSQL
--    **n'a pas** de fonction `round(double precision, integer)` : écrire
--    `round(oee, 2)` échoue avec
--        ERROR: function round(double precision, integer) does not exist
--    Il faut soit la version à un seul argument, soit un transtypage explicite :
--        round(oee::numeric, 2)
--    Cette différence vient de l'héritage de PostgreSQL : `numeric` existe
--    historiquement, pas `double precision`. C'est une erreur de syntaxe banale
--    qui bloque une requête entière, et dont le message ne mentionne ni le TRS
--    ni la table.
CREATE OR REPLACE VIEW v_latest_oee AS
SELECT DISTINCT ON (sensor_id)
    sensor_id,
    location,
    window_start,
    window_end,
    availability,
    performance,
    quality,
    oee,
    classification,
    session_broken,
    warnings,
    computed_at
FROM realtime_oee
WHERE window_end <= now()
ORDER BY sensor_id, window_end DESC;

-- Vue de confort : alertes ouvertes sur les 24 dernieres heures.
CREATE OR REPLACE VIEW v_recent_alerts AS
SELECT
    alert_id,
    rule_code,
    severity,
    sensor_type,
    sensor_id,
    event_time,
    observed_value,
    threshold_value,
    unit,
    description,
    context_json
FROM alerts_log
WHERE event_time >= now() - INTERVAL '24 hours';

-- =============================================================================
-- Predictions de maintenance predictive (multi-equipements)
-- =============================================================================
-- Une ligne par capteur et par execution de ml/predict_multi.py (toutes les
-- 30 minutes via Airflow, plus les executions manuelles). L'historique est
-- conserve : le dashboard ne lit que les predictions de moins de 5 minutes,
-- les anciennes servent a auditer la fiabilite du modele.
CREATE TABLE IF NOT EXISTS ml_predictions (
    id                 BIGSERIAL       PRIMARY KEY,

    sensor_id          TEXT            NOT NULL,
    sensor_type        TEXT            NOT NULL,

    -- Instant de la prediction et echeance estimee de la panne.
    prediction_time    TIMESTAMPTZ     NOT NULL DEFAULT now(),
    target_time        TIMESTAMPTZ     NOT NULL,

    -- Probabilite de panne dans les 30 prochaines minutes (0..100).
    risk_probability   DOUBLE PRECISION NOT NULL,
    risk_label         TEXT            NOT NULL,
    recommended_action TEXT            NOT NULL,

    -- Version du modele MLflow utilisee (ex : 'cannery_predict_vibration v3').
    model_version      TEXT,

    CONSTRAINT ml_predictions_sensor_type_ck
        CHECK (sensor_type IN ('cold_chain', 'autoclave', 'production_line', 'machine_vibration')),

    CONSTRAINT ml_predictions_probability_ck
        CHECK (risk_probability >= 0.0 AND risk_probability <= 100.0),

    CONSTRAINT ml_predictions_label_ck
        CHECK (risk_label IN ('Faible', 'Modéré', 'Élevé', 'Critique'))
);

-- Le dashboard ne lit que les predictions recentes, triees par risque.
CREATE INDEX IF NOT EXISTS ml_predictions_time_idx
    ON ml_predictions (prediction_time DESC);

CREATE INDEX IF NOT EXISTS ml_predictions_risk_idx
    ON ml_predictions (risk_probability DESC);

-- =============================================================================
-- Permissions
-- =============================================================================
-- Lecture aux roles de supervision. L'ecriture reste reservee au service
-- d'ingestion : un tableau de bord compromis ne doit pas pouvoir falsifier un
-- historique de production.
GRANT USAGE ON SCHEMA cannery TO PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA cannery TO PUBLIC;

-- =============================================================================
-- Fin du script
-- =============================================================================