# Entrepôt Analytique — Smart Cannery Pipeline

Ce dossier contient les composants du modèle en étoile (star schema) pour l'entrepôt analytique du pipeline Smart Cannery.

## Contenu

- `init_star_schema.sql` : Script SQL pour créer le schéma `warehouse` avec les tables de dimensions et la table de faits.
- `etl_load_star.py` : Script Python d'extraction, transformation et chargement (ETL) pour peupler le modèle en étoile à partir des tables opérationnelles (`cannery.realtime_*` et `cannery.alerts_log`).

## Prérequis

- PostgreSQL 16+
- Python 3.11+
- Package Python `psycopg2-binary` (installé via `requirements.txt` du projet racine)

## Installation

1. S'assurer que la base de données PostgreSQL est en cours d'exécution et accessible.
2. Exécuter le script SQL pour créer le schéma et les tables :

   ```bash
   psql -h localhost -p 5432 -U postgres -d smartcannery -f warehouse/init_star_schema.sql
   ```

   Adapter les paramètres de connexion (`-h`, `-p`, `-U`, `-d`) selon votre environnement.

## Utilisation

Le script ETL peut être exécuté manuellement ou planifié (par exemple via Airflow) :

```bash
python warehouse/etl_load_star.py --date 2026-10-06
```

Si l'argument `--date` est omis, le script traite la veille (date d'exécution moins un jour).

## Fonctionnement

### Modèle en étoile

- **Schème** : `warehouse`
- **Table de faits** : `warehouse.fact_mesures`
  - Granularité : une ligne par fenêtre de temps (`window_start`, `window_end`) et par capteur (`capteur_sk`).
  - Contient les mesures agrégées provenant des tables `cannery.realtime_*` ainsi que les comptages d'alertes.
  - Clés étrangères vers les dimensions :
    - `temps_sk` → `warehouse.dim_temps`
    - `capteur_sk` → `warehouse.dim_capteur`
    - `alerte_sk` → `warehouse.dim_alerte` (clé de l'alerte la plus sévère dans la fenêtre, `NULL` si aucune)
    - `production_sk` → `warehouse.dim_production`
- **Tables de dimensions** :
  - `warehouse.dim_temps` : attributs granulaires de la date et de l'heure (heure, minute, jour de la semaine, etc.).
  - `warehouse.dim_capteur` : caractéristiques des capteurs IoT (`sensor_id`, `location`, `sensor_type`).
  - `warehouse.dim_alerte` : types d'alertes générées par le système (`rule_code`, `severity`, `sensor_type`).
  - `warehouse.dim_production` : lignes de production et leur cadence (à renseigner ultérieurement).

### ETL

Le script `etl_load_star.py` effectue les étapes suivantes :

1. **Chargement des dimensions** :
   - `dim_capteur` : capteurs distincts provenant de l'union des tables `realtime_*`.
   - `dim_production` : localisations distinctes (utilisées comme lignes de production).
   - `dim_alerte` : combinaisons distinctes de `rule_code`, `severity`, `sensor_type` provenant de `cannery.alerts_log`.
   - `dim_temps` : chargée à la volée pour chaque fenêtre traitée (optimisable par précalcul).

2. **Chargement des faits** :
   - Pour chaque table de réalité (`realtime_cold_chain`, `realtime_autoclave`, `realtime_oee`, `realtime_vibration`) :
     - Extraction des fenêtres de la période spécifiée (par défaut, la veille).
     - Recherche des clés étrangères dans les dimensions.
     - Détermination de l'alerte la plus sévère dans la fenêtre (via `cannery.alerts_log`).
     - Insertion ou mise à jour (`UPSERT`) dans `fact_mesures` basé sur l'unicité de `(window_start, window_end, capteur_sk)`.

## Notes

- Le script est **idempotent** : il peut être réexécuté sans créer de doublons grâce à l'utilisation de `ON CONFLICT DO NOTHING` pour les dimensions et à une logique d'UPSERT pour la table de faits.
- Aucune modification n'est apportée aux schémas existants (`cannery.realtime_*` et `cannery.alerts_log`).
- Les mesures spécifiques à chaque type de capteur sont stockées dans des colonnes dédiées (avec des suffixes comme `_cold`, `_auto`, etc.) afin de préserver un schéma cohérent.
- La colonne `alerte_sk` fait référence à l'alerte la plus sévère (criticité > warning > info) et la plus récente dans la fenêtre. Si aucune alerte n'est présente, la valeur est `NULL`.

## Exemple de requête de vérification

Après chargement, vous pouvez vérifier que les données ont été correctement insérées :

```sql
-- Compter les faits par jour et par type de capteur
SELECT
    dt.date,
    dc.sensor_type,
    COUNT(*) AS nb_faits
FROM warehouse.fact_mesures fm
JOIN warehouse.dim_temps dt ON fm.temps_sk = dt.temps_sk
JOIN warehouse.dim_capteur dc ON fm.capteur_sk = dc.capteur_sk
WHERE dt.date = '2026-10-06'
GROUP BY dt.date, dc.sensor_type
ORDER BY dt.date, dc.sensor_type;
```

Cette requête doit retourner un nombre de faits égal au nombre de fenêtres traitées pour chaque type de capteur le jour donné.