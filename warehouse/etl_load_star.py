#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Smart Cannery Pipeline — ETL vers le modèle en étoile (warehouse)

Ce script charge les données des tables cannery.realtime_* et cannery.alerts_log
dans le schéma warehouse avec un modèle en étoile.

Il est conçu pour être idempotent et exécuté quotidiennement (par Airflow).
"""

import os
import sys
import logging
from datetime import datetime, timedelta, time
import psycopg2
from psycopg2.extras import RealDictCursor

# Flush immediat des logs pour Airflow
sys.stdout.reconfigure(line_buffering=True)
sys.stderr.reconfigure(line_buffering=True)

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

# Variables d'environnement pour la connexion PostgreSQL
DB_HOST = os.getenv('PGHOST', 'localhost')
DB_PORT = os.getenv('PGPORT', '5432')
DB_NAME = os.getenv('PGDATABASE', 'cannery')
DB_USER = os.getenv('PGUSER', 'cannery')
DB_PASSWORD = os.getenv('PGPASSWORD', 'cannery')

def get_connection():
    """Établit une connexion à la base de données PostgreSQL."""
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            connect_timeout=30,
            options='-c statement_timeout=300000',
        )
        conn.autocommit = True
        return conn
    except Exception as e:
        logger.error(f"Erreur de connexion à la base de données: {e}")
        sys.exit(1)

def load_dim_temps(conn, target_date):
    """
    Charge la dimension temps pour la date donnée.
    Cette fonction est idempotente grâce à ON CONFLICT DO NOTHING.
    """
    with conn.cursor() as cur:
        # Nous allons créer une entrée pour chaque minute de la journée ?
        # Mais notre grain dans la table de faits est par fenêtre (window_start, window_end).
        # Nous allons plutôt créer des entrées au fur et à mesure des fenêtres traitées.
        # Pour simplifier, nous allons créer une entrée pour la date et l'heure de chaque fenêtre.
        # Cependant, pour éviter de créer trop d'entrées, nous allons nous baser sur les fenêtres réelles.
        # Cette approche est moins efficace mais plus simple pour un démarrage.
        # Une meilleure approche serait de précharger une table de temps complète.
        # Pour ce script, nous allons charger les temps au besoin dans le chargement des faits.
        pass  # Nous allons gérer le temps dans le chargement des faits

def load_dim_capteur(conn):
    """
    Charge la dimension capteur à partir des tables réelles.
    """
    with conn.cursor() as cur:
        # Requête pour obtenir tous les capteurs distincts des tables réelles
        query = """
        SELECT DISTINCT sensor_id, location, sensor_type
        FROM (
            SELECT sensor_id, location, 'cold_chain' AS sensor_type FROM cannery.realtime_cold_chain
            UNION ALL
            SELECT sensor_id, location, 'autoclave' AS sensor_type FROM cannery.realtime_autoclave
            UNION ALL
            SELECT sensor_id, location, 'production_line' AS sensor_type FROM cannery.realtime_oee
            UNION ALL
            SELECT sensor_id, location, 'machine_vibration' AS sensor_type FROM cannery.realtime_vibration
        ) AS all_sensors
        """
        cur.execute(query)
        sensors = cur.fetchall()
        
        for sensor_id, location, sensor_type in sensors:
            # Description optionnelle : on peut la laisser vide ou la construire
            description = f"Capteur {sensor_id} de type {sensor_type} situé à {location}"
            try:
                cur.execute(
                    """
                    INSERT INTO warehouse.dim_capteur (sensor_id, location, sensor_type, description)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (sensor_id) DO NOTHING
                    """,
                    (sensor_id, location, sensor_type, description)
                )
            except Exception as e:
                logger.error(f"Erreur lors de l'insertion du capteur {sensor_id}: {e}")
        conn.commit()
        logger.info(f"Dimension capteur chargée : {len(sensors)} capteurs traités")

def load_dim_production(conn):
    """
    Charge la dimension production à partir des localisations des tables réelles.
    On utilise la location comme ligne de production.
    """
    with conn.cursor() as cur:
        query = """
        SELECT DISTINCT location
        FROM (
            SELECT location FROM cannery.realtime_cold_chain
            UNION ALL
            SELECT location FROM cannery.realtime_autoclave
            UNION ALL
            SELECT location FROM cannery.realtime_oee
            UNION ALL
            SELECT location FROM cannery.realtime_vibration
        ) AS all_locations
        WHERE location IS NOT NULL
        """
        cur.execute(query)
        locations = cur.fetchall()
        
        for (location,) in locations:
            try:
                cur.execute(
                    """
                    INSERT INTO warehouse.dim_production (ligne_production, cadence)
                    VALUES (%s, %s)
                    ON CONFLICT (ligne_production) DO NOTHING
                    """,
                    (location, None)  # cadence à remplir ultérieurement si nécessaire
                )
            except Exception as e:
                logger.error(f"Erreur lors de l'insertion de la ligne de production {location}: {e}")
        conn.commit()
        logger.info(f"Dimension production chargée : {len(locations)} lignes traitées")

def load_dim_alerte(conn):
    """
    Charge la dimension alerte à partir de la table cannery.alerts_log.
    """
    with conn.cursor() as cur:
        query = """
        SELECT DISTINCT rule_code, severity, sensor_type, description
        FROM cannery.alerts_log
        """
        cur.execute(query)
        alerts = cur.fetchall()
        
        for rule_code, severity, sensor_type, description in alerts:
            try:
                cur.execute(
                    """
                    INSERT INTO warehouse.dim_alerte (rule_code, severity, sensor_type, description)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (rule_code, severity, sensor_type) DO NOTHING
                    """,
                    (rule_code, severity, sensor_type, description)
                )
            except Exception as e:
                logger.error(f"Erreur lors de l'insertion de l'alerte {rule_code}: {e}")
        conn.commit()
        logger.info(f"Dimension alerte chargée : {len(alerts)} alertes traitées")

def get_or_create_temps_sk(conn, window_start):
    """
    Récupère ou crée la clé surrogate pour un timestamp donné.
    Cette fonction est appelée pour chaque fenêtre traitée.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        # Extraire les composantes de la date et de l'heure
        dt = window_start
        date_part = dt.date()
        heure = dt.hour
        minute = dt.minute
        jour_semaine = dt.isoweekday()  # 1-7, lundi=1
        jour_mois = dt.day
        mois = dt.month
        trimestre = (mois - 1) // 3 + 1
        annee = dt.year
        jour_annee = dt.timetuple().tm_yday
        semaine_annee = dt.isocalendar()[1]  # numéro de semaine ISO
        est_weekend = (jour_semaine in [6, 7])
        # est_ferie : à implémenter selon un calendrier, pour l'instant NULL
        
        try:
            cur.execute(
                """
                INSERT INTO warehouse.dim_temps (
                    date, heure, minute, jour_semaine, jour_mois, mois,
                    trimestre, annee, jour_annee, semaine_annee, est_weekend, est_ferie
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (date, heure, minute) DO NOTHING
                RETURNING temps_sk
                """,
                (date_part, heure, minute, jour_semaine, jour_mois, mois,
                 trimestre, annee, jour_annee, semaine_annee, est_weekend, None)
            )
            result = cur.fetchone()
            if result:
                return result['temps_sk']
            else:
                # Si pas d'insertion (conflit), on récupère la clé existante
                cur.execute(
                    """
                    SELECT temps_sk FROM warehouse.dim_temps
                    WHERE date = %s AND heure = %s AND minute = %s
                    """,
                    (date_part, heure, minute)
                )
                result = cur.fetchone()
                return result['temps_sk']
        except Exception as e:
            logger.error(f"Erreur lors de la récupération/création du temps pour {window_start}: {e}")
            raise

def get_capteur_sk(conn, sensor_id, sensor_type):
    """
    Récupère la clé surrogate pour un capteur donné.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        try:
            cur.execute(
                """
                SELECT capteur_sk FROM warehouse.dim_capteur
                WHERE sensor_id = %s AND sensor_type = %s
                """,
                (sensor_id, sensor_type)
            )
            result = cur.fetchone()
            if result:
                return result['capteur_sk']
            else:
                logger.error(f"Capteur non trouvé en dimension : {sensor_id} ({sensor_type})")
                return None
        except Exception as e:
            logger.error(f"Erreur lors de la récupération du capteur {sensor_id}: {e}")
            return None

def get_production_sk(conn, location):
    """
    Récupère la clé surrogate pour une ligne de production donnée.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        try:
            cur.execute(
                """
                SELECT production_sk FROM warehouse.dim_production
                WHERE ligne_production = %s
                """,
                (location,)
            )
            result = cur.fetchone()
            if result:
                return result['production_sk']
            else:
                logger.warning(f"Ligne de production non trouvée en dimension : {location}")
                return None
        except Exception as e:
            logger.error(f"Erreur lors de la récupération de la ligne de production {location}: {e}")
            return None

def get_alerte_sk(conn, window_start, window_end, sensor_id):
    """
    Détermine la clé surrogate de l'alerte la plus sévère dans la fenêtre pour le capteur donné.
    Retourne NULL s'il n'y a pas d'alerte.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        try:
            # On cherche les alertes dans la fenêtre pour ce capteur
            cur.execute(
                """
                SELECT alert_id, rule_code, severity, sensor_type, description
                FROM cannery.alerts_log
                WHERE sensor_id = %s
                  AND event_time >= %s AND event_time < %s
                ORDER BY 
                    CASE severity 
                        WHEN 'CRITICAL' THEN 3
                        WHEN 'WARNING' THEN 2
                        WHEN 'INFO' THEN 1
                        ELSE 0
                    END DESC,
                    event_time DESC
                LIMIT 1
                """,
                (sensor_id, window_start, window_end)
            )
            alert = cur.fetchone()
            if alert:
                # On s'assure que l'alerte existe en dimension (elle devrait, car on a chargé la dimension)
                # On récupère la clé surrogate
                cur.execute(
                    """
                    SELECT alerte_sk FROM warehouse.dim_alerte
                    WHERE rule_code = %s AND severity = %s AND sensor_type = %s
                    """,
                    (alert['rule_code'], alert['severity'], alert['sensor_type'])
                )
                result = cur.fetchone()
                if result:
                    return result['alerte_sk']
                else:
                    logger.warning(f"Alerte trouvée dans les logs mais pas en dimension : {alert['rule_code']}")
                    return None
            return None
        except Exception as e:
            logger.error(f"Erreur lors de la recherche d'alerte pour {sensor_id} entre {window_start} et {window_end}: {e}")
            return None

def load_fact_mesures(conn, start_date, end_date):
    """
    Charge la table de faits pour la période donnée [start_date, end_date).
    """
    logger.info(f"Chargement des faits du {start_date} au {end_date}")
    
    # Nous allons traiter chaque table de réalité séparément
    tables = [
        ('realtime_cold_chain', 'cold_chain'),
        ('realtime_autoclave', 'autoclave'),
        ('realtime_oee', 'production_line'),
        ('realtime_vibration', 'machine_vibration')
    ]
    
    total_rows = 0
    
    for table_name, sensor_type in tables:
        logger.info(f"Traitement de la table {table_name}")
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Requête pour récupérer les fenêtres de la période
            query = f"""
            SELECT * FROM cannery.{table_name}
            WHERE window_start >= %s AND window_start < %s
            """
            cur.execute(query, (start_date, end_date))
            rows = cur.fetchall()
            
            for row in rows:
                try:
                    # Obtenir les clés surrogate
                    temps_sk = get_or_create_temps_sk(conn, row['window_start'])
                    capteur_sk = get_capteur_sk(conn, row['sensor_id'], sensor_type)
                    production_sk = get_production_sk(conn, row['location'])
                    alerte_sk = get_alerte_sk(conn, row['window_start'], row['window_end'], row['sensor_id'])
                    
                    # Préparer les données pour l'insertion/mise à jour
                    # On initialise tous les champs à None, puis on les remplisse selon le type de capteur
                    data = {
                        'temps_sk': temps_sk,
                        'capteur_sk': capteur_sk,
                        'alerte_sk': alerte_sk,
                        'production_sk': production_sk,
                        'window_start': row['window_start'],
                        'window_end': row['window_end'],
                        'sample_count': row['sample_count'],
                        # Métriques cold_chain
                        'temperature_avg_cold': row.get('temperature_avg') if sensor_type == 'cold_chain' else None,
                        'temperature_max_cold': row.get('temperature_max') if sensor_type == 'cold_chain' else None,
                        'temperature_min_cold': row.get('temperature_min') if sensor_type == 'cold_chain' else None,
                        'humidity_avg_cold': row.get('humidity_avg') if sensor_type == 'cold_chain' else None,
                        'humidity_max_cold': row.get('humidity_max') if sensor_type == 'cold_chain' else None,
                        'humidity_min_cold': row.get('humidity_min') if sensor_type == 'cold_chain' else None,
                        'excursion_seconds': row.get('excursion_seconds') if sensor_type == 'cold_chain' else None,
                        # Métriques autoclave
                        'temperature_avg_auto': row.get('temperature_avg') if sensor_type == 'autoclave' else None,
                        'temperature_max_auto': row.get('temperature_max') if sensor_type == 'autoclave' else None,
                        'temperature_min_auto': row.get('temperature_min') if sensor_type == 'autoclave' else None,
                        'pressure_avg_auto': row.get('pressure_avg') if sensor_type == 'autoclave' else None,
                        'pressure_max_auto': row.get('pressure_max') if sensor_type == 'autoclave' else None,
                        'pressure_min_auto': row.get('pressure_min') if sensor_type == 'autoclave' else None,
                        'cycle_count': row.get('cycle_count') if sensor_type == 'autoclave' else None,
                        # Métriques OEE
                        'units_produced': row.get('units_produced') if sensor_type == 'production_line' else None,
                        'defective_units': row.get('defective_units') if sensor_type == 'production_line' else None,
                        'running_samples': row.get('running_samples') if sensor_type == 'production_line' else None,
                        'running_seconds': row.get('running_seconds') if sensor_type == 'production_line' else None,
                        'total_seconds': row.get('total_seconds') if sensor_type == 'production_line' else None,
                        'availability': row.get('availability') if sensor_type == 'production_line' else None,
                        'performance': row.get('performance') if sensor_type == 'production_line' else None,
                        'quality': row.get('quality') if sensor_type == 'production_line' else None,
                        'oee': row.get('oee') if sensor_type == 'production_line' else None,
                        'classification': row.get('classification') if sensor_type == 'production_line' else None,
                        'session_broken': row.get('session_broken') if sensor_type == 'production_line' else None,
                        'warnings': row.get('warnings') if sensor_type == 'production_line' else None,
                        # Métriques vibration
                        'vibration_avg': row.get('vibration_avg') if sensor_type == 'machine_vibration' else None,
                        'vibration_max': row.get('vibration_max') if sensor_type == 'machine_vibration' else None,
                        'vibration_min': row.get('vibration_min') if sensor_type == 'machine_vibration' else None,
                        'temperature_avg_vib': row.get('temperature_avg') if sensor_type == 'machine_vibration' else None,
                        'temperature_max_vib': row.get('temperature_max') if sensor_type == 'machine_vibration' else None,
                        'temperature_min_vib': row.get('temperature_min') if sensor_type == 'machine_vibration' else None,
                        'frequency_avg': row.get('frequency_avg') if sensor_type == 'machine_vibration' else None,
                        # Comptages d'alertes
                        'alert_count': row.get('alert_count', 0),
                        'critical_count': row.get('critical_count', 0),
                        # Métadonnées
                        'schema_version': row.get('schema_version', '1.0.0'),
                        'computed_at': row.get('computed_at', datetime.now())
                    }
                    
                    # Insertion ou mise à jour en fonction du conflit sur (window_start, window_end, sensor_id)
                    # On doit d'abord s'assurer que la contrainte d'unicité existe (elle est créée dans le script SQL)
                    # On utilise les colonnes window_start, window_end, capteur_sk comme clé naturelle ?
                    # Mais note : le même sensor_id peut avoir deux capteur_sk différents si le sensor_type change ? Non, car le sensor_type est fixé par la table source.
                    # On va utiliser (window_start, window_end, capteur_sk) comme clé naturelle pour éviter les doublons.
                    # Cependant, la contrainte d'unicité dans le SQL est sur (window_start, window_end, sensor_id) mais on ne stocke pas sensor_id dans la table de faits.
                    # On va donc ajouter une contrainte sur (window_start, window_end, capteur_sk) ou utiliser le sensor_id depuis la dimension ?
                    # Pour simplifier, on va ajouter une colonne sensor_id en dénormalisé pour faciliter le débogage et la contrainte d'unicité.
                    # Mais pour respecter le modèle étoile, on ne devrait pas dénormaliser.
                    # On va plutôt créer une contrainte d'unicité sur (window_start, window_end, capteur_sk) car un capteur (dimension) ne peut apparaître qu'une fois par fenêtre.
                    # On va modifier la table de faits pour ajouter cette contrainte si elle n'existe pas.
                    # Cependant, pour rester dans le cadre du script existant, on suppose que la contrainte d'unicité est déjà sur (window_start, window_end, capteur_sk) via une index unique.
                    # En fait, dans le SQL d'initialisation, on n'a pas créé cette contrainte. On va donc l'ajouter dynamiquement si besoin, mais pour éviter les complications,
                    # on va faire un UPSERT basé sur les trois colonnes : window_start, window_end, capteur_sk.
                    # On va d'abord vérifier si la ligne existe, puis mettre à jour ou insérer.
                    
                    # Vérifier l'existence
                    cur.execute(
                        """
                        SELECT mesure_sk FROM warehouse.fact_mesures
                        WHERE window_start = %s AND window_end = %s AND capteur_sk = %s
                        """,
                        (row['window_start'], row['window_end'], capteur_sk)
                    )
                    existing = cur.fetchone()
                    
                    if existing:
                        # Mise à jour
                        set_clause = ", ".join([f"{key} = %s" for key in data.keys()])
                        update_query = f"""
                        UPDATE warehouse.fact_mesures
                        SET {set_clause}
                        WHERE window_start = %s AND window_end = %s AND capteur_sk = %s
                        """
                        values = list(data.values()) + [row['window_start'], row['window_end'], capteur_sk]
                        cur.execute(update_query, values)
                        logger.debug(f"Fait mis à jour pour {row['sensor_id']} entre {row['window_start']} et {row['window_end']}")
                    else:
                        # Insertion
                        columns = ", ".join(data.keys())
                        placeholders = ", ".join(["%s"] * len(data))
                        insert_query = f"""
                        INSERT INTO warehouse.fact_mesures ({columns})
                        VALUES ({placeholders})
                        """
                        cur.execute(insert_query, list(data.values()))
                        logger.debug(f"Fait inséré pour {row['sensor_id']} entre {row['window_start']} et {row['window_end']}")
                    
                    total_rows += 1
                    
                except Exception as e:
                    logger.error(f"Erreur lors du traitement de la ligne pour {row.get('sensor_id', 'inconnu')}: {e}")
                    conn.rollback()
                    continue
            
            conn.commit()
            logger.info(f"Table {table_name} traitée : {len(rows)} lignes lues, {total_rows} faits accumulés")
    
    logger.info(f"Chargement des faits terminé : {total_rows} faits insérés/mis à jour")
    return total_rows

def main():
    """Fonction principale du script ETL."""
    import argparse
    
    parser = argparse.ArgumentParser(description='ETL vers le modèle en étoile Smart Cannery')
    parser.add_argument('--date', type=str, help='Date à traiter (format YYYY-MM-DD), défaut hier')
    args = parser.parse_args()
    
    if args.date:
        try:
            target_date = datetime.strptime(args.date, '%Y-%m-%d').date()
        except ValueError:
            logger.error("Format de date invalide. Utilisez YYYY-MM-DD")
            sys.exit(1)
    else:
        target_date = (datetime.now() - timedelta(days=1)).date()
    
    start_date = datetime.combine(target_date, time.min)
    end_date = datetime.combine(target_date + timedelta(days=1), time.min)
    
    logger.info(f"Début de l'ETL pour la date {target_date}")
    
    conn = get_connection()
    try:
        # Charger les dimensions
        load_dim_capteur(conn)
        load_dim_production(conn)
        load_dim_alerte(conn)
        # Le temps est chargé à la volée dans get_or_create_temps_sk
        
        # Charger les faits
        load_fact_mesures(conn, start_date, end_date)
        
        logger.info("ETL terminé avec succès")
    except Exception as e:
        logger.error(f"ETL échoué : {e}")
        conn.rollback()
        sys.exit(1)
    finally:
        conn.close()

if __name__ == '__main__':
    main()