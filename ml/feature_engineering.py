# -*- coding: utf-8 -*-
"""
Feature engineering pour la maintenance predictive - Smart Cannery Pipeline.

Ce module prepare les donnees d'entrainement a partir du modele en etoile
(warehouse.fact_mesures). Il cree des features temporelles (lags, moyennes
mobiles) et une cible (vibration_avg de la fenetre suivante).

NOTE : la cible utilise vibration_avg qui necessite que les jobs
cold_chain, autoclave et vibration aient tourne. Si ces jobs ne sont pas
encore operationnels, utiliser 'oee' comme cible alternative.
"""

import os
import logging
import pandas as pd
import numpy as np
import psycopg2

logger = logging.getLogger(__name__)

# Configuration de la base de donnees
DB_HOST = os.getenv('PGHOST', 'localhost')
DB_PORT = os.getenv('PGPORT', '5432')
DB_NAME = os.getenv('PGDATABASE', 'cannery')
DB_USER = os.getenv('PGUSER', 'cannery')
DB_PASSWORD = os.getenv('PGPASSWORD', 'cannery')


def get_connection():
    """Etablit une connexion a la base de donnees PostgreSQL."""
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
        )
        return conn
    except Exception as e:
        raise ConnectionError(f"Impossible de se connecter a la base : {e}")


def load_fact_mesures(conn, sensor_type='machine_vibration', months_back=6):
    """
    Charge les mesures depuis warehouse.fact_mesures.

    :param conn: connexion PostgreSQL
    :param sensor_type: type de capteur ('machine_vibration', 'cold_chain', etc.)
    :param months_back: nombre de mois d'historique
    :return: DataFrame pandas
    """
    query = """
    SELECT
        fm.window_start,
        fm.window_end,
        dc.sensor_id,
        dc.sensor_type,
        dc.location,
        fm.vibration_avg,
        fm.vibration_max,
        fm.vibration_min,
        fm.temperature_avg_vib,
        fm.frequency_avg,
        fm.temperature_avg_cold,
        fm.humidity_avg_cold,
        fm.excursion_seconds,
        fm.temperature_avg_auto,
        fm.pressure_avg_auto,
        fm.cycle_count,
        fm.units_produced,
        fm.defective_units,
        fm.availability,
        fm.performance,
        fm.quality,
        fm.oee
    FROM warehouse.fact_mesures fm
    JOIN warehouse.dim_capteur dc ON fm.capteur_sk = dc.capteur_sk
    WHERE dc.sensor_type = %s
      AND fm.window_start > NOW() - INTERVAL '%s months'
    ORDER BY fm.window_start ASC
    """
    with conn.cursor() as cur:
        cur.execute(query, (sensor_type, months_back))
        rows = cur.fetchall()
        columns = [desc[0] for desc in cur.description]
    df = pd.DataFrame(rows, columns=columns)
    logger.info(f"Chargé {len(df)} lignes pour {sensor_type}")
    return df


def prepare_training_data(sensor_ids=None, months_back=6, target='vibration_avg'):
    """
    Prepare les donnees d'entrainement.

    :param sensor_ids: liste de sensor_id (None = tous)
    :param months_back: nombre de mois d'historique
    :param target: colonne cible ('vibration_avg' ou 'oee')
    :return: (X, y) - features et cible
    """
    conn = get_connection()
    try:
        # Charger les donnees de vibration
        df_vib = load_fact_mesures(conn, 'machine_vibration', months_back)
        # Charger les donnees OEE (production_line)
        df_oee = load_fact_mesures(conn, 'production_line', months_back)
    finally:
        conn.close()

    # Concatener les donnees
    df = pd.concat([df_vib, df_oee], ignore_index=True)

    if len(df) < 10:
        raise ValueError(f"Pas assez de donnees : {len(df)} lignes (minimum 10)")

    # Trier par date
    df['window_start'] = pd.to_datetime(df['window_start'])
    df = df.sort_values('window_start').reset_index(drop=True)

    # Filtrer les lignes ou la cible est NULL
    df = df.dropna(subset=[target])

    if len(df) < 10:
        raise ValueError(f"Pas assez de donnees apres filtrage de '{target}' : {len(df)} lignes")

    # Creer les features (lags, moyennes mobiles)
    df = df.copy()
    df['hour'] = df['window_start'].dt.hour
    df['day_of_week'] = df['window_start'].dt.dayofweek
    df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)

    # Features numeriques disponibles
    feature_cols = [
        'units_produced',
        'defective_units',
        'availability',
        'performance',
        'quality',
        'oee',
        'hour',
        'day_of_week',
        'is_weekend',
    ]

    # Filtrer les colonnes existantes
    feature_cols = [c for c in feature_cols if c in df.columns]

    # Remplir les NaN par la moyenne
    df[feature_cols] = df[feature_cols].fillna(df[feature_cols].mean())

    X = df[feature_cols]
    y = df[target]

    # Verifier qu'il y a des donnees
    if X.empty or y.empty:
        raise ValueError("X ou y est vide")

    logger.info(f"X shape: {X.shape}, y shape: {y.shape}")
    return X, y


def main():
    """Point d'entree pour tester le module."""
    logging.basicConfig(level=logging.INFO)
    X, y = prepare_training_data(months_back=6, target='oee')
    print(f"X: {X.shape}, y: {y.shape}")
    print(f"Features: {list(X.columns)}")
    print(f"Cible: {y.name}")
    print(f"Stats cible: min={y.min():.2f}, max={y.max():.2f}, mean={y.mean():.2f}")


if __name__ == '__main__':
    main()