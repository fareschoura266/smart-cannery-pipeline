"""
Prédiction avec un modèle de maintenance prédictive — Smart Cannery Pipeline.

Ce script charge le dernier modèle entraîné depuis MLflow,
génère des caractéristiques à partir des données les plus récentes,
et fait une prédiction (par exemple, la vibration moyenne pour la prochaine fenêtre).
"""

import os
import sys
import logging
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import mlflow
import mlflow.sklearn

# Ajouter le répertoire parent au path pour importer feature_engineering
sys.path.append(os.path.join(os.path.dirname(__file__)))
from feature_engineering import load_sensor_history, create_features, DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD

# Configuration du logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Configuration MLflow (peut être surchargée par des variables d'environnement)
MLFLOW_TRACKING_URI = os.getenv('MLFLOW_TRACKING_URI', 'http://localhost:5001')
MLFLOW_MODEL_NAME = os.getenv('MLFLOW_MODEL_NAME', 'smartcannery_predictive_model')
MLFLOW_STAGE = os.getenv('MLFLOW_STAGE', 'Production')  # ou 'None' pour prendre la dernière version

def get_latest_model(model_name, stage=None):
    """
    Charge le dernier modèle depuis MLflow Registry ou depuis l'expérience.
    Si un nom de modèle et un stade sont fournis, utilise le modèle enregistré.
    Sinon, charge le modèle de l'exécution la plus récente de l'expérience par défaut.
    """
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    
    if model_name and stage:
        try:
            model_uri = f"models:/{model_name}/{stage}"
            model = mlflow.sklearn.load_model(model_uri)
            logger.info(f"Modèle chargé depuis MLflow Registry : {model_uri}")
            return model
        except Exception as e:
            logger.warning(f"Impossible de charger le modèle depuis le Registry ({model_uri}) : {e}")
            logger.info("Chargement du modèle depuis l'expérience la plus récente...")
    
    # Sinon, chercher l'expérience par défaut et prendre le modèle de la dernière exécution
    experiment = mlflow.get_experiment_by_name("smartcannery_predictive_maintenance")
    if experiment is None:
        raise ValueError("Expérience MLflow 'smartcannery_predictive_maintenance' introuvable.")
    
    runs = mlflow.search_runs(
        experiment_ids=[experiment.experiment_id],
        order_by=["start_time DESC"],
        max_results=1
    )
    if runs.empty:
        raise ValueError("Aucune exécution trouvée dans l'expérience MLflow.")
    
    run_id = runs.iloc[0].run_id
    model_uri = f"runs:/{run_id}/model"
    model = mlflow.sklearn.load_model(model_uri)
    logger.info(f"Modèle chargé depuis l'exécution {run_id} : {model_uri}")
    return model

def prepare_prediction_data(sensor_id, lookback_days=7):
    """
    Prépare les données les plus récentes pour un capteur afin de créer des caractéristiques.
    Retourne un DataFrame contenant une ligne (la fenêtre la plus récente) avec les caractéristiques.
    """
    end_date = datetime.now()
    start_date = end_date - timedelta(days=lookback_days)
    
    df_hist = load_sensor_history(sensor_id, start_date, end_date)
    if df_hist.empty:
        raise ValueError(f"Aucune donnée historique trouvée pour le capteur {sensor_id} entre {start_date} et {end_date}.")
    
    # Nous allons créer des caractéristiques à partir de l'historique, mais nous ne sommes intéressés
    # que par la dernière ligne (après création des caractéristiques) pour faire une prédiction.
    # Cependant, la fonction create_features attend un DataFrame avec historique pour créer les lags, etc.
    # Nous allons créer les caractéristiques sur l'historique complet, puis prendre la dernière ligne.
    X, _ = create_features(df_hist, target_column='vibration_avg', horizon=1)
    if X.empty:
        raise ValueError("Impossible de créer des caractéristiques à partir des données historiques.")
    
    # Prendre la dernière ligne (la plus récente)
    X_latest = X.iloc[-1:].copy()
    return X_latest, df_hist.iloc[-1:]  # retourner aussi la ligne historique pour référence

def main():
    """Fonction principale de prédiction."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Prédire la vibration moyenne pour la prochaine fenêtre.')
    parser.add_argument('--sensor-id', type=str, required=True, help='ID du capteur (ex: sensor_vib_01)')
    parser.add_argument('--lookback-days', type=int, default=7, help='Nombre de jours d\'historique à utiliser pour les caractéristiques')
    parser.add_argument('--model-name', type=str, default=MLFLOW_MODEL_NAME, help='Nom du modèle dans MLflow Registry')
    parser.add_argument('--stage', type=str, default=MLFLOW_STAGE, help='Stade du modèle (Production, Staging, etc.)')
    args = parser.parse_args()
    
    try:
        # Charger le modèle
        logger.info(f"Chargement du modèle : {args.model_name} (stade: {args.stage})")
        model = get_latest_model(args.model_name, args.stage if args.stage.lower() != 'none' else None)
        
        # Préparer les données de prédiction
        logger.info(f"Préparation des données pour le capteur {args.sensor_id} (lookback: {args.lookback_days} jours)")
        X_latest, hist_row = prepare_prediction_data(args.sensor_id, args.lookback_days)
        
        # Faire la prédiction
        prediction = model.predict(X_latest)[0]
        
        # Afficher les résultats
        print("\n" + "="*60)
        print(f"PRÉDICTION DE MAINTENANCE PRÉDICTIVE")
        print(f"Capteur : {args.sensor_id}")
        print(f"Date de prédiction : {datetime.now().isoformat()}")
        print(f"Fenêtre historique utilisée : {hist_row['window_start'].iloc[0]} à {hist_row['window_end'].iloc[0]}")
        print(f"Vibration moyenne prédite pour la prochaine fenêtre : {prediction:.4f} mm/s")
        print("="*60 + "\n")
        
        # Optionnel : enregistrer la prédiction dans un fichier ou une base de données
        # Ici, on l'envoie simplement à la sortie standard.
        
        # Retourner la prédiction pour une utilisation éventuelle en tant que module
        return prediction
        
    except Exception as e:
        logger.error(f"Prédiction échouée : {e}")
        sys.exit(1)

if __name__ == '__main__':
    main()