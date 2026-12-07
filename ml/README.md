# Maintenance Prédictive avec MLflow — Smart Cannery Pipeline

Ce dossier contient les composants pour l'entraînement et la prédiction d'un modèle de maintenance prédictive, suivi avec MLflow.

## Contenu

- `docker-compose.mlflow.yml` : fichier Docker Compose pour déployer MLflow avec PostgreSQL et MinIO (peut être intégré dans le docker-compose principal).
- `feature_engineering.py` : module de création de caractéristiques à partir des données du modèle en étoile.
- `train_model.py` : script d'entraînement d'un modèle de régression (Random Forest) avec suivi MLflow.
- `predict.py` : script de prédiction utilisant le dernier modèle enregistré dans MLflow.
- `requirements.txt` : dépendances Python pour le machine learning et MLflow.

## Prérequis

- Docker Desktop
- Docker Compose v2
- Les services suivants doivent être en cours d'exécution :
  - PostgreSQL (pour les données opérationnelles, schéma `cannery` et pour le modèle en étoile, schéma `warehouse`)
  - MinIO (compatible S3, pour le stockage des artefacts MLflow et des rapports)
  - Les jobs Spark Streaming doivent être en cours d'exécution (ils alimentent les tables `cannery.realtime_*`)

## Installation

1. Cloner le dépôt et se placer dans le répertoire du projet.
2. S'assurer que les services de base (PostgreSQL, MinIO, Kafka, Spark) sont en cours d'exécution.
3. (Optionnel) Déployer les services MLflow dédiés :

   ```bash
   # Depuis le répertoire ml/
   docker compose -f docker-compose.mlflow.yml up -d
   ```

   Cela démarrera :
   - Une base de données PostgreSQL pour le suivi MLflow
   - Un service MinIO pour le stockage des artefacts MLflow
   - Le serveur de suivi MLflow sur le port 5001

   **Note** : Vous pouvez également utiliser les instances existentes de PostgreSQL et MinIO (du data warehouse) en configurant les variables d'environnement appropriées (voir ci-dessous).

4. Configurer les variables d'environnement pour les connexions (à exporter ou à placer dans un fichier `.env`) :

   ```bash
   # PostgreSQL (données opérationnelles et entrepôt)
   PGHOST=localhost
   PGPORT=5432
   PGDATABASE=smartcannery
   PGUSER=postgres
   PGPASSWORD=postgres

   # MLflow Tracking (si utilisant une instance dédiée)
   MLFLOW_TRACKING_URI=http://localhost:5001
   # Ou si utilisant l'instance PostgreSQL du data warehouse :
   # MLFLOW_TRACKING_URI=postgresql+psycopg2://postgres:postgres@localhost:5432/smartcannery

   # MinIO (si utilisant une instance dédiée pour MLflow)
   # MLFLOW_S3_ENDPOINT_URL=http://localhost:9001
   # AWS_ACCESS_KEY_ID=mlflow
   # AWS_SECRET_ACCESS_KEY=mlflow123
   # Sinon, utiliser les mêmes identifiants que le MinIO existant
   ```

## Entraînement du modèle

Le script d'entraînement `train_model.py` effectue les étapes suivantes :

1. Charge les données historiques des 6 derniers mois depuis le modèle en étoile (`warehouse.fact_mesures`).
2. Crée des caractéristiques (retards, moyennes mobiles, différences, caractéristiques temporelles).
3. Sépare les données en ensembles d'entraînement et de test (80/20).
4. Entraîne un modèle de régression Random Forest avec des hyperparamètres par défaut.
5. Évalue le modèle (MAE, RMSE, R²) sur l'ensemble de test.
6. Enregistre les paramètres, les métriques et le modèle dans MLflow.
7. Téléverse un échantillon des données d'entraînement en tant qu'artefact.

### Exécution

```bash
# Depuis le répertoire ml/
python train_model.py
```

Vous pouvez suivre l'expérience dans l'interface MLflow :
- Si vous avez déployé le docker-compose MLflow : `http://localhost:5001`
- Sinon, adaptez l'URL selon votre configuration.

## Prédiction

Le script de prédiction `predict.py` effectue les étapes suivantes :

1. Charge le dernier modèle enregistré dans MLflow (depuis le Registry ou l'expérience la plus récente).
2. Charge les données historiques les plus récentes pour un capteur donné.
3. Crée des caractéristiques à partir de ces données.
4. Fait une prédiction (par exemple, la vibration moyenne pour la prochaine fenêtre).
5. Affiche le résultat sur la sortie standard.

### Exécution

```bash
# Depuis le répertoire ml/
python predict.py --sensor-id sensor_vib_01 --lookback-days 7
```

### Options

- `--sensor-id` : ID du capteur à prédire (obligatoire).
* `--lookback-days` : Nombre de jours d'historique à utiliser pour créer les caractéristiques (défaut : 7).
- `--model-name` : Nom du modèle dans le MLflow Registry (défaut : `smartcannery_predictive_model`).
- `--stage` : Stade du modèle dans le Registry (défaut : `Production`). Utilisez `None` pour charger la dernière version de l'expérience.

## Modèle et Artefacts

- Le modèle est enregistré dans MLflow sous le nom `smartcannery_predictive_model` (ou selon la variable d'environnement `MLFLOW_MODEL_NAME`).
- Les artefacts (modèle, échantillons de données) sont stockés dans le bucket MinIO spécifié par `MLFLOW_S3_ENDPOINT_URL` (ou `s3://mlflow-models` par défaut dans le docker-compose MLflow).
- Vous pouvez parcourir les artefacts dans l'interface MinIO (généralement sur le port 9000 ou 9001 selon votre configuration).

## Notes

- Le script d'entraînement utilise un modèle de régression pour prédire la `vibration_avg` de la prochaine fenêtre. Vous pouvez modifier la colonne cible dans `feature_engineering.py` et `train_model.py` pour prédire d'autres grandeurs (par exemple, `temperature_avg` ou `oee`).
- Pour passer à un modèle de classification (par exemple, prédire la probabilité d'une alerte critique dans les 2 heures), vous faudrait modifier les scripts pour créer une cible binaire et utiliser un classificateur (comme RandomForestClassifier).
- Le feature engineering est volontairement générique ; vous pouvez enrichir les caractéristiques en fonction de votre connaissance du domaine.
- Les scripts sont conçus pour être idempotents et peuvent être réexécutés sans problème.

## Exemple de requête de vérification après entraînement

Après un entraînement réussi, vous pouvez vérifier que le modèle est bien enregistré dans MLflow :

```sql
-- Si vous utilisez PostgreSQL pour le suivi MLflow
SELECT * FROM mlflow.model_version mv
JOIN mlflow.registered_model m ON mv.name = m.name
WHERE m.name = 'smartcannery_predictive_model'
ORDER BY mv.version DESC
LIMIT 1;
```

Cette requête doit retourner une ligne avec le statut `READY` et la version la plus récente.