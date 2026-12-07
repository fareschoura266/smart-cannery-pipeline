# Orchestration avec Airflow — Smart Cannery Pipeline

Ce dossier contient la configuration et les DAGs Airflow pour l'orchestration batch du pipeline Smart Cannery.

## Contenu

- `docker-compose.airflow.yml` : fichier Docker Compose pour déployer Airflow (peut être intégré dans le docker-compose principal).
- `dags/dag_aggregation_quotidienne.py` : DAG pour l'agrégation quotidienne des données vers le modèle en étoile.
- `dags/dag_rapport_quotidien.py` : DAG pour la génération quotidienne d'un rapport CSV et son upload sur MinIO.
- `requirements.txt` : dépendances Python pour Airflow et ses providers.

## Prérequis

- Docker Desktop
- Docker Compose v2
- Les services suivants doivent être en cours d'exécution :
  - PostgreSQL (pour les données opérationnelles, schéma `cannery`)
  - MinIO (compatible S3, pour le stockage des rapports et des modèles ML)
  - Les jobs Spark Streaming doivent être en cours d'exécution (ils alimentent les tables `cannery.realtime_*`)

## Installation

1. Cloner le dépôt et se placer dans le répertoire du projet.
2. Créer un fichier `.env` à la racine du projet (ou exporter les variables) avec les paramètres de connexion suivantes :

   ```bash
   # PostgreSQL (données opérationnelles)
   PGHOST=localhost
   PGPORT=5432
   PGDATABASE=smartcannery
   PGUSER=postgres
   PGPASSWORD=postgres

   # MinIO
   MINIO_ENDPOINT=localhost:9000
   MINIO_ACCESS_USER=minioadmin
   MINIO_SECRET_KEY=minioadmin
   MINIO_USE_SSL=False
   ```

   Ces variables sont utilisées par les jobs Spark et les scripts ETL.

3. Démarrer les services de base (PostgreSQL, MinIO, Kafka, Spark) selon la documentation existante.

4. Déployer Airflow :

   ```bash
   # Depuis le répertoire airflow/
   docker compose -f docker-compose.airflow.yml up -d
   ```

   Cela démarrera :
   - Une base de données PostgreSQL pour les métadonnées d'Airflow
   - Un service d'initialisation Airflow (crée la base et l'utilisateur admin)
   - Le planificateur (scheduler)
   - L'interface web (webserver)
   - Le triggerer (optionnel)

5. Attendre que l'interface web soit accessible sur `http://localhost:8080`.
   - Se connecter avec l'utilisateur `admin` et le mot de passe `admin`.

6. Configurer les connexions Airflow :

   - **PostgreSQL (data warehouse)** :
     - Conn Id : `postgres_default`
     - Conn Type : PostgreSQL
     - Host : localhost
     - Schema : smartcannery
     - Login : postgres
     - Password : postgres
     - Port : 5432

   - **MinIO (S3)** :
     - Conn Id : `minio_default`
     - Conn Type : Amazon Web Services
     - Access Key : minioadmin
     - Secret Key : minioadmin
     - Host : localhost:9000
     - Secure : False
     - Region Name : us-east-1

   Ces connexions sont utilisées par les DAGs.

## Utilisation

Une fois déployé, les DAGs seront automatiquement détectés et planifiés :

- `dag_aggregation_quotidienne` : s'exécute tous les jours à 02:00 pour charger les données de la veille dans le modèle en étoile.
- `dag_rapport_quotidien` : s'exécute tous les jours à 03:00 pour générer un rapport CSV à partir du modèle en étoile et le téléverser sur MinIO dans le bucket `reports/daily/`.

Vous pouvez suivre l'exécution des DAGs dans l'interface Airflow → DAGs.

## Notes

- Les DAGs supposent que les jobs Spark Streaming sont en cours d'exécution et mettent à jour les tables `cannery.realtime_*` en temps réel.
- Le DAG d'agrégation réutilise le script ETL `warehouse/etl_load_star.py` pour charger le modèle en étoile.
- Le DAG de rapport utilise la bibliothèque `pandas` pour générer le CSV et le provider `apache-airflow-providers-amazon` pour communiquer avec MinIO.
- L'envoi d'email est optionnel et non implémenté dans cette version ; il peut être ajouté en utilisant l'opérateur `EmailOperator` et en configurant une connexion SMTP.

## Maintenance

- Pour mettre à jour les dépendances Airflow, modifier `requirements.txt` puis redémarrer les services.
- Pour ajouter de nouveaux DAGs, placer les fichiers Python dans le répertoire `dags/`.
- Les journaux d'Airflow sont disponibles dans l'interface web ou via `docker compose logs`.
