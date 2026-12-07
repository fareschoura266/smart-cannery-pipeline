"""
DAG de prediction de panne — toutes les 30 minutes.

Execute ml/predict_multi.py dans le conteneur Airflow (projet monte dans
/opt/project). Le script :
  1. Charge les 4 modeles RandomForest en stage Production (MLflow Registry)
  2. Calcule la probabilite de panne a 30 minutes pour chaque equipement
  3. Estime l'heure de panne et la recommandation d'intervention
  4. Insere les resultats dans cannery.ml_predictions

Le dashboard Flask lit ces predictions via /api/predictions (< 5 minutes).

Planning : toutes les 30 minutes (*/30 * * * *).
"""

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration (reseaux internes Docker, cf. dag_ml_training)
# ---------------------------------------------------------------------------
MLFLOW_TRACKING_URI = "http://mlflow-server:5000"
MLFLOW_S3_ENDPOINT_URL = "http://mlflow-minio:9000"
PG_HOST = "cannery-postgres"
PG_PORT = "5432"
PG_DB = "cannery"
PG_USER = "cannery"
PG_PASSWORD = "cannery"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# ---------------------------------------------------------------------------
# Definition du DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="dag_ml_predictions",
    default_args=default_args,
    description="Predictions de panne des 4 equipements (30 min d'horizon)",
    schedule_interval="*/30 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smartcannery", "ml", "prediction", "mlflow"],
) as dag:

    predict_all_equipments = BashOperator(
        task_id="predict_all_equipments",
        bash_command=f"""
echo "=== Prediction ML multi-equipements : demarrage ==="

export MLFLOW_TRACKING_URI={MLFLOW_TRACKING_URI}
export MLFLOW_S3_ENDPOINT_URL={MLFLOW_S3_ENDPOINT_URL}
export AWS_ACCESS_KEY_ID=mlflow
export AWS_SECRET_ACCESS_KEY=mlflow123
export PGHOST={PG_HOST}
export PGPORT={PG_PORT}
export PGDATABASE={PG_DB}
export PGUSER={PG_USER}
export PGPASSWORD={PG_PASSWORD}
cd /opt/project
python ml/predict_multi.py
CODE=$?
echo "=== Prediction ML : termine (code=$CODE) ==="
exit $CODE
""",
        do_xcom_push=True,
    )
