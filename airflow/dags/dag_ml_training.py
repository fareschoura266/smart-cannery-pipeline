"""
DAG d'entrainement ML quotidien pour le pipeline Smart Cannery.

Ce DAG :
  1. Verifie que les donnees sont disponibles dans warehouse.fact_mesures
  2. Lance l'entrainement des 4 modeles (un RandomForestClassifier par
     famille : cold_chain, autoclave, production_line, machine_vibration)
  3. Promeut le meilleur modele de chaque famille en Production (MLflow)
  4. Log un resume complet

Planning : tous les jours a 04:00 (0 4 * * *).
"""

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
ML_TRAINING_CONTAINER = "ml-training"
# Noms de conteneurs internes (réseaux ml_ml_default / cannery-net) :
# plus fiable que host.docker.internal, qui dépend du NAT Docker Desktop.
MLFLOW_TRACKING_URI = "http://mlflow-server:5000"
MLFLOW_S3_ENDPOINT_URL = "http://mlflow-minio:9000"
PG_HOST = "cannery-postgres"
PG_PORT = "5432"
PG_DB = "cannery"
PG_USER = "cannery"
PG_PASSWORD = "cannery"
MIN_FACT_ROWS = 400

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ---------------------------------------------------------------------------
# Fonctions Python (pour PythonOperator)
# ---------------------------------------------------------------------------
def _check_data_available(**context):
    """Verifie qu'il y a au moins MIN_FACT_ROWS lignes dans warehouse.fact_mesures."""
    import psycopg2

    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            # Nombre total de faits (pas seulement hier) : le DAG peut etre relance
            cur.execute("SELECT COUNT(*) FROM warehouse.fact_mesures;")
            total = cur.fetchone()[0]

            # Nombre de faits sur les dernieres 24h
            cur.execute(
                """
                SELECT COUNT(*) FROM warehouse.fact_mesures
                WHERE window_start >= NOW() - INTERVAL '24 hours';
                """
            )
            last_24h = cur.fetchone()[0]

        logger.info("Total lignes fact_mesures : %s", total)
        logger.info("Lignes des dernieres 24h  : %s", last_24h)

        if total < MIN_FACT_ROWS:
            raise ValueError(
                f"Donnees insuffisantes : {total} lignes "
                f"(minimum requis : {MIN_FACT_ROWS})"
            )

        # On pousse les stats en XCom pour le log_summary
        context["ti"].xcom_push(key="total_facts", value=total)
        context["ti"].xcom_push(key="last_24h_facts", value=last_24h)

        logger.info("Verification des donnees : OK (%s lignes >= %s)", total, MIN_FACT_ROWS)
        return total

    finally:
        conn.close()


def _log_summary(**context):
    """Affiche un resume complet du run a partir des XComs."""
    ti = context["ti"]

    total = ti.xcom_pull(task_ids="check_data_available", key="total_facts") or "?"
    last_24h = ti.xcom_pull(task_ids="check_data_available", key="last_24h_facts") or "?"
    train_out = ti.xcom_pull(task_ids="train_model") or {}
    promote_out = ti.xcom_pull(task_ids="promote_best_model") or {}

    logger.info("=" * 70)
    logger.info("RESUME DU DAG dag_ml_training")
    logger.info("=" * 70)
    logger.info("Lignes totales fact_mesures   : %s", total)
    logger.info("Lignes dernieres 24h          : %s", last_24h)
    logger.info("Entrainement                  : %s", train_out)
    logger.info("Promotion                     : %s", promote_out)
    logger.info("=" * 70)

    # Log lisible dans l'UI Airflow
    print("=" * 70)
    print("RESUME DU DAG dag_ml_training")
    print("=" * 70)
    print(f"  - Lignes fact_mesures      : {total}")
    print(f"  - Lignes dernieres 24h     : {last_24h}")
    print(f"  - Entrainement             : {train_out}")
    print(f"  - Promotion                : {promote_out}")
    print("=" * 70)


# ---------------------------------------------------------------------------
# Definition du DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="dag_ml_training",
    default_args=default_args,
    description="Entrainement quotidien des 4 classifieurs ML et promotion dans MLflow",
    schedule_interval="0 4 * * *",  # tous les jours a 04:00
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smartcannery", "ml", "training", "mlflow"],
) as dag:

    # --- Tache 1 : verification des donnees ---------------------------------
    check_data_available = PythonOperator(
        task_id="check_data_available",
        python_callable=_check_data_available,
        provide_context=True,
    )

    # --- Tache 2 : entrainement dans le conteneur ml-training ---------------
    # On utilise `docker exec` (le socket Docker est monte dans le scheduler).
    # On capture la sortie et on l'expose en XCom via un fichier JSON.
    # NOTE : pas de template Go ({{.Names}}) dans cette commande :
    # Jinja2 d'Airflow interpreterait {{ ... }} comme une expression
    # et la tache echouerait au rendu du template. On utilise
    # `docker inspect` pour verifier l'existence du conteneur.
    train_model = BashOperator(
        task_id="train_model",
        bash_command=f"""
echo "=== Entrainement ML : demarrage ==="

# Lancer l'entrainement directement (dependances presentes dans l'image Airflow)
export MLFLOW_TRACKING_URI={MLFLOW_TRACKING_URI}
export MLFLOW_S3_ENDPOINT_URL={MLFLOW_S3_ENDPOINT_URL}
export AWS_ACCESS_KEY_ID=mlflow
export AWS_SECRET_ACCESS_KEY=mlflow123
export PGHOST={PG_HOST}
export PGPORT={PG_PORT}
export PGDATABASE={PG_DB}
export PGUSER={PG_USER}
export PGPASSWORD={PG_PASSWORD}
set +e
OUTPUT=$(cd /opt/project && python ml/train_model.py 2>&1)
CODE=$?
echo "$OUTPUT"

# Extraire la derniere ligne JSON (le script train_model.py la produit)
echo "$OUTPUT" | tail -n 1 | grep -o '{{.*}}' > /tmp/train_result.json || echo '{{"status":"unknown"}}' > /tmp/train_result.json
echo "=== Entrainement ML : termine (code=$CODE) ==="
cat /tmp/train_result.json
exit $CODE
""",
        do_xcom_push=True,
    )

    # --- Tache 3 : promotion du meilleur modele -----------------------------
    # On execute le script DANS le conteneur ml-training (il a mlflow installe
    # et les bonnes variables d'environnement).
    promote_best_model = BashOperator(
        task_id="promote_best_model",
        bash_command=f"""
set -e
echo "=== Promotion MLflow : demarrage ==="

export MLFLOW_TRACKING_URI={MLFLOW_TRACKING_URI}
export MLFLOW_S3_ENDPOINT_URL={MLFLOW_S3_ENDPOINT_URL}
export AWS_ACCESS_KEY_ID=mlflow
export AWS_SECRET_ACCESS_KEY=mlflow123
OUTPUT=$(cd /opt/project && python ml/promote_model.py 2>&1)
echo "$OUTPUT"

echo "=== Promotion MLflow : termine ==="
""",
        do_xcom_push=True,
    )

    # --- Tache 4 : resume ----------------------------------------------------
    log_summary = PythonOperator(
        task_id="log_summary",
        python_callable=_log_summary,
        provide_context=True,
        trigger_rule="all_done",
    )

    # --- Dependances ---------------------------------------------------------
    check_data_available >> train_model >> promote_best_model >> log_summary