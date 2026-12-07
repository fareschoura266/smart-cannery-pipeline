"""
DAG d'agregation quotidienne pour le pipeline Smart Cannery.

Ce DAG execute l'ETL vers le modele en etoile (warehouse) pour la veille,
puis verifie le nombre de lignes chargees.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

# Arguments par defaut du DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Definition du DAG
dag = DAG(
    'dag_aggregation_quotidienne',
    default_args=default_args,
    description='Agregation quotidienne des donnees vers le modele en etoile',
    schedule_interval='0 2 * * *',  # Tous les jours a 02:00
    start_date=days_ago(1),
    catchup=False,
    tags=['smartcannery', 'warehouse', 'etl'],
)

# Tache d'execution de l'ETL
run_etl = BashOperator(
    task_id='run_etl',
    bash_command='export PYTHONPATH=/opt/project; export PGHOST=host.docker.internal; export PGDATABASE=cannery; export PGUSER=cannery; export PGPASSWORD=cannery; cd /opt/project && python warehouse/etl_load_star.py --date {{ yesterday_ds }}',
    execution_timeout=timedelta(hours=2),
    dag=dag,
)

# Tache de verification du nombre de lignes chargees
verify_load = BashOperator(
    task_id='verify_load',
    bash_command='''
    export PGPASSWORD=cannery
    psql -h host.docker.internal -p 5432 -U cannery -d cannery -c "
    SELECT COUNT(*) AS nb_faits FROM warehouse.fact_mesures
    WHERE window_start >= CURRENT_DATE - INTERVAL '1 day'
      AND window_start < CURRENT_DATE;
    "
    ''',
    dag=dag,
)

# Definition de l'ordre d'execution
run_etl >> verify_load