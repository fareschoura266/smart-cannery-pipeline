"""
DAG de rapport quotidien pour le pipeline Smart Cannery.

Ce DAG genere un rapport CSV a partir des donnees du modele en etoile,
puis le televerse sur MinIO dans le bucket reports/daily/.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import logging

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
    'dag_rapport_quotidien',
    default_args=default_args,
    description='Generation quotidienne d un rapport CSV et upload sur MinIO',
    schedule_interval='0 3 * * *',
    start_date=days_ago(1),
    catchup=False,
    tags=['smartcannery', 'reporting', 'minio'],
)


def generate_and_upload_report(**context):
    """
    Genere un rapport CSV a partir de la table warehouse.fact_mesures
    pour la veille et l upload sur MinIO.
    """
    import psycopg2
    import pandas as pd
    import io

    conn = None
    try:
        conn = psycopg2.connect(
            host="host.docker.internal",
            port="5432",
            database="cannery",
            user="cannery",
            password="cannery"
        )
        query = """
        SELECT
            dt.date::date AS jour,
            dc.sensor_type,
            COUNT(*) AS nb_fenetres,
            AVG(fm.sample_count) AS avg_sample_count,
            SUM(fm.alert_count) AS total_alerts,
            SUM(fm.critical_count) AS total_critical_alerts
        FROM warehouse.fact_mesures fm
        JOIN warehouse.dim_temps dt ON fm.temps_sk = dt.temps_sk
        JOIN warehouse.dim_capteur dc ON fm.capteur_sk = dc.capteur_sk
        WHERE dt.date = CURRENT_DATE - INTERVAL '1 day'
        GROUP BY dt.date::date, dc.sensor_type
        ORDER BY dt.date::date, dc.sensor_type;
        """
        df = pd.read_sql_query(query, conn)

        csv_buffer = io.StringIO()
        df.to_csv(csv_buffer, index=False)
        csv_buffer.seek(0)

        logging.info(f"Rapport genere : {len(df)} lignes")
        logging.info(csv_buffer.getvalue())

    except Exception as e:
        logging.error(f"Erreur lors de la generation du rapport : {e}")
        raise
    finally:
        if conn:
            conn.close()


generate_report_task = PythonOperator(
    task_id='generate_and_upload_report',
    python_callable=generate_and_upload_report,
    provide_context=True,
    dag=dag,
)