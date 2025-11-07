import sys
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

# Permitir importar módulos fuera de /opt/airflow/dags
sys.path.append("/opt/airflow/project")

from etl.config import DEFAULT_ARGS
from etl.tasks.download_task import download_file, file_exists
from etl.tasks.etl_task import run_etl_task
from etl.tasks.validate_task import validate_data
from etl.tasks.analysis_tasks import (
    create_summary_view,
    detect_failed_accounts,
    detect_daily_anomalies
)


# ======================================================
# DEFINICIÓN DEL DAG
# ======================================================

with DAG(
    dag_id="etl_with_dropbox_postgres",
    description="Pipeline ETL que descarga un CSV desde Dropbox, limpia y carga datos a Postgres.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["etl", "dropbox", "postgres"],
) as dag:

    download_file_task = PythonOperator(
        task_id="download_file",
        python_callable=download_file,
    )

    wait_for_file_task = PythonSensor(
        task_id="wait_for_file",
        python_callable=file_exists,
        poke_interval=15,
        timeout=60 * 5,
    )

    run_etl_task_operator = PythonOperator(
        task_id="run_etl",
        python_callable=run_etl_task,
    )

    validate_data_task = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    create_summary_view_task = PythonOperator(
        task_id="create_summary_view",
        python_callable=create_summary_view,
    )

    detect_failed_accounts_task = PythonOperator(
        task_id="detect_failed_accounts",
        python_callable=detect_failed_accounts,
    )

    detect_daily_anomalies_task = PythonOperator(
        task_id="detect_daily_anomalies",
        python_callable=detect_daily_anomalies,
    )

    (
        download_file_task
        >> wait_for_file_task
        >> run_etl_task_operator
        >> validate_data_task
        >> create_summary_view_task
        >> [detect_failed_accounts_task, detect_daily_anomalies_task]
    )
