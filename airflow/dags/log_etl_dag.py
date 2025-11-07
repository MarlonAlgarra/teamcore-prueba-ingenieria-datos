import sys
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor


sys.path.append("/opt/airflow/project")

from etl.config import DEFAULT_ARGS
from etl.tasks.download_log_task import download_log_file, log_file_exists
from etl.tasks.log_processing_task import run_log_processing
from etl.utils.logger import get_logger

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")

with DAG(
    dag_id="log_processing_etl",
    description="Pipeline ETL que descarga logs JSONL comprimidos (.gz) desde Dropbox, filtra status >=500 y genera métricas horarias en Parquet.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["etl", "logs", "dropbox", "parquet"],
) as dag:

    download_log = PythonOperator(
        task_id="download_log_file",
        python_callable=download_log_file,
    )

    wait_for_log_file = PythonSensor(
        task_id="wait_for_log_file",
        python_callable=log_file_exists,
        poke_interval=15,  # revisa cada 15s
        timeout=60 * 5,    # máximo 5 min
    )

    process_logs = PythonOperator(
        task_id="process_logs_streaming",
        python_callable=run_log_processing,
    )

    download_log >> wait_for_log_file >> process_logs