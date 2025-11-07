# project/etl/tasks/download_log_task.py
import os
import traceback
from airflow.exceptions import AirflowFailException
from etl.download import download_from_dropbox
from etl.utils.logger import get_logger
from etl.config import LOG_DROPBOX_URL, INPUT_LOG

logger = get_logger("/opt/airflow/logs/log_etl_pipeline.log")

def download_log_file(**context):
    """Descarga el archivo de logs comprimido (.gz) desde Dropbox."""
    try:
        logger.info("===== Iniciando descarga del archivo de logs desde Dropbox =====")
        download_from_dropbox(LOG_DROPBOX_URL, INPUT_LOG)
        logger.info(f"Archivo de logs descargado correctamente en {INPUT_LOG}")
    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error durante la descarga del archivo de logs")
        logger.error(error_trace)
        print(error_trace)
        raise AirflowFailException(error_trace)


def log_file_exists():
    """Verifica si el archivo de logs descargado existe."""
    exists = os.path.exists(INPUT_LOG)
    logger.info(f"¿Archivo de logs encontrado?: {exists}")
    print(f"¿Archivo de logs encontrado?: {exists}")
    return exists
