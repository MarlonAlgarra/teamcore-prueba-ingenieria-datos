import traceback
import os
from etl.download import download_from_dropbox
from etl.config import DROPBOX_URL, DATA_PATH
from etl.utils.logger import get_logger

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")

def download_file(**context):
    """Descarga el CSV desde Dropbox y lo guarda en /opt/airflow/data"""
    try:
        logger.info("===== Iniciando descarga desde Dropbox =====")
        download_from_dropbox(DROPBOX_URL, DATA_PATH)
        logger.info(f"Archivo descargado correctamente en {DATA_PATH}")
    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error durante la descarga de Dropbox")
        logger.error(error_trace)
        raise


def file_exists():
    """Verifica si el archivo CSV descargado existe."""
    exists = os.path.exists(DATA_PATH)
    logger.info(f"¿Archivo encontrado?: {exists}")
    print(f"¿Archivo encontrado?: {exists}")
    return exists