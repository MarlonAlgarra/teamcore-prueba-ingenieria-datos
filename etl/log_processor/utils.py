# project/etl/log_processor/utils.py
import os
from datetime import datetime
from dateutil import parser
from etl.utils.logger import get_logger

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")

def ensure_dir(path: str):
    """Crea el directorio si no existe."""
    os.makedirs(path, exist_ok=True)
    logger.info(f"Verificado o creado directorio: {path}")

def clean_record(obj: dict):
    """
    Limpia y normaliza un registro JSON de log.
    Retorna un diccionario con campos estandarizados o None si no es válido.
    """
    try:
        ts = obj.get("timestamp")
        if not ts:
            return None

        # Soporta ISO o epoch
        if isinstance(ts, (int, float)):
            timestamp = datetime.utcfromtimestamp(ts)
        else:
            timestamp = parser.isoparse(ts)

        endpoint = obj.get("endpoint") or obj.get("path") or ""
        endpoint = endpoint.split("?")[0].strip()

        status = obj.get("status_code") or obj.get("status") or 0
        status = int(status)

        rt = obj.get("response_time_ms") or obj.get("response_time") or 0.0
        rt = float(rt)

        return {
            "timestamp": timestamp,
            "endpoint": endpoint,
            "status_code": status,
            "response_time_ms": rt,
        }

    except Exception as e:
        logger.warning(f"Fallo al limpiar registro: {e}")
        return None
