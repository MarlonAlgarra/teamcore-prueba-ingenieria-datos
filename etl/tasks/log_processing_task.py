# project/etl/tasks/log_processing_task.py
import traceback
from airflow.exceptions import AirflowFailException
from etl.log_processor.process import process_streaming_to_parquet
from etl.utils.logger import get_logger
from etl.config import PROCESS_VARIANT


logger = get_logger("/opt/airflow/logs/log_etl_pipeline.log")

def run_log_processing(**context):
    """
    Task de Airflow que ejecuta el procesamiento de logs JSONL (.gz)
    y genera métricas agregadas por hora/endpoint en formato Parquet.

    Selecciona el motor de procesamiento según PROCESS_VARIANT.
    """
    try:
        logger.info("===== Iniciando tarea: Procesamiento de logs =====")
        logger.info(f"Modo de procesamiento configurado: {PROCESS_VARIANT}")

        variant = PROCESS_VARIANT.lower()

        if variant == "pandas":
            metrics = process_streaming_to_parquet()
        else:
            raise ValueError(f"PROCESS_VARIANT desconocido: {variant}")

        logger.info(f"✅ Procesamiento completado correctamente.")
        logger.info(f"Métricas del procesamiento: {metrics}")
        print(f"Resultados del procesamiento de logs: {metrics}")

        return metrics

    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error durante la ejecución del procesamiento de logs")
        logger.error(error_trace)
        print(error_trace)
        raise AirflowFailException(error_trace)
