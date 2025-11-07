import traceback
from etl.run import run_etl
from etl.config import DATA_PATH, DB_URI
from etl.utils.logger import get_logger

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")

def run_etl_task(**context):
    """Ejecuta el proceso ETL: lectura → limpieza → carga a Postgres."""
    try:
        logger.info("===== Iniciando proceso ETL =====")
        logger.info(f"Archivo de entrada: {DATA_PATH}")

        metrics = run_etl(
            input_path=DATA_PATH,
            db_uri=DB_URI,
            chunksize=300_000
        )

        logger.info(f"✅ ETL completado con éxito. Métricas: {metrics}")
        print(f"✅ ETL completado. Total filas cargadas: {metrics.get('rows_loaded')}")
        return metrics

    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error durante la ejecución del ETL")
        logger.error(error_trace)
        print(error_trace)
        raise
