import traceback
from sqlalchemy import create_engine
from airflow.exceptions import AirflowFailException
from etl.config import DB_URI
from etl.utils.logger import get_logger

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")

def validate_data(**context):
    """Valida que la tabla tenga registros después del ETL."""
    try:
        logger.info("===== Validando datos en Postgres =====")
        engine = create_engine(DB_URI)

        with engine.connect() as conn:
            result = conn.execute("SELECT COUNT(*) FROM transactions;")
            count = result.scalar()

        logger.info(f"Filas encontradas en tabla 'transactions': {count}")
        print(f"Filas encontradas en tabla 'transactions': {count}")

        if count < 1000:
            msg = f"❌ Validación fallida: solo {count} filas cargadas."
            logger.error(msg)
            raise AirflowFailException(msg)

        logger.info("✅ Validación exitosa: cantidad de registros suficiente.")
        return count

    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error durante la validación de datos")
        logger.error(error_trace)
        print(error_trace)
        raise