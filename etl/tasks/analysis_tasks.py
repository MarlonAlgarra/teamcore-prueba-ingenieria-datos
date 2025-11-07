import traceback
import pandas as pd
from sqlalchemy import create_engine
from airflow.exceptions import AirflowFailException
from etl.config import DB_URI
from etl.utils.logger import get_logger

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")


# ======================================================
# 1️⃣ Crear vista resumen diario (si no existe)
# ======================================================

def create_summary_view(**context):
    """Crea o actualiza la vista de resumen diario de transacciones."""
    query = """
    CREATE OR REPLACE VIEW transactions_summary_daily AS
    SELECT
        DATE(timestamp) AS date,
        status,
        transaction_type,
        COUNT(*) AS total_transactions,
        SUM(amount) AS total_amount,
        AVG(amount) AS avg_amount,
        AVG(response_time_ms) AS avg_response_time_ms
    FROM transactions
    GROUP BY DATE(timestamp), status, transaction_type
    ORDER BY DATE(timestamp);
    """

    try:
        logger.info("===== Creando vista resumen diaria =====")
        engine = create_engine(DB_URI)
        with engine.connect() as conn:
            conn.execute(query)
        logger.info("✅ Vista 'transactions_summary_daily' creada correctamente.")
    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error al crear la vista resumen diaria.")
        logger.error(error_trace)
        print(error_trace)
        raise AirflowFailException(error_trace)


# ======================================================
# 2️⃣ Detectar cuentas con más de 3 fallas en los últimos 7 días
# ======================================================

def detect_failed_accounts(**context):
    """Detecta cuentas con más de 3 transacciones fallidas en los últimos 7 días."""
    query = """
    SELECT
        account_id,
        COUNT(*) AS failed_count
    FROM transactions
    WHERE status in ('declined', 'fraud_suspected')
      AND timestamp >= NOW() - INTERVAL '7 days'
    GROUP BY account_id
    HAVING COUNT(*) > 3
    ORDER BY failed_count DESC;
    """

    try:
        logger.info("===== Detectando cuentas con fallas recurrentes =====")
        engine = create_engine(DB_URI)
        df = pd.read_sql(query, engine)

        if df.empty:
            logger.info("✅ Ninguna cuenta con más de 3 transacciones fallidas en 7 días.")
            return []

        logger.warning(f"⚠️ Se detectaron {len(df)} cuentas con fallas recurrentes.")
        logger.info(f"Cuentas afectadas (top 5): {df.head().to_dict(orient='records')}")
        return df.to_dict(orient="records")

    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error durante la detección de cuentas fallidas.")
        logger.error(error_trace)
        print(error_trace)
        raise AirflowFailException(error_trace)


# ======================================================
# 3️⃣ Detección de anomalías de volumen diario
# ======================================================

def detect_daily_anomalies(**context):
    """Detecta anomalías de incremento significativo en volumen diario."""
    query = """
        WITH DailyTotals AS (
            SELECT
                date,
                SUM(total_transactions) AS daily_transactions
            FROM
                transactions_summary_daily
            GROUP BY
                date
            ORDER BY
                date
        )
        SELECT
            date,
            daily_transactions,
            AVG(daily_transactions) OVER (
                ORDER BY date
                ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
            ) AS avg_7_days_prior,
            daily_transactions - AVG(daily_transactions) OVER (
                ORDER BY date
                ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
            ) AS difference_vs_avg,
            ROUND(
                (daily_transactions * 100.0 / NULLIF(
                    AVG(daily_transactions) OVER (
                        ORDER BY date
                        ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
                    ), 0)
                ) - 100.0,
                2
            ) AS percent_change_vs_avg
        FROM
            DailyTotals
        ORDER BY
            date DESC;
    """

    try:
        logger.info("===== Iniciando detección de anomalías diarias =====")
        engine = create_engine(DB_URI)
        df = pd.read_sql(query, engine)

        anomalies = df[df["percent_change_vs_avg"].abs() > 19]

        if anomalies.empty:
            logger.info("✅ No se detectaron anomalías diarias significativas.")
            return []

        logger.warning(f"⚠️ {len(anomalies)} días presentan incrementos >30% en volumen.")
        logger.info(f"Ejemplo de anomalías detectadas:\n{anomalies.head()}")
        return anomalies.to_dict(orient="records")

    except Exception:
        error_trace = traceback.format_exc()
        logger.error("❌ Error durante la detección de anomalías diarias.")
        logger.error(error_trace)
        print(error_trace)
        raise AirflowFailException(error_trace)
