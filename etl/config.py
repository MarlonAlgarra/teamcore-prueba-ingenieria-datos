from datetime import timedelta

DROPBOX_URL = (
    "https://www.dropbox.com/scl/fi/2zaxz86zl2wo8winvppds/"
    "sample_card_transactions.csv?rlkey=mefheghngkj45i3ehyggou9z0&st=f8s5niz8&dl=1"
)

DATA_PATH = "/opt/airflow/data/sample_transactions.csv"
DB_URI = "postgresql+psycopg2://airflow:airflow@postgres/airflow"
LOG_FILE = "/opt/airflow/logs/etl_pipeline.log"

DEFAULT_ARGS = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

LOG_DROPBOX_URL = "https://www.dropbox.com/scl/fi/06jvr6n916359xqiekolj/sample.log.gz?rlkey=b2ictef3vlccazxuy43ygofum&st=6t0tyubt&dl=1"
INPUT_LOG = "/opt/airflow/data/sample.log.gz"
LOG_OUTPUT_DIR = "/opt/airflow/data/log_summary"

BATCH_SIZE = 100_000
PARQUET_COMPRESSION = "snappy"

PROCESS_VARIANT = "pandas"