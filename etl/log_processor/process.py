# project/etl/log_processor/process.py
import gzip
import json
import os
import time
import uuid
from datetime import datetime
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from etl.utils.logger import get_logger
from etl.config import (
    INPUT_LOG,
    LOG_OUTPUT_DIR,
    BATCH_SIZE,
    PARQUET_COMPRESSION,
)
from etl.log_processor.utils import clean_record, ensure_dir

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")

def process_streaming_to_parquet(input_file=INPUT_LOG, output_dir=LOG_OUTPUT_DIR, batch_size=BATCH_SIZE):
    """
    Procesa un archivo JSONL comprimido (.gz) en streaming y genera Parquets por lotes.

    Pasos:
    - Leer gzip línea a línea.
    - Parsear JSON, filtrar status_code >= 500.
    - Limpiar campos con clean_record().
    - Agregar por hora/endpoint y calcular métricas.
    - Exportar a Parquet con compresión snappy.
    """
    start_time = time.time()
    ensure_dir(output_dir)
    batch = []
    total_lines = 0
    total_valid = 0
    total_errors = 0
    parquet_files = []

    logger.info(f"=== Inicio del procesamiento del log: {input_file} ===")

    with gzip.open(input_file, "rt", encoding="utf-8", errors="ignore") as fh:
        for i, line in enumerate(fh, start=1):
            total_lines += 1
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                total_errors += 1
                continue

            status = record.get("status_code") or record.get("status") or 0
            try:
                status = int(status)
            except Exception:
                continue

            if status >= 500:
                cleaned = clean_record(record)
                if cleaned:
                    batch.append(cleaned)
                    total_valid += 1

            if len(batch) >= batch_size:
                parquet_file = _process_and_write_batch(batch, output_dir)
                parquet_files.append(parquet_file)
                logger.info(f"Escrito batch Parquet: {parquet_file} | Total válidos: {total_valid}")
                batch = []

    if batch:
        parquet_file = _process_and_write_batch(batch, output_dir)
        parquet_files.append(parquet_file)
        logger.info(f"Escrito batch final: {parquet_file}")

    elapsed = time.time() - start_time
    logger.info(
        f"Procesamiento finalizado — líneas: {total_lines}, válidas: {total_valid}, errores: {total_errors}, tiempo: {elapsed:.2f}s"
    )

    return {
        "input_file": input_file,
        "lines_processed": total_lines,
        "valid_records": total_valid,
        "json_errors": total_errors,
        "elapsed_seconds": elapsed,
        "parquet_files": parquet_files,
    }


def _process_and_write_batch(batch_records, output_dir):
    """Agrega el lote y escribe un Parquet."""
    df = pd.DataFrame(batch_records)
    if df.empty:
        return None

    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df = df.dropna(subset=["timestamp", "endpoint"])
    df["hour"] = df["timestamp"].dt.floor("H")

    agg = df.groupby(["hour", "endpoint"], as_index=False).agg(
        count_requests=("status_code", "count"),
        avg_response_time_ms=("response_time_ms", "mean"),
        p50_response_time_ms=("response_time_ms", lambda x: x.quantile(0.5)),
    )

    filename = os.path.join(
        output_dir,
        f"log_summary_{datetime.utcnow().strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex}.parquet",
    )

    table = pa.Table.from_pandas(agg)
    pq.write_table(table, filename, compression=PARQUET_COMPRESSION)
    return filename
