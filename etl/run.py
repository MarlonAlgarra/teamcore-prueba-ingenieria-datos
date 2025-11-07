from .io import stream_csv
from .transform import clean_chunk
from .load import upsert_chunk_to_db
import logging, time

def run_etl(input_path, db_uri, chunksize=100_000, table_name='transactions'):
    """
    Ejecuta el flujo ETL completo con COPY FROM STDIN optimizado.
    """
    rows_total = 0
    t0 = time.time()
    for i, chunk in enumerate(stream_csv(input_path, chunksize=chunksize), start=1):
        cleaned = clean_chunk(chunk)
        upsert_chunk_to_db(cleaned, table_name, db_uri)
        rows_total += len(cleaned)
        logging.info(f"Chunk {i}: filas acumuladas = {rows_total}")

    total_time = round(time.time() - t0, 2)
    logging.info(f"✅ ETL completado: {rows_total} filas en {total_time} segundos.")
    print(f"✅ ETL completado: {rows_total} filas en {total_time} segundos.")
    return {"rows_loaded": rows_total, "elapsed_seconds": total_time}
