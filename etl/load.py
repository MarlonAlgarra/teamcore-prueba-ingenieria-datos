from sqlalchemy import create_engine, text
import pandas as pd
import io
import time
import logging

TABLE_RESET_DONE = False  # bandera global para vaciar la tabla solo una vez


def upsert_chunk_to_db(df: pd.DataFrame, table_name: str, db_uri: str):
    """
    Inserta un fragmento de datos en la base de datos destino (Postgres)
    usando COPY FROM STDIN para máxima velocidad.

    - Crea la tabla automáticamente si no existe.
    - Vacía la tabla al inicio del primer chunk (para evitar duplicados).
    - Loggea el tamaño real del DataFrame antes de insertar.
    """
    global TABLE_RESET_DONE

    engine = create_engine(db_uri)
    start = time.time()

    # 🔹 Log del tamaño del DataFrame antes de insertar
    logging.info(f"🧾 Preparando chunk con {len(df)} filas para insertar en '{table_name}'")

    # 🔹 Crear tabla si no existe (solo el schema)
    with engine.begin() as conn:
        df.head(0).to_sql(table_name, conn, if_exists="append", index=False)

        # Vaciar la tabla solo la primera vez
        if not TABLE_RESET_DONE:
            logging.info(f"⚠️ Limpiando tabla '{table_name}' antes de insertar nuevos datos...")
            conn.execute(text(f"TRUNCATE TABLE {table_name};"))
            TABLE_RESET_DONE = True
            logging.info(f"✅ Tabla '{table_name}' vaciada exitosamente.")

    # 🔹 Convertir DataFrame a CSV en memoria
    output = io.StringIO()
    df.to_csv(output, sep=",", header=False, index=False)
    output.seek(0)

    # 🔹 Cargar los datos mediante COPY FROM STDIN
    conn = engine.raw_connection()
    cur = conn.cursor()
    try:
        cur.copy_expert(f"COPY {table_name} FROM STDIN WITH CSV", output)
        conn.commit()
    except Exception as e:
        conn.rollback()
        logging.error(f"❌ Error durante COPY: {e}")
        raise
    finally:
        cur.close()
        conn.close()

    elapsed = round(time.time() - start, 2)
    logging.info(f"✅ Chunk insertado ({len(df)} filas) en {elapsed} segundos mediante COPY.")