import pandas as pd

def clean_chunk(df: pd.DataFrame) -> pd.DataFrame:
    """
    Limpia un fragmento de DataFrame.
    - Convierte columnas de fecha a datetime.
    - Asegura que 'amount' sea numérica.
    - Elimina filas sin 'id'.
    """
    if 'timestamp' in df.columns:
        df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
    if 'amount' in df.columns:
        df['amount'] = pd.to_numeric(df['amount'], errors='coerce').fillna(0)
    if 'id' in df.columns:
        df = df.dropna(subset=['id'])
    return df
