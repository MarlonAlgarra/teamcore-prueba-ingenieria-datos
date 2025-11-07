import pandas as pd

def stream_csv(path, chunksize=100_000):
    """
    Lee un archivo CSV por partes (chunks) para procesar grandes volúmenes.
    Soporta archivos comprimidos (.gz).
    """
    return pd.read_csv(path, chunksize=chunksize, iterator=True, compression='infer', low_memory=False)