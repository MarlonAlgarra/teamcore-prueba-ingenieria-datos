import logging

def get_logger(log_file):
    """Crea y configura un logger reutilizable para todas las tareas."""
    logging.basicConfig(
        filename=log_file,
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )
    return logging.getLogger("etl_logger")