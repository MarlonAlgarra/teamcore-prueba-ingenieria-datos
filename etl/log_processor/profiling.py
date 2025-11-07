# project/etl/log_processor/profiling.py
import time
try:
    from memory_profiler import memory_usage
except ImportError:
    memory_usage = None

from etl.utils.logger import get_logger

logger = get_logger("/opt/airflow/logs/etl_pipeline.log")

def profile(func, *args, **kwargs):
    """Mide el tiempo y el uso de memoria pico de una función."""
    start = time.time()
    if memory_usage:
        mem, result = memory_usage((func, args, kwargs), retval=True, max_usage=True)
        peak = mem
    else:
        result = func(*args, **kwargs)
        peak = None

    elapsed = time.time() - start
    logger.info(f"Perfil de ejecución — tiempo: {elapsed:.2f}s, memoria pico: {peak if peak else 'N/A'} MB")
    return {"elapsed_seconds": elapsed, "memory_peak_mb": peak, "result": result}
