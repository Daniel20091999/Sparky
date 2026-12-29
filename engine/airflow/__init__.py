"""Una imitación pequeña de Airflow, para el bloque 31. Todo está en `_motor.py`."""
__version__ = "3.4.1"


def __getattr__(k):
    from . import _motor
    if k == "DAG": return _motor.DAG
    raise AttributeError(k)
