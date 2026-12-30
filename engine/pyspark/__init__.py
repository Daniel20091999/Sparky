"""Mini PySpark educativo: imita la API y la salida de PySpark, sin JVM.

No es Spark: todo corre en un unico hilo. Las particiones, jobs y stages se
simulan para poder ensenarlos.
"""
__version__ = "4.3.0"
from pyspark.status import SparkJobInfo, SparkStageInfo, StatusTracker  # noqa: E402,F401
from pyspark.storagelevel import StorageLevel  # noqa: E402,F401
from pyspark.sql._nucleo import SparkConf, SparkContext, RDD  # noqa: E402,F401
from pyspark.accumulators import Accumulator, AccumulatorParam  # noqa: E402,F401
from pyspark.broadcast import Broadcast  # noqa: E402,F401
from pyspark.taskcontext import TaskContext  # noqa: E402,F401
from pyspark.files import SparkFiles  # noqa: E402,F401


def keyword_only(func):
    """Para tus propias piezas de pyspark.ml: obliga a dar los argumentos por su nombre y los deja en self._input_kwargs."""
    import functools

    @functools.wraps(func)
    def envuelta(self, *args, **kwargs):
        if args: raise TypeError("Method %s forces keyword arguments." % func.__name__)
        self._input_kwargs = kwargs
        return func(self, **kwargs)
    return envuelta
