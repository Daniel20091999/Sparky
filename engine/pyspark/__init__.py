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
