"""pyspark.sql.utils: los errores, por su nombre antiguo, e is_remote()."""
from pyspark.errors import AnalysisException, ArithmeticException, IllegalArgumentException, NumberFormatException, ParseException, PythonException, SparkRuntimeException, StreamingQueryException  # noqa: F401


def is_remote():
    """¿Va este programa por Spark Connect?"""
    from pyspark.sql._nucleo import SparkSession
    return SparkSession._remota is not None
