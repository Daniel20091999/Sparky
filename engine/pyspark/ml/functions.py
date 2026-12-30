"""De vector a lista y de lista a vector."""
from pyspark.errors import NoSimulado
from pyspark.ml._comun import DeModelo, Fallo
from pyspark.ml.linalg import DenseVector, Vector, VectorUDT
from pyspark.sql._nucleo import Column, _c
from pyspark.sql.types import ArrayType, DoubleType, Flotante, FloatType


def vector_to_array(col, dtype="float64"):
    """Una lista corriente, para poder sacar un número con [0]."""
    if dtype not in ("float64", "float32"): raise ValueError("Unsupported dtype: %s" % dtype)
    corto = dtype == "float32"

    def fn(v):
        if not isinstance(v, Vector):
            raise Fallo("function vector_to_array requires a non-null input argument and input type must be `org.apache.spark.ml.linalg.Vector` or `org.apache.spark.mllib.linalg.Vector`, but got "
                        + ("null" if v is None else {str: "java.lang.String", float: "java.lang.Double"}.get(type(v), type(v).__name__)) + ".", "java.lang.IllegalArgumentException")
        return list(map(Flotante, v)) if corto else list(v.lista())
    return Column(DeModelo("InternalFunctionRegistration$$$Lambda", [_c(col)], ArrayType(FloatType() if corto else DoubleType(), False), fn, nulo=False, firma="(string) => array<double>"))


def array_to_vector(col):
    def fn(v): return DenseVector([float(x) for x in v])
    return Column(DeModelo("functions$$$Lambda", [_c(col)], VectorUDT(), fn, propaga=True, firma="(array<double>) => vector"))


def predict_batch_udf(*a, **k): raise NoSimulado("predict_batch_udf")
