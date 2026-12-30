"""Las dos piezas de todo: lo que transforma una tabla (Transformer) y lo que aprende de ella (Estimator)."""
import threading

from pyspark.ml.param import Params
from pyspark.ml.param.shared import HasFeaturesCol, HasInputCol, HasLabelCol, HasOutputCol, HasPredictionCol
from pyspark.sql.types import StructField, StructType


def _abstractos(self, *nombres):
    faltan = [n for n in nombres if getattr(getattr(type(self), n), "_falta", False)]
    if faltan:
        s, t = ("s", ", ".join(f"'{n}'" for n in sorted(faltan))) if len(faltan) > 1 else ("", f"'{faltan[0]}'")
        raise TypeError(f"Can't instantiate abstract class {type(self).__name__} without an implementation for abstract method{s} {t}")


def _falta(f): f._falta = True; return f


class _VariosModelos:
    def __init__(self, uno, n): self.uno, self.n, self.i, self.turno = uno, n, 0, threading.Lock()
    def __iter__(self): return self
    def __next__(self):
        with self.turno:
            i, self.i = self.i, self.i + 1
        if i >= self.n: raise StopIteration("No models remaining.")
        return i, self.uno(i)
    next = __next__


class Estimator(Params):
    """Aprende de una tabla: fit() mira los datos y devuelve un modelo, que ya es un Transformer."""
    def __init__(self): _abstractos(self, "_fit"); super().__init__()
    @_falta
    def _fit(self, dataset): raise NotImplementedError()

    def fitMultiple(self, dataset, paramMaps):
        copia = self.copy()
        return _VariosModelos(lambda i: copia.fit(dataset, paramMaps[i]), len(paramMaps))

    def fit(self, dataset, params=None):
        if params is None: params = {}
        if isinstance(params, (list, tuple)):
            sal = [None] * len(params)
            for i, m in self.fitMultiple(dataset, params): sal[i] = m
            return sal
        if not isinstance(params, dict): raise TypeError("Params must be either a param map or a list/tuple of param maps, but got %s." % type(params))
        return (self.copy(params) if params else self)._fit(dataset)


class Transformer(Params):
    """Recibe una tabla y devuelve otra con alguna columna más."""
    def __init__(self): _abstractos(self, "_transform"); super().__init__()
    @_falta
    def _transform(self, dataset): raise NotImplementedError()

    def transform(self, dataset, params=None):
        if params is not None and not isinstance(params, dict): raise TypeError("Params must be a param map but got %s." % type(params))
        return (self.copy(params) if params else self)._transform(dataset)


class Model(Transformer):
    """Un Transformer que ha salido de un Estimator."""


class UnaryTransformer(HasInputCol, HasOutputCol, Transformer):
    """Para escribir un paso propio que calcula una columna a partir de otra."""
    def __init__(self): _abstractos(self, "createTransformFunc", "outputDataType", "validateInputType"); super().__init__()
    def setInputCol(self, value): return self._set(inputCol=value)
    def setOutputCol(self, value): return self._set(outputCol=value)
    @_falta
    def createTransformFunc(self): raise NotImplementedError()
    @_falta
    def outputDataType(self): raise NotImplementedError()
    @_falta
    def validateInputType(self, inputType): raise NotImplementedError()

    def transformSchema(self, schema):
        self.validateInputType(schema[self.getInputCol()].dataType)
        if self.getOutputCol() in schema.names: raise ValueError("Output column %s already exists." % self.getOutputCol())
        return StructType([*schema.fields, StructField(self.getOutputCol(), self.outputDataType(), nullable=False)])

    def _transform(self, dataset):
        from pyspark.sql.functions import udf
        self.transformSchema(dataset.schema)
        return dataset.withColumn(self.getOutputCol(), udf(self.createTransformFunc(), self.outputDataType())(dataset[self.getInputCol()]))


class _PredictorParams(HasLabelCol, HasFeaturesCol, HasPredictionCol): ...


class Predictor(Estimator, _PredictorParams):
    def setLabelCol(self, value): return self._set(labelCol=value)
    def setFeaturesCol(self, value): return self._set(featuresCol=value)
    def setPredictionCol(self, value): return self._set(predictionCol=value)


class PredictionModel(Model, _PredictorParams):
    def setFeaturesCol(self, value): return self._set(featuresCol=value)
    def setPredictionCol(self, value): return self._set(predictionCol=value)
