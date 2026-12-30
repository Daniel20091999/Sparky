"""Parámetros sueltos para las clases que escribas tú: class MiPaso(Transformer, HasInputCol, HasOutputCol)."""
from pyspark.ml._parametros import FICHAS
from pyspark.ml.param import Param, Params, TypeConverters

_FABRICA = {"featuresCol": "features", "labelCol": "label", "predictionCol": "prediction", "probabilityCol": "probability", "rawPredictionCol": "rawPrediction",
            "elasticNetParam": 0.0, "fitIntercept": True, "standardization": True, "threshold": 0.5, "aggregationDepth": 2, "parallelism": 1, "collectSubModels": False,
            "relativeError": 0.001, "maxBlockSizeInMB": 0.0}
_CUALES = """maxIter regParam featuresCol labelCol predictionCol probabilityCol rawPredictionCol inputCol inputCols outputCol outputCols checkpointInterval seed tol relativeError stepSize
             handleInvalid elasticNetParam fitIntercept standardization thresholds threshold weightCol solver varianceCol aggregationDepth parallelism collectSubModels loss distanceMeasure
             validationIndicatorCol maxBlockSizeInMB intermediateStorageLevel""".split()


def _una(n):
    ayuda, conv = FICHAS[{"thresholds": "thresholds_1", "threshold": "threshold_1"}.get(n, n)]
    N = n[0].upper() + n[1:]

    def __init__(self):
        super(clase, self).__init__()
        if n == "seed": self._setDefault(seed=hash(type(self).__name__))
        elif n == "outputCol": self._setDefault(outputCol=self.uid + "__output")
        elif n in _FABRICA: self._setDefault(**{n: _FABRICA[n]})
    clase = type("Has" + N, (Params,), {"__init__": __init__, "__module__": __name__, n: Param(Params._dummy(), n, ayuda, getattr(TypeConverters, conv)),
                                        "get" + N: lambda self: self.getOrDefault(n)})
    return clase


for _n in _CUALES: globals()["Has" + _n[0].upper() + _n[1:]] = _una(_n)
