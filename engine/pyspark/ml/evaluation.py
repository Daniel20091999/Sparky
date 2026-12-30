"""Poner nota a un modelo con datos que no ha visto."""
from pyspark.ml._comun import VECTOR, _peso_bien, a_doble, campo, columna, de_java, declara, exige, grupo, leer, pide_numero, pide_vector, sin_simular, valida
from pyspark.ml._notas import DeClases, DeDos, DeNumeros
from pyspark.ml._optimos import punto, suma
from pyspark.ml.base import _abstractos, _falta
from pyspark.ml.linalg import Vector
from pyspark.ml.param import Params
from pyspark.ml.util import MLReadable, MLWritable
from pyspark.sql import _expr as X
from pyspark.sql.types import DoubleType, FloatType

__all__ = ["Evaluator", "BinaryClassificationEvaluator", "RegressionEvaluator", "MulticlassClassificationEvaluator", "ClusteringEvaluator"]
__getattr__ = sin_simular("pyspark.ml.evaluation", ["MultilabelClassificationEvaluator", "RankingEvaluator"])


class Evaluator(Params):
    """Recibe una tabla con lo real y lo predicho y devuelve un número."""
    def __init__(self): _abstractos(self, "_evaluate"); super().__init__()
    @_falta
    def _evaluate(self, dataset): raise NotImplementedError()
    def isLargerBetter(self): return True

    def evaluate(self, dataset, params=None):
        if params is None: params = {}
        if not isinstance(params, dict): raise TypeError("Params must be a param map but got %s." % type(params))
        return (self.copy(params) if params else self)._evaluate(dataset)


class _Nota(Evaluator, MLWritable, MLReadable):
    def _evaluate(self, df): valida(self); return self._nota(df)
    def _peso(self, df):
        w = self._de("weightCol")
        if not w: return X.Lit(1.0)
        pide_numero(df.schema, w)
        return a_doble(df, w)
    def _filas(self, df, *es): return [(*f[:-1], _peso_bien(f[-1])) for p in leer(df, [*es, self._peso(df)], "evaluate") for f in p]


def _numero(v): return v[1] if isinstance(v, Vector) else v


@declara("evaluation.BinaryClassificationEvaluator")
class BinaryClassificationEvaluator(_Nota):
    """Para respuestas de sí o no: qué tal ordena el modelo, sin fijarse en dónde se pone el listón."""
    _vale = {"metricName": lambda v: v in ("areaUnderROC", "areaUnderPR")}
    def __repr__(self): return self.uid

    def _nota(self, df):
        r = self.getRawPredictionCol()
        f = campo(df.schema, r)
        exige(isinstance(f.dataType, DoubleType) or f.dataType == VECTOR, f"Column {r} must be of type equal to one of the following types: [double, {VECTOR.CAMPOS.simple}] but was actually of type {f.dataType.simple}.")
        pide_numero(df.schema, self.getLabelCol())
        n = grupo(f)[0] if f.dataType == VECTOR else -1
        exige(n in (-1, 2), f"rawPredictionCol vectors must have length=2, but got {n}")
        d = DeDos([(_numero(s), y, w) for s, y, w in self._filas(df, columna(df, r), a_doble(df, self.getLabelCol()))], self.getNumBins())
        return d.area_roc() if self.getMetricName() == "areaUnderROC" else d.area_pr()


@declara("evaluation.RegressionEvaluator")
class RegressionEvaluator(_Nota):
    """Para números: cuánto se aleja lo predicho de lo real."""
    _vale = {"metricName": lambda v: v in ("mse", "rmse", "r2", "mae", "var")}
    def isLargerBetter(self): return self.getMetricName() in ("r2", "var")

    def _nota(self, df):
        p = self.getPredictionCol()
        t = campo(df.schema, p).dataType
        exige(isinstance(t, (DoubleType, FloatType)), f"Column {p} must be of type equal to one of the following types: [double, float] but was actually of type {t.simple}.")
        pide_numero(df.schema, self.getLabelCol())
        return getattr(DeNumeros(self._filas(df, a_doble(df, p), a_doble(df, self.getLabelCol())), self.getThroughOrigin()), self.getMetricName())


@declara("evaluation.MulticlassClassificationEvaluator")
class MulticlassClassificationEvaluator(_Nota):
    """Para clases: cuántas acierta, cuántas se le escapan y cuántas avisa de más."""
    _vale = {"metricName": lambda v: v in _DE_CLASES, "eps": lambda v: 0 < v < 0.5}
    def isLargerBetter(self): return self.getMetricName() not in ("weightedFalsePositiveRate", "falsePositiveRateByLabel", "logLoss", "hammingLoss")

    def _nota(self, df):
        p, n, pr = self.getPredictionCol(), self.getMetricName(), self.getProbabilityCol()
        t = campo(df.schema, p).dataType
        exige(isinstance(t, DoubleType), f"Column {p} must be of type class org.apache.spark.sql.types.DoubleType$:double but was actually class org.apache.spark.sql.types.{type(t).__name__}$:{t.simple}.")
        pide_numero(df.schema, self.getLabelCol())
        exige(n != "logLoss" or pr in df.columns, "probabilityCol is needed to compute logloss")
        fs = self._filas(df, columna(df, p), a_doble(df, self.getLabelCol()), *([columna(df, pr)] if n == "logLoss" else []))
        return _DE_CLASES[n](DeClases([(f[0], f[1], f[-1], *f[2:-1]) for f in fs]), self.getMetricLabel(), self.getBeta(), self.getEps())


_DE_CLASES = {"f1": lambda m, c, b, e: m.media(m.f), "accuracy": lambda m, c, b, e: m.acierto, "weightedPrecision": lambda m, c, b, e: m.media(m.precision), "weightedRecall": lambda m, c, b, e: m.media(m.recall),
              "weightedTruePositiveRate": lambda m, c, b, e: m.media(m.recall), "weightedFalsePositiveRate": lambda m, c, b, e: m.media(m.falsos), "weightedFMeasure": lambda m, c, b, e: m.media(lambda x: m.f(x, b)),
              "truePositiveRateByLabel": lambda m, c, b, e: m.recall(c), "falsePositiveRateByLabel": lambda m, c, b, e: m.falsos(c), "precisionByLabel": lambda m, c, b, e: m.precision(c),
              "recallByLabel": lambda m, c, b, e: m.recall(c), "fMeasureByLabel": lambda m, c, b, e: m.f(c, b), "hammingLoss": lambda m, c, b, e: m.fallo, "logLoss": lambda m, c, b, e: m.log_perdida(e)}


@declara("evaluation.ClusteringEvaluator")
class ClusteringEvaluator(_Nota):
    """Para grupos: la silueta, que va de -1 a 1 y es alta si cada fila está cerca de los suyos y lejos de los demás."""
    _vale = {"metricName": lambda v: v == "silhouette", "distanceMeasure": lambda v: v in ("squaredEuclidean", "cosine")}

    def _nota(self, df):
        pide_vector(df.schema, self.getFeaturesCol()); pide_numero(df.schema, self.getPredictionCol())
        cos, g = self.getDistanceMeasure() == "cosine", {}
        fs = [(c, v.lista(), w) for c, v, w in self._filas(df, a_doble(df, self.getPredictionCol()), columna(df, self.getFeaturesCol()))]
        if cos:
            from pyspark.ml.clustering import _normal
            fs = [(c, _normal(v), w) for c, v, w in fs]
        for c, v, w in fs:
            s = g.setdefault(c, [[0.0] * len(v), 0.0, 0.0])
            s[0] = [a + w * x for a, x in zip(s[0], v)]; s[1] += punto(v, v) * w; s[2] += w
        if len(g) < 2: raise de_java("evaluate", "java.lang.AssertionError: assertion failed: Number of clusters must be greater than one.")

        def lejos(v, c):
            s, q, n = g[c]
            return 1 - punto(v, s) / n if cos else punto(v, v) + q / n - 2 * punto(v, s) / n

        def silueta(c, v, w):
            n = g[c][2]
            if n == w: return 0.0
            otros, suyos = min(lejos(v, o) for o in g if o != c), lejos(v, c) * n / (n - w)
            return 1 - suyos / otros if suyos < otros else otros / suyos - 1 if suyos > otros else 0.0
        return suma(silueta(*f) * f[2] for f in fs) / suma(f[2] for f in fs)
