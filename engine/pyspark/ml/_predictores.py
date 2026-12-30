"""Lo común a todos los modelos que predicen: comprobar la tabla, poner las columnas nuevas y los resúmenes."""
import math

from pyspark.ml._comun import STRUCT, VECTOR, DeModelo, Fallo, campo, columna, con, de_tantos, exige, instancias, leer, pide_libre, pide_numero, pide_vector, valida
from pyspark.ml._notas import DeClases, DeDos, DeNumeros
from pyspark.ml.base import PredictionModel, Predictor
from pyspark.ml.linalg import DenseVector
from pyspark.ml.util import MLReadable, MLWritable, _sesion
from pyspark.sql import _expr as X
from pyspark.sql._nucleo import Column
from pyspark.sql.types import DoubleType

DOBLE = DoubleType()


def comprueba(o, df, entrena):
    """Que estén las columnas que hacen falta y que las nuevas no existan ya."""
    pide_vector(df.schema, o._de("featuresCol"))
    if entrena:
        pide_numero(df.schema, o._de("labelCol"))
        if w := o._de("weightCol") if o.hasParam("weightCol") else None: pide_numero(df.schema, w)
    for c in ("predictionCol", "rawPredictionCol", "probabilityCol"):
        if o.hasParam(c): pide_libre(df.schema, o._de(c))


class Aprende(Predictor, MLWritable, MLReadable):
    def _fit(self, df):
        valida(self); comprueba(self, df, True)
        m = self._entrena(df)
        m._resetUid(self.uid)
        return self._copyValues(m)

    def _filas(self, df, clasifica, clases=None): return instancias(self, df, clasifica, clases)


def con_dobles(o, df):
    """La tabla del resumen: Spark pasa a double la etiqueta y el peso antes de entrenar."""
    for c in (o._de("labelCol"), o._de("weightCol")):
        if c and not isinstance(campo(df.schema, c).dataType, DoubleType):
            f = campo(df.schema, c)
            df = df.withColumn(f.name, Column(X.Alias(X.Cast(columna(df, c), DOBLE), f.name, f.metadata)))
    return df


class Predice(PredictionModel, MLWritable, MLReadable):
    """De una fila, un número."""
    _quien = "PredictionModel$$Lambda"
    def _transform(self, df):
        comprueba(self, df, False)
        if not self.getPredictionCol(): return df
        return con(df, self.getPredictionCol(), DeModelo(self._quien, [columna(df, self.getFeaturesCol())], DOBLE, self._uno, nulo=False, firma=f"({STRUCT}) => double"))

    def _mide(self, v):
        if len(v) != self.numFeatures: raise Fallo(f"requirement failed: BLAS.dot(x: Vector, y:Vector) was given Vectors with non-matching sizes: x.size = {len(v)}, y.size = {self.numFeatures}", "java.lang.IllegalArgumentException")

    def predict(self, value): return float(self._uno(value))


class Clasifica(Predice):
    """De una fila, la puntuación de cada clase, su probabilidad y la clase elegida."""
    def _transform(self, df):
        comprueba(self, df, False)
        ts = self._de("thresholds")
        exige(ts is None or len(ts) == self.numClasses, f"{type(self).__name__}.transform() called with non-matching numClasses and thresholds.length. numClasses={self.numClasses}, but thresholds has length {len(ts or [])}")
        f, r, p, y = self.getFeaturesCol(), self.getRawPredictionCol(), self.getProbabilityCol(), self.getPredictionCol()
        def pon(n, de, tipo, fn, notas, firma): return con(df, n, DeModelo("ProbabilisticClassificationModel$$Lambda", [columna(df, de)], tipo, fn, nulo=tipo is VECTOR, firma=f"({STRUCT}) => {firma}"), notas)
        varios = de_tantos(self.numClasses)
        if r: df = pon(r, f, VECTOR, self.predictRaw, varios, STRUCT)
        if p: df = pon(p, r or f, VECTOR, (lambda v: DenseVector(self._probable(v.lista()))) if r else self.predictProbability, varios, STRUCT)
        if y:
            df = pon(y, r or p or f, DOBLE, (lambda v: self._de_puntos(v.lista())) if r else (lambda v: self._de_probables(v.lista())) if p else self._uno,
                     {"ml_attr": {"num_vals": self.numClasses, "type": "nominal"}}, "double")
        return df

    def predictRaw(self, value): return DenseVector(self._puntos(value))
    def predictProbability(self, value): return DenseVector(self._probable(self._puntos(value)))
    def _uno(self, v): return self._de_puntos(self._puntos(v))
    def _de_puntos(self, r): return _mayor(r) if self._de("thresholds") is None else self._de_probables(self._probable(r))

    def _de_probables(self, p):
        ts = self._de("thresholds")
        if ts is None: return _mayor(p)
        return _mayor([a / t if t else math.inf if a else math.nan for a, t in zip(p, ts)])


def _mayor(v):
    """La posición del más alto; si empatan, la primera."""
    m, j = -math.inf, 0
    for i, x in enumerate(v):
        if x > m: m, j = x, i
    return float(j)


# ---------------------------------------------------------------- Resúmenes
class Resumen:
    """Cómo le va a un modelo con una tabla. Las cuentas se hacen la primera vez que se piden."""
    def __init__(self, modelo, df, historia=None):
        self._modelo, self._tabla, self._historia, self._cuentas = modelo, df, historia, {}

    @property
    def predictions(self):
        if "p" not in self._cuentas: self._cuentas["p"] = self._modelo.transform(self._tabla)
        return self._cuentas["p"]
    @property
    def predictionCol(self): return self._modelo.getPredictionCol()
    @property
    def labelCol(self): return self._modelo.getLabelCol()
    @property
    def featuresCol(self): return self._modelo.getFeaturesCol()

    def _lee(self, *cols):
        d, w = self.predictions, self._modelo._de("weightCol")
        es = [columna(d, c) if c != self.labelCol else X.Cast(columna(d, c), DOBLE) for c in cols]
        return [f for p in leer(d, [*es, X.Cast(columna(d, w), DOBLE) if w else X.Lit(1.0)], "collect") for f in p]

    def _una(self, n, f):
        if n not in self._cuentas: self._cuentas[n] = f()
        return self._cuentas[n]


class _Entrenando:
    @property
    def objectiveHistory(self): return list(self._historia)
    @property
    def totalIterations(self): return len(self._historia) - 1


class ResumenClases(Resumen):
    @property
    def _n(self): return self._una("n", lambda: DeClases(self._lee(self.predictionCol, self.labelCol)))
    @property
    def probabilityCol(self): return self._modelo.getProbabilityCol()
    @property
    def weightCol(self): return self._modelo._de("weightCol") or "weightCol"
    @property
    def labels(self): return self._n.labels
    @property
    def truePositiveRateByLabel(self): return self.recallByLabel
    @property
    def falsePositiveRateByLabel(self): return [self._n.falsos(c) for c in self.labels]
    @property
    def precisionByLabel(self): return [self._n.precision(c) for c in self.labels]
    @property
    def recallByLabel(self): return [self._n.recall(c) for c in self.labels]
    def fMeasureByLabel(self, beta=1.0): return [self._n.f(c, beta) for c in self.labels]
    @property
    def accuracy(self): return self._n.acierto
    @property
    def weightedTruePositiveRate(self): return self.weightedRecall
    @property
    def weightedFalsePositiveRate(self): return self._n.media(self._n.falsos)
    @property
    def weightedRecall(self): return self._n.media(self._n.recall)
    @property
    def weightedPrecision(self): return self._n.media(self._n.precision)
    def weightedFMeasure(self, beta=1.0): return self._n.media(lambda c: self._n.f(c, beta))


def _tabla(filas, a, b): return _sesion().createDataFrame(filas, f"{a} DOUBLE NOT NULL, `{b}` DOUBLE NOT NULL")


class ResumenDos(ResumenClases):
    @property
    def _d(self): return self._una("d", lambda: DeDos([(p[1], y, w) for p, y, w in self._lee(self.scoreCol, self.labelCol)]))
    @property
    def scoreCol(self): return self.probabilityCol
    @property
    def roc(self): return _tabla(self._d.roc(), "FPR", "TPR")
    @property
    def areaUnderROC(self): return self._d.area_roc()
    @property
    def pr(self): return _tabla(self._d.pr(), "recall", "precision")
    @property
    def fMeasureByThreshold(self): return _tabla(self._d.f(), "threshold", "F-Measure")
    @property
    def precisionByThreshold(self): return _tabla(self._d.precision(), "threshold", "precision")
    @property
    def recallByThreshold(self): return _tabla(self._d.recall(), "threshold", "recall")


class ResumenNumeros(Resumen):
    _diag = (0.0,)
    @property
    def _n(self): return self._una("n", lambda: DeNumeros(self._lee(self.predictionCol, self.labelCol), not self._modelo.getFitIntercept()))
