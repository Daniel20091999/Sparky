"""Modelos que eligen entre varias respuestas: ¿devolverá el préstamo?, ¿es un fraude?"""
import math

from pyspark.errors import NoSimulado
from pyspark.ml._comun import cuantas_clases, de_spark, declara, declara_modelo, exige, medidas, sin_simular
from pyspark.ml._optimos import blanda, logistica, punto
from pyspark.ml._predictores import Aprende, Clasifica, ResumenClases, ResumenDos, _Entrenando, con_dobles
from pyspark.ml.linalg import DenseMatrix, DenseVector, SparseVector, comprimido
from pyspark.ml.util import HasTrainingSummary

_NO = """FMClassifier FMClassificationModel FMClassificationSummary FMClassificationTrainingSummary LinearSVC LinearSVCModel LinearSVCSummary LinearSVCTrainingSummary MultilayerPerceptronClassifier
         MultilayerPerceptronClassificationModel MultilayerPerceptronClassificationSummary MultilayerPerceptronClassificationTrainingSummary NaiveBayes NaiveBayesModel OneVsRest OneVsRestModel""".split()
__all__ = ["LogisticRegression", "LogisticRegressionModel", "LogisticRegressionSummary", "LogisticRegressionTrainingSummary", "BinaryLogisticRegressionSummary", "BinaryLogisticRegressionTrainingSummary",
           "DecisionTreeClassifier", "DecisionTreeClassificationModel", "GBTClassifier", "GBTClassificationModel", "RandomForestClassifier", "RandomForestClassificationModel",
           "RandomForestClassificationSummary", "RandomForestClassificationTrainingSummary", "BinaryRandomForestClassificationSummary", "BinaryRandomForestClassificationTrainingSummary"]
__getattr__ = sin_simular("pyspark.ml.classification", _NO)


class _Umbral:
    """threshold y thresholds dicen lo mismo de dos maneras: al poner uno se quita el otro."""
    def setThreshold(self, value): self._set(threshold=value); self.clear(self.thresholds); return self
    def setThresholds(self, value): self._set(thresholds=value); self.clear(self.threshold); return self

    def _cuadra(self):
        if self.isSet("threshold") and self.isSet("thresholds"):
            ts, t2 = self._de("thresholds"), self._de("threshold")
            if len(ts) != 2: raise ValueError("Logistic Regression getThreshold only applies to binary classification, but thresholds has length != 2. thresholds: {0}".format(str(ts)))
            t = 1.0 / (1.0 + ts[0] / ts[1])
            if abs(t2 - t) >= 1e-5: raise ValueError("Logistic Regression getThreshold found inconsistent values for threshold (%g) and thresholds (equivalent to %g)" % (t2, t))

    def getThreshold(self):
        self._cuadra()
        if not self.isSet("thresholds"): return self._de("threshold")
        ts = self._de("thresholds")
        if len(ts) != 2: raise ValueError("Logistic Regression getThreshold only applies to binary classification, but thresholds has length != 2.  thresholds: {ts}".format(ts=ts))
        return 1.0 / (1.0 + ts[0] / ts[1])

    def getThresholds(self):
        self._cuadra()
        if not self.isSet("thresholds") and self.isSet("threshold"): t = self._de("threshold"); return [1.0 - t, t]
        return self.getOrDefault("thresholds")


@declara("classification.LogisticRegression")
class LogisticRegression(_Umbral, Aprende):
    """Regresión logística: suma pesos como la lineal, pero convierte el resultado en una probabilidad entre 0 y 1."""
    def _entrena(self, df):
        if mal := [n for n in ("lowerBoundsOnCoefficients", "upperBoundsOnCoefficients", "lowerBoundsOnIntercepts", "upperBoundsOnIntercepts") if self.isSet(n)]: raise NoSimulado(f"LogisticRegression({mal[0]}=...)")
        self._cuadra()
        from pyspark.ml._comun import campo, cuantas, etiqueta
        ps = self._filas(df, True)
        xs, corte = medidas([[(v, w) for _, w, v in q] for q in ps]), self.getFitIntercept()
        xs.media()
        pesos = [0.0] * (int(max(y for q in ps for y, _, _ in q)) + 1)
        for q in ps:
            for y, w, _ in q: pesos[int(y)] += w
        a = etiqueta(campo(df.schema, self.getLabelCol()))
        n = a and cuantas(a) or len(pesos)
        exige(n >= len(pesos), f"Specified number of classes {n} was less than the number of unique labels {len(pesos)}.")
        pesos += [0.0] * (n - len(pesos))
        familia = self.getFamily().lower()
        exige(familia != "binomial" or n <= 2, f"Binomial family only supports 1 or 2 outcome classes but found {n}.")
        varias = familia == "multinomial" or familia == "auto" and n > 2
        ts = self._de("thresholds")
        exige(ts is None or len(ts) == n, f"LogisticRegression.train() called with non-matching numClasses and thresholds.length. numClasses={n}, but thresholds has length {len(ts or [])}")
        k, una = n if varias else 1, sum(p != 0 for p in pesos) == 1
        if corte and una:
            c, historia = [[0.0] * xs.n for _ in range(k)], [0.0]
            i = pesos.index(max(pesos))
            b = [math.inf if j == i else 0.0 for j in range(k)] if varias else [math.inf if i == 1 else -math.inf]
        else:
            if k == 1 and len(pesos) < 2: pesos.append(0.0)
            c, b, historia = logistica(ps, k, xs.media(), xs.desviacion(), pesos, self.getRegParam(), self.getElasticNetParam(), self.getStandardization(), corte, self.getMaxIter(), self.getTol())
        m = LogisticRegressionModel(c, b, n, varias)
        tabla = con_dobles(self, df)
        m._resumen = lambda: (BinaryLogisticRegressionTrainingSummary if n <= 2 else LogisticRegressionTrainingSummary)(m, tabla, historia)
        return m


@declara_modelo("classification.LogisticRegressionModel", "classification.LogisticRegression")
class LogisticRegressionModel(_Umbral, Clasifica, HasTrainingSummary):
    def __init__(self, c, b, clases, varias): self._c, self._b, self.numClasses, self._varias, self.numFeatures = c, b, clases, varias, len(c[0])
    def _datos(self): return {"numClasses": self.numClasses, "numFeatures": self.numFeatures, "interceptVector": self._b, "coefficientMatrix": self._c, "isMultinomial": self._varias}
    @classmethod
    def _de_datos(cls, d): return cls(d["coefficientMatrix"], d["interceptVector"], d["numClasses"], d["isMultinomial"])
    def __repr__(self): return f"LogisticRegressionModel: uid={self.uid}, numClasses={self.numClasses}, numFeatures={self.numFeatures}"

    def _solo(self, que, otro):
        if self._varias: raise de_spark(que, f"Multinomial models contain a {otro} instead.")
    @property
    def coefficients(self): self._solo("coefficients", "matrix of coefficients, use coefficientMatrix"); return comprimido(self._c[0], 32)          # Spark la guarda como matriz, que ocupa algo más
    @property
    def intercept(self): self._solo("intercept", "vector of intercepts, use interceptVector"); return self._b[0]
    @property
    def interceptVector(self): return comprimido(self._b)
    @property
    def coefficientMatrix(self): return DenseMatrix(len(self._c), self.numFeatures, [x for f in self._c for x in f], True)

    def _puntos(self, v):
        self._mide(v)
        v = v.lista()
        if self._varias: return [punto(v, c) + b for c, b in zip(self._c, self._b)]
        m = punto(v, self._c[0]) + self._b[0]
        return [-m, m]

    def _probable(self, r):
        if self._varias: return blanda(r)
        try: p = 1.0 / (1.0 + math.exp(-r[0]))
        except OverflowError: p = 0.0
        return [p, 1.0 - p]

    def _de_puntos(self, r):
        if self._varias: return super()._de_puntos(r)
        t = self.getThreshold()
        return float(r[1] > (-math.inf if t == 0 else math.inf if t == 1 else math.log(t / (1.0 - t))))

    def _de_probables(self, p): return super()._de_probables(p) if self._varias else float(p[1] > self.getThreshold())
    def evaluate(self, dataset): return (BinaryLogisticRegressionSummary if self.numClasses <= 2 else LogisticRegressionSummary)(self, dataset)


class LogisticRegressionSummary(ResumenClases): """Las notas de una clasificación."""
class LogisticRegressionTrainingSummary(_Entrenando, LogisticRegressionSummary): ...
class BinaryLogisticRegressionSummary(ResumenDos, LogisticRegressionSummary): ...
class BinaryLogisticRegressionTrainingSummary(_Entrenando, BinaryLogisticRegressionSummary): ...


# ---------------------------------------------------------------- Árboles
from pyspark.ml import _arboles as A                                     # noqa: E402
from pyspark.ml._comun import campo, categorias                          # noqa: E402
from pyspark.ml._optimos import suma                                     # noqa: E402
from pyspark.ml.regression import DecisionTreeRegressionModel            # noqa: E402

_MEZCLA = {"impurity": lambda v: v.lower() in ("gini", "entropy")}


class _Planta(Aprende):
    def _prepara(self, df):
        cats, n = categorias(campo(df.schema, self.getFeaturesCol())), cuantas_clases(self, df)
        ts = self._de("thresholds")
        exige(ts is None or len(ts) == n, f"{type(self).__name__}.train() called with non-matching numClasses and thresholds.length. numClasses={n}, but thresholds has length {len(ts or [])}")
        return self._filas(df, True, n), cats, n


class _Vota(Clasifica):
    def _transform(self, df): return A.con_hoja(self, df, super()._transform(df))
    def _probable(self, r): t = suma(r); exige(t > 0, "Can't normalize the 0-vector."); return [x / t for x in r]


@declara("classification.DecisionTreeClassifier")
class DecisionTreeClassifier(_Planta):
    """Un árbol de preguntas de sí o no que acaba en una clase."""
    _vale = _MEZCLA
    def _entrena(self, df):
        ps, cats, n = self._prepara(df)
        (r,), nv = A.bosque(self, ps, cats, n)
        return DecisionTreeClassificationModel(r, nv, n)


@declara_modelo("classification.DecisionTreeClassificationModel", "classification.DecisionTreeClassifier")
class DecisionTreeClassificationModel(A.UnArbol, _Vota):
    def __init__(self, raiz, nv, clases): self._raiz, self.numFeatures, self.numClasses = A.marca(raiz, True), nv, clases
    def _datos(self): return {"raiz": self._raiz.guarda(), "numFeatures": self.numFeatures, "numClasses": self.numClasses}
    @classmethod
    def _de_datos(cls, d): return cls(A.Nodo.de(d["raiz"]), d["numFeatures"], d["numClasses"])
    def __repr__(self): return f"DecisionTreeClassificationModel: uid={self.uid}, depth={self.depth}, numNodes={self.numNodes}, numClasses={self.numClasses}, numFeatures={self.numFeatures}"
    def _puntos(self, v): return [float(x) for x in self._hoja(v).datos[:-1]]
    def predict(self, value): return self._hoja(value).dice


@declara("classification.RandomForestClassifier")
class RandomForestClassifier(_Planta):
    """Muchos árboles, cada uno con parte de los datos y de las variables, que votan."""
    _vale = _MEZCLA
    def _entrena(self, df):
        ps, cats, n = self._prepara(df)
        rs, nv = A.bosque(self, ps, cats, n, self.getNumTrees(), self.getFeatureSubsetStrategy(), self.getSubsamplingRate(), self.getBootstrap())
        m, tabla = RandomForestClassificationModel(rs, nv, n), con_dobles(self, df)
        m._resumen = lambda: (BinaryRandomForestClassificationTrainingSummary if n <= 2 else RandomForestClassificationTrainingSummary)(m, tabla, [0.0])
        return m


@declara_modelo("classification.RandomForestClassificationModel", "classification.RandomForestClassifier")
class RandomForestClassificationModel(A.VariosArboles, _Vota, HasTrainingSummary):
    _por_arbol = True
    def __init__(self, raices, nv, clases): self._raices, self._pesos, self.numFeatures, self.numClasses = [A.marca(r, True) for r in raices], [1.0] * len(raices), nv, clases
    def _datos(self): return {"raices": [r.guarda() for r in self._raices], "numFeatures": self.numFeatures, "numClasses": self.numClasses}
    @classmethod
    def _de_datos(cls, d): return cls([A.Nodo.de(r) for r in d["raices"]], d["numFeatures"], d["numClasses"])
    def _de_uno(self, r): return DecisionTreeClassificationModel(r, self.numFeatures, self.numClasses)
    def __repr__(self): return f"RandomForestClassificationModel: uid={self.uid}, numTrees={self.getNumTrees}, numClasses={self.numClasses}, numFeatures={self.numFeatures}"
    def evaluate(self, dataset): return (BinaryRandomForestClassificationSummary if self.numClasses <= 2 else RandomForestClassificationSummary)(self, dataset)

    def _puntos(self, v):
        votos = [0.0] * self.numClasses
        for h in self._hojas(v):
            t = suma(h.datos[:-1])
            if t:
                for i, x in enumerate(h.datos[:-1]): votos[i] += x / t
        return votos


class RandomForestClassificationSummary(ResumenClases): ...
class RandomForestClassificationTrainingSummary(_Entrenando, RandomForestClassificationSummary): ...
class BinaryRandomForestClassificationSummary(ResumenDos, RandomForestClassificationSummary): ...
class BinaryRandomForestClassificationTrainingSummary(_Entrenando, BinaryRandomForestClassificationSummary): ...


@declara("classification.GBTClassifier")
class GBTClassifier(Aprende):
    """Árboles en cadena: cada uno intenta arreglar lo que fallan los anteriores. Solo para dos clases."""
    _vale = {"lossType": lambda v: v.lower() == "logistic", "impurity": lambda v: v.lower() == "variance"}
    def _entrena(self, df):
        cats = categorias(campo(df.schema, self.getFeaturesCol()))
        ps = [[(y * 2 - 1, w, v) for y, w, v in q] for q in self._filas(df, True, 2)]
        return GBTClassificationModel(*A.cadena(self, ps, cats, "logistic"))


@declara_modelo("classification.GBTClassificationModel", "classification.GBTClassifier")
class GBTClassificationModel(A.VariosArboles, _Vota):
    _por_arbol, numClasses = False, 2
    def __init__(self, raices, pesos, nv): self._raices, self._pesos, self.numFeatures = [A.marca(r, False) for r in raices], pesos, nv
    def _datos(self): return {"raices": [r.guarda() for r in self._raices], "pesos": self._pesos, "numFeatures": self.numFeatures}
    @classmethod
    def _de_datos(cls, d): return cls([A.Nodo.de(r) for r in d["raices"]], d["pesos"], d["numFeatures"])
    def _de_uno(self, r): return DecisionTreeRegressionModel(r, self.numFeatures)
    def __repr__(self): return f"GBTClassificationModel: uid = {self.uid}, numTrees={self.getNumTrees}, numClasses=2, numFeatures={self.numFeatures}"
    def _puntos(self, v): m = punto([h.dice for h in self._hojas(v)], self._pesos); return [-m, m]
    def _probable(self, r): p = 1.0 / (1.0 + A._e(-2.0 * r[0])); return [p, 1.0 - p]
    def evaluateEachIteration(self, dataset): return cada_vuelta(self, dataset, "logistic", lambda y: y * 2 - 1)


def cada_vuelta(m, df, perdida, pasa=lambda y: y):
    """Lo que falla la cadena con un árbol, con dos, con tres..."""
    from pyspark.ml._comun import instancias
    t, n = [0.0] * len(m._raices), 0.0
    for q in instancias(m, df, perdida == "logistic", 2):
        for y, w, v in q:
            lleva, n = 0.0, n + w
            for i, (h, p) in enumerate(zip(m._hojas(v), m._pesos)): lleva += h.dice * p; t[i] += A.PERDIDAS[perdida][0](lleva, pasa(y)) * w
    return [x / n for x in t]
