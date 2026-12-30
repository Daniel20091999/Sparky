"""Modelos que predicen un número: un importe, unos días, un tipo de interés."""
import math

from pyspark.ml._comun import declara, declara_modelo, exige, medidas, sin_simular
from pyspark.ml._optimos import cola_t, cuadrados, de_una_vez, punto
from pyspark.ml._predictores import Aprende, Predice, Resumen, ResumenNumeros, _Entrenando, con_dobles
from pyspark.ml.linalg import SparseVector, comprimido
from pyspark.ml.util import HasTrainingSummary
from pyspark.errors import NoSimulado
from pyspark.sql import functions as F

_NO = "AFTSurvivalRegression AFTSurvivalRegressionModel FMRegressor FMRegressionModel GeneralizedLinearRegression GeneralizedLinearRegressionModel GeneralizedLinearRegressionSummary GeneralizedLinearRegressionTrainingSummary IsotonicRegression IsotonicRegressionModel".split()
__all__ = ["LinearRegression", "LinearRegressionModel", "LinearRegressionSummary", "LinearRegressionTrainingSummary", "DecisionTreeRegressor", "DecisionTreeRegressionModel", "RandomForestRegressor",
           "RandomForestRegressionModel", "GBTRegressor", "GBTRegressionModel"]
__getattr__ = sin_simular("pyspark.ml.regression", _NO)


@declara("regression.LinearRegression")
class LinearRegression(Aprende):
    """Regresión lineal: a cada variable le pone un peso, los suma y añade un número fijo."""
    _vale = {"solver": lambda v: v in ("auto", "normal", "l-bfgs")}

    def _entrena(self, df):
        if self.getLoss() == "huber": raise NoSimulado('LinearRegression(loss="huber")')
        ps = self._filas(df, False)
        reg, ela, est, corte, vueltas, tol = self.getRegParam(), self.getElasticNetParam(), self.getStandardization(), self.getFitIntercept(), self.getMaxIter(), self.getTol()
        if not any(ps): raise AssertionError("assertion failed: Training dataset is empty.")
        if self.getSolver() != "l-bfgs":
            exige(vueltas > 0, f"maxIter must be a positive integer: {vueltas}")
            c, b, diag, historia = de_una_vez(ps, corte, reg, ela, est, vueltas, tol)
            m = LinearRegressionModel(comprimido(c), b)
        else:
            xs, ys = medidas([[(v, w) for _, w, v in q] for q in ps]), medidas([[([y], w) for y, w, _ in q] for q in ps])
            ym, yd, diag = ys.media()[0], ys.desviacion()[0], [0.0]
            if not yd and (corte or not ym): m, historia = LinearRegressionModel(SparseVector(xs.n, [], []), ym), [0.0]
            else:
                exige(yd or not reg, "The standard deviation of the label is zero. Model cannot be regularized.")
                c, b, historia = cuadrados(ps, xs.media(), xs.desviacion(), ym, yd or abs(ym), reg, ela, est, corte, vueltas, tol)
                m = LinearRegressionModel(comprimido(c), b)
        tabla = con_dobles(self, df)
        m._resumen = lambda: LinearRegressionTrainingSummary(m, tabla, historia, diag)
        return m


@declara_modelo("regression.LinearRegressionModel", "regression.LinearRegression")
class LinearRegressionModel(Predice, HasTrainingSummary):
    def __init__(self, coefficients, intercept, scale=1.0): self.coefficients, self.intercept, self.scale = coefficients, float(intercept), scale
    def _datos(self): return {"intercept": self.intercept, "coefficients": self.coefficients.lista()}
    @classmethod
    def _de_datos(cls, d): return cls(comprimido(d["coefficients"]), d["intercept"])
    @property
    def numFeatures(self): return len(self.coefficients)
    def __repr__(self): return f"LinearRegressionModel: uid={self.uid}, numFeatures={self.numFeatures}"
    def _uno(self, v): self._mide(v); return punto(v.lista(), self.coefficients.lista()) + self.intercept
    def evaluate(self, dataset): return LinearRegressionSummary(self, dataset)


class LinearRegressionSummary(ResumenNumeros):
    """Las notas de una regresión lineal."""
    def __init__(self, modelo, df, historia=None, diag=(0.0,)): Resumen.__init__(self, modelo, df, historia); self._diag = diag
    @property
    def explainedVariance(self): return self._n.var
    @property
    def meanAbsoluteError(self): return self._n.mae
    @property
    def meanSquaredError(self): return self._n.mse
    @property
    def rootMeanSquaredError(self): return self._n.rmse
    @property
    def r2(self): return self._n.r2
    @property
    def r2adj(self):
        n, k = self.numInstances, int(self._modelo.getFitIntercept())
        return 1 - (1 - self.r2) * (n - k) / d if (d := n - self._modelo.numFeatures - k) else -math.inf
    @property
    def residuals(self): d = self.predictions; return d.select((F.col(self.labelCol).cast("double") - F.col(self.predictionCol)).alias("residuals"))
    @property
    def numInstances(self): return self._n.count
    @property
    def degreesOfFreedom(self): return self.numInstances - self._modelo.numFeatures - int(self._modelo.getFitIntercept())
    @property
    def devianceResiduals(self):
        r = [(y - p) * math.sqrt(w) for p, y, w in self._lee(self.predictionCol, self.labelCol)]
        return [min(r), max(r)]

    def _exacta(self, que):
        if len(self._diag) == 1 and not self._diag[0]:
            from pyspark.errors import Py4JJavaError
            raise Py4JJavaError("", f"An error occurred while calling o99.{que[0]}.\n: java.lang.UnsupportedOperationException: No {que[1]} available for this LinearRegressionModel")
    @property
    def coefficientStandardErrors(self):
        self._exacta(("coefficientStandardErrors", "Std. Error of coefficients"))
        s = self._n._err / self.degreesOfFreedom
        return [math.sqrt(d * s) for d in self._diag]
    @property
    def tValues(self):
        self._exacta(("tValues", "t-statistic"))
        m = self._modelo
        return [a / b if b else math.copysign(math.inf, a) for a, b in zip(m.coefficients.lista() + [m.intercept] * m.getFitIntercept(), self.coefficientStandardErrors)]
    @property
    def pValues(self):
        self._exacta(("pValues", "p-value"))
        return [cola_t(abs(t), self.degreesOfFreedom) for t in self.tValues]


class LinearRegressionTrainingSummary(_Entrenando, LinearRegressionSummary): ...


# ---------------------------------------------------------------- Árboles
from pyspark.ml import _arboles as A                                     # noqa: E402
from pyspark.ml._comun import DeModelo, campo, categorias, columna, con, pide_libre  # noqa: E402
from pyspark.ml._optimos import suma                                     # noqa: E402
from pyspark.ml._predictores import DOBLE                                # noqa: E402

_VARIANZA = {"impurity": lambda v: v.lower() == "variance", "lossType": lambda v: v.lower() in ("squared", "absolute")}


class _Planta(Aprende):
    _vale = _VARIANZA
    def _prepara(self, df): return self._filas(df, False), categorias(campo(df.schema, self.getFeaturesCol()))


class _Calcula(Predice):
    def _transform(self, df): return A.con_hoja(self, df, super()._transform(df))


@declara("regression.DecisionTreeRegressor")
class DecisionTreeRegressor(_Planta):
    """Un árbol de preguntas que acaba en un número: la media de las filas de esa hoja."""
    def _entrena(self, df):
        ps, cats = self._prepara(df)
        (r,), nv = A.bosque(self, ps, cats, 0)
        return DecisionTreeRegressionModel(r, nv)


@declara_modelo("regression.DecisionTreeRegressionModel", "regression.DecisionTreeRegressor")
class DecisionTreeRegressionModel(A.UnArbol, _Calcula):
    def __init__(self, raiz, nv): self._raiz, self.numFeatures = A.marca(raiz, False), nv
    def _datos(self): return {"raiz": self._raiz.guarda(), "numFeatures": self.numFeatures}
    @classmethod
    def _de_datos(cls, d): return cls(A.Nodo.de(d["raiz"]), d["numFeatures"])
    def __repr__(self): return f"DecisionTreeRegressionModel: uid={self.uid}, depth={self.depth}, numNodes={self.numNodes}, numFeatures={self.numFeatures}"
    def _uno(self, v): return self._hoja(v).dice

    def _transform(self, df):
        r, n = super()._transform(df), self._de("varianceCol")
        if not n: return r
        pide_libre(df.schema, n)
        def fn(v): s = self._hoja(v).datos; return (s[2] - s[1] * s[1] / s[0]) / s[0] if s[0] else 0.0
        return con(r, n, DeModelo("Varianza$$Lambda", [columna(r, self.getFeaturesCol())], DOBLE, fn, nulo=False))


class _Bosque(A.VariosArboles, _Calcula):
    def _monta(self, raices, pesos, nv): self._raices, self._pesos, self.numFeatures = [A.marca(r, False) for r in raices], pesos, nv
    def _datos(self): return {"raices": [r.guarda() for r in self._raices], "pesos": self._pesos, "numFeatures": self.numFeatures}
    @classmethod
    def _de_datos(cls, d): return cls([A.Nodo.de(r) for r in d["raices"]], d["pesos"], d["numFeatures"])
    def _de_uno(self, r): return DecisionTreeRegressionModel(r, self.numFeatures)
    def __repr__(self): return f"{type(self).__name__}: uid={self.uid}, numTrees={self.getNumTrees}, numFeatures={self.numFeatures}"


@declara("regression.RandomForestRegressor")
class RandomForestRegressor(_Planta):
    """Muchos árboles que dan un número cada uno, y se hace la media."""
    def _entrena(self, df):
        ps, cats = self._prepara(df)
        rs, nv = A.bosque(self, ps, cats, 0, self.getNumTrees(), self.getFeatureSubsetStrategy(), self.getSubsamplingRate(), self.getBootstrap())
        return RandomForestRegressionModel(rs, [1.0] * len(rs), nv)


@declara_modelo("regression.RandomForestRegressionModel", "regression.RandomForestRegressor")
class RandomForestRegressionModel(_Bosque):
    _por_arbol = True
    def __init__(self, raices, pesos, nv): self._monta(raices, pesos, nv)
    def _uno(self, v): return suma(h.dice for h in self._hojas(v)) / len(self._raices)


@declara("regression.GBTRegressor")
class GBTRegressor(_Planta):
    """Árboles en cadena para predecir un número."""
    def _entrena(self, df):
        ps, cats = self._prepara(df)
        return GBTRegressionModel(*A.cadena(self, ps, cats, self.getLossType().lower()))


@declara_modelo("regression.GBTRegressionModel", "regression.GBTRegressor")
class GBTRegressionModel(_Bosque):
    _por_arbol = False
    def __init__(self, raices, pesos, nv): self._monta(raices, pesos, nv)
    def _uno(self, v): return punto([h.dice for h in self._hojas(v)], self._pesos)

    def evaluateEachIteration(self, dataset, loss):
        from pyspark.ml.classification import cada_vuelta
        return cada_vuelta(self, dataset, loss.lower())
