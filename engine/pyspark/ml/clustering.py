"""Hacer grupos sin decirle a Spark cuáles son: que junte lo que se parece."""
import math

from pyspark.ml._azar import Java, Xor
from pyspark.ml._comun import (STRUCT, DeModelo, _peso_bien, _vector_bien, a_doble, columna, con, declara, declara_modelo, exige, leer, pide_libre, pide_numero, pide_vector, sin_simular, valida)
from pyspark.ml._optimos import largo, punto, suma
from pyspark.ml._predictores import Resumen
from pyspark.ml.base import Estimator, Model
from pyspark.ml.util import HasTrainingSummary, MLReadable, MLWritable
from pyspark.sql import _expr as X
from pyspark.sql.types import IntegerType

_NO = "BisectingKMeans BisectingKMeansModel BisectingKMeansSummary DistributedLDAModel GaussianMixture GaussianMixtureModel GaussianMixtureSummary LDA LDAModel LocalLDAModel PowerIterationClustering".split()
__all__ = ["KMeans", "KMeansModel", "KMeansSummary", "ClusteringSummary"]
__getattr__ = sin_simular("pyspark.ml.clustering", _NO)


def _euclidea(a, b):
    t = 0.0
    for x, y in zip(a, b): t += (x - y) * (x - y)
    return t


def _coseno(a, b):
    m, n = largo(a), largo(b)
    if not m or not n: raise AssertionError("assertion failed: Cosine distance is not defined for zero-length vectors.")
    return 1 - punto(a, b) / m / n


def _cerca(centros, v, mide):
    m, j = math.inf, 0
    for i, c in enumerate(centros):
        d = mide(c, v)
        if d < m: m, j = d, i
    return j, m


def _unos(ps, n, semilla):
    """takeSample: n filas al azar."""
    total, r = sum(map(len, ps)), Java(semilla)
    if not total: return []
    if n >= total: sal = [v for p in ps for v in p]
    else:
        g = -math.log(1e-4) / total
        parte, sal = min(1.0, max(1e-10, n / total + g + math.sqrt(g * g + 2 * g * n / total))), []
        while len(sal) < n:
            j, sal = Java(r.entero()), []
            for p in ps:
                x, faltan = Xor(j.largo()), None
                def salta(): return int(math.log(max(x.siguiente(), 5e-11)) / math.log1p(-parte))
                for v in p:
                    if parte >= 1.0: sal.append(v)
                    elif parte > 0.4:
                        if x.siguiente() <= parte: sal.append(v)
                    else:
                        if faltan is None: faltan = salta()
                        if faltan: faltan -= 1
                        else: faltan = salta(); sal.append(v)
    for i in range(len(sal) - 1, 0, -1): k = r.hasta(i + 1); sal[i], sal[k] = sal[k], sal[i]
    return sal[:n]


def _distintos(vs):
    sal = []
    for v in vs:
        if v not in sal: sal.append(v)
    return sal


def _en_casa(puntos, pesos, k):
    """k-means++ con los candidatos: el primero al azar y los demás, mejor cuanto más lejos."""
    r = Java(0)
    tope, i, lleva = r.decimal() * suma(pesos), 0, 0.0
    while i < len(puntos) and lleva < tope: lleva += pesos[i]; i += 1
    centros = [puntos[i - 1]]
    cuesta = [_euclidea(p, centros[0]) for p in puntos]
    while len(centros) < k:
        tope, j, lleva = r.decimal() * suma(a * b for a, b in zip(cuesta, pesos)), 0, 0.0
        while j < len(puntos) and lleva < tope: lleva += pesos[j] * cuesta[j]; j += 1
        centros.append(puntos[j - 1 if j else 0])
        cuesta = [min(_euclidea(p, centros[-1]), c) for p, c in zip(puntos, cuesta)]
    antes = [-1] * len(puntos)
    for _ in range(30):
        cual = [_cerca(centros, p, _euclidea)[0] for p in puntos]
        cuantos, sumas = [0.0] * k, [[0.0] * len(puntos[0]) for _ in range(k)]
        for p, w, c in zip(puntos, pesos, cual):
            cuantos[c] += w
            for i, x in enumerate(p): sumas[c][i] += w * x
        centros = [[x * (1.0 / n) for x in s] if n else puntos[r.hasta(len(puntos))] for n, s in zip(cuantos, sumas)]
        if cual == antes: break
        antes = cual
    return centros


@declara("clustering.KMeans")
class KMeans(Estimator, MLWritable, MLReadable):
    """k-medias: k centros, cada fila al que le pille más cerca, y los centros se mueven a la media de los suyos hasta que se paran."""
    _vale = {"distanceMeasure": lambda v: v in ("euclidean", "cosine"), "solver": lambda v: v in ("auto", "row", "block")}

    def _fit(self, df):
        valida(self)
        pide_vector(df.schema, self.getFeaturesCol()); pide_libre(df.schema, self.getPredictionCol())
        w = self._de("weightCol")
        if w: pide_numero(df.schema, w)
        ps = [[(_vector_bien(v).lista(), _peso_bien(p)) for v, p in q] for q in leer(df, [columna(df, self.getFeaturesCol()), a_doble(df, w) if w else X.Lit(1.0)])]
        k, cos = self.getK(), self.getDistanceMeasure() == "cosine"
        mide = _coseno if cos else _euclidea
        centros = self._empieza([[v for v, _ in q] for q in ps], k, mide)
        if cos: centros, ps = [_normal(c) for c in centros], [[(_normal(v), p) for v, p in q] for q in ps]
        vueltas, cuesta, quieto = 0, 0.0, False
        while vueltas < self.getMaxIter() and not quieto:
            n, sumas, cuesta = [0.0] * len(centros), [[0.0] * len(centros[0]) for _ in centros], 0.0
            for q in ps:
                cq, nq, sq = 0.0, [0.0] * len(centros), [[0.0] * len(centros[0]) for _ in centros]
                for v, p in q:
                    j, d = _cerca(centros, v, mide)
                    cq += d * p; nq[j] += p
                    for i, x in enumerate(v): sq[j][i] += p * x
                cuesta += cq
                for j, x in enumerate(nq):
                    if x: n[j] += x; sumas[j] = [a + b for a, b in zip(sumas[j], sq[j])]
            nuevos = [([x * (1.0 / t) for x in s]) if t else c for t, s, c in zip(n, sumas, centros)]
            if cos: nuevos = [_normal(c) for c in nuevos]
            quieto = all((mide(a, b) if cos else math.sqrt(mide(a, b))) <= self.getTol() for a, b in zip(centros, nuevos))
            centros = nuevos
            vueltas += 1
        m = KMeansModel(centros)._resetUid(self.uid)
        m = self._copyValues(m)
        m._resumen = lambda: KMeansSummary(m, df, vueltas, cuesta)
        return m

    def _empieza(self, ps, k, mide):
        """k-means||: unos cuantos candidatos repartidos por toda la tabla y, entre ellos, los k mejores."""
        s = Xor(self.getSeed()).entero()
        if self.getInitMode() == "random": return _distintos(_unos(ps, k, s))
        nuevos = _unos(ps, 1, s)
        exige(nuevos, "No samples available")
        centros, cuesta = list(nuevos), [[math.inf] * len(p) for p in ps]
        for paso in range(self.getInitSteps()):
            cuesta = [[min(_cerca(nuevos, v, mide)[1], c) for v, c in zip(p, q)] for p, q in zip(ps, cuesta)]
            total, nuevos = suma(suma(q) for q in cuesta), []
            for i, (p, q) in enumerate(zip(ps, cuesta)):
                r = Xor(s ^ paso << 16 ^ i)
                nuevos += [v for v, c in zip(p, q) if r.siguiente() < (2.0 * c * k / total if total else math.nan)]
            centros += nuevos
        centros = _distintos(centros)
        if len(centros) <= k: return centros
        pesos = [0.0] * len(centros)
        for p in ps:
            for v in p: pesos[_cerca(centros, v, mide)[0]] += 1
        return _en_casa(centros, pesos, k)


def _normal(v): n = largo(v); return [x / n for x in v] if n else v


@declara_modelo("clustering.KMeansModel", "clustering.KMeans")
class KMeansModel(Model, HasTrainingSummary, MLWritable, MLReadable):
    def __init__(self, centros): self._centros = centros
    def _datos(self): return {"centros": self._centros}
    @classmethod
    def _de_datos(cls, d): return cls(d["centros"])
    def clusterCenters(self): import numpy; return [numpy.array(c, dtype=float) for c in self._centros]
    @property
    def numFeatures(self): return len(self._centros[0])
    def __repr__(self): return f"KMeansModel: uid={self.uid}, k={len(self._centros)}, distanceMeasure={self.getDistanceMeasure()}, numFeatures={self.numFeatures}"
    def predict(self, value): return _cerca(self._centros, value.lista(), _coseno if self.getDistanceMeasure() == "cosine" else _euclidea)[0]

    def _transform(self, df):
        n = self.getPredictionCol()
        pide_vector(df.schema, self.getFeaturesCol()); pide_libre(df.schema, n)
        return con(df, n, DeModelo("KMeansModel$$Lambda", [columna(df, self.getFeaturesCol())], IntegerType(), self.predict, nulo=False, firma=f"({STRUCT}) => int"), {"ml_attr": {"num_vals": len(self._centros), "type": "nominal"}})


class ClusteringSummary(Resumen):
    """Los grupos que han salido y cuántas filas tiene cada uno."""
    @property
    def k(self): return self._modelo.getK()
    @property
    def cluster(self): return self.predictions.select(self.predictionCol)
    @property
    def clusterSizes(self):
        n = [0] * self.k
        for f in self.cluster.collect(): n[f[0]] += 1
        return n
    @property
    def numIter(self): return self._historia


class KMeansSummary(ClusteringSummary):
    def __init__(self, modelo, df, vueltas, cuesta): super().__init__(modelo, df, vueltas); self.trainingCost = cuesta
