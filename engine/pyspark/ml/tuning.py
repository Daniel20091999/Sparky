"""Probar varias combinaciones de ajustes y quedarse con la mejor."""
import itertools
import json
import math
import os

from pyspark.ml._comun import declara, declara_modelo
from pyspark.ml.base import Estimator, Model
from pyspark.ml.param import Param
from pyspark.ml.util import MLReadable, MLWritable, _apto, _fichas, _lee, _texto, _vuelve
from pyspark.sql import functions as F

__all__ = ["ParamGridBuilder", "CrossValidator", "CrossValidatorModel", "TrainValidationSplit", "TrainValidationSplitModel"]


class ParamGridBuilder:
    """Hace la lista de combinaciones: cada valor de un ajuste con cada valor de los demás."""
    def __init__(self): self._param_grid = {}

    def addGrid(self, param, values):
        if not isinstance(param, Param): raise TypeError("param must be an instance of Param")
        self._param_grid[param] = values
        return self

    def baseOn(self, *args):
        for p, v in args[0].items() if isinstance(args[0], dict) else args: self.addGrid(p, [v])
        return self

    def build(self): return [{p: p.typeConverter(v) for p, v in zip(self._param_grid, c)} for c in itertools.product(*self._param_grid.values())]


def _nota(est, eva, a, b, mapas, guarda):
    """Entrena con a y pone nota con b, una vez por combinación."""
    a, b = a.cache(), b.cache()
    try:
        notas, modelos = [], []
        for i, m in est.fitMultiple(a, mapas):
            notas.append(eva.evaluate(m.transform(b, mapas[i])))
            modelos.append(m if guarda else None)
        return notas, modelos
    finally: a.unpersist(); b.unpersist()


def _mejor(eva, notas):
    if any(x != x for x in notas): return next(i for i, x in enumerate(notas) if x != x)
    return notas.index((max if eva.isLargerBetter() else min)(notas))


class _Prueba:
    _vale = {"numFolds": lambda v: v >= 2, "trainRatio": lambda v: 0 <= v <= 1}

    def copy(self, extra=None):
        n = super().copy(extra)
        for p in ("estimator", "evaluator"):
            if self.isSet(p): n._set(**{p: self._de(p).copy(extra or {})})
        return n

    def _guarda(self, path):
        """Como Spark: la ficha con las notas, y dentro el estimador, el evaluador y el mejor modelo."""
        mapas = [[{"parent": p.parent, "name": p.name, "value": json.dumps(_apto(v)), "isJson": True} for p, v in m.items()] for m in self._de("estimatorParamMaps")]
        mapa = {p.name: _apto(v) for p, v in self._paramMap.items() if p.name not in ("estimator", "evaluator", "estimatorParamMaps")}
        _texto(os.path.join(path, "metadata"), _fichas(self, self._notas_de(), {**mapa, "estimatorParamMaps": mapas}))
        self._de("evaluator").save(os.path.join(path, "evaluator"))
        self._de("estimator").save(os.path.join(path, "estimator"))
        if hasattr(self, "bestModel"): self.bestModel.save(os.path.join(path, "bestModel"))

    def _notas_de(self): return {}

    @classmethod
    def _abre(cls, f, path):
        est, eva = _lee(os.path.join(path, "estimator")), _lee(os.path.join(path, "evaluator"))
        piezas = {x.uid: x for x in [est, *(est.getStages() if hasattr(est, "getStages") else [])]}
        o = cls._de_ficha(f, path)._resetUid(f["uid"])
        m = f["paramMap"]
        mapas = [{piezas[p["parent"]].getParam(p["name"]): _vuelve(json.loads(p["value"])) for p in c} for c in m["estimatorParamMaps"]]
        return o._set(estimator=est, evaluator=eva, estimatorParamMaps=mapas, **{k: _vuelve(v) for k, v in {**f["defaultParamMap"], **m}.items() if o.hasParam(k) and k != "estimatorParamMaps"})
    @classmethod
    def _de_ficha(cls, f, path): return cls()


@declara("tuning.CrossValidator")
class CrossValidator(_Prueba, Estimator, MLWritable, MLReadable):
    """Validación cruzada: parte los datos en trozos y cada uno hace de examen una vez."""
    def _fit(self, dataset):
        est, mapas, eva, n = self.getOrDefault("estimator"), self.getOrDefault("estimatorParamMaps"), self.getOrDefault("evaluator"), self.getNumFolds()
        todas, subs = [], []
        for a, b in self._kFold(dataset):
            notas, modelos = _nota(est, eva, a, b, mapas, self.getCollectSubModels())
            todas.append(notas); subs.append(modelos)
        medias = [sum(t[i] for t in todas) / n for i in range(len(mapas))]
        desvios = [math.sqrt(sum((t[i] - m) ** 2 for t in todas) / n) for i, m in enumerate(medias)]
        return self._copyValues(CrossValidatorModel(est.fit(dataset, mapas[_mejor(eva, medias)]), medias, subs if self.getCollectSubModels() else None, desvios))

    def _kFold(self, dataset):
        n, c = self.getNumFolds(), self.getFoldCol()
        if not c:
            r, h = self.uid + "_rand", 1.0 / n
            df = dataset.select("*", F.rand(self.getSeed()).alias(r))
            cada = [(df[r] >= i * h) & (df[r] < (i + 1) * h) for i in range(n)]
            return [(df.filter(~x), df.filter(x)) for x in cada]
        bien = dataset.withColumn(c, F.when((F.lit(0) <= F.col(c)) & (F.col(c) < F.lit(n)), F.col(c)).otherwise(F.raise_error(F.printf(F.lit(f"Fold number must be in range [0, {n}), but got %s"), F.col(c)))))
        sal = []
        for i in range(n):
            a, b = bien.filter(F.col(c) != F.lit(i)), bien.filter(F.col(c) == F.lit(i))
            if a.isEmpty(): raise ValueError("The training data at fold %s is empty." % i)
            if b.isEmpty(): raise ValueError("The validation data at fold %s is empty." % i)
            sal.append((a, b))
        return sal


class _Elegido(_Prueba):
    def _transform(self, dataset): return self.bestModel.transform(dataset)


@declara_modelo("tuning.CrossValidatorModel", "tuning.CrossValidator")
class CrossValidatorModel(_Elegido, Model, MLWritable, MLReadable):
    def __init__(self, bestModel, avgMetrics=None, subModels=None, stdMetrics=None): self.bestModel, self.avgMetrics, self.subModels, self.stdMetrics = bestModel, avgMetrics or [], subModels, stdMetrics or []
    def _notas_de(self): return {"avgMetrics": self.avgMetrics, "stdMetrics": self.stdMetrics, "persistSubModels": False}
    @classmethod
    def _de_ficha(cls, f, path): return cls(_lee(os.path.join(path, "bestModel")), f["avgMetrics"], None, f["stdMetrics"])


@declara("tuning.TrainValidationSplit")
class TrainValidationSplit(_Prueba, Estimator, MLWritable, MLReadable):
    """Lo mismo con una sola partición: más rápido y menos fiable."""
    def _fit(self, dataset):
        est, mapas, eva = self.getOrDefault("estimator"), self.getOrDefault("estimatorParamMaps"), self.getOrDefault("evaluator")
        r = self.uid + "_rand"
        df = dataset.select("*", F.rand(self.getSeed()).alias(r))
        x = df[r] >= self.getTrainRatio()
        notas, modelos = _nota(est, eva, df.filter(~x), df.filter(x), mapas, self.getCollectSubModels())
        return self._copyValues(TrainValidationSplitModel(est.fit(dataset, mapas[_mejor(eva, notas)]), notas, modelos if self.getCollectSubModels() else None))


@declara_modelo("tuning.TrainValidationSplitModel", "tuning.TrainValidationSplit")
class TrainValidationSplitModel(_Elegido, Model, MLWritable, MLReadable):
    def __init__(self, bestModel, validationMetrics=None, subModels=None): self.bestModel, self.validationMetrics, self.subModels = bestModel, validationMetrics or [], subModels
    def _notas_de(self): return {"validationMetrics": self.validationMetrics, "persistSubModels": False}
    @classmethod
    def _de_ficha(cls, f, path): return cls(_lee(os.path.join(path, "bestModel")), f["validationMetrics"])
