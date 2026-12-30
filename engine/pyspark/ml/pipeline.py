"""La tubería: varios pasos en fila que se entrenan y se aplican juntos."""
from pyspark.ml._comun import declara
from pyspark.ml.base import Estimator, Model, Transformer
from pyspark.ml.util import MLReadable, MLWritable, _etapas, _guarda_etapas


@declara("Pipeline")
class Pipeline(Estimator, MLWritable, MLReadable):
    def _fit(self, dataset):
        etapas = self.getStages()
        for e in etapas:
            if not isinstance(e, (Estimator, Transformer)): raise TypeError("Cannot recognize a pipeline stage of type %s." % type(e))
        ultimo = max((i for i, e in enumerate(etapas) if isinstance(e, Estimator)), default=-1)
        sal = []
        for i, e in enumerate(etapas):          # a partir del último que aprende, no hace falta transformar nada
            sal.append(e.fit(dataset) if isinstance(e, Estimator) else e)
            if i < ultimo: dataset = sal[-1].transform(dataset)
        return PipelineModel(sal)

    def copy(self, extra=None):
        that = super().copy(extra)
        return that._set(stages=[e.copy(extra) for e in that.getStages()])

    def _guarda(self, path): _guarda_etapas(self, self.getStages(), path)
    @classmethod
    def _abre(cls, f, path): return cls(stages=_etapas(f, path))._resetUid(f["uid"])


class PipelineModel(Model, MLWritable, MLReadable):
    def __init__(self, stages):
        super().__init__()
        self.stages = stages

    def _transform(self, dataset):
        for e in self.stages: dataset = e.transform(dataset)
        return dataset

    def copy(self, extra=None): return PipelineModel([e.copy(extra) for e in self.stages])
    def _guarda(self, path): _guarda_etapas(self, self.stages, path)
    @classmethod
    def _abre(cls, f, path): return cls(_etapas(f, path))._resetUid(f["uid"])
