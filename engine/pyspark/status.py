"""statusTracker(): los trabajos que se han lanzado, sus etapas y cuantas tareas ha hecho cada una."""
from collections import namedtuple

from pyspark.errors import NoSimulado

SparkJobInfo = namedtuple("SparkJobInfo", "jobId stageIds status")
SparkStageInfo = namedtuple("SparkStageInfo", "stageId currentAttemptId name numTasks numActiveTasks numCompletedTasks numFailedTasks")


class StatusTracker:
    """Solo conoce los trabajos de los RDD. Los de un DataFrame los decide Spark sobre la marcha, y aqui no se imitan."""
    def __init__(self, sc): self._sc = sc

    def getJobIdsForGroup(self, jobGroup=None):
        suyos = [(k, t) for k, t in enumerate(self._sc._trabajos) if t["grupo"] == jobGroup]
        if any("tabla" in t for _, t in suyos): raise NoSimulado("Ver con statusTracker() los trabajos de un DataFrame")
        return [k for k, _ in suyos][::-1]

    def getActiveStageIds(self): return []
    def getActiveJobsIds(self): return []

    def getJobInfo(self, jobId):
        t = self._sc._trabajos[jobId] if 0 <= jobId < len(self._sc._trabajos) else None
        if t and "tabla" in t: raise NoSimulado("Ver con statusTracker() los trabajos de un DataFrame")
        return t and SparkJobInfo(jobId, [e["id"] for e in t["etapas"]], t["estado"])

    def getStageInfo(self, stageId):
        e = next((e for t in self._sc._trabajos for e in t.get("etapas", ()) if e["id"] == stageId), None)
        return e and SparkStageInfo(stageId, 0, e["nombre"], e["tareas"], 0, e["hechas"], e["fallos"])
