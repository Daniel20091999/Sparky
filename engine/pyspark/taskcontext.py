class TaskContext:
    """Datos de la tarea en marcha. En el driver, get() devuelve None."""
    _taskContext = None

    @classmethod
    def get(cls): return cls._taskContext
    def partitionId(self): return self._parte
    def attemptNumber(self): return self._intento
    def stageId(self): return self._etapa
    def taskAttemptId(self): return self._numero
    def cpus(self): return 1
