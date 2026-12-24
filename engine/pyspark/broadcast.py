"""Variables broadcast: una copia de solo lectura en cada maquina."""
from pyspark._viaje import Paquete
from pyspark.errors import PySparkRuntimeError, Py4JJavaError

_REGISTRO, _COPIAS = {}, {}          # la copia que comparten las tareas de una maquina, por numero


class Broadcast:
    def __init__(self, sc, value):
        self._paquete, self._destruida, self._id, self._sc = Paquete(value, "broadcast"), False, len(_REGISTRO), sc
        _REGISTRO[self._id] = self

    @property
    def value(self):
        if self._destruida and not hasattr(self, "_value"): raise FileNotFoundError(2, "No such file or directory")
        if not hasattr(self, "_value"): self._value = self._paquete.abrir()          # el driver tambien lee su propia copia
        return self._value

    def unpersist(self, blocking=False): _COPIAS.pop(self._id, None)

    def destroy(self, blocking=False): self._destruida = True; _COPIAS.pop(self._id, None)

    def _vale(self):
        if self._destruida:
            raise Py4JJavaError("", f"An error occurred while calling z:org.apache.spark.api.python.PythonRDD.collectAndServe.\n: org.apache.spark.SparkException: Task not serializable\nCaused by: org.apache.spark.SparkException: Attempted to use Broadcast({self._id}) after it was destroyed (destroy at NativeMethodAccessorImpl.java:0) ")

    def __reduce__(self): return _llegar, (self._id,)


class _EnMaquina(Broadcast):
    """La que ve una tarea."""
    def __init__(self, b): self._id, self._b = b._id, b

    @property
    def value(self):
        if self._id not in _COPIAS: _COPIAS[self._id] = self._b._paquete.abrir()
        return _COPIAS[self._id]

    def unpersist(self, blocking=False): raise PySparkRuntimeError("INVALID_BROADCAST_OPERATION", "Broadcast can only be unpersisted in driver.")
    def destroy(self, blocking=False): raise PySparkRuntimeError("INVALID_BROADCAST_OPERATION", "Broadcast can only be destroyed in driver.")


def _llegar(n):
    from pyspark.taskcontext import TaskContext
    b = _REGISTRO[n]
    if TaskContext._taskContext is None: return b
    b._vale()
    return _EnMaquina(b)
