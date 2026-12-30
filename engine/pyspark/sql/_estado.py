"""transformWithState: lo que recuerda un flujo lo decide una clase tuya.

Cada clave tiene sus cajones (un valor, una lista o un mapa) y sus temporizadores, que saltan cuando la marca de agua pasa por su hora.
"""
import abc
import datetime as dt

from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, PySparkRuntimeError, PySparkTypeError, PySparkValueError
from pyspark.sql import _expr as X, _fechas, _tiempo as T
from pyspark.sql.types import StringType, StructType, esquema_ddl

ROCKS = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
_MODULO = "pyspark.sql.streaming.stateful_processor"


class TimerValues:
    __module__ = _MODULO
    def __init__(self, currentProcessingTimeInMs=-1, currentWatermarkInMs=-1): self._p, self._m = currentProcessingTimeInMs, currentWatermarkInMs
    def getCurrentProcessingTimeInMs(self): return self._p
    def getCurrentWatermarkInMs(self): return self._m


class ExpiredTimerInfo:
    __module__ = _MODULO
    def __init__(self, expiryTimeInMs=-1): self._t = expiryTimeInMs
    def getExpiryTimeInMs(self): return self._t


def _tupla(v): return tuple(v)          # update(1) no vale: el estado es siempre una tupla


class _Cajon:
    """Lo que un estado guarda de cada clave. `datos`: {clave: valor}. `h`: el que sabe con qué clave se está trabajando."""
    __module__ = _MODULO
    def __init__(self, h, datos): self._h, self._d = h, datos
    def exists(self): return self._h.clave in self._d
    def clear(self):
        x = self._d.pop(self._h.clave, None)
        self._h.quitadas += len(x) if isinstance(x, dict) else 1


class ValueState(_Cajon):
    __module__ = _MODULO
    def get(self): return self._d.get(self._h.clave)
    def update(self, newValue): self._d[self._h.clave] = _tupla(newValue); self._h.puestas += 1


class ListState(_Cajon):
    __module__ = _MODULO
    def get(self): return iter(list(self._d.get(self._h.clave, ())))
    def put(self, newState): self._d[self._h.clave] = [_tupla(v) for v in newState]
    def appendValue(self, newState): self._d.setdefault(self._h.clave, []).append(_tupla(newState)); self._h.puestas += 1
    def appendList(self, newState):
        for v in newState: self.appendValue(v)


class MapState(_Cajon):
    __module__ = _MODULO
    def _mio(self): return self._d.get(self._h.clave, {})
    def getValue(self, key): return self._mio().get(_tupla(key))
    def containsKey(self, key): return _tupla(key) in self._mio()
    def updateValue(self, key, value): self._d.setdefault(self._h.clave, {})[_tupla(key)] = _tupla(value); self._h.puestas += 1
    def iterator(self): return iter(list(self._mio().items()))
    def keys(self): return iter(list(self._mio()))
    def values(self): return iter(list(self._mio().values()))
    def removeKey(self, key):
        self._mio().pop(_tupla(key), None); self._h.quitadas += 1
        if not self._mio(): self._d.pop(self._h.clave, None)


class StatefulProcessorHandle:
    """El acceso al estado y a los temporizadores: es lo que recibe init()."""
    __module__ = _MODULO

    def __init__(self, tiempo, todo, marca=0, prueba=False):
        """`todo`: lo guardado, {"estados": {nombre: {clave: valor}}, "relojes": {clave: [horas]}}."""
        self._tiempo, self._todo, self._marca, self._prueba, self._abierto = tiempo, todo, marca, prueba, False
        self.clave, self.puestas, self.quitadas = None, 0, 0

    def _cajon(self, clase, que, n, ttl):
        if self._abierto and not self._prueba:
            nombre = {"value": "value state", "list": "list state", "map": "map state"}[que]
            raise PySparkRuntimeError("", f"Error initializing {nombre}: [STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_HANDLE_STATE] Failed to perform stateful processor "
                                      f"operation=get_{que}_state with invalid handle state=INITIALIZED.", "42802")
        if ttl is not None: raise NoSimulado("Un estado que caduca solo (ttlDurationMs)")
        return clase(self, self._todo["estados"].setdefault(n, {}))

    def getValueState(self, stateName, schema, ttlDurationMs=None): return self._cajon(ValueState, "value", stateName, ttlDurationMs)
    def getListState(self, stateName, schema, ttlDurationMs=None): return self._cajon(ListState, "list", stateName, ttlDurationMs)
    def getMapState(self, stateName, userKeySchema, valueSchema, ttlDurationMs=None): return self._cajon(MapState, "map", stateName, ttlDurationMs)
    def deleteIfExists(self, stateName): self._todo["estados"].pop(stateName, None)

    def _relojes(self, que):
        if self._tiempo == "none":
            if self._prueba: raise PySparkValueError("UNSUPPORTED_OPERATION", "Timers with TimeMode.None is not supported.")
            raise PySparkRuntimeError("", f"Error {que.split('_')[0]} timer: [STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_TIME_MODE] Failed to perform stateful processor operation={que} with invalid timeMode=NoTime", "42802")
        return self._todo["relojes"].setdefault(self.clave, [])

    def registerTimer(self, expiryTimestampMs):
        r = self._relojes("register_timer")
        if self._prueba and expiryTimestampMs <= self._marca: raise IllegalArgumentException("", f"Cannot register timer with expiry {expiryTimestampMs} ms which is not later than the current watermark {self._marca} ms.")
        if expiryTimestampMs not in r: r.append(expiryTimestampMs)

    def deleteTimer(self, expiryTimestampMs):
        r = self._relojes("delete_timer")
        if expiryTimestampMs in r: r.remove(expiryTimestampMs)

    def listTimers(self): return iter(sorted(self._relojes("list_timers")))


class StatefulProcessor(abc.ABC):
    """La clase de la que hereda la tuya: init() prepara el estado y handleInputRows() recibe las filas nuevas de cada clave."""
    __module__ = _MODULO
    @abc.abstractmethod
    def init(self, handle): ...
    @abc.abstractmethod
    def handleInputRows(self, key, rows, timerValues): ...
    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo): return iter([])
    def close(self): ...
    def handleInitialState(self, key, initialState, timerValues): ...


def _nuevo(): return {"estados": {}, "relojes": {}}


def _vencen(h, llama, marca):
    """Los temporizadores cuya hora ya ha pasado, clave a clave."""
    for k, r in list(h._todo["relojes"].items()):
        for t in sorted(x for x in r if x <= marca):
            h.clave = k
            yield from llama(k, t)
            if t in r: r.remove(t)
        if not r: h._todo["relojes"].pop(k, None)


def con_estado_propio(self, statefulProcessor, outputStructType, outputMode, timeMode, initialState=None, eventTimeColumnName=""):
    """GroupedData.transformWithState"""
    from pyspark._viaje import Paquete
    from pyspark.sql import _flujos as Fl, _udf as U
    from pyspark.sql._nucleo import Column, DataFrame, _fila
    d = self._df
    if any(T.tramos([k]) for k in self._k): raise NoSimulado("transformWithState agrupando por una ventana")
    if initialState is not None or eventTimeColumnName: raise NoSimulado("transformWithState con un estado inicial o con eventTimeColumnName")
    esq = esquema_ddl(outputStructType) if isinstance(outputStructType, str) else outputStructType
    esq = StructType(list(esq.fields))
    if str(outputMode).lower() not in ("append", "update", "complete"):
        raise IllegalArgumentException("STREAMING_OUTPUT_MODE.INVALID", f"Invalid streaming output mode: {outputMode}. Accepted output modes are 'Append', 'Complete', 'Update'.", "42KDE")
    tiempo = str(timeMode).lower()
    if tiempo not in ("none", "processingtime", "eventtime"):
        raise IllegalArgumentException("STATEFUL_PROCESSOR_UNKNOWN_TIME_MODE", f"Unknown time mode {timeMode}. Accepted timeMode modes are 'none', 'processingTime', 'eventTime'", "42802")
    if tiempo == "processingtime": raise NoSimulado('transformWithState con timeMode="ProcessingTime"')
    kl = [k.ligar(d.schema) for k in d._meta(self._k)]
    nombres, maleta = d.columns, Paquete(statefulProcessor, funciones=True)
    horas = T.de_la_marca(d.schema)
    estado = Fl.Estado([(k.titulo(), type(k.t).__name__) for k in kl], [], "transformWithStateInPySparkExec", d)
    estado.otro_lote = lambda modo: tiempo == "eventtime" and bool(estado.con_marca)

    def entra(f):          # las horas llegan con su zona, y no como en collect()
        z = _fechas.zona(_fechas.MAQUINA)
        return _fila(nombres, f).__class__._de(nombres, [v.astimezone(z) if isinstance(v, dt.datetime) and v.tzinfo else _fechas.salir(v) for v in f])

    def sale(r):
        v = r.asDict()
        def uno(x, t):
            if x is None: return None
            if isinstance(x, dt.datetime): return _fechas.entrar(x)
            if isinstance(t, StringType) and not isinstance(x, str): raise U.ArrowTypeError(f"Expected bytes, got a '{type(x).__name__}' object")
            return U.con_arrow(x, t)
        return tuple(uno(v.get(c.name), c.dataType) for c in esq)

    estado.falla = lambda: None if str(d.sparkSession.conf.get("spark.sql.streaming.stateStore.providerClass", "")) == ROCKS else (
        "[UNSUPPORTED_FEATURE.STORE_BACKEND_NOT_SUPPORTED_FOR_TWS] The feature is not supported: Store backend org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider "
        "is not supported by TransformWithState operator. Please use RocksDBStateStoreProvider. SQLSTATE: 0A000")

    def fn():
        lote = Fl.Lote.actual
        filas, (tarde, marca) = [f for p in d._partes() for f in p], lote.marcas(estado) if lote else (0, 0)
        todo = lote.historia(estado, _nuevo) if lote else _nuevo()
        con_marca, n = tiempo == "eventtime" and lote is not None, len(filas)
        if con_marca and horas: filas = [f for f in filas if not Fl.vencida(f[horas[0]], tarde)]
        grupos = {}
        for f in filas: grupos.setdefault(tuple(X.igualar(k.ev(f)) for k in kl), []).append(f)

        def tarea():
            p, sal = maleta.abrir(), []
            h = StatefulProcessorHandle(tiempo, todo)
            p.init(h); h._abierto = True
            tv = TimerValues(int(Fl.ahora() * 1000), marca) if tiempo == "eventtime" else TimerValues()
            def clave(k): return tuple(_fechas.salir(v) for v in k)
            for k, fs in grupos.items():
                h.clave = k
                sal += [sale(r) for r in p.handleInputRows(clave(k), map(entra, fs), tv)]
            if con_marca: sal += [sale(r) for r in _vencen(h, lambda k, t: list(p.handleExpiredTimer(clave(k), timerValues=tv, expiredTimerInfo=ExpiredTimerInfo(t))), marca)]
            p.close()
            return sal, h
        sal, h = U.en_tarea(tarea)
        if lote:
            lote.guarda(estado, todo, True)
            total = sum(len(v) if isinstance(v, dict) else 1 for e in todo["estados"].values() for v in e.values())
            lote.cuenta(estado, total, h.puestas, h.quitadas, n - len(filas))
        return [sal]
    r = DataFrame(d.sparkSession, esq, fn, d._stages + 1, lambda: ["TransformWithStateInPySpark", *("+- " + x if i == 0 else "   " + x for i, x in enumerate(d._plan()))], d)
    r._pide, r._con_meta, r._mez, r._tam = lambda ids: d._podar(), False, True, float("inf")
    return Fl.marca(r, estado, Fl.No("Invalid streaming output mode: complete. This output mode is not supported for transformWithState in Append or Update mode on streaming DataFrames/DataSets.", "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION", vale=lambda modo, agregada: modo != "complete"))


class TwsTester:
    """Prueba un StatefulProcessor sin arrancar ningún flujo: se le dan filas y devuelve lo que saldría."""
    def __init__(self, processor, initialStateRow=None, initialStatePandas=None, timeMode="None", outputMode="Append", eventTimeExtractor=None):
        self.processor, self._tiempo, self._hora = processor, timeMode.lower(), eventTimeExtractor
        if initialStateRow is not None or initialStatePandas is not None or self._tiempo == "processingtime": raise NoSimulado("TwsTester con un estado inicial o con ProcessingTime")
        assert self._tiempo in ("none", "eventtime")
        if self._tiempo == "eventtime" and eventTimeExtractor is None: raise PySparkValueError("ARGUMENT_REQUIRED", "Argument `eventTimeExtractor` is required when timeMode is EventTime.")
        self.handle = StatefulProcessorHandle(self._tiempo, _nuevo(), prueba=True)
        processor.init(self.handle)

    def _tv(self): return TimerValues() if self._tiempo == "none" else TimerValues(0, self.handle._marca)

    def test(self, key, input):
        self.handle.clave = key
        if self._hora: input = [r for r in input if self._hora(r) > self.handle._marca]
        return list(self.processor.handleInputRows((key,), iter(input), self._tv()))

    def setWatermark(self, currentWatermarkMs):
        if self._tiempo != "eventtime": raise PySparkValueError("UNSUPPORTED_OPERATION", "setWatermark with TimeMode other than EventTime is not supported.")
        if currentWatermarkMs <= self.handle._marca: raise IllegalArgumentException("", f"Watermark must move forward. Current: {self.handle._marca} ms, provided: {currentWatermarkMs} ms.")
        self.handle._marca = currentWatermarkMs
        return list(_vencen(self.handle, lambda k, t: list(self.processor.handleExpiredTimer((k,), self._tv(), ExpiredTimerInfo(t))), currentWatermarkMs))

    def _de(self, n):
        assert n in self.handle._todo["estados"], f"State {n} has not been initialized."
        return self.handle._todo["estados"][n]
    def peekValueState(self, stateName, key): return self._de(stateName).get(key)
    def peekListState(self, stateName, key): return list(self._de(stateName).get(key, []))
    def peekMapState(self, stateName, key): return dict(self._de(stateName).get(key, {}))
    def updateValueState(self, stateName, key, value): self._de(stateName)[key] = value
    def updateListState(self, stateName, key, value): self._de(stateName)[key] = value
    def updateMapState(self, stateName, key, value): self._de(stateName)[key] = dict(value)
    def deleteState(self, stateName, key): self._de(stateName).pop(key, None)


TwsTester.__module__ = "pyspark.sql.streaming.tws_tester"
