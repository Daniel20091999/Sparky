"""Acumuladores: las tareas suman y solo el driver lee."""
from pyspark.errors import PySparkRuntimeError

_REGISTRO = {}          # los del driver
_de_la_tarea = None          # los de la tarea en marcha: {numero: acumulador}


def _llegar(aid, cero, param):
    """Un acumulador que llega a una tarea empieza de cero. Fuera de una tarea, es el del driver."""
    if _de_la_tarea is None: return _REGISTRO[aid]
    if aid not in _de_la_tarea:
        a = _de_la_tarea[aid] = Accumulator.__new__(Accumulator)
        a.aid, a.accum_param, a._value, a._deserialized = aid, param, cero, True
    return _de_la_tarea[aid]


def _prohibido(): raise PySparkRuntimeError("VALUE_NOT_ACCESSIBLE", "Value `Accumulator.value` cannot be accessed inside tasks.")


class Accumulator:
    def __init__(self, aid, value, accum_param):
        self.aid, self.accum_param, self._value, self._deserialized = aid, accum_param, value, False
        _REGISTRO[aid] = self

    def __reduce__(self): return _llegar, (self.aid, self.accum_param.zero(self._value), self.accum_param)

    @property
    def value(self): return _prohibido() if self._deserialized else self._value

    @value.setter
    def value(self, v):
        if self._deserialized: _prohibido()
        self._value = v

    def add(self, term): self._value = self.accum_param.addInPlace(self._value, term)
    def __iadd__(self, term): self.add(term); return self
    def __str__(self): return str(self._value)
    def __repr__(self): return f"Accumulator<id={self.aid}, value={self._value}>"


class AccumulatorParam:
    def zero(self, value): raise NotImplementedError
    def addInPlace(self, value1, value2): raise NotImplementedError


class AddingAccumulatorParam(AccumulatorParam):
    def __init__(self, zero_value): self.zero_value = zero_value
    def zero(self, value): return self.zero_value
    def addInPlace(self, value1, value2): value1 += value2; return value1
