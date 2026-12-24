"""Lo que viaja del driver a los executors: funciones, datos, variables broadcast y acumuladores.

En Spark real, cada tarea recibe una copia de la funcion y de las variables que usa. Aqui tambien: por eso una tarea
no puede cambiar una variable del driver, y por eso no se puede mandar un RDD, un DataFrame ni el SparkContext.
"""
import datetime
import dis
import functools
import io
import pickle
import sys
from decimal import Decimal
from types import BuiltinFunctionType, CellType, CodeType, FunctionType, ModuleType

from pyspark.errors import PySparkRuntimeError

_P = 2**61 - 1
_M = 2**64 - 1


# ---------------------------------------------------------------- Reparto por clave
def _siphash(b):
    """El hash de textos de Python (SipHash 1-3) con semilla 0, que es la que fija Spark en todas las maquinas."""
    v0, v1, v2, v3, n = 0x736f6d6570736575, 0x646f72616e646f6d, 0x6c7967656e657261, 0x7465646279746573, len(b)
    if not n: return 0

    def ronda(v0, v1, v2, v3):
        v0 = v0 + v1 & _M; v1 = (v1 << 13 | v1 >> 51) & _M ^ v0; v0 = (v0 << 32 | v0 >> 32) & _M
        v2 = v2 + v3 & _M; v3 = (v3 << 16 | v3 >> 48) & _M ^ v2
        v0 = v0 + v3 & _M; v3 = (v3 << 21 | v3 >> 43) & _M ^ v0
        v2 = v2 + v1 & _M; v1 = (v1 << 17 | v1 >> 47) & _M ^ v2; v2 = (v2 << 32 | v2 >> 32) & _M
        return v0, v1, v2, v3
    fin = n - n % 8
    for m in [int.from_bytes(b[i:i + 8], "little") for i in range(0, fin, 8)] + [(n & 255) << 56 | int.from_bytes(b[fin:], "little")]:
        v0, v1, v2, v3 = ronda(v0, v1, v2, v3 ^ m)
        v0 ^= m
    v2 ^= 0xff
    for _ in range(3): v0, v1, v2, v3 = ronda(v0, v1, v2, v3)
    h = v0 ^ v1 ^ v2 ^ v3
    h -= 2**64 if h >> 63 else 0
    return -2 if h == -1 else h


@functools.lru_cache(20000)
def _de_texto(s):
    alto = max(map(ord, s), default=0)
    return _siphash(s.encode("latin-1" if alto < 256 else "utf-16-le" if alto < 65536 else "utf-32-le", *([] if alto < 256 else ["surrogatepass"])))


def portable_hash(x):
    """El hash de Python en un ordenador de 64 bits. El del navegador es de 32: daria otro reparto."""
    if x is None: return 0
    if isinstance(x, tuple):
        h = 0x345678
        for i in x: h = (h ^ portable_hash(i)) * 1000003 & 2**63 - 1
        return h ^ len(x)
    if isinstance(x, str): return _de_texto(x)
    if isinstance(x, (int, float, Decimal)):
        if x != x: return 0
        if x in (float("inf"), float("-inf")): return 314159 if x > 0 else -314159
        n, d = x.as_integer_ratio()
        h = abs(n) * pow(d, -1, _P) % _P
        return -2 if (h := h if n >= 0 else -h) == -1 else h
    if isinstance(x, bytes): return _siphash(x)
    if type(x) in (datetime.date, datetime.datetime) and getattr(x, "tzinfo", None) is None: return _siphash(x.__reduce__()[1][0])
    return hash(x)


# ---------------------------------------------------------------- La maleta
@functools.lru_cache(2000)
def _globales(c):
    """Los nombres globales que usa una funcion, tambien en las que lleva dentro."""
    r = {i.argval for i in dis.get_instructions(c) if i.opname in ("LOAD_GLOBAL", "STORE_GLOBAL", "DELETE_GLOBAL", "LOAD_NAME")}
    return r.union(*(_globales(k) for k in c.co_consts if isinstance(k, CodeType)))


_VACIA = "«celda vacía»"


def _celda(c):
    try: return (c.cell_contents,)
    except ValueError: return _VACIA


def _de_modulo(f):
    """¿Se puede importar en otra maquina? Las funciones que escribe el alumno, no: viajan enteras."""
    o = sys.modules.get(f.__module__) if f.__module__ != "__main__" else None
    for n in f.__qualname__.split("."): o = getattr(o, n, None)
    return o is f


def _nueva(codigo, modulo, globales, nombre, celdas):
    if modulo is not None: globales = sys.modules[modulo].__dict__
    else: globales.setdefault("__builtins__", __builtins__); globales.setdefault("__name__", "__main__")
    return FunctionType(codigo, globales, nombre, None, tuple(CellType() for _ in range(celdas)))


def _llenar(f, estado):
    globales, celdas, defecto, kw, resto = estado
    if globales: f.__globals__.update(globales)
    for c, v in zip(f.__closure__ or (), celdas):
        if v != _VACIA: c.cell_contents = v[0]
    f.__defaults__, f.__kwdefaults__ = defecto, kw
    f.__dict__.update(resto)


_FIJOS = (ModuleType, CodeType, type)


class _Maleta(pickle.Pickler):
    def __init__(self, b):
        super().__init__(b, 5)
        self.fijos, self.donde, self.globs = [], {}, {}

    def persistent_id(self, o):
        """Lo que en la otra maquina es igual (modulos, clases y funciones de una biblioteca) no se copia."""
        if isinstance(o, _FIJOS) or isinstance(o, FunctionType) and _de_modulo(o) or isinstance(o, BuiltinFunctionType) and isinstance(o.__self__, (ModuleType, type(None))):
            if id(o) not in self.donde: self.donde[id(o)] = len(self.fijos); self.fijos.append(o)
            return self.donde[id(o)]
        if type(o).__name__ in ("SparkSession", "DataFrame", "SparkContext", "Lectura") and type(o).__module__.startswith("pyspark."): _solo_driver()
        return None

    def reducer_override(self, o):
        if not isinstance(o, FunctionType): return NotImplemented
        g, suyo = o.__globals__, sys.modules.get(o.__module__)
        mod = o.__module__ if o.__module__ != "__main__" and suyo is not None and suyo.__dict__ is g else None
        caja = None if mod else self.globs.setdefault(id(g), {})
        usa = None if mod else {n: g[n] for n in _globales(o.__code__) if n in g}
        return _nueva, (o.__code__, mod, caja, o.__name__, len(o.__closure__ or ())), (usa, [_celda(c) for c in o.__closure__ or ()], o.__defaults__, o.__kwdefaults__, o.__dict__), None, None, _llenar


def _solo_driver():
    raise PySparkRuntimeError("CONTEXT_ONLY_VALID_ON_DRIVER", "It appears that you are attempting to reference SparkContext from a broadcast variable, action, or transformation. SparkContext can only be used on the driver, "
                              "not in code that runs on workers. For more information, see SPARK-5063.")


class _Vuelta(pickle.Unpickler):
    def __init__(self, b, fijos): super().__init__(b); self.fijos = fijos
    def persistent_load(self, k): return self.fijos[k]


class Paquete:
    """Una copia guardada: cada vez que se abre sale una nueva, como en cada tarea de Spark."""
    def __init__(self, o, que="object", funciones=False):
        try:
            if funciones: raise TypeError
            self.b, self.fijos = pickle.dumps(o, 5), None          # los datos corrientes van por aqui, que es mas rapido
        except Exception:
            b = io.BytesIO(); m = _Maleta(b)
            try: m.dump(o)
            except pickle.PickleError: raise
            except Exception as e: raise pickle.PicklingError(f"Could not serialize {que}: {type(e).__name__}: {e}") from None
            self.b, self.fijos = b.getvalue(), m.fijos

    def abrir(self): return pickle.loads(self.b) if self.fijos is None else _Vuelta(io.BytesIO(self.b), self.fijos).load()
