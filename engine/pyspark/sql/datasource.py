"""Fuentes de datos propias, escritas en Python: spark.dataSource.register(Clase) y luego spark.read.format("nombre")."""
import contextlib
import io
import re
import traceback
from abc import ABC, abstractmethod
from collections import UserDict
from dataclasses import dataclass
from typing import Any, Tuple

from pyspark._viaje import Paquete
from pyspark.errors import AnalysisException, NoSimulado, Py4JJavaError, PySparkAssertionError, PySparkRuntimeError

__all__ = ["DataSource", "DataSourceReader", "DataSourceStreamReader", "DataSourceWriter", "DataSourceArrowWriter", "DataSourceStreamWriter", "DataSourceStreamArrowWriter", "SimpleDataSourceStreamReader",
           "DataSourceRegistration", "InputPartition", "WriterCommitMessage", "Filter", "EqualTo", "EqualNullSafe", "GreaterThan", "GreaterThanOrEqual", "LessThan", "LessThanOrEqual", "In", "IsNull", "IsNotNull",
           "Not", "StringStartsWith", "StringEndsWith", "StringContains"]


def _sin_hacer(que):
    from pyspark.sql._pandas import PySparkNotImplementedError
    raise PySparkNotImplementedError("NOT_IMPLEMENTED", f"{que} is not implemented.")


class DataSource(ABC):
    def __init__(self, options): self.options = options
    @classmethod
    def name(cls): return cls.__name__
    def schema(self): _sin_hacer("schema")
    def reader(self, schema): _sin_hacer("reader")
    def writer(self, schema, overwrite): _sin_hacer("writer")
    def streamWriter(self, schema, overwrite): _sin_hacer("streamWriter")
    def simpleStreamReader(self, schema): _sin_hacer("simpleStreamReader")
    def streamReader(self, schema): _sin_hacer("streamReader")


# ---------------------------------------------------------------- Los filtros que Spark ofrece a la fuente
@dataclass(frozen=True)
class Filter(ABC):
    """Un filtro de los que Spark ofrece a la fuente."""


@dataclass(frozen=True)
class _ConValor(Filter):
    attribute: Tuple[str, ...]
    value: Any


@dataclass(frozen=True)
class _DeColumna(Filter):
    attribute: Tuple[str, ...]


class EqualTo(_ConValor): pass
class EqualNullSafe(_ConValor): pass
class GreaterThan(_ConValor): pass
class GreaterThanOrEqual(_ConValor): pass
class LessThan(_ConValor): pass
class LessThanOrEqual(_ConValor): pass
class In(_ConValor): pass
class IsNull(_DeColumna): pass
class IsNotNull(_DeColumna): pass
class StringStartsWith(_ConValor): pass
class StringEndsWith(_ConValor): pass
class StringContains(_ConValor): pass


@dataclass(frozen=True)
class Not(Filter):
    child: Filter


# ---------------------------------------------------------------- Lo que escribe quien hace la fuente
class InputPartition:
    def __init__(self, value): self.value = value
    def __repr__(self): return f"{type(self).__name__}({', '.join(f'{k}={v!r}' for k, v in self.__dict__.items())})"


class DataSourceReader(ABC):
    def pushFilters(self, filters): return filters
    def partitions(self): return [InputPartition(None)]
    @abstractmethod
    def read(self, partition): ...


class WriterCommitMessage: ...


class DataSourceWriter(ABC):
    @abstractmethod
    def write(self, iterator): ...
    def commit(self, messages): ...
    def abort(self, messages): ...


class DataSourceArrowWriter(DataSourceWriter): ...
class DataSourceStreamReader(ABC): ...
class SimpleDataSourceStreamReader(ABC): ...
class DataSourceStreamWriter(ABC): ...
class DataSourceStreamArrowWriter(DataSourceStreamWriter): ...


class CaseInsensitiveDict(UserDict):
    """Las opciones: da igual escribirlas en mayusculas o en minusculas."""
    def __setitem__(self, k, v): super().__setitem__(k.lower(), v)
    def __getitem__(self, k): return super().__getitem__(k.lower())
    def __delitem__(self, k): super().__delitem__(k.lower())
    def __contains__(self, k): return isinstance(k, str) and super().__contains__(k.lower())
    def copy(self): return type(self)(self)


_DE_SPARK = ("csv", "json", "parquet", "orc", "text", "jdbc", "avro", "xml", "binaryfile", "kafka", "rate", "socket", "console", "memory", "noop")


class DataSourceRegistration:
    def __init__(self, sparkSession): self.sparkSession = sparkSession
    def register(self, dataSource):
        n = dataSource.name()
        if n.lower() in _DE_SPARK: raise AnalysisException("DATA_SOURCE_ALREADY_EXISTS", f"Data source '{n}' already exists. Please choose a different name for the new data source.", "42710")
        self.sparkSession._alm.fuentes = {**getattr(self.sparkSession._alm, "fuentes", {}), n.lower(): dataSource}


def de(sesion, nombre): return getattr(sesion._alm, "fuentes", {}).get(nombre.lower())


# ---------------------------------------------------------------- Ayudas
def _hace(que, f):
    """f() en un proceso de Python aparte: lo que imprime no se ve y, si falla, Spark lo cuenta a su manera."""
    from pyspark.errors import NoSimulado as _N
    try:
        with contextlib.redirect_stdout(io.StringIO()): return f()
    except _N: raise
    except Exception as e:
        ls = traceback.format_exception(type(e), e, e.__traceback__)
        ls = [l for l in ls if "datasource.py" not in l.split("\n")[0]]
        raise AnalysisException("PYTHON_DATA_SOURCE_ERROR", f"Failed to {que}: {''.join(ls)}", "38000") from None


def _no_es(que, v): raise PySparkRuntimeError("DATA_SOURCE_TYPE_MISMATCH", f"Expected {que}, but got '{type(v).__name__}'.")


def _crea(sesion, clase, opc):
    d = clase(options=CaseInsensitiveDict(opc))
    if not isinstance(d, DataSource): raise PySparkAssertionError("DATA_SOURCE_TYPE_MISMATCH", f"Expected an instance of DataSource, but got '{type(d).__name__}'.")
    return d


def _llega(v, t):
    """Un valor de los que da la fuente, llevado al tipo del esquema. Un texto no se convierte en numero."""
    from pyspark.sql._udf import ArrowInvalid, con_arrow, en_arrow
    from pyspark.sql.types import ENTEROS, BooleanType, DecimalType, NumericType
    if isinstance(v, str) and isinstance(t, (NumericType, BooleanType)) and not isinstance(t, DecimalType): raise ArrowInvalid(f"Could not convert {v!r} with type str: tried to convert to {en_arrow(t)}")
    if isinstance(t, BooleanType) and v is not None and not isinstance(v, bool): raise ArrowInvalid(f"Could not convert {v!r} with type {type(v).__name__}: tried to convert to boolean")
    if isinstance(t, ENTEROS) and isinstance(v, int) and abs(v) >= 2**63: raise OverflowError("Python int too large to convert to C long")
    return con_arrow(v, t)


# ---------------------------------------------------------------- Los filtros, vistos desde el simulador
def _objeto(e):
    """Una condicion ya ligada, como el filtro que recibe la fuente; None si no hay ninguno que diga eso."""
    from pyspark.sql import _disco as D, _expr as X, _fechas
    if not D._empujado(e) or isinstance(e, X.Logica): return None
    if isinstance(e, X.Comp):
        c, v, op = D._col_y_dato(e)
        v = _fechas.salir(D._literal(v.v, c.t))
        n = (c.nombre(),)
        return Not(EqualTo(n, v)) if op == "!=" else globals()[D._NOMBRE[op]](n, v)
    if e.nom == "not": h = _objeto(e.hijos[0]); return h and Not(h)
    n = (e.hijos[0].nombre(),)
    if e.nom in ("isnull", "isnotnull"): return (IsNull if e.nom == "isnull" else IsNotNull)(n)
    if e.nom == "in": return In(n, [D._literal(h.v, e.hijos[0].t) for h in e.hijos[1:]])
    if e.nom == "like":
        a, t, b = re.fullmatch(r"(%?)([^%_\\]+)(%?)", e.hijos[1].v).groups()
        return {("", "%"): StringStartsWith, ("%", ""): StringEndsWith, ("%", "%"): StringContains, ("", ""): EqualTo}[a, b](n, t)
    return {"startswith": StringStartsWith, "endswith": StringEndsWith, "contains": StringContains}[e.nom](n, e.hijos[1].v)


_A = {"=": EqualTo, "<=>": EqualNullSafe, ">": GreaterThan, ">=": GreaterThanOrEqual, "<": LessThan, "<=": LessThanOrEqual}


def _del_plan(e):
    """Lo mismo, desde el arbol de explain()."""
    if e.op == "bin" and e.v in _A:
        a, b, op = *e.h, e.v
        if a.op == "lit": a, b, op = b, a, {">": "<", "<": ">", ">=": "<=", "<=": ">="}.get(op, op)
        return _A[op]((a.v[0],), b.v) if a.op == "col" and b.op == "lit" else None
    if e.op == "no": h = _del_plan(e.h[0]); return h and Not(h)
    if not e.h or e.h[0].op != "col": return None
    n = (e.h[0].v[0],)
    if e.op == "fn" and e.v in ("isnull", "isnotnull"): return (IsNull if e.v == "isnull" else IsNotNull)(n)
    if e.op == "fn" and e.v in ("StartsWith", "EndsWith", "Contains") and e.h[1].op == "lit": return globals()["String" + e.v](n, e.h[1].v)
    if e.op == "en" and all(x.op == "lit" for x in e.h[1:]): return In(n, [x.v for x in e.h[1:]])
    return None


# ---------------------------------------------------------------- Leer
def leer(sesion, clase, o, rutas, esq):
    from pyspark.sql.types import StructType, esquema_ddl
    if len(rutas) == 1: o = {**o, "path": rutas[0]}
    elif rutas: import json; o = {**o, "paths": json.dumps(list(rutas))}
    def abre():
        d = _crea(sesion, clase, o)
        e = esq
        if e is None: e = d.schema()
        if isinstance(e, str): e = esquema_ddl(e)
        elif not isinstance(e, StructType): _no_es("the schema to be a 'StructType' or a DDL string", e)
        return d, e
    return _tabla(sesion, *_hace("create Python data source instance", abre))


def _tabla(sesion, fuente, esq):
    from pyspark.sql import _arbol as T, _disco as D
    from pyspark.sql._nucleo import DataFrame

    class Lectura(DataFrame):
        """La tabla que sale de una fuente propia. `_plan_de` guarda el lector y sus particiones, como hace Spark, hasta que llega otro filtro."""
        _plan_de, _hechos = None, frozenset()

        def _prepara(self, filtros):
            """Pide a la fuente su lector y le ofrece los filtros. Devuelve los que la fuente deja a Spark."""
            if not filtros and self._plan_de is not None: return []
            def hace():
                r = fuente.reader(schema=self.schema)
                if not isinstance(r, DataSourceReader): raise PySparkAssertionError("DATA_SOURCE_TYPE_MISMATCH", f"Expected an instance of DataSourceReader, but got '{type(r).__name__}'.")
                sabe = type(r).pushFilters is not DataSourceReader.pushFilters
                if sabe and str(sesion.conf.get("spark.sql.python.filterPushdown.enabled", "false")).lower() != "true":
                    raise PySparkAssertionError("DATA_SOURCE_PUSHDOWN_DISABLED", f"{type(r).__name__} implements pushFilters() but filter pushdown is disabled because configuration 'spark.sql.python.filterPushdown.enabled' is false. "
                                                "Set it to true to enable filter pushdown.")
                quedan = list(filtros)
                if sabe and filtros:
                    quedan = list(r.pushFilters(list(filtros)))
                    for f in quedan:
                        if not any(f is x or f == x for x in filtros): _no_es("pushFilters() to return only the filters it was given", f)
                return r, quedan
            r, quedan = _hace("initialize Python data source reader", hace)
            def parte():
                ps = r.partitions()
                if not isinstance(ps, list): _no_es("'partitions' to return a list", ps)
                for p in ps:
                    if not isinstance(p, InputPartition): _no_es("elements in 'partitions' to be of type 'InputPartition'", p)
                return ps or [InputPartition(None)]
            self._plan_de = r, _hace("generate Python data source read partitions", parte)
            return quedan

        def _leer(self):
            fs = D.Filtros(getattr(self, "_conds", []), len(self.schema)).datos
            cols, es = D._con_no_nulos(fs)
            dados = [(None, IsNotNull((c.nombre(),))) for c in cols] + [(e, f) for e in es if (f := _objeto(e))]
            quedan = self._prepara([f for _, f in dados])
            self._hechos = {e.nombre() for e, f in dados if e is not None and not any(f is q or f == q for q in quedan)} if dados else self._hechos
            self._no_nulas = {f.attribute[0] for e, f in dados if e is None and not any(f == q for q in quedan)}
            r, ps = self._plan_de
            from pyspark.sql import _expr as X
            sal = []
            for k, p in enumerate(ps):
                X.Parte.k, X.Parte.vuelta = k, object()
                sal.append(_una(r, p))
            return sal

    Lectura.__name__ = Lectura.__qualname__ = "DataFrame"
    Lectura.__module__ = DataFrame.__module__

    def _una(r, p):
        from pyspark.sql._nucleo import Row
        from pyspark.sql._udf import en_tarea
        suyo = Paquete((r, p), funciones=True).abrir()
        ns, ts = esq.names, [f.dataType for f in esq]
        def lee():
            it = suyo[0].read(suyo[1])
            if not hasattr(it, "__next__"): raise PySparkRuntimeError("DATA_SOURCE_INVALID_RETURN_TYPE", f"Unsupported return type ('{type(it).__name__}') from Python data source '{fuente.name()}'. Expected types: iterator.")
            sal = []
            for f in it:
                if hasattr(f, "__len__") and len(f) != len(ns):
                    raise PySparkRuntimeError("DATA_SOURCE_RETURN_SCHEMA_MISMATCH", f"Return schema mismatch in the result from 'read' method. Expected: {len(ns)} columns, Found: {len(f)} columns. "
                                              "Make sure the returned values match the required output schema.")
                if not isinstance(f, (list, tuple)):
                    raise PySparkRuntimeError("DATA_SOURCE_INVALID_RETURN_TYPE", f"Unsupported return type ('{type(f).__name__}') from Python data source '{fuente.name()}'. Expected types: tuple, list, `pyspark.sql.types.Row`, `pyarrow.RecordBatch`.")
                if isinstance(f, Row) and hasattr(f, "__fields__"):
                    if set(f.__fields__) != set(ns):
                        raise PySparkRuntimeError("DATA_SOURCE_RETURN_SCHEMA_MISMATCH", f"Return schema mismatch in the result from 'read' method. Expected: {ns} columns, Found: {f.__fields__} columns. "
                                                  "Make sure the returned values match the required output schema.")
                    f = [f[n] for n in ns]
                sal.append(tuple(_llega(v, t) for v, t in zip(f, ts)))
            return sal
        return en_tarea(lee)

    def dibujo():
        return [f"BatchScan {fuente.name()}[{','.join(esq.names)}] (Python) RuntimeFilters: []"]
    d = Lectura(sesion, esq, lambda: d._leer(), 1, dibujo)
    d._propia = d
    d._es(lambda: T.P("rel", cols=T.columnas(d.schema), fmt="python", nombre=fuente.name(), fuente=d, tam=2**63 - 1))
    d._crudo = lambda: [f"UnresolvedDataSource format: {fuente.name()}, isStreaming: false, paths: {1 if 'path' in getattr(fuente, 'options', {}) else 0} provided"]
    return d


def aun_aqui(hoja, p):
    """¿Tiene que comprobar Spark esta condicion, o ya la ha dado por hecha la fuente?"""
    from pyspark.sql import _expr as X
    if p.nombre() in hoja._hechos: return False
    return not (isinstance(p, X.Fun) and p.nom == "isnotnull" and isinstance(p.hijos[0], X.Col) and p.hijos[0].nombre() in getattr(hoja, "_no_nulas", ()))


# ---------------------------------------------------------------- Escribir
def escribir(w, clase, path):
    from pyspark.sql._nucleo import _fila
    from pyspark.sql._udf import en_tarea
    from pyspark.sql import _expr as X
    d, modo = w._d, w._m
    if modo in ("error", "ignore"):
        raise AnalysisException("UNSUPPORTED_DATA_SOURCE_SAVE_MODE", f'The data source "{w._f}" cannot be written in the "{ {"error": "ErrorIfExists", "ignore": "Ignore"}[modo]}" mode. Please use either the "Append" or "Overwrite" mode instead.', "0A000")
    if w._por or w._cubo: raise NoSimulado("partitionBy o bucketBy en una fuente de datos propia")
    o = {**w._o, **({"path": path} if path is not None else {})}
    def abre():
        r = _crea(d.sparkSession, clase, o).writer(d.schema, modo == "overwrite")
        if not isinstance(r, DataSourceWriter): _no_es("an instance of DataSourceWriter", r)
        if isinstance(r, DataSourceArrowWriter): raise NoSimulado("DataSourceArrowWriter")
        return r
    r = _hace("initialize Python data source writer", abre)
    paq, ns, avisos, mal = Paquete(r, funciones=True), d.schema.names, [], None
    ps = d._ejecutar("save")
    for k, p in enumerate(ps or [[]]):
        X.Parte.k = k
        def escribe(filas=tuple(_fila(d.columns, f) for f in p)):
            m = paq.abrir().write(iter(filas))
            if not isinstance(m, WriterCommitMessage): raise PySparkRuntimeError("DATA_SOURCE_TYPE_MISMATCH", f"Expected 'WriterCommitMessage' as the return type of the `write` method, but got {type(m).__name__}.")
            return m
        try: avisos.append(en_tarea(escribe))
        except Exception as e: mal = mal or e; avisos.append(None)
    if mal is not None:
        _hace("commit or abort Python data source write", lambda: paq.abrir().abort([None] * len(avisos)))          # las demas tareas se cancelan: no llega ningun aviso
        raise mal
    try: _hace("commit or abort Python data source write", lambda: paq.abrir().commit(avisos))
    except AnalysisException:
        with contextlib.suppress(AnalysisException): _hace("commit or abort Python data source write", lambda: paq.abrir().abort(avisos))
        raise
