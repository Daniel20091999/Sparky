"""Lo que se hace con pandas: las pandas UDF, applyInPandas, mapInPandas, toPandas y createDataFrame.

pandas es el de verdad: en la web se descarga la primera vez que hace falta. Lo que se imita es Arrow, que lleva los datos de Spark a pandas y al
reves con sus reglas: que tipo toma cada columna, que pasa con los nulos y que no se deja convertir. Contrastado con Spark 4.3 y pandas 3.0.
"""
import datetime as dt
import inspect
import typing
from collections import abc
from decimal import Decimal, InvalidOperation

from pyspark import errors
from pyspark.errors import AnalysisException, NoSimulado, Py4JJavaError, PySparkException, PySparkRuntimeError, PySparkTypeError, PySparkValueError
from pyspark.sql import _arbol as T, _expr as X, _fechas, _udf as U
from pyspark.sql.types import (ArrayType, BinaryType, BooleanType, ByteType, DataType, DateType, DecimalType, DoubleType, ENTEROS, FloatType, Flotante, IntegerType, LongType, MapType, NullType,
                               ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType, esquema_ddl, verificar)


class _Perezoso:
    """pandas y numpy pesan: solo se cargan cuando de verdad se usan."""
    def __init__(self, n): self._n = n
    def __getattr__(self, a):
        import importlib
        return getattr(importlib.import_module(self._n), a)


pd, np = _Perezoso("pandas"), _Perezoso("numpy")


class PySparkNotImplementedError(PySparkException, NotImplementedError): ...


errors.PySparkNotImplementedError = PySparkNotImplementedError
PySparkNotImplementedError.__module__ = "pyspark.errors"
_NP = {ByteType: "int8", ShortType: "int16", IntegerType: "int32", LongType: "int64", FloatType: "float32", DoubleType: "float64"}


# ---------------------------------------------------------------- De Spark a pandas
def _dentro(v, t):
    """Un valor compuesto, como sale de Arrow: las listas son arrays de numpy y las estructuras, diccionarios."""
    if v is None: return None
    if isinstance(t, ArrayType):
        vs = [_dentro(x, t.elementType) for x in v]
        if type(t.elementType) in _NP: return np.array([np.nan if x is None else x for x in vs], dtype="float64" if None in vs and isinstance(t.elementType, ENTEROS) else _NP[type(t.elementType)])
        r = np.empty(len(vs), dtype=object)
        for i, x in enumerate(vs): r[i] = x
        return r
    if isinstance(t, StructType): return {f.name: _dentro(x, f.dataType) for f, x in zip(t, v)}
    if isinstance(t, MapType): return {_dentro(k, t.keyType): _dentro(x, t.valueType) for k, x in _fechas.salir(dict(v)).items()}
    return U.fuera(v)


def a_serie(vs, t, nombre=None, precision="ns"):
    """Una columna de Spark, como columna de pandas. Con nulos, los enteros pasan a decimales, porque pandas los marca con NaN."""
    hueco = any(v is None for v in vs)
    def S(xs, d): return pd.Series(xs, dtype=d, name=nombre)
    if type(t) in _NP:
        if hueco and isinstance(t, ENTEROS): return S([np.nan if v is None else v for v in vs], "float64")
        return S([np.nan if v is None else v for v in vs] if hueco else list(vs), _NP[type(t)])
    if isinstance(t, StringType): return S(list(vs), "str")
    if isinstance(t, BooleanType) and not hueco: return S(list(vs), "bool")
    if isinstance(t, (TimestampType, TimestampNTZType)): return S([pd.NaT if v is None else _fechas.local(v) for v in vs], f"datetime64[{precision}]")
    r = np.empty(len(vs), dtype=object)
    for i, v in enumerate(vs): r[i] = _dentro(v, t)
    return S(r, object)


def a_tabla(filas, esq, precision="ns"):
    """Unas filas de Spark, como DataFrame de pandas."""
    filas = [(None,) * len(esq.fields) if f is None else f for f in filas]          # una estructura nula
    cs = list(zip(*filas)) if filas else [()] * len(esq.fields)
    r = pd.DataFrame({i: a_serie(c, f.dataType, precision=precision) for i, (c, f) in enumerate(zip(cs, esq.fields))}, index=pd.RangeIndex(len(filas)))
    r.columns = esq.names
    return r


# ---------------------------------------------------------------- De pandas a Spark
_AJUSTE = "`spark.sql.execution.pandas.convertToArrowArraySafely`"


def _nulo(v):
    if v is None: return True
    if isinstance(v, (list, tuple, dict, str, bytes)) or type(v).__name__ in ("ndarray", "Series", "DataFrame"): return False
    return bool(pd.isna(v))


def de_serie(s, t, nombre):
    """Una columna de pandas, llevada al tipo anunciado. Aqui Arrow es mas estricto: ni recorta decimales ni convierte numeros en texto."""
    if isinstance(s, pd.DataFrame): return de_tabla_struct(s, t)
    d, vs = str(s.dtype), [x.item() if hasattr(x, "item") and type(x).__name__ != "ndarray" else x for x in s.tolist()]
    def mal(): return PySparkValueError("", f"Failed to convert the value of the column '{nombre}' with type '{d}' to Arrow type '{U.en_arrow(t)}'. It can be caused by overflows or other unsafe conversions "
                                        f"warned by Arrow. Arrow safe type check can be disabled by using SQL config {_AJUSTE}.")
    def otro(): return PySparkTypeError("", f"Cannot convert the output value of the column '{nombre}' with type '{d}' to the specified return type of the column: '{U.en_arrow(t)}'. Please check if the data types match and try again.")
    seguro = U._conf("execution.pandas.convertToArrowArraySafely", "true") == "true"
    def uno(v):
        if _nulo(v): return None
        if isinstance(t, StringType):
            if not isinstance(v, str): raise otro()
            return v
        if isinstance(t, (ArrayType, MapType, StructType)):
            if isinstance(t, ArrayType) and not isinstance(v, (list, tuple)) and type(v).__name__ not in ("ndarray", "Series"): iter(v)
            if isinstance(t, MapType) and isinstance(v, (list, tuple)): v = dict(v)
            return U.con_arrow(v, t)
        if isinstance(t, DateType):
            if isinstance(v, str):
                try: return dt.date.fromisoformat(v)
                except ValueError: raise mal() from None
            if isinstance(v, dt.date): return v.date() if isinstance(v, dt.datetime) else v
            raise otro()
        if isinstance(t, (TimestampType, TimestampNTZType)):
            if type(v) is dt.date: v = dt.datetime(v.year, v.month, v.day)
            if not isinstance(v, dt.datetime): raise mal()
            v = v.to_pydatetime() if hasattr(v, "to_pydatetime") else v
            return _fechas.situar(v) if isinstance(t, TimestampType) and not v.tzinfo else v
        if isinstance(t, DecimalType):
            if isinstance(v, (float, Decimal)):
                try: r = U._decimal(Decimal(v) if isinstance(v, Decimal) else Decimal(repr(v)), t)
                except InvalidOperation: r = None
                if r is not None: return r
            raise mal()
        if isinstance(t, ENTEROS) and isinstance(v, float):
            if v != int(v) and seguro: raise mal()
            v = int(v)
        if isinstance(t, ENTEROS) and isinstance(v, bool): return int(v)
        try: return U.con_arrow(v, t)
        except (U.ArrowInvalid, U.ArrowTypeError, U.ArrowNotImplementedError, AssertionError): raise mal() from None
    return [uno(v) for v in vs]


def de_tabla_struct(p, t):
    """Un DataFrame donde se espera una estructura: cada columna, un campo, por su nombre."""
    faltan = [n for n in t.names if n not in p.columns]
    if faltan: raise KeyError(f"{faltan} not in index")
    cs = [de_serie(p[f.name], f.dataType, f.name) for f in t]
    return [U._fila(t, list(f)) for f in zip(*cs)]


def de_tabla(p, esq, sobran=False):
    """El DataFrame que devuelve applyInPandas o mapInPandas, como filas. Si sus columnas tienen nombre, van por nombre; si no, por posicion."""
    if not isinstance(p, pd.DataFrame): raise PySparkTypeError("UDF_RETURN_TYPE", f"Return type of the user-defined function should be pandas.DataFrame, but is {type(p).__name__}.")
    if not len(p.columns) and not len(p): return []
    con = any(isinstance(c, str) for c in p.columns) and U._conf("legacy.execution.pandas.groupedMap.assignColumnsByName", "true") == "true"
    if sobran: p = p.iloc[:, :len(esq)]          # mapInPandas solo mira las primeras, tantas como tenga el esquema
    if con:
        faltan, extra = sorted(set(esq.names) - set(p.columns)), sorted(set(p.columns) - set(esq.names))
        if faltan or extra:
            raise PySparkRuntimeError("RESULT_COLUMN_NAMES_MISMATCH", "Column names of the returned data do not match specified schema." + (f" Missing: {', '.join(faltan)}." if faltan else "")
                                      + (f" Unexpected: {', '.join(extra)}." if extra else ""))
    elif len(p.columns) != len(esq):
        raise PySparkRuntimeError("RESULT_COLUMN_SCHEMA_MISMATCH", f"Number of columns of the returned data doesn't match specified schema. Expected: {len(esq)} Actual: {len(p.columns)}")
    cs = [de_serie(p[f.name] if con else p.iloc[:, i], f.dataType, f.name if con else p.columns[i]) for i, f in enumerate(esq)]
    return [tuple(f) for f in zip(*cs)]


# ---------------------------------------------------------------- pandas_udf
def _clase_de(f):
    """Por las pistas de tipo se sabe como trabaja: por lotes, con un iterador o resumiendo cada grupo."""
    try: ps = typing.get_type_hints(f)
    except Exception: ps = getattr(f, "__annotations__", {})
    if not ps: return U.PANDAS
    firma = inspect.signature(f)
    ents, sale = [ps.get(p) for p in firma.parameters], ps.get("return")
    def tabla(t): return t is pd.Series or t is pd.DataFrame
    def itera(t): return typing.get_origin(t) is abc.Iterator
    def de_tablas(t): a = typing.get_args(t); return bool(a) and (tabla(a[0]) or typing.get_origin(a[0]) is tuple and all(tabla(x) or x is Ellipsis for x in typing.get_args(a[0])))
    if None not in ents and sale is not None and "return" in ps:
        if all(map(tabla, ents)): return U.PANDAS if tabla(sale) else U.PANDAS_AGR if not itera(sale) else _mal(firma)
        if len(ents) == 1 and itera(ents[0]) and de_tablas(ents[0]):
            if itera(sale) and tabla(typing.get_args(sale)[0]): return U.PANDAS_ITER
            if not itera(sale): raise NoSimulado("Una pandas UDF de agregación con iterador")
    _mal(firma)


def _mal(firma): raise PySparkNotImplementedError("UNSUPPORTED_SIGNATURE", f"Unsupported signature: {firma}.")


class PandasUDFType: SCALAR, SCALAR_ITER, GROUPED_MAP, GROUPED_AGG = U.PANDAS, U.PANDAS_ITER, 201, U.PANDAS_AGR


def pandas_udf(f=None, returnType=None, functionType=None):
    """Una funcion que recibe columnas enteras de pandas, en lotes, en vez de fila a fila."""
    if f is None or isinstance(f, (str, DataType)):
        t = f if returnType is None else returnType
        clase = functionType if f is None or returnType is None or not isinstance(returnType, int) else returnType
        if isinstance(returnType, int): t = f
        return lambda g: _crea(g, t, clase)
    return _crea(f, returnType, functionType)


def _crea(f, t, clase):
    if t is None: raise PySparkTypeError("CANNOT_BE_NONE", "Argument `returnType` cannot be None.")
    if clase == 201: raise NoSimulado("pandas_udf con GROUPED_MAP")
    return U.crear(f, t, clase or _clase_de(f))


def _trozos(n, entero=False):
    k = int(X._sesion().conf.get("spark.sql.execution.arrow.maxRecordsPerBatch", 10000))
    if entero or k <= 0: k = 4096 if n > 4096 and entero else n
    return [(i, min(i + k, n)) for i in range(0, n, max(k, 1))]


def _entra(vs, t):
    """La serie que recibe la funcion. Una estructura llega como DataFrame."""
    return a_tabla(vs, t) if isinstance(t, StructType) else a_serie(vs, t, "_0")


def _resultado(r, t, n):
    """Lo que devuelve una pandas UDF para un lote de n filas, ya comprobado."""
    if not hasattr(r, "__len__"): raise PySparkTypeError("UDF_RETURN_TYPE", f"Return type of the user-defined function should be pandas.{'DataFrame' if isinstance(t, StructType) else 'Series'}, but is {type(r).__name__}.")
    if len(r) != n and n is not None: raise PySparkRuntimeError("RESULT_ROWS_MISMATCH", f"The number of output rows ({len(r)}) must match the number of input rows ({n}).")
    r.dtypes if isinstance(r, pd.DataFrame) else r.dtype          # una lista no vale
    return de_serie(r if isinstance(r, (pd.Series, pd.DataFrame)) else pd.Series(r), t, "_0")


def por_lotes(u, args, ts, claves, n, entero):
    k = len(args) - len(claves)

    def tarea():
        f, sal, lotes = u.copia(), [], _trozos(n, entero)
        def lote(a, b): return [_entra(c[a:b], t) for c, t in zip(args, ts)]
        if u.evalType == U.PANDAS:
            for a, b in lotes:
                s = lote(a, b)
                sal += _resultado(f(*s[:k], **dict(zip(claves, s[k:]))), u.returnType, b - a)
            return sal
        def llegan():
            for a, b in lotes: s = lote(a, b); yield s[0] if len(s) == 1 else tuple(s)
        for r in f(llegan()): sal += _resultado(r, u.returnType, None)
        if len(sal) != n: raise PySparkRuntimeError("RESULT_ROWS_MISMATCH", f"The number of output rows ({len(sal)}) must match the number of input rows ({n}).")
        return sal
    return U.en_tarea(tarea)


def resumen(u, args, ts, claves):
    """Una pandas UDF de agregacion: recibe el grupo entero y da un solo valor."""
    k = len(args) - len(claves)
    def tarea():
        s = [_entra(c, t) for c, t in zip(args, ts)]
        r = u.copia()(*s[:k], **dict(zip(claves, s[k:])))
        return de_serie(pd.Series([r]), u.returnType, "_0")[0]
    return U.en_tarea(tarea)


# ---------------------------------------------------------------- applyInPandas, cogroup y mapInPandas
def _esquema(schema, que):
    if not isinstance(schema, (DataType, str)): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `returnType` should be DataType or str, got {type(schema).__name__}.")
    t = U.tipo_escrito(schema) if isinstance(schema, str) else schema
    if not isinstance(t, StructType):
        raise PySparkTypeError("INVALID_RETURN_TYPE_FOR_PANDAS_UDF", f"Pandas UDF should return StructType for {que}, got {t}.")
    return StructType([StructField(f.name, f.dataType) for f in t])


def _cuantos(f):
    """Cuantos argumentos pide la funcion."""
    try: return len(inspect.signature(f).parameters)
    except ValueError: raise TypeError("unsupported callable") from None


def _pide_funcion(f):
    if not callable(f): raise TypeError("unsupported callable")


def _clave(vs, ts):
    """La clave del grupo. Un nulo llega como NaN, porque ha pasado por pandas."""
    def una(v, t):
        s = a_serie([v], t)
        return s.iloc[0]
    return tuple(una(v, t) for v, t in zip(vs, ts))


def _grupos(d, kl, filas):
    g = {}
    U.por_partes(kl, filas)
    for f in filas: g.setdefault(tuple(X.igualar(k.ev(f)) for k in kl), []).append(f)
    return {k: g[k] for k in sorted(g, key=lambda k: tuple(X.clave_orden(v, True, True) for v in k))}


def _de_hash(d, kl, cs):
    from pyspark.sql import _disco as D
    return lambda fs, n: D.por_hash(fs, range(len(kl)), [k.t for k in kl], n)


def aplicaEnPandas(self, func, schema):
    """Cada grupo llega entero a la funcion, como un DataFrame de pandas, y ella devuelve otro."""
    _pide_funcion(func)
    esq, n = _esquema(schema, "SQL_GROUPED_MAP_PANDAS_UDF or SQL_GROUPED_MAP_PANDAS_ITER_UDF or SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE"), _cuantos(func)
    if n not in (1, 2):
        raise PySparkValueError("INVALID_PANDAS_UDF", "Invalid function: pandas_udfs with function type GROUPED_MAP or the function in groupby.applyInPandas must take either one argument (data) or two arguments (key, data).")
    if self._juegos is not None or self._piv: raise NoSimulado("applyInPandas tras rollup, cube o pivot")
    d, u = self._df, U.UserDefinedFunction(func, esq, evalType=201)
    kl = [k.ligar(d.schema) for k in d._meta(self._k)]
    u.copia()

    def grupos(filas):
        def tarea():
            f, sal = u.copia(), []
            for k, fs in gs.items():
                p = a_tabla(fs, d.schema)
                sal += de_tabla(f(p) if n == 1 else f(_clave(k, [x.t for x in kl]), p), esq)
            return sal
        gs = _grupos(d, kl, filas) if kl else {(): list(filas)} if filas else {}
        return U.en_tarea(tarea) if gs else []
    nk = [k.titulo() for k in kl]
    r = d._ancho(esq, grupos, f"FlatMapGroupsInPandas [{', '.join(nk)}], {u._nombre}({', '.join(d.columns)}), [{', '.join(esq.names)}]", f"hashpartitioning({', '.join(nk)}, {d._mezclas()})" if nk else "SinglePartition")
    r._pide = lambda ids: d._podar()
    return r._es(lambda: _plan_grupo(d, kl, u, r.schema))


def _con_claves(d, kl):
    """Debajo de applyInPandas, Spark pone las claves delante de las columnas."""
    ents = T.columnas(d.schema)
    ks = [T.de_x(k, ents) for k in kl]
    ks = [k if k.op == "col" else T.alias(k, x.titulo(), X.Id()) for k, x in zip(ks, kl)]
    return T.P("proy", [T.logico(d)], lista=[*ks, *ents], fijo=True), list(map(T.salida, ks)), ents


def _plan_grupo(d, kl, u, esq):
    p, ks, ents = _con_claves(d, kl)
    return T.P("mapgr", [p], claves=ks, fun=_llamada(u, ents), cols=T.columnas(esq))


def _llamada(u, ents): return T.E("udf", ents, u.returnType, (u._nombre, u.evalType, u, (), X.Id()))


class PandasCogroupedOps:
    """Dos tablas agrupadas por lo mismo: la funcion recibe a la vez el grupo de cada una."""
    def __init__(self, a, b): self._a, self._b = a, b

    def applyInPandas(self, func, schema):
        from pyspark.sql._nucleo import DataFrame, con_modo
        _pide_funcion(func)
        esq, n = _esquema(schema, "SQL_COGROUPED_MAP_PANDAS_UDF"), _cuantos(func)
        if n not in (2, 3):
            raise PySparkValueError("INVALID_PANDAS_UDF", "Invalid function: the function in cogroup.applyInPandas must take either two arguments (left, right) or three arguments (key, left, right).")
        ds, u = (self._a._df, self._b._df), U.UserDefinedFunction(func, esq, evalType=206)
        ks = [[k.ligar(d.schema) for k in d._meta(g._k)] for d, g in zip(ds, (self._a, self._b))]
        if len(ks[0]) != len(ks[1]): raise NoSimulado("cogroup con distinto número de claves")
        u.copia()

        def todo():
            gs = [_grupos(d, k, [f for p in d._partes() for f in p]) for d, k in zip(ds, ks)]
            claves = sorted({*gs[0], *gs[1]}, key=lambda k: tuple(X.clave_orden(v, True, True) for v in k))

            def tarea():
                f, sal = u.copia(), []
                for k in claves:
                    ps = [a_tabla(g.get(k, []), d.schema) for g, d in zip(gs, ds)]
                    sal += de_tabla(f(*ps) if n == 2 else f(_clave(k, [x.t for x in ks[0]]), *ps), esq)
                return sal
            return [U.en_tarea(tarea) if claves else []]
        def plan():
            a, b = (d._plan() for d in ds)
            return [f"FlatMapCoGroupsInPandas {u._nombre}", ":- " + a[0], *(":  " + x for x in a[1:]), "+- " + b[0], *("   " + x for x in b[1:])]
        r = DataFrame(ds[0].sparkSession, esq, todo, ds[0]._stages + ds[1]._stages + 1, plan, ds[0])
        r._pide, r._con_meta, r._mez, r._tam = lambda ids: [d._podar() for d in ds] and None, False, True, float("inf")

        def log():
            (pa, ka, ea), (pb, kb, eb) = (_con_claves(d, k) for d, k in zip(ds, ks))
            return T.P("mapco", [pa, pb], claves=ka, claves2=kb, fun=_llamada(u, ea + eb), cols=T.columnas(r.schema))
        return r._es(log)


def cogroup(self, other): return PandasCogroupedOps(self, other)


def mapInPandas(self, func, schema, barrier=False, profile=None):
    """La funcion recibe un iterador con los lotes de cada particion y va devolviendo otros, con las filas que quiera."""
    _pide_funcion(func)
    esq = _esquema(schema, "SQL_MAP_PANDAS_ITER_UDF or SQL_MAP_ARROW_ITER_UDF")
    u = U.UserDefinedFunction(func, esq, evalType=205)
    u.copia()
    d = self
    vacia = d._log is not None and U._sin_filas(d)

    def lotes(p):
        def tarea():
            def llegan():
                for a, b in _trozos(len(p), entero): yield a_tabla(p[a:b], d.schema)
            r = u.copia()(llegan())
            if not hasattr(r, "__iter__") or isinstance(r, pd.DataFrame): raise _Fatal("UDF_RETURN_TYPE", f"Return type of the user-defined function should be iterator of pandas.DataFrame, but is {type(r).__name__}.")
            sal = []
            for x in r:
                if not isinstance(x, pd.DataFrame): raise _Fatal("UDF_RETURN_TYPE", f"Return type of the user-defined function should be iterator of pandas.DataFrame, but is iterator of {type(x).__name__}.")
                sal += de_tabla(x, esq, True)
            return sal
        entero = U.de_columnas(d)
        try: return [] if vacia else U.en_tarea(tarea)
        except errors.PythonException as e:
            if "should be iterator of pandas" in str(e): raise Py4JJavaError("", f"An error occurred while calling o1.collectToPython.\n: org.apache.spark.SparkException: [UDF_RETURN_TYPE] {str(e).split('] ')[-1]}") from None
            raise
    r = d._estrecho(esq, lotes, f"MapInPandas {u._nombre}({', '.join(d.columns)}), [{', '.join(esq.names)}]")
    r._pide = lambda ids: d._podar()
    return r._es(lambda: T.P("mapin", [T.logico(d)], fun=_llamada(u, T.columnas(d.schema)), cols=T.columnas(r.schema)))


class _Fatal(PySparkTypeError): ...


# ---------------------------------------------------------------- toPandas y createDataFrame
def toPandas(self):
    """Trae toda la tabla al driver, como DataFrame de pandas."""
    pd.DataFrame
    return a_tabla(self._accion("toPandas"), self.schema, "us")


def es_pandas(x):
    import sys
    return "pandas" in sys.modules and isinstance(x, pd.DataFrame)


def _tipo_de(s):
    """El tipo de Spark que se deduce de una columna de pandas."""
    d = str(s.dtype)
    fijo = {"int8": ByteType, "int16": ShortType, "int32": IntegerType, "int64": LongType, "float32": FloatType, "float64": DoubleType, "bool": BooleanType, "str": StringType, "string": StringType}.get(d)
    if fijo: return fijo()
    if d.startswith("datetime64"): return TimestampType()
    from pyspark.sql.types import fusionar, inferir
    vs = [_plano(v) for v in s.tolist() if not _nulo(v)]
    if not vs: return NullType()
    if len({type(v) for v in vs}) > 1: return StringType()
    import functools
    return functools.reduce(fusionar, (StructType([StructField("x", inferir(v))]) for v in vs))[0].dataType


def _plano(v): return v.tolist() if type(v).__name__ == "ndarray" else v.to_pydatetime() if hasattr(v, "to_pydatetime") else v


def desde_pandas(sesion, p, schema):
    """createDataFrame con un DataFrame de pandas. Los huecos (NaN) pasan a ser nulos."""
    if isinstance(schema, str): schema = esquema_ddl(schema)
    if schema is not None and not isinstance(schema, (StructType, list, tuple)): raise NoSimulado("createDataFrame de pandas con un tipo suelto")
    if not len(p) and not isinstance(schema, StructType): raise PySparkValueError("CANNOT_INFER_EMPTY_SCHEMA", "Can not infer schema from an empty dataset.")
    cs = [p.iloc[:, i] for i in range(len(p.columns))]
    esq = schema if isinstance(schema, StructType) else StructType([StructField(str(n), _tipo_de(c)) for n, c in zip(schema or p.columns, cs)])
    if len(esq) != len(cs): raise PySparkValueError("AXIS_LENGTH_MISMATCH", f"Length mismatch: Expected axis has {len(cs)} elements, new values have {len(esq)} elements.")
    arrow, sal = U._conf("execution.arrow.pyspark.enabled", "true") == "true", []
    for f, c in zip(esq, cs):
        vs = [None if _nulo(v) and (arrow or not isinstance(v, float)) else _plano(v) for v in c.tolist()]
        if isinstance(f.dataType, StringType): vs = [v if v is None or isinstance(v, str) else str(v) for v in vs]
        if isinstance(f.dataType, ENTEROS): vs = [int(v) if isinstance(v, float) and v == v and v == int(v) else v for v in vs]
        if isinstance(f.dataType, (DoubleType, FloatType)): vs = [float(v) if isinstance(v, int) and not isinstance(v, bool) else v for v in vs]
        sal.append([verificar(v, f.dataType, f.nullable, f"field {f.name}") for v in vs])
    filas = [tuple(f) for f in zip(*sal)]
    n = sesion.sparkContext.defaultParallelism
    return sesion._base(filas, esq, min(n, max(len(filas), 1)) if arrow else None)
