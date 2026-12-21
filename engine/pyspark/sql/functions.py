"""Funciones de columna. Lo que falta avisa de que existe en Spark real.

Este modulo redefine sum, max, min, round y abs: dentro se usan siempre los de _bi.
"""
import builtins as _bi
import datetime as _dt
import functools as _ft
import math as _m
from decimal import ROUND_HALF_UP as _HU, Decimal as _D

from pyspark.errors import NoSimulado as _NoSim, PySparkTypeError as _ErrTipo
from pyspark.sql import _expr as _X
from pyspark.sql._nucleo import Column as _Col, Explota as _Explota, _c as _columna, _e, Sorteo as _Sorteo, _semilla
from pyspark.sql.types import (ArrayType as _Arr, DateType as _Date, DecimalType as _Dec, DoubleType as _Dbl,
                               IntegerType as _Int, LongType as _Long, StringType as _Str,
                               TimestampType as _Ts, ENTEROS as _ENT)

_LITERALES = {"round", "substring", "concat_ws", "lpad", "rpad", "date_add", "date_sub"}   # argumentos python, no columnas
_NO_SQL = {"col", "column", "lit", "expr", "udf", "asc", "desc", "when", "broadcast"}
_INT, _LONG, _DBL, _STR, _DATE = _Int(), _Long(), _Dbl(), _Str(), _Date()


def _c(c):
    if isinstance(c, (str, _Col)): return _columna(c)
    raise _ErrTipo("NOT_EXPECTED_TYPE", f"Argument `col` should be Column or str, got {type(c).__name__}.")


def _f(nom, cols, tipo, fn, **k): return _Col(_X.Fun(nom, [_c(c) for c in cols], tipo, fn, **k))
def _py(v): return v._e.v if isinstance(v, _Col) else v


def col(n): return _Col(_X.Col(n))
column = col
def lit(v): return v if isinstance(v, _Col) else _Col(_X.Lit(v))
def expr(s): return _Col(_X.analizar(s, True), txt=s)
def asc(c): return _Col(_c(c)).asc()
def desc(c): return _Col(_c(c)).desc()
def asc_nulls_first(c): return _Col(_c(c)).asc_nulls_first()
def asc_nulls_last(c): return _Col(_c(c)).asc_nulls_last()
def desc_nulls_first(c): return _Col(_c(c)).desc_nulls_first()
def desc_nulls_last(c): return _Col(_c(c)).desc_nulls_last()
def when(condition, value):
    if not isinstance(condition, _Col):
        raise _ErrTipo("NOT_EXPECTED_TYPE", f"Argument `condition` should be Column, got {type(condition).__name__}.")
    return _Col(_X.Caso([(condition._e, _e(value))]))


# --- agregaciones
def _agr(n, c, t, fn, **k): return _Col(_X.Agr(n, _c(c), t, fn, **k))
def _igual(t): return t
def _entero(t): return _LONG
def _doble(t): return _DBL
def _num(v): return [float(x) if isinstance(x, str) else x for x in v]
def _suma(v): return _bi.sum(_num(v)) if v else None


def _tsum(t):
    if isinstance(t, _ENT): return _LONG
    return _Dec(_bi.min(38, t.precision + 10), t.scale) if isinstance(t, _Dec) else _DBL


def _tavg(t):
    return _Dec(_bi.min(38, t.precision + 4), _bi.min(38, t.scale + 4)) if isinstance(t, _Dec) else _DBL


def _media(v):
    if not v: return None
    r = _bi.sum(_num(v)) / len(v)
    return r.quantize(_D(1).scaleb(v[0].as_tuple().exponent - 4), _HU) if isinstance(r, _D) else float(r)


def _var(v):
    if len(v) < 2: return None
    v = [float(x) for x in v]
    a = _bi.sum(v) / len(v)
    return _bi.sum((x - a) ** 2 for x in v) / (len(v) - 1)


def count(c):
    if isinstance(c, str) and c == "*":
        return _Col(_X.Agr("count", _X.Lit(1), _entero, len, con_nulos=True, rotulo="count(1)"))
    return _agr("count", c, _entero, len)


def count_distinct(c, *m):
    if m:
        cs = [_c(x) for x in (c, *m)]                  # una fila con algun nulo no cuenta
        e = _X.Fun("struct", cs, lambda *t: _LONG, lambda *v: v, rotulo=", ".join(x.nombre() for x in cs))
        return _agr("count", _Col(e), _entero, len, distinto=True)
    return _agr("count", c, _entero, len, distinto=True)


countDistinct = count_distinct
def approx_count_distinct(c, rsd=None): return _agr("approx_count_distinct", c, _entero, lambda v: len(set(v)))
def sum(c): return _agr("sum", c, _tsum, _suma)
def sum_distinct(c): return _agr("sum", c, _tsum, _suma, distinto=True)
def avg(c): return _agr("avg", c, _tavg, _media)
mean = avg
def max(c): return _agr("max", c, _igual, lambda v: _bi.max(v, default=None, key=_X.medida))
def min(c): return _agr("min", c, _igual, lambda v: _bi.min(v, default=None, key=_X.medida))
def first(c, ignorenulls=False): return _agr("first", c, _igual, lambda v: v[0] if v else None, con_nulos=not ignorenulls)
def last(c, ignorenulls=False): return _agr("last", c, _igual, lambda v: v[-1] if v else None, con_nulos=not ignorenulls)
def collect_list(c): return _agr("collect_list", c, lambda t: _Arr(t, False), list)
def collect_set(c): return _agr("collect_set", c, lambda t: _Arr(t, False), lambda v: list(dict.fromkeys(v)))
def any_value(c, ignoreNulls=False): return _agr("any_value", c, _igual, lambda v: v[0] if v else None, con_nulos=not ignoreNulls)
def bool_or(c): return _agr("bool_or", c, _igual, lambda v: any(v) if v else None)
def bool_and(c): return _agr("bool_and", c, _igual, lambda v: all(v) if v else None)
def some(c): return _agr("some", c, _igual, lambda v: any(v) if v else None)
def every(c): return _agr("every", c, _igual, lambda v: all(v) if v else None)


def _extremo_por(nom, a, b, elige):
    def fn(v):
        v = [x for x in v if x[1] is not None]
        return elige(v, key=lambda x: _X.medida(x[1]))[0] if v else None
    return _Col(_X.Agr(nom, _X.Par(_c(a), _c(b)), _igual, fn))


def max_by(col, ord): return _extremo_por("max_by", col, ord, _bi.max)
def min_by(col, ord): return _extremo_por("min_by", col, ord, _bi.min)
def count_if(c): return _agr("count_if", c, _entero, lambda v: _bi.sum(map(bool, v)))
def stddev(c): return _agr("stddev", c, _doble, lambda v: None if len(v) < 2 else _m.sqrt(_var(v)))
def variance(c): return _agr("variance", c, _doble, _var)


# --- numeros
def round(c, scale=0):
    n = _py(scale)

    def tipo(t, *_):
        if not isinstance(t, _Dec): return t
        s = _bi.max(_bi.min(t.scale, n), 0)
        return _Dec(t.precision - t.scale + 1 + s, s)

    def fn(x, _):
        if isinstance(x, float) and (not _m.isfinite(x) or x == 0): return x or 0.0
        r = _D(repr(x) if isinstance(x, float) else x).quantize(_D(1).scaleb(-n), _HU)
        return float(r) if isinstance(x, float) else int(r) if isinstance(x, int) else r
    return _f("round", [c, lit(n)], tipo, fn, nulo=True)


def abs(c): return _f("abs", [c], _igual, _bi.abs)
def ceil(c): return _f("CEIL", [c], _LONG, _m.ceil)
def floor(c): return _f("FLOOR", [c], _LONG, _m.floor)
def sqrt(c): return _f("SQRT", [c], _DBL, lambda x: _m.sqrt(x) if x >= 0 else _m.nan)


# --- texto
def upper(c): return _f("upper", [c], _STR, lambda s: _X.texto(s).upper())
def lower(c): return _f("lower", [c], _STR, lambda s: _X.texto(s).lower())
def trim(c): return _f("trim", [c], _STR, lambda s: s.strip(" "))
def ltrim(c): return _f("ltrim", [c], _STR, lambda s: s.lstrip(" "))
def rtrim(c): return _f("rtrim", [c], _STR, lambda s: s.rstrip(" "))
def initcap(c): return _f("initcap", [c], _STR, lambda s: " ".join(p[:1].upper() + p[1:].lower() for p in s.split(" ")))
def length(c): return _f("length", [c], _INT, lambda s: len(_X.texto(s)))
def concat(*c): return _f("concat", c, _STR, lambda *v: "".join(map(_X.texto, v)))


def concat_ws(sep, *c):
    return _Col(_X.Fun("concat_ws", [_X.Lit(_py(sep)), *map(_c, c)], _STR,
                       lambda s, *v: s.join(_X.texto(x) for x in v if x is not None), propaga=False, nulo=False))


def _subcadena(s, p, n):
    i = p - 1 if p > 0 else len(s) + p if p < 0 else 0
    return s[_bi.max(i, 0):_bi.max(i + n, 0)]


def _relleno(s, n, p): return (p * n)[:n - len(s)] if len(s) < n else ""
def substring(c, pos, n): return _f("substring", [c, lit(pos), lit(n)], _STR, _subcadena)
def lpad(c, n, p): return _f("lpad", [c, lit(n), lit(p)], _STR, lambda s, n, p: _relleno(s, n, p) + s[:n])
def rpad(c, n, p): return _f("rpad", [c, lit(n), lit(p)], _STR, lambda s, n, p: s[:n] + _relleno(s, n, p))


def like(c, p): return _Col(_X.Like(_c(c), _c(p)))
def ilike(c, p): return _Col(_X.Like(_c(c), _c(p), True))
def rlike(c, p): return _Col(_X.RLike(_c(c), _c(p)))
def contains(a, b): return _Col(_c(a)).contains(_Col(_c(b)))
def startswith(a, b): return _Col(_c(a)).startswith(_Col(_c(b)))
def endswith(a, b): return _Col(_c(a)).endswith(_Col(_c(b)))
regexp = rlike


# --- elegir y sortear
def greatest(*c): return _Col(_X.Extremo("greatest", [_c(x) for x in c], _bi.max))
def least(*c): return _Col(_X.Extremo("least", [_c(x) for x in c], _bi.min))
def rand(seed=None): return _Col(_Sorteo(_semilla(_py(seed))))


# --- nulos
def coalesce(*c): return _Col(_X.Union([_c(x) for x in c]))
def nvl(col1, col2): return _Col(_X.Union([_c(col1), _c(col2)], "nvl"))
def ifnull(col1, col2): return _Col(_X.Union([_c(col1), _c(col2)], "ifnull"))
def zeroifnull(col): return _Col(_X.Union([_c(col), _X.Lit(0)], "zeroifnull", 1))
def nullif(col1, col2): return _Col(_X.NuloSi(_c(col1), _c(col2)))
def nullifzero(col): return _f("nullifzero", [col], _igual, lambda x: x or None, nulo=True)
def equal_null(col1, col2): return _Col(_X.Fun("equal_null", [_c(col1), _c(col2)], _X.BOOL, lambda a, b: _X.medida(a) == _X.medida(b), False, nulo=False))
def isnan(col): return _Col(_X.Fun("isnan", [_c(col)], _X.BOOL, lambda x: _X.es_nan(_X.convertir(x, _DBL)), False, nulo=False))
def nanvl(col1, col2): return _Col(_X.Fun("nanvl", [_c(col1), _c(col2)], _DBL, lambda a, b: _X.convertir(b, _DBL) if _X.es_nan(a) else _X.convertir(a, _DBL), False))
def try_divide(left, right): return _Col(_X.DivSegura(_c(left), _c(right)))


def nvl2(col1, col2, col3):
    a, b, c = _c(col1), _c(col2), _c(col3)
    e = _X.Caso([(_X.NoNulo(a), b)], c)
    return _Col(_X.Fun("nvl2", [e], _igual, lambda x: x, rotulo=f"nvl2({a.nombre()}, {b.nombre()}, {c.nombre()})",
                       reps=f"nvl2({a.rep()}, {b.rep()}, {c.rep()})"))


def isnull(c): return _Col(_X.EsNulo(_c(c)))
def isnotnull(c): return _Col(_X.NoNulo(_c(c)))


# --- fechas
def _fecha(x): return _X.convertir(x, _DATE)
def current_date(): return _f("current_date", [], _DATE, _dt.date.today, nulo=False)
def current_timestamp(): return _f("current_timestamp", [], _Ts(), _dt.datetime.now, nulo=False)


def to_date(c, fmt=None):
    if fmt is not None: raise _NoSim("to_date() con formato")
    return _f("to_date", [c], _DATE, _fecha)


def year(c): return _f("year", [c], _INT, lambda x: _fecha(x).year)
def month(c): return _f("month", [c], _INT, lambda x: _fecha(x).month)
def dayofmonth(c): return _f("dayofmonth", [c], _INT, lambda x: _fecha(x).day)
def dayofweek(c): return _f("dayofweek", [c], _INT, lambda x: _fecha(x).isoweekday() % 7 + 1)
def datediff(a, b): return _f("datediff", [a, b], _INT, lambda x, y: (_fecha(x) - _fecha(y)).days)
def date_add(c, n): return _f("date_add", [c, lit(n)], _DATE, lambda x, n: _fecha(x) + _dt.timedelta(n))
def date_sub(c, n): return _f("date_sub", [c, lit(n)], _DATE, lambda x, n: _fecha(x) - _dt.timedelta(n))


# --- listas
def array(*c): return _f("array", c, lambda *t: _Arr(t[0]), lambda *v: list(v), propaga=False, nulo=False)
def size(c): return _f("size", [c], _INT, len)
def explode(c): return _Col(_Explota(_c(c)))


_PENDIENTES = {"udf", "pandas_udf", "broadcast", "row_number", "rank", "dense_rank", "lag", "lead", "ntile", "window",
               "to_timestamp", "date_format", "date_trunc", "trunc", "months_between", "add_months", "last_day",
               "regexp_replace", "regexp_extract", "split", "translate", "from_json", "to_json", "struct",
               "create_map", "grouping", "monotonically_increasing_id", "randn", "hash", "sha2", "md5",
               "spark_partition_id", "input_file_name", "hour",
               "minute", "second", "weekofyear", "quarter", "percentile_approx", "corr", "array_contains", "pow",
               "bround", "format_number", "posexplode", "explode_outer", "element_at",
               "median", "mode", "unix_timestamp", "from_unixtime"}


def __getattr__(n):
    if n in _PENDIENTES: raise _NoSim(f"F.{n}()")
    raise AttributeError(f"module 'pyspark.sql.functions' has no attribute '{n}'")
