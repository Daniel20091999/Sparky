"""Funciones de columna. Lo que falta avisa de que existe en Spark real.

Este modulo redefine sum, max, min, round y abs: dentro se usan siempre los de _bi.
"""
import bisect as _bis
import builtins as _bi
import datetime as _dt
import functools as _ft
import hashlib as _hl
import math as _m
import re as _re
import zlib as _zl
from fractions import Fraction as _Frac
from decimal import ROUND_CEILING as _ARR, ROUND_FLOOR as _ABA, ROUND_HALF_EVEN as _HE, ROUND_HALF_UP as _HU, Decimal as _D

from pyspark.errors import (AnalysisException as _Analisis, ArithmeticException as _Aritmetica, DateTimeException as _Fecha, UnsupportedOperationException as _NoVale, ArrayIndexOutOfBoundsException as _Indice, IllegalArgumentException as _Argumento,
                            NoSimulado as _NoSim, PySparkTypeError as _ErrTipo, PySparkValueError as _ErrValor, RegexException as _Regex, SparkRuntimeException as _Ejecucion)
from pyspark.sql import _anidados as _A, _cifrado as _K, _json as _J, window as _V, _expr as _X, _fechas as _T, _regex as _R, _resumen as _S
from pyspark.sql._nucleo import Column as _Col, _c as _columna, _e, Sorteo as _Sorteo, Campana as _Campana, Uuid as _Uuid, _semilla
from pyspark.sql.types import (ArrayType as _Arr, BinaryType as _BinT, StringType as _StrT, DateType as _Date, DecimalType as _Dec, DoubleType as _Dbl, FloatType as _FloT, Flotante as _Flo,
                               IntegerType as _Int, MapType as _Map, NullType as _Nada, StructField as _Campo, StructType as _Estr, LongType as _Long, StringType as _Str, VariantType as _Var,
                               TimestampNTZType as _Ntz, TimestampType as _Ts, ENTEROS as _ENT, DataType as _Tipo)

_LITERALES = {"lag", "lead", "nth_value", "round", "bround", "ceil", "floor", "ceiling", "format_number", "substring", "lpad", "rpad", "date_format", "percentile", "percentile_approx", "approx_percentile", "listagg", "string_agg", "listagg_distinct", "string_agg_distinct", "approx_count_distinct", "mode", "first", "last", "any_value", "from_json", "from_csv", "json_tuple", "variant_get", "try_variant_get", "array_repeat", "array_append", "array_prepend", "array_insert"}   # argumentos python, no columnas
_NO_SQL = {"udf", "pandas_udf", "udtf", "call_udf", "call_function", "PandasUDFType", "col", "column", "lit", "expr", "asc", "desc", "when", "broadcast"}
_BIN = _BinT()
_INT, _LONG, _DBL, _STR, _DATE, _TS, _NTZ = _Int(), _Long(), _Dbl(), _Str(), _Date(), _Ts(), _Ntz()
_FALTA = object()
_Flo_t = _FloT()


def _c(c):
    if isinstance(c, _X.Expr): return c
    if isinstance(c, (str, _Col)): return _columna(c)
    raise _ErrTipo("NOT_EXPECTED_TYPE", f"Argument `col` should be Column or str, got {type(c).__name__}.")


def _f(nom, cols, tipo, fn, **k): return _Col(_X.Fun(nom, [_c(c) for c in cols], tipo, fn, **k))
def _py(v): return v if not isinstance(v, _Col) else v._e.v if isinstance(v._e, _X.Lit) else v._e


def col(n): return _Col(_X.Col(n))
column = col
def lit(v): return v if isinstance(v, _Col) else _Col(_X.Lit(v))
def expr(s): return _Col(_X.analizar(s, True), txt=s)
def broadcast(df):
    """Marca una tabla pequeña para que el join la copie en cada nodo en vez de repartir las dos."""
    return df.hint("broadcast")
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
def _num(v): return [_X.convertir(x, _DBL) if isinstance(x, str) else x.timestamp() if isinstance(x, _dt.datetime) else x for x in v]


def _mas(a, b): return a + b if -2 ** 62 < a < 2 ** 62 and -2 ** 62 < b < 2 ** 62 else _X.entero(a + b, _LONG, "try_add")          # desborda aunque el total final quepa


def _total(v):
    """Suma de las sumas de cada particion. Con double el orden cambia los ultimos decimales, y aqui es el de Spark."""
    def suma(l): return _ft.reduce(_X.CTX.add, l) if isinstance(l[0], _D) else _ft.reduce(_mas if isinstance(l[0], int) else lambda a, b: a + b, l)      # sum() de Python compensa el error; Spark, no
    v = [suma(l) for l in ([x for x in _num(l) if x is not None] for l in v) if l]
    return suma(v) if v else None


def _suma(v):
    r = _total(v)
    if isinstance(r, _D): return _X.decimal(r, _Dec(38, _bi.max(0, -r.as_tuple().exponent)))
    return r if not isinstance(r, int) or isinstance(r, bool) else _X.entero(r, _LONG, "try_add")


def _tsum(t):
    if isinstance(t, _ENT): return _LONG
    return _Dec(_bi.min(38, t.precision + 10), t.scale) if isinstance(t, _Dec) else _DBL


def _tavg(t):
    return _Dec(_bi.min(38, t.precision + 4), _bi.min(38, t.scale + 4)) if isinstance(t, _Dec) else _DBL


def _media(v):
    r, n = _total([[float(x) if isinstance(x, int) else x for x in l] for l in v]), _bi.sum(len(l) for l in v)          # avg suma con decimales: no desborda
    if r is None: return None
    return _X.a_escala(_X.CTX.divide(r, _D(n)), _bi.min(38, 4 - v[0][0].as_tuple().exponent)) if isinstance(r, _D) else float(r) / n


def _sin_fallo(fn):
    """try_sum y try_avg: si la suma no cabe, un nulo."""
    def f(v):
        try: return fn(v)
        except _Aritmetica: return None
    return f


def count(c):
    if isinstance(c, str) and c == "*":
        _c(c)
        r = _Col(_X.Agr("count", _X.Lit(1), _entero, len, con_nulos=True, rotulo="count(1)", reps="count(*)", vacio=True))
        r._e.estrella = True
        return r
    return _agr("count", c, _entero, len, vacio=True)


def count_distinct(c, *m):
    if m:
        cs = [_c(x) for x in (c, *m)]                  # una fila con algun nulo no cuenta
        e = _X.Fun("struct", cs, lambda *t: _LONG, lambda *v: v, rotulo=", ".join(x.nombre() for x in cs))
        return _agr("count", _Col(e), _entero, len, distinto=True, vacio=True, reps=f"count({', '.join(x.rep() for x in cs)})")
    return _agr("count", c, _entero, len, distinto=True, vacio=True)


countDistinct = count_distinct


def approx_count_distinct(col, rsd=None):
    """Recuento con un margen de error, por defecto del 5 %. Da el mismo numero que Spark."""
    c, margen = _c(col), .05 if rsd is None else _py(rsd)

    def tipo(t):
        if _S.bits(margen) < 4: raise _Analisis("FAILED_FUNCTION_CALL", "Failed preparing of the function `approx_count_distinct` for call. Please, double check function's arguments.", "38000")
        r._e.corto = isinstance(t, (*_ENT[:3], _Date)) or t == _X.BOOL
        return _LONG
    r = _agr("approx_count_distinct", c, tipo, lambda v: _S.aproximado(v, margen, r._e.corto), vacio=True,
             reps=f"approx_count_distinct({c.rep()}{'' if rsd is None else f', {rsd}'})")
    return r


approxCountDistinct = approx_count_distinct


def _sumable(nom, c, tipo, fn):
    def tipar(t):
        if t in (_DATE, _X.BOOL): _X._pide(r._e, 0, '"NUMERIC" or "ANSI INTERVAL"', r._e.hijos[0], t)
        return tipo(t)
    r = _agr(nom, c, tipar, fn, partes=True)
    return r


def sum(c): return _sumable("sum", c, _tsum, _suma)
def sum_distinct(c): return _agr("sum", c, _tsum, lambda v: _suma([v]), distinto=True)
sumDistinct = sum_distinct
def avg(c): return _sumable("avg", c, _tavg, _media)
mean = avg
def try_sum(col): return _sumable("try_sum", col, _tsum, _sin_fallo(_suma))
def try_avg(col): return _sumable("try_avg", col, _tavg, _sin_fallo(_media))
def max(c): return _agr("max", c, _igual, lambda v: _bi.max(v, default=None, key=_X.medida))
def min(c): return _agr("min", c, _igual, lambda v: _bi.min(v, default=None, key=_X.medida))


def _punta(nom, c, ignora, i): return _agr(nom, c, _igual, lambda v: v[i] if v else None, con_nulos=not ignora, reps=f"{nom}({_c(c).rep()}, {str(bool(ignora)).lower()})")
def first(col, ignorenulls=False): return _punta("first", col, ignorenulls, 0)
def last(col, ignorenulls=False): return _punta("last", col, ignorenulls, -1)
def first_value(col, ignoreNulls=False): return _punta("first_value", col, ignoreNulls, 0)
def last_value(col, ignoreNulls=False): return _punta("last_value", col, ignoreNulls, -1)
def any_value(col, ignoreNulls=False): return _agr("any_value", col, _igual, lambda v: v[0] if v else None, con_nulos=not ignoreNulls)
def collect_list(col): return _agr("collect_list", col, lambda t: _Arr(t, False), list, vacio=True)
def array_agg(col): return _agr("collect_list", col, lambda t: _Arr(t, False), list, vacio=True, reps=f"array_agg({_c(col).rep()})")
def collect_set(col): return _agr("collect_set", col, lambda t: _Arr(t, False), lambda v: list(dict.fromkeys(map(_X.igualar, v))), vacio=True)


def _si_no(nom, c, fn, tipo=_X.BOOL, **k):
    """Agregacion de una condicion."""
    def tipar(t):
        if t not in (_X.BOOL, _STR, _X.NullType()): _X._pide(r._e, 0, '"BOOLEAN"', r._e.hijos[0], t)
        return tipo
    r = _agr(nom, c, tipar, lambda v: fn([_X.convertir(x, _X.BOOL) for x in v]), **k)
    return r


def bool_or(col): return _si_no("bool_or", col, lambda v: any(v) if v else None)
def bool_and(col): return _si_no("bool_and", col, lambda v: all(v) if v else None)
def some(col): return _si_no("some", col, lambda v: any(v) if v else None)
def every(col): return _si_no("every", col, lambda v: all(v) if v else None)
def count_if(col): return _si_no("count_if", col, _bi.sum, _LONG, vacio=True)


def _extremo_por(nom, a, b, elige):
    def fn(v):
        v = [x for x in v if x[1] is not None]
        return elige(v, key=lambda x: _X.medida(x[1]))[0] if v else None
    return _Col(_X.Agr(nom, _X.Par(_c(a), _c(b)), _igual, fn))


def max_by(col, ord): return _extremo_por("max_by", col, ord, _bi.max)
def min_by(col, ord): return _extremo_por("min_by", col, ord, _bi.min)


# dispersion
def _disp(nom, c, fn): return _agr(nom, c, _doble, lambda v: fn([_num(l) for l in v]), partes=True)
def stddev(col): return _disp("stddev", col, lambda v: _S.varianza(v, raiz=True))
def std(col): return _disp("std", col, lambda v: _S.varianza(v, raiz=True))
def stddev_samp(col): return _disp("stddev_samp", col, lambda v: _S.varianza(v, raiz=True))
def stddev_pop(col): return _disp("stddev_pop", col, lambda v: _S.varianza(v, False, True))
def variance(col): return _disp("variance", col, _S.varianza)
def var_samp(col): return _disp("var_samp", col, _S.varianza)
def var_pop(col): return _disp("var_pop", col, lambda v: _S.varianza(v, False))
def skewness(col): return _disp("skewness", col, _S.asimetria)
def kurtosis(col): return _disp("kurtosis", col, _S.curtosis)
def product(col): return _disp("product", col, lambda v: _ft.reduce(lambda a, b: a * b, (float(x) for l in v for x in l)) if v else None)
def _dos(nom, a, b, fn): return _Col(_X.Agr(nom, _X.Par(_c(a), _c(b), True), _DBL, fn, partes=True))
def corr(col1, col2): return _dos("corr", col1, col2, _S.correlacion)
def covar_samp(col1, col2): return _dos("covar_samp", col1, col2, _S.covarianza)
def covar_pop(col1, col2): return _dos("covar_pop", col1, col2, lambda v: _S.covarianza(v, False))


# percentiles y moda
def _porcentajes(p):
    """El porcentaje, o varios, como valores de Python y como los escribe Spark."""
    p = _X._valor_fijo(p._e) if isinstance(p, _Col) else p
    if isinstance(p, _Col): raise _NoSim("Un percentil que cambia en cada fila")
    varios = isinstance(p, (list, tuple))
    return list(p) if varios else [p], varios, "array(" + ", ".join(map(str, p)) + ")" if varios else str(p)


def _percentil(nom, col, percentage, resto, tipo, fn, partes=False):
    c, (ps, varios, texto) = _c(col), _porcentajes(percentage)

    def tipar(t):
        if any(not 0 <= p <= 1 for p in ps):
            raise _Analisis("DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE", f'Cannot resolve "{r._e.nombre()}" due to data type mismatch: The percentage must be between [0.0, 1.0] '
                            f"(current value = {','.join(f'{float(p)}D' for p in ps)}).", "42K09")
        if _X.es_fecha(t) and nom in ("percentile", "median"): raise _NoSim(f"{nom}() con fechas (usa percentile_approx)")
        x = tipo(_DBL if t == _STR else t)
        return _Arr(x, False) if varios else x

    def final(v):
        x = fn(v, ps)
        return x if x is None or varios else x[0]
    r = _agr(nom, c, tipar, final, partes=partes, rotulo=f"{nom}({c.nombre()}, {texto}, {resto})", reps=f"{nom}({c.rep()}, {texto}, {resto})")
    return r


def _exactos(v, ps):
    v = sorted(_num(v), key=_X.medida)
    return [_S.exacto(v, p) for p in ps] if v else None


def percentile(col, percentage, frequency=1):
    """El percentil exacto. `frequency` es cuantas veces cuenta cada fila."""
    f = _py(frequency)
    if not isinstance(f, int): raise _NoSim("percentile() con una columna de frecuencias")
    return _percentil("percentile", col, percentage, f, _doble, lambda v, ps: _exactos([x for x in v for _ in range(f)], ps))


def median(col):
    r = _percentil("median", col, .5, 1, _doble, _exactos)
    r._e.rotulo, r._e.reps = f"median({_c(col).nombre()})", f"median({_c(col).rep()})"
    return r


def _aprox(nom, col, percentage, accuracy):
    n = _py(accuracy)
    def fn(v, ps):
        q = _S.cuantiles([_num(l) if isinstance(l[0], str) else l for l in v], 1 / n, _X.medida)
        return q.varios(ps)
    return _percentil(nom, col, percentage, n, _igual, fn, True)


def percentile_approx(col, percentage, accuracy=10000): return _aprox("percentile_approx", col, percentage, accuracy)
def approx_percentile(col, percentage, accuracy=10000): return _aprox("approx_percentile", col, percentage, accuracy)


def _percentil_en_orden(nom, p, orden):
    """percentile_cont(p) y percentile_disc(p) WITHIN GROUP (ORDER BY columna), que solo existen en SQL."""
    ps, varios, texto = _porcentajes(p)
    def fn(v):
        v = sorted(_num(v), key=_X.medida, reverse=not orden.asc)
        r = [_S.exacto(v, x) if nom.endswith("cont") else float(v[_bi.max(_m.ceil(x * len(v)), 1) - 1]) for x in ps] if v else None
        return r and (r if varios else r[0])
    return _agr(nom, _Col(orden.e), _Arr(_DBL, False) if varios else _DBL, fn,
                rotulo=f"{nom}({texto}) WITHIN GROUP (ORDER BY {orden.e.nombre()}{'' if orden.asc else ' DESC'})")


def mode(col, deterministic=False):
    """El valor mas repetido. Con empate, uno cualquiera: con deterministic=True, el menor."""
    d, c = _py(deterministic), _c(col)
    def fn(v):
        n = {}
        for x in map(_X.igualar, v): n[x] = n.get(x, 0) + 1
        if not n: return None
        tope = _bi.max(n.values())
        mas = [x for x in n if n[x] == tope]
        return _bi.min(mas, key=_X.medida) if d else mas[0]
    return _agr("mode", c, _igual, fn, rotulo=f"mode() WITHIN GROUP (ORDER BY {c.nombre()} DESC)" if d else None, reps=f"mode({c.rep()}, {str(bool(d)).lower()})")


# juntar textos
def _unir(nom, col, delimiter, distinto=False):
    c, d = _c(col), None if delimiter is None else _ex(delimiter)

    def tipo(t):
        if d is not None and not isinstance(d, _X.Lit):
            raise _Analisis("DATATYPE_MISMATCH.NON_FOLDABLE_INPUT", f'Cannot resolve "{r._e.nombre()}" due to data type mismatch: the input `delimiter` should be a foldable "STRING" '
                            f'expression; however, got "{d.nombre()}".', "42K09")
        return _STR
    sep = getattr(d, "v", "") or ""
    r = _agr(nom, c, tipo, lambda v: sep.join(map(_X.texto, v)) if v else None, distinto=distinto,
             rotulo=f"{nom}({'DISTINCT ' if distinto else ''}{c.nombre()}, {'NULL' if d is None else d.nombre()})",
             reps=f"{nom}({c.rep()}{'' if d is None else f', {d.rep()}'})")
    return r


def listagg(col, delimiter=None): return _unir("listagg", col, delimiter)
def string_agg(col, delimiter=None): return _unir("string_agg", col, delimiter)
def listagg_distinct(col, delimiter=None): return _unir("listagg", col, delimiter, True)
def string_agg_distinct(col, delimiter=None): return _unir("string_agg", col, delimiter, True)


# subtotales
def grouping(col): return _Col(_X.Agrupado("grouping", [_c(col)]))
def grouping_id(*cols): return _Col(_X.Agrupado("grouping_id", [_c(c) for c in cols]))


# --- numeros
def _exacto(x): return _D(repr(float(x)) if isinstance(x, float) else x)
def _fn(nom, c, fn, tipo=None, mas=(), **k): return _Col(_X.Numerica(nom, [_c(c), *map(_ex, mas)], fn, tipo, **{"nulo": True, **k}))


def _tipo_redondo(t, n):
    """Tipo de un decimal redondeado a n decimales: una cifra mas, por si 99.9 pasa a ser 100."""
    if n < 0: return _Dec(_bi.min(38, _bi.max(t.precision - t.scale + 1, 1 - n)), 0)
    s = _bi.min(t.scale, n)
    return _Dec(_bi.min(38, t.precision - t.scale + 1 + s), s)


def _redondeo(nom, c, scale, modo):
    n = _py(scale)
    if isinstance(n, (str, _X.Expr)):                 # tiene que ser un numero fijo, no una columna
        def malo(t): raise _Analisis("DATATYPE_MISMATCH.NON_FOLDABLE_INPUT", f'Cannot resolve "{r._e.nombre()}" due to data type mismatch: the input `scale` should be a foldable '
                                     f'"INT" expression; however, got "{r._e.hijos[1].nombre()}".', "42K09")
        r = _fn(nom, c, None, malo, [_c(n)])
        return r

    def fn(x, t, _):
        if isinstance(x, float) and (not _m.isfinite(x) or x == 0): return x or 0.0
        if isinstance(x, int) and n >= 0: return x
        r = _exacto(x).quantize(_D(1).scaleb(-n), modo, _X.CTX)
        if isinstance(x, _D): return _X.decimal(r, _tipo_redondo(t, n))
        return type(x)(r) if isinstance(x, float) else _X.entero(int(r), t, texto="Overflow")
    return _fn(nom, c, fn, lambda t: _tipo_redondo(t, n) if isinstance(t, _Dec) else t, [n])


def round(col, scale=0): return _redondeo("round", col, scale, _HU)
def bround(col, scale=0): return _redondeo("bround", col, scale, _HE)


def _extremo_entero(nom, c, scale, modo):
    """ceil y floor. Con un segundo dato, los decimales que se conservan, y entonces el resultado es siempre decimal."""
    if scale is None:
        def fn(x, t): return _X.decimal(x.quantize(_D(1), modo, _X.CTX), _tipo_redondo(t, 0)) if isinstance(x, _D) else _X.convertir(_m.ceil(x) if modo == _ARR else _m.floor(x), _LONG)
        return _fn(nom.upper(), c, fn, lambda t: _tipo_redondo(t, 0) if isinstance(t, _Dec) else _LONG)
    n = _py(scale)
    def base(t): return t if isinstance(t, _Dec) else _X.a_decimal(t) if isinstance(t, _ENT) else _Dec(14, 7) if t == _Flo_t else _Dec(30, 15)
    return _fn(nom, c, lambda x, t, _: _X.decimal(_exacto(x).quantize(_D(1).scaleb(-n), modo, _X.CTX), _tipo_redondo(base(t), n)), lambda t: _tipo_redondo(base(t), n), [n])


def ceil(col, scale=None): return _extremo_entero("ceil", col, scale, _ARR)
def floor(col, scale=None): return _extremo_entero("floor", col, scale, _ABA)
def ceiling(col, scale=None):
    r = ceil(col, scale)
    r._e.nom = "ceiling"
    return r


def abs(col): return _fn("abs", col, lambda x, t: _X.entero(_bi.abs(x), t) if isinstance(x, int) else _bi.abs(x), nulo=None)
def negative(col): return _Col(_X.Neg(_c(col)))
def positive(col): return _fn("positive", col, lambda x, t: x, nulo=None, rotulo=f"(+ {_c(col).nombre()})")
def signum(col): return _fn("SIGNUM", col, lambda x, t: float((x > 0) - (x < 0)), _DBL)
def sign(col): return _fn("sign", col, lambda x, t: float((x > 0) - (x < 0)), _DBL)


def _mate(nom, c, fn):
    """Funcion matematica: siempre calcula con double."""
    return _fn(nom, c, lambda x, t: fn(float(x)), _DBL)


def rint(col): return _mate("rint", col, lambda x: float(_bi.round(x)) if _m.isfinite(x) else x)
def sqrt(col): return _mate("SQRT", col, lambda x: _m.sqrt(x) if x >= 0 else _m.nan)
def _cbrt(x):
    """math.cbrt falla en la última cifra según el sistema (en Linux, cbrt(27) no da 3): se elige el vecino más cercano."""
    r = _m.cbrt(x)
    if not r or not _m.isfinite(r) or _bi.abs(x) < 1e-290: return r
    return _bi.min((_m.nextafter(r, -_m.inf), r, _m.nextafter(r, _m.inf)), key=lambda c: _bi.abs(_Frac(c) ** 3 - _Frac(x)))
def cbrt(col): return _mate("CBRT", col, _cbrt)
def exp(col): return _mate("EXP", col, lambda x: _m.exp(x) if x < 709.78 else _m.inf)
def _log(f): return lambda x: f(x) if x > 0 else None
def ln(col): return _mate("ln", col, _log(_m.log))
def log2(col): return _mate("LOG2", col, _log(_m.log2))
def log10(col): return _mate("LOG10", col, _log(_m.log10))


def log(arg1, arg2=None):
    if arg2 is None: return ln(arg1)
    return _f("LOG", [_n(arg1) if not isinstance(arg1, float) else lit(arg1), arg2], _DBL, lambda b, x: _m.log(x) / _m.log(b) if x > 0 and b > 0 else None, nulo=True)


def _potencia(nom, a, b):
    def fn(x, y):
        x, y = _X.convertir(x, _DBL), _X.convertir(y, _DBL)
        if x is None or y is None: return None
        try: return _m.pow(x, y)
        except OverflowError: return _m.inf
        except ValueError: return _m.inf if x == 0 else _m.nan
    def num(v): return lit(float(v)) if isinstance(v, (int, float)) else _c(v)
    ns = [_ex(v) if isinstance(v, (int, float)) else _c(v) for v in (a, b)]
    return _Col(_X.Fun(nom, ns, _DBL, fn))


def pow(col1, col2): return _potencia("POWER", col1, col2)
def power(col1, col2): return _potencia("POWER", col1, col2)


def factorial(col):
    return _fn("factorial", col, lambda x, t: _m.factorial(int(x)) if 0 <= x <= 20 else None, _LONG)


def typeof(col):
    """El nombre del tipo, como dato."""
    class _Tipo(_X.Fun):
        def tipo(self, esq): self.de = self.hijos[0].tipo(esq); return _STR
        def ev(self, f): return self.de.simple
    return _Col(_Tipo("typeof", [_c(col)], _STR, None, nulo=False))


# las que dan un nulo donde las otras dan un error
def _segura(nom, op, a, b): return _Col(_X.Segura(nom, op, _c(a), _c(b)))
def try_add(left, right): return _segura("try_add", "+", left, right)
def try_subtract(left, right): return _segura("try_subtract", "-", left, right)
def try_multiply(left, right): return _segura("try_multiply", "*", left, right)
def try_divide(left, right): return _segura("try_divide", "/", left, right)
def try_mod(left, right): return _segura("try_mod", "%", left, right)


def _mod(a, b):
    e = _X.Arit("%", _c(a), _c(b))
    e.nom = "mod"
    return _Col(e)


def pmod(dividend, divisor):
    def fn(a, b):
        if b == 0:
            if not _X.Modo.ansi: return None
            raise _Aritmetica("REMAINDER_BY_ZERO", f"Remainder by zero. Use `try_mod` to tolerate divisor being 0 and return NULL instead. {_X.SALTAR}.", "22012")
        r = a - _X.CTX.multiply(b, (a / b).to_integral_value(_ABA)) if isinstance(a, _D) or isinstance(b, _D) else a % b
        return r
    return _f("pmod", [_n(dividend), _n(divisor)], lambda a, b: _X.comun(a, b), fn, nulo=True)


# --- numeros como texto
def format_number(col, d):
    if not isinstance(_py(d), int): raise _ErrTipo("NOT_EXPECTED_TYPE", f"Argument `d` should be int, got {type(d).__name__}.")
    return _con_miles(col, d)


def _con_miles(col, d):
    """Separa los miles con comas y redondea al par, con el valor exacto del double: 2.675 es 2.67499..., asi que da 2.67."""
    c, n = _c(col), _py(d)

    def tipo(t):
        if not isinstance(c.tipo(r._esq), _X.NumericType): _X._pide(r._e, 0, '"NUMERIC"', c, c.tipo(r._esq))
        return _STR

    def fn(x, t, *_):
        k, miles, ceros = n, ",", 1
        if isinstance(n, str):
            m = _re.fullmatch(r"([#,0]+)(?:\.(0*))?", n)
            if not m: raise _NoSim(f"format_number() con el formato {n}")
            k, miles, ceros = len(m[2] or ""), "," if "," in n else "", _bi.max(1, m[1].count("0"))
        if k < 0: return None
        if isinstance(x, float) and not _m.isfinite(x): return "NaN" if x != x else "∞" if x > 0 else "-∞"
        q = _D(x).quantize(_D(1).scaleb(-k), _HE, _X.CTX)
        ent, _, dec = f"{_bi.abs(q):f}".partition(".")
        ent = ent.zfill(ceros)
        return ("-" if x < 0 else "") + (f"{int(ent):,}" if miles else ent) + (f".{dec}" if dec else "")

    class _Formato(_X.Numerica):
        def tipo(self, esq): r._esq = esq; return super().tipo(esq)
    r = _Col(_Formato("format_number", [c, _ex(d)], fn, tipo, nulo=True))
    return r


def _plantilla(p):
    """Trozos de un formato de to_number: signo, moneda, cifras enteras y decimales."""
    q = p.upper().replace("G", ",").replace("D", ".")
    m = _re.fullmatch(r"(MI|S)?(\$)?([09,]*)(?:\.([09]*))?(MI|S|PR)?", q)
    if not _re.search("[09]", q): raise _Analisis("INVALID_FORMAT.WRONG_NUM_DIGIT", f"The format is invalid: '{p.upper()}'. The format string requires at least one number digit.", "42601")
    if "." in q and "," in q.split(".", 1)[1]:
        raise _Analisis("INVALID_FORMAT.THOUSANDS_SEPS_MUST_BEFORE_DEC", f"The format is invalid: '{p.upper()}'. Thousands separators (, or G) may not appear after the decimal point in the number format.", "42601")
    if not m: raise _NoSim(f"El formato {p}")
    return m[1] or m[5] or "", bool(m[2]), m[3], m[4] or "", bool(m[1])


def _tipo_plantilla(p):
    _, _, ent, dec, _ = _plantilla(p)
    n = len(ent.replace(",", ""))
    return _Dec(n + len(dec), len(dec))


def _lee_numero(s, p):
    signo, moneda, ent, dec, _ = _plantilla(p)
    x, neg = s.strip(" "), False
    if signo == "PR" and x[:1] == "<" and x[-1:] == ">": x, neg = x[1:-1], True
    elif signo and signo != "PR":
        for lado in (0, -1):
            if x and x[lado] in "+-": neg = x[lado] == "-"; x = x[1:] if lado == 0 else x[:-1]; break
    if moneda:
        if x[:1] != "$": return None
        x = x[1:]
    m = _re.fullmatch(r"([\d,]*)(?:\.(\d*))?", x, _re.A)
    if not m or not _re.search(r"\d", x) or len(m[2] or "") > len(dec): return None
    a, b = m[1].split(",")[::-1], ent.split(",")[::-1]
    if len(a) > len(b) or any(len(i) > len(j) or j[:1] == "0" and len(i) != len(j) for i, j in zip(a, b)): return None
    if ent[:1] == "0" and len(m[1].replace(",", "")) != len(ent.replace(",", "")): return None
    r = _X.a_escala(_D((m[1].replace(",", "") or "0") + "." + (m[2] or "0")), len(dec))
    return -r if neg and r else r


def _a_numero(nom, col, format):
    p = _py(_Col(_c(format)))
    if not isinstance(p, str): p = "999"       # una columna: fallara al buscarla
    def fn(s, _):
        r = _lee_numero(s, p)
        if r is None and nom == "to_number":
            raise _Argumento("INVALID_FORMAT.MISMATCH_INPUT", f'The format is invalid: {p}. The input "STRING" {s} does not match the format.', "42601")
        return r
    return _t(nom, [_c(col), _c(format)], fn, _tipo_plantilla(p), **({"nulo": True} if nom != "to_number" else {}))


def to_number(col, format): return _a_numero("to_number", col, format)
def try_to_number(col, format): return _a_numero("try_to_number", col, format)


def to_char(col, format):
    """Un numero, o una fecha, con un formato. No redondea: si sobran cifras, salen almohadillas."""
    p, c = _py(_Col(_c(format))), _c(col)

    def fn(x, t, _):
        signo, moneda, ent, dec, delante = _plantilla(p)
        x = _exacto(x)
        a, _, b = f"{_bi.abs(x):f}".partition(".")
        a, b = "" if a == "0" else a, b.rstrip("0")
        if len(a) > len(ent.replace(",", "")) or len(b) > len(dec): return _re.sub("[09]", "#", p.replace(",", " ") if "," in p else p)
        cifras, sal = list(a.rjust(len(ent.replace(",", "")))), ""
        rellena = False
        for k in ent:
            if k == ",": sal += "," if sal.strip(" $") or rellena else " "; continue
            d = cifras.pop(0)
            if d == " " and (k == "0" or rellena): d, rellena = "0", True
            sal += d
        sal = ("$" if moneda else "") + sal + ("." + b.ljust(len(dec), "0") if dec else "")
        if dec and not a and not rellena: sal = sal.replace(" .", "0.")
        neg = x < 0
        if signo == "PR": return f"<{sal}>" if neg else sal + "  "
        if signo:
            s = "-" if neg else " " if signo == "MI" else "+"
            if not delante: return sal + s
            hueco = len(sal) - len(sal.lstrip(" "))
            return " " * hueco + s + sal[hueco:]
        return sal

    class _Texto(_X.Numerica):
        def tipo(self, esq):
            if _X.es_fecha(self.hijos[0].tipo(esq)): raise _NoSim("to_char() con fechas: usa date_format()")
            return super().tipo(esq)
        def nulo(self, esq): return self.hijos[0].nulo(esq) or not isinstance(self.hijos[0].tipo(esq), (_Dec, *_ENT))
    return _Col(_Texto("to_char", [c, _c(format)], fn, _STR))


to_varchar = to_char


# --- texto
def _n(v): return lit(v) if isinstance(v, int) else _c(v)          # posiciones: un numero, o una columna por nombre
def _ex(v): return v._e if isinstance(v, _Col) else v if isinstance(v, _X.Expr) else _X.Lit(v)


def _t(nom, hijos, fn, tipo=_STR, oculto="", rotulo=None, reps=None, crudo=False, bytes_=False, **k):
    """Funcion de texto: el primer dato llega ya como texto. `oculto` son argumentos que Spark solo muestra en la cabecera."""
    hijos = [_ex(h) for h in hijos]
    arg = ", ".join(h.nombre() for h in hijos)

    def tipar(*ts):
        t = ts[0]
        if not _X._atomico(t):
            raise _Analisis("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{e.nombre()}" due to data type mismatch: The first '
                            f'parameter requires the "STRING" type, however "{hijos[0].nombre()}" has the type "{t.sql}".', "42K09")
        if bytes_ and _X.Modo.ansi and not isinstance(t, (_StrT, _BinT, _Nada)): _X._pide(e, 0, '"BINARY"', hijos[0], t)
        return tipo
    e = _X.Fun(nom, hijos, tipar, lambda x, *v: fn(x if crudo and isinstance(x, bytes) else _X.convertir(x, _STR), *v), rotulo=rotulo or (f"{nom}({arg}{oculto})" if oculto else None), reps=reps, **k)
    return _Col(e)


def upper(c): return _t("upper", [_c(c)], str.upper)
def lower(c): return _t("lower", [_c(c)], str.lower)
def ucase(str): return _t("ucase", [_c(str)], lambda s: s.upper())
def lcase(str): return _t("lcase", [_c(str)], lambda s: s.lower())
def initcap(c): return _t("initcap", [_c(c)], lambda s: " ".join(p[:1].upper() + p[1:].lower() for p in s.split(" ")))
def length(c): return _t("length", [_c(c)], len, _INT, crudo=True)
def char_length(str): return _t("char_length", [_c(str)], len, _INT)
def character_length(str): return _t("character_length", [_c(str)], len, _INT)
def reverse(c):
    """Del reves: un texto o una lista."""
    r = _f("reverse", [c], lambda t: t if isinstance(t, _Arr) else _STR, lambda v: v[::-1] if isinstance(v, list) else _X.texto(v)[::-1])
    return r


def _recorte(nom, lado, c, x, fn):
    if x is None: return _t(nom, [_c(c)], lambda s: fn(s, " "))
    a, b = _c(c), _c(x)
    return _t(nom, [a, b], fn, rotulo=f"TRIM({lado} {b.nombre()} FROM {a.nombre()})", reps=f"{nom}({b.rep()}, {a.rep()})")


def trim(col, trim=None): return _recorte("trim", "BOTH", col, trim, lambda s, x: s.strip(x) if x else s)
def ltrim(col, trim=None): return _recorte("ltrim", "LEADING", col, trim, lambda s, x: s.lstrip(x) if x else s)
def rtrim(col, trim=None): return _recorte("rtrim", "TRAILING", col, trim, lambda s, x: s.rstrip(x) if x else s)
def btrim(str, trim=None):
    return _t("btrim", [_c(str)] if trim is None else [_c(str), _c(trim)], lambda s, x=" ": s.strip(x) if x else s)


class _Concat(_X.Fun):
    """Une textos, o listas si todos los datos lo son."""
    def tipo(self, esq):
        ts = [h.tipo(esq) for h in self.hijos]
        self.c = _STR
        if any(isinstance(t, _Arr) for t in ts):
            self.c = _ft.reduce(lambda a, b: a and _X.comun(a, b), ts)
            if not isinstance(self.c, _Arr) or any(isinstance(t, _Nada) for t in ts):
                _A.mal_tipo(self, "DATA_DIFF_TYPES", "Input to `concat` should all be the same type, but it's (" + " or ".join(f'"{(_STR if isinstance(t, _Nada) else t).sql}"' for t in ts) + ").")
        elif ts and all(isinstance(t, _BinT) for t in ts): self.c = _BIN
        return self.c

    def ev(self, f):
        v = [h.ev(f) for h in self.hijos]
        if None in v: return None
        if self.c is _BIN: return b"".join(v)
        return [x for l in v for x in _X.convertir(l, self.c)] if isinstance(self.c, _Arr) else "".join(_X.convertir(x, _STR) for x in v)


def concat(*c): return _Col(_Concat("concat", [_c(x) for x in c], _STR, None))


def concat_ws(sep, *c):
    def fn(s, *v): return None if s is None else s.join(_X.texto(y) for x in v if x is not None for y in (x if isinstance(x, list) else [x]) if y is not None)
    return _Col(_X.Fun("concat_ws", [sep._e if isinstance(sep, _Col) else _X.Lit(_py(sep)), *map(_c, c)], _STR, fn, propaga=False, nulo=False))


def _subcadena(s, p, n):
    i = p - 1 if p > 0 else len(s) + p if p < 0 else 0
    return s[_bi.max(i, 0):_bi.max(i + n, 0)]


def _relleno(s, n, p): return (p * n)[:n - len(s)] if len(s) < n else ""
def substring(str, pos, len): return _t("substring", [_c(str), _n(pos), _n(len)], _subcadena)
def lpad(col, len, pad): return _t("lpad", [_c(col), lit(len), lit(pad)], lambda s, n, p: _relleno(s, n, p) + s[:n])
def rpad(col, len, pad): return _t("rpad", [_c(col), lit(len), lit(pad)], lambda s, n, p: s[:n] + _relleno(s, n, p))
def left(str, len): return _t("left", [_c(str), _c(len)], lambda s, n: s[:_bi.max(n, 0)])
def right(str, len): return _t("right", [_c(str), _c(len)], lambda s, n: s[-n:] if n > 0 else "")
def repeat(col, n): return _t("repeat", [_c(col), _n(n)], lambda s, n: s * n)


def substr(str, pos, len=None):
    if len is None: return _t("substr", [_c(str), _c(pos)], lambda s, p: _subcadena(s, p, 2**31), oculto=", 2147483647")
    return _t("substr", [_c(str), _c(pos), _c(len)], _subcadena)


# --- partir, buscar y cambiar trozos
def _sin_cero(): raise _Ejecucion("INVALID_INDEX_OF_ZERO", "The index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1).", "22003")


def _parte(s, d, n):
    if n == 0: _sin_cero()
    p = s.split(d) if d else [s]
    return p[n - 1 if n > 0 else n] if _bi.abs(n) <= len(p) else ""


def _hasta(s, d, n):
    p = s.split(d) if d else [""]
    return d.join(p[:n] if n > 0 else p[n:]) if n and d else ""


def _solapa(s, r, p, n):
    n = len(r) if n < 0 else n
    return _subcadena(s, 1, p - 1) + r + _subcadena(s, p + n, len(s))


def split(str, pattern, limit=-1):
    def fn(s, p, n):
        try: return _R.separar(_R.compilar(p), s, n)
        except _R.Invalido: raise _Regex("", f"El patron '{p}' no es una expresion regular correcta.") from None
    return _t("split", [_c(str), pattern, _n(limit)], fn, _Arr(_STR, False))


def split_part(src, delimiter, partNum): return _t("split_part", [_c(src), _c(delimiter), _c(partNum)], _parte)
def substring_index(str, delim, count): return _t("substring_index", [_c(str), delim, count], _hasta)
def instr(str, substr): return _t("instr", [_c(str), substr], lambda s, x: s.find(x) + 1, _INT)


def _localiza(nom, x, s, p, rep):
    x, s = _ex(x), _c(s)
    return _Col(_X.Fun(nom, [x, s, lit(p)._e], _INT, lambda x, s, p: _X.texto(s).find(x, p - 1) + 1 if p > 0 else 0,
                       reps=f"{nom}({x.rep()}, {s.rep()})" if rep else None))


def locate(substr, str, pos=1): return _localiza("locate", substr, str, pos, False)
def position(substr, str, start=None): return _localiza("position", _c(substr), str, 1 if start is None else start, start is None)
def translate(srcCol, matching, replace):
    def fn(s, a, b): return s.translate({ord(c): b[i] if i < len(b) else None for i, c in reversed([*enumerate(a)])})
    return _t("translate", [_c(srcCol), matching, replace], fn)


def replace(src, search, replace=None):
    if replace is None: return _t("replace", [_c(src), _c(search)], lambda s, a: s.replace(a, "") if a else s, oculto=", ")
    return _t("replace", [_c(src), _c(search), _c(replace)], lambda s, a, b: s.replace(a, b) if a else s)


def overlay(src, replace, pos, len=-1): return _t("overlay", [_c(src), _c(replace), _n(pos), _n(len)], _solapa)


def mask(col, upperChar=None, lowerChar=None, digitChar=None, otherChar=None):
    def fn(s, *m):
        def cambia(c):
            r = m[0] if c.isupper() else m[1] if c.islower() else m[2] if c.isdigit() else m[3]
            return c if r is None else r
        return None if s is None else "".join(map(cambia, _X.texto(s)))
    c = _c(col)
    hijos = [c, *(_X.Lit(d) if x is None else _c(x) for x, d in ((upperChar, "X"), (lowerChar, "x"), (digitChar, "n"), (otherChar, None)))]
    return _Col(_X.Fun("mask", hijos, _STR, fn, propaga=False, nulo=True))


def levenshtein(left, right, threshold=None):
    def fn(a, b, tope=None):
        d = _X._distancia(_X.texto(a), _X.texto(b))
        return -1 if tope is not None and d > tope else d
    return _Col(_X.Fun("levenshtein", [_c(left), _c(right), *([] if threshold is None else [_ex(threshold)])], _INT, fn))


def soundex(col):
    def fn(s):
        s = s.upper() if s.isascii() else "".join(c.upper() if c.isascii() else c for c in s)
        if not s or not "A" <= s[0] <= "Z": return s
        codigo = dict(zip("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "01230127022455012623017202"))
        sal, ult = s[0], codigo[s[0]]
        for c in s[1:]:
            k = codigo.get(c)
            if k is None: ult = "0"
            elif k != "7":
                if k not in ("0", ult): sal += k
                ult = k
        return sal[:4].ljust(4, "0")
    return _t("soundex", [_c(col)], fn)


def ascii(col): return _t("ascii", [_c(col)], lambda s: ord(s[0]) if s else 0, _INT)
def char(col): return _f("char", [col], _STR, lambda n: "" if n < 0 else _bi.chr(n % 256))
def chr(n): return _f("chr", [n], _STR, lambda n: "" if n < 0 else _bi.chr(n % 256))
def md5(col): return _t("md5", [_c(col)], lambda s: _hl.md5(_K.en_bytes(s)).hexdigest(), crudo=True, bytes_=True)
def sha1(col, nom="sha1"): return _t(nom, [_c(col)], lambda s: _hl.sha1(_K.en_bytes(s)).hexdigest(), crudo=True, bytes_=True)
def sha(col): return sha1(col, "sha")
def _sha2(col, n): return _t("sha2", [_c(col), n], lambda s, n: _hl.new(f"sha{n or 256}", _K.en_bytes(s)).hexdigest() if n in (0, 224, 256, 384, 512) else None, crudo=True, bytes_=True, nulo=True if _py(n) not in (0, 224, 256, 384, 512) else None)
def sha2(col, numBits):
    if numBits not in (0, 224, 256, 384, 512): raise _ErrValor("VALUE_NOT_ALLOWED", "Value for `numBits` has to be amongst the following values: [0, 224, 256, 384, 512].")
    return _sha2(col, numBits)
def crc32(col): return _t("crc32", [_c(col)], lambda s: _zl.crc32(_K.en_bytes(s)), _LONG, crudo=True, bytes_=True)


# --- binarios y cifrado
def _bin(nom, hijos, fn, tipo=_BIN, crudos=None, nulo=True, **k):
    """Funcion que trabaja con bytes. Los `crudos` primeros argumentos deben ser binarios o textos."""
    hijos = [_ex(h) for h in hijos]
    n = len(hijos) if crudos is None else crudos

    def tipar(*ts):
        for i, t in enumerate(ts[:n]):
            if not isinstance(t, (_StrT, _BinT, _Nada)): _X._pide(e, i, '"BINARY"', hijos[i], t)
        return tipo
    e = _X.Fun(nom, hijos, tipar, fn, nulo=nulo, **k)
    return _Col(e)


def hex(col): return _Col(_X.Fun("hex", [_c(col)], _STR, _K.hexa))
def unhex(col): return _bin("unhex", [_c(col)], _K.deshexa, crudos=0)
def base64(col): return _bin("base64", [_c(col)], _K.a_base64, _STR, nulo=None)
def unbase64(col): return _bin("unbase64", [_c(col)], _K.de_base64, crudos=0, nulo=None)
def _juego(cs):
    if cs.lower() not in ("utf-8", "us-ascii", "iso-8859-1"): raise _NoSim(f"el juego de caracteres {cs}")
    return cs
def encode(col, charset): return _bin("encode", [_c(col), lit(charset)], _codifica, crudos=0)
def _codifica(s, cs):
    try: return _X.texto(s).encode(_juego(cs))
    except UnicodeEncodeError: raise _Ejecucion("MALFORMED_CHARACTER_CODING", f"Invalid value found when performing `encode` with {cs}", "22000") from None
def decode(col, charset): return _bin("decode", [_c(col), lit(charset)], lambda s, cs: _K.en_bytes(s).decode(_juego(cs), "replace"), _STR, 1)
def to_binary(col, format=None): return _bin("to_binary", [_c(col), *([] if format is None else [_c(format)])], _K.a_binario, crudos=0)
def try_to_binary(col, format=None): return _bin("try_to_binary", [_c(col), *([] if format is None else [_c(format)])], lambda s, f="hex": _K.a_binario(s, f, True), crudos=0)


def _con_omision(nom, args, omision, fn, **k):
    """Los argumentos que no se dan salen con su valor en el nombre de la columna. Al imprimirla, algunas los llevan entre comillas."""
    hs = [_X.Lit(d) if a is None else _c(a) for a, d in zip(args, omision)]
    dado = [h.rep() if a is not None else f"'{d}'" for h, a, d in zip(hs, args, omision)]
    return _bin(nom, hs, fn, reps=f"{nom}({', '.join(dado)})", **k)


def hmac(key, message, algorithm=None):
    return _bin("hmac", [_c(key), _c(message), _X.Lit("SHA-256") if algorithm is None else _c(algorithm)], _K.hmac, crudos=2,
                reps=f"hmac({_c(key).rep()}, {_c(message).rep()})" if algorithm is None else None)
def aes_encrypt(input, key, mode=None, padding=None, iv=None, aad=None):
    return _con_omision("aes_encrypt", [input, key, mode, padding, iv, aad], [None, None, "GCM", "DEFAULT", "", ""], _K.cifrar, crudos=2)
def aes_decrypt(input, key, mode=None, padding=None, aad=None):
    return _con_omision("aes_decrypt", [input, key, mode, padding, aad], [None, None, "GCM", "DEFAULT", ""], _K.descifrar, crudos=2)
def try_aes_decrypt(input, key, mode=None, padding=None, aad=None):
    return _con_omision("try_aes_decrypt", [input, key, mode, padding, aad], [None, None, "GCM", "DEFAULT", ""], _K.sin_fallar, crudos=2)


def current_user(): return _Col(_X.Fun("current_user", [], _STR, lambda: "alumno", nulo=False))
def session_user(): return _Col(_X.Fun("session_user", [], _STR, lambda: "alumno", nulo=False))
def user(): return _Col(_X.Fun("user", [], _STR, lambda: "alumno", nulo=False))


def _formatea(patron, *v):
    """format_string: el Formatter de Java."""
    it, sal, p = iter(v), [], 0
    for m in _re.finditer(r"%(?:(\d+)\$)?([-#+ 0,(]*)(\d+)?(?:\.(\d+))?([a-zA-Z%])", patron):
        i, mar, ancho, pre, k = m.groups()
        sal.append(patron[p:m.start()]); p = m.end()
        if k in "%n": sal.append("%" if k == "%" else "\n"); continue
        x, cero = v[int(i) - 1] if i else next(it, _FALTA), "0" in mar
        entero, real = isinstance(x, int) and not isinstance(x, bool), isinstance(x, float)
        if x is _FALTA or x is not None and (k in "dxX" and not entero or k in "fe" and not real):
            raise _Argumento("", f"Format specifier '{m[0]}'" if x is _FALTA else f"{k} != {'org.apache.spark.sql.types.Decimal' if isinstance(x, _D) else type(x).__name__}")
        if x is None or k in "sSbB":
            t = ("null" if x is None else _X.texto(x)) if k not in "bB" else "true" if x not in (None, False) else "false"
            t, cero = t if pre is None else t[:int(pre)], False
        elif k in "xX": t = f"{x if x >= 0 else x + (2**32 if x >= -2**31 else 2**64):x}"
        else:
            signo = "+" if "+" in mar else " " if " " in mar else ""
            n = x if k == "d" else _D(repr(x) if isinstance(x, float) else x).quantize(_D(1).scaleb(-int(pre or 6)), _HU) if k == "f" else x
            t = f"{n:{signo}{',' if ',' in mar else ''}{'d' if k == 'd' else 'f' if k == 'f' else f'.{pre or 6}e'}}"
        if k.isupper(): t = t.upper()
        n = int(ancho or 0)
        sal.append(t.ljust(n) if "-" in mar else (t[:1] + t[1:].zfill(n - 1) if t[:1] in "+-" and n else t.zfill(n)) if cero else t.rjust(n))
    return "".join(sal) + patron[p:]


def format_string(format, *cols): return _Col(_X.Fun("format_string", [_ex(format), *map(_c, cols)], _STR, _formatea, False, nulo=False))
def printf(format, *cols): return _Col(_X.Fun("printf", [_c(format), *map(_c, cols)], _STR, _formatea, False, nulo=False))


# --- expresiones regulares
def _patron(p, quien):
    try: return _R.compilar(p)
    except _R.Invalido:
        raise _Ejecucion("INVALID_PARAMETER_VALUE.PATTERN", f"The value of parameter(s) `regexp` in `{quien}` is invalid: '{p}'.", "22023") from None


def _grupo(r, i, quien):
    if not 0 <= i <= r.groups:
        raise _Ejecucion("INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX", f"The value of parameter(s) `idx` in `{quien}` is invalid: "
                         f"Expects group index between 0 and {r.groups}, but got {i}.", "22023")
    return i


def _rr(string, pattern, replacement, pos=1):
    def fn(s, p, nuevo, _=1):
        try: return s[:pos - 1] + _R.sustituir(_patron(p, "regexp_replace"), s[pos - 1:], nuevo)
        except (ValueError, IndexError):
            raise _Ejecucion("INVALID_REGEXP_REPLACE", f'Could not perform regexp_replace for source = "{s}", pattern = "{p}", '
                             f'replacement = "{nuevo}" and position = {pos}.', "22023") from None
    return _t("regexp_replace", [_c(string), pattern, replacement], fn, oculto=f", {pos}")


def regexp_replace(string, pattern, replacement, pos=None): return _rr(string, pattern, replacement, 1 if pos is None else _py(pos))


def regexp_extract(str, pattern, idx):
    def fn(s, p, i):
        r = _patron(p, "regexp_extract")
        m = r.search(s)
        return (m[_grupo(r, i, "regexp_extract")] or "") if m else ""
    return _t("regexp_extract", [_c(str), pattern, idx], fn)


def regexp_extract_all(str, regexp, idx=None):
    def fn(s, p, i=1):
        r = _patron(p, "regexp_extract_all")
        return [m[_grupo(r, i, "regexp_extract_all")] or "" for m in r.finditer(s)]
    return _t("regexp_extract_all", [_c(str), _c(regexp), *([] if idx is None else [idx])], fn, _Arr(_STR, True), oculto=", 1" if idx is None else "")


def regexp_substr(str, regexp):
    def fn(s, p):
        m = _patron(p, "regexp_substr").search(s)
        return m[0] or None if m else None
    return _t("regexp_substr", [_c(str), _c(regexp)], fn, nulo=True)


def regexp_count(str, regexp):
    return _t("regexp_count", [_c(str), _c(regexp)], lambda s, p: _bi.sum(1 for _ in _patron(p, "regexp_count").finditer(s)), _INT)


def regexp_instr(str, regexp, idx=None):
    def fn(s, p, _=0):
        m = _patron(p, "regexp_instr").search(s)
        return m.start() + 1 if m else 0
    return _t("regexp_instr", [_c(str), _c(regexp), *([] if idx is None else [_n(idx)])], fn, _INT, oculto=", 0" if idx is None else "")


def like(c, p): return _Col(_X.Like(_c(c), _c(p)))
def ilike(c, p): return _Col(_X.Like(_c(c), _c(p), True))
def rlike(c, p): return _Col(_X.RLike(_c(c), _c(p)))
def regexp(str, regexp): return _Col(_X.RLike(_c(str), _c(regexp), "regexp"))
def regexp_like(str, regexp): return _Col(_X.RLike(_c(str), _c(regexp), "regexp_like"))
def contains(a, b): return _Col(_c(a)).contains(_Col(_c(b)))
def startswith(a, b): return _Col(_c(a)).startswith(_Col(_c(b)))
def endswith(a, b): return _Col(_c(a)).endswith(_Col(_c(b)))


# Lo que en SQL admite otros argumentos que en Python
def _si(c, a, b):
    e = _X.Caso([(_c(c), _c(a))], _c(b))
    return _Col(_X.Fun("if", [e], _igual, lambda x: x, propaga=False, rotulo=f"(IF({_c(c).nombre()}, {_c(a).nombre()}, {_c(b).nombre()}))"))


_SQL = {"if": _si, "any": lambda c: _si_no("any", c, lambda v: any(v) if v else None), "trim": lambda *a: trim(*a[::-1]), "ltrim": lambda *a: ltrim(*a[::-1]), "rtrim": lambda *a: rtrim(*a[::-1]),
        "lpad": lambda c, n, p=" ": lpad(c, n, p), "rpad": lambda c, n, p=" ": rpad(c, n, p),
        "regexp_extract": lambda c, p, i=1: regexp_extract(c, p, i),
        "mod": _mod, "pow": lambda a, b: _potencia("pow", a, b), "round": lambda c, n=0: round(c, n), "log": lambda a, b=None: log(a, b) if b is not None else _fn("LOG", a, lambda x, t: _log(_m.log)(float(x)), _DBL, rotulo=f"LOG(E(), {_c(a).nombre()})"), "format_number": _con_miles,
        "position": lambda x, c, p=1: position(x, c, p),
        "try_to_timestamp": lambda c, p=None: try_to_timestamp(c, p),
        **{n: lambda c, t=t: _Col(_X.Cast(_c(c), t)) for n, t in (("date", "date"), ("timestamp", "timestamp"), ("int", "int"), ("bigint", "bigint"), ("string", "string"),
                                                                 ("double", "double"), ("float", "float"), ("boolean", "boolean"), ("binary", "binary"))}, "sha2": _sha2}


# --- elegir y sortear
def greatest(*c): return _Col(_X.Extremo("greatest", [_c(x) for x in c], _bi.max))
def least(*c): return _Col(_X.Extremo("least", [_c(x) for x in c], _bi.min))
def rand(seed=None): return _Col(_Sorteo(_semilla(_py(seed))))
def randn(seed=None): return _Col(_Campana(_semilla(_py(seed))))


def uuid(seed=None):
    if seed is not None: raise _NoSim("uuid con semilla")
    return _Col(_Uuid(_semilla(None)))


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


def nvl2(col1, col2, col3):
    a, b, c = _c(col1), _c(col2), _c(col3)
    e = _X.Caso([(_X.NoNulo(a), b)], c)
    return _Col(_X.Fun("nvl2", [e], _igual, lambda x: x, rotulo=f"nvl2({a.nombre()}, {b.nombre()}, {c.nombre()})",
                       reps=f"nvl2({a.rep()}, {b.rep()}, {c.rep()})"))


def isnull(c): return _Col(_X.EsNulo(_c(c)))
def isnotnull(c): return _Col(_X.NoNulo(_c(c)))


# --- fechas
def _p(v): return v if isinstance(v, (str, _bi.int, _bi.bool)) else _py(v)      # argumento de Python; desde SQL llega como columna
def _x(nom, cols, clases, tipo, fn, **k): return _Col(_X.FunFecha(nom, [_ex(c) for c in cols], clases, tipo, fn, **k))
def _segundos(v): return (v - _T.EPOCA) // _T.SEG
def _desde(us): return _T.EPOCA + _T.MICRO * us


_FMT = "yyyy-MM-dd HH:mm:ss"
_PIDE_TS = '(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])'
_HORAS = {"pide": '"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)"'}
_CON_TIME = {"pide": f'("TIMESTAMP" or "TIME" or "{_PIDE_TS}")'}
_CON_TS = {"pide": f'("TIMESTAMP" or "{_PIDE_TS}")'}


def _ahora(): return _X.HORA[0] or _dt.datetime.now(_T.UTC)
def current_date(): return _f("current_date", [], _DATE, lambda: _T.fecha(_ahora()), nulo=False)
def current_timestamp(): return _f("current_timestamp", [], _TS, _ahora, nulo=False)
def now(): return _f("now", [], _TS, _ahora, nulo=False)
def localtimestamp(): return _f("localtimestamp", [], _NTZ, lambda: _T.local(_ahora()), nulo=False)
curdate = current_date
def _de_sesion(nom, f): return _f(nom, [], _STR, f, nulo=False)
def current_schema(): s = _X._sesion(); return _de_sesion("current_schema", lambda: s._bd)
def current_catalog(): return _de_sesion("current_catalog", lambda: "spark_catalog")
current_database = current_schema
def current_timezone(): return _f("current_timezone", [], _STR, _T.nombre_sesion, nulo=False)


# leer: con formato manda el patron; sin formato, las reglas de cast
class _Leida(_X.Fun):
    def nulo(self, esq): return self.admite(self.hijos[0], esq)


def _lee(nom, c, fmt, t, ayuda):
    """to_date, to_timestamp y sus versiones try_, que cambian el error por un nulo."""
    prueba, ntz = nom.startswith("try_"), t == _NTZ
    c = _c(c)

    def fn(x, p=None):
        try: return _X.convertir(_T.leer(x, p, ayuda, ntz) if p is not None and isinstance(x, str) else x, t)
        except _Fecha:
            if prueba or not _X.Modo.ansi: return None
            raise
    e = _Leida(nom, [c] if fmt is None else [c, _ex(fmt)], t, lambda x, *p: fn(x if isinstance(x, _dt.date) else _X.texto(x), *p))
    e.admite = lambda c, esq: prueba or not _X.Modo.ansi or c.nulo(esq) or fmt is None and not _X.es_fecha(c.tipo(esq))
    return _Col(e)


def to_date(col, format=None): return _lee("to_date", col, format, _DATE, "try_to_date")
def try_to_date(col, format=None): return _lee("try_to_date", col, format, _DATE, "try_to_date")
def to_timestamp(col, format=None): return _lee("to_timestamp", col, format, _TS, "try_to_timestamp")
def try_to_timestamp(col, format=None): return _lee("try_to_timestamp", col, None if format is None else _c(format), _TS, "try_to_timestamp")
def to_timestamp_ltz(timestamp, format=None): return _lee("to_timestamp_ltz", timestamp, None if format is None else _c(format), _TS, "try_to_timestamp")
def to_timestamp_ntz(timestamp, format=None): return _lee("to_timestamp_ntz", timestamp, None if format is None else _c(format), _NTZ, "try_to_timestamp")


def _escribible(p):
    if isinstance(p, _Col) and not isinstance(p._e, _X.Lit): raise _NoSim("Un formato distinto en cada fila")
    return _p(p)


def date_format(date, format):
    if isinstance(format, _Col): raise _ErrTipo("NOT_ITERABLE", "Column is not iterable.")
    return _x("date_format", [_c(date), format], "T-", _STR, _T.dar_formato, **_CON_TIME)


# partes
def _parte_de(nom, c, fn, t=_INT, horas=False): return _x(nom, [_c(c)], "T" if horas else "D", t, fn, **(_HORAS if horas else {}))
def year(col): return _parte_de("year", col, lambda f: f.year)
def quarter(col): return _parte_de("quarter", col, lambda f: (f.month + 2) // 3)
def month(col): return _parte_de("month", col, lambda f: f.month)
def weekofyear(col): return _parte_de("weekofyear", col, lambda f: f.isocalendar()[1])
def dayofmonth(col): return _parte_de("dayofmonth", col, lambda f: f.day)
def day(col): return _parte_de("day", col, lambda f: f.day)
def dayofweek(col): return _parte_de("dayofweek", col, lambda f: f.isoweekday() % 7 + 1)
def weekday(col): return _parte_de("weekday", col, lambda f: f.weekday())
def dayofyear(col): return _parte_de("dayofyear", col, lambda f: f.timetuple().tm_yday)
def monthname(col): return _parte_de("monthname", col, lambda f: _T.MESES[f.month - 1][:3], _STR)
def dayname(col): return _parte_de("dayname", col, lambda f: _T.DIAS[f.weekday()][:3], _STR)
def hour(col): return _parte_de("hour", col, lambda v: _T.local(v).hour, horas=True)
def minute(col): return _parte_de("minute", col, lambda v: _T.local(v).minute, horas=True)
def second(col): return _parte_de("second", col, lambda v: _T.local(v).second, horas=True)


_PARTES = {"year": year, "yr": year, "years": year, "quarter": quarter, "qtr": quarter, "month": month, "mon": month, "months": month, "week": weekofyear, "weeks": weekofyear, "day": day,
           "days": day, "dayofweek": dayofweek, "dow": dayofweek, "doy": dayofyear, "dayofyear": dayofyear, "hour": hour, "hours": hour, "minute": minute, "minutes": minute,
           "dayofweek_iso": lambda c: _parte_de("", c, lambda f: f.isoweekday()), "dow_iso": lambda c: _parte_de("", c, lambda f: f.isoweekday()),
           "yearofweek": lambda c: _parte_de("", c, lambda f: f.isocalendar()[0]),
           "second": lambda c: _parte_de("", c, lambda v: _D(_T.local(v).second) + _D(_T.local(v).microsecond).scaleb(-6), _Dec(8, 6), True)}


def _extrae(nom, une, field, source):
    k = _py(field)
    if str(k).lower() not in _PARTES: raise _NoSim(f"{nom}() con {k}")
    s = _c(source)
    r = _PARTES[k.lower()](_Col(s))
    r._e.rotulo = f"{nom}({k}{une}{s.nombre()})"
    return r


def extract(field, source): return _extrae("extract", " FROM ", field, source)
def date_part(field, source): return _extrae("date_part", ", ", field, source)
def datepart(field, source): return _extrae("datepart", " FROM ", field, source)


# sumar y restar
def _dia(f, n):
    try: return f + _T.DIA * n
    except OverflowError: raise _NoSim("Una fecha fuera de los años 1 a 9999") from None


def date_add(start, days): return _x("date_add", [_c(start), _n(days)], "DE", _DATE, _dia)
dateadd = date_add
def date_sub(start, days): return _x("date_sub", [_c(start), _n(days)], "DE", _DATE, lambda f, n: _dia(f, -n))
def datediff(end, start): return _x("datediff", [_c(end), _c(start)], "DD", _INT, lambda a, b: (a - b).days)
def date_diff(end, start): return _x("date_diff", [_c(end), _c(start)], "DD", _INT, lambda a, b: (a - b).days)
def add_months(start, months): return _x("add_months", [_c(start), _n(months)], "DI", _DATE, _T.mas_meses)
def last_day(date): return _x("last_day", [_c(date)], "D", _DATE, _T.fin_de_mes)
def months_between(date1, date2, roundOff=True): return _x("months_between", [_c(date1), _c(date2), lit(_p(roundOff))], "TT-", _DBL, _T.meses_entre)


def next_day(date, dayOfWeek):
    def fn(f, d):
        k = next((i for i, n in enumerate(_T.DIAS) if d.lower() in (n.lower(), n[:3].lower(), n[:2].lower())), None)
        if k is None: raise _Argumento("ILLEGAL_DAY_OF_WEEK", f"Illegal input for day of week: {d}.", "22009")
        return f + _T.DIA * ((k - f.weekday() - 1) % 7 + 1)
    return _x("next_day", [_c(date), _p(dayOfWeek)], "D-", _DATE, fn, nulo=True)


def timestamp_add(unit, quantity, ts):
    k = _T.unidad(_p(unit), "TIMESTAMPADD")
    def tipo(_, __, t): return _NTZ if t == _NTZ else _TS
    return _x("timestampadd", [_p(unit), _c(quantity), _c(ts)], "-IT", tipo, lambda u, n, v: _T.sumar_unidad(v if isinstance(v, _dt.datetime) else _T.instante(v), n, k))


def timestamp_diff(unit, start, end):
    k = _T.unidad(_p(unit), "TIMESTAMPDIFF")
    return _x("timestampdiff", [_p(unit), _c(start), _c(end)], "-TT", _LONG, lambda u, a, b: _T.diferencia(_T.local(a), _T.local(b), k))


# periodos
def trunc(date, format): return _x("trunc", [_c(date), _p(format)], "D-", _DATE, _T.truncar, nulo=True)


def date_trunc(format, timestamp):
    def fn(p, v):
        r = _T.truncar(_T.local(v), p)
        if r is None: return None
        v = _T.instante(v)
        return v - (_T.local(v) - r) if p.upper() not in ("YEAR", "YYYY", "YY", "QUARTER", "MONTH", "MON", "MM", "WEEK", "DAY", "DD") else _T.situar(r)
    return _x("date_trunc", [_p(format), _c(timestamp)], "-T", _TS, fn, nulo=True, **_CON_TS)


# crear a partir de numeros
def _fuera(e):
    if not _X.Modo.ansi: return None
    raise _Fecha("DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION", str(e) + ".", "22023") from None


def _componer(a, m, d, h=0, mi=0, s=0):
    s = _D(str(s))
    try: return _T._resolver({"Year": a, "MonthOfYear": m, "DayOfMonth": d, "HourOfDay": h, "MinuteOfHour": mi, "SecondOfMinute": int(s), "micro": int(s % 1 * 1000000)})
    except ValueError as e: return _fuera(e)


def make_date(year, month, day): return _x("make_date", [_c(year), _c(month), _c(day)], "III", _DATE, lambda *v: (r := _componer(*v)) and r.date(), **({} if _X.Modo.ansi else {"nulo": True}))
def make_timestamp(years, months, days, hours, mins, secs):
    return _x("make_timestamp", [_c(c) for c in (years, months, days, hours, mins, secs)], "IIIII-", _TS, lambda *v: (r := _componer(*v)) and _T.situar(r), **({} if _X.Modo.ansi else {"nulo": True}))


# segundos desde 1970
def _unix(nom, c, fmt):
    c = _c(c)
    return _x(nom, [c, _escribible(fmt)], "--", _LONG, lambda v, p: _segundos(_T.leer(v, p, "try_to_timestamp") if isinstance(v, str) else _T.instante(v)))


def unix_timestamp(timestamp=None, format=_FMT): return _unix("unix_timestamp", current_timestamp() if timestamp is None else timestamp, format)
def to_unix_timestamp(timestamp, format=_FMT): return _unix("to_unix_timestamp", timestamp, format)
def from_unixtime(timestamp, format=_FMT): return _x("from_unixtime", [_c(timestamp), _escribible(format)], "I-", _STR, lambda n, p: _T.dar_formato(_desde(n * 10**6), p), nulo=True)
def unix_seconds(col): return _x("unix_seconds", [_c(col)], "T", _LONG, lambda v: _segundos(_T.instante(v)))
def unix_millis(col): return _x("unix_millis", [_c(col)], "T", _LONG, lambda v: (_T.instante(v) - _T.EPOCA) // (_T.MICRO * 1000))
def unix_date(col): return _x("unix_date", [_c(col)], "D", _INT, lambda f: (f - _dt.date(1970, 1, 1)).days)
def date_from_unix_date(days): return _x("date_from_unix_date", [_c(days)], "I", _DATE, lambda n: _dt.date(1970, 1, 1) + _T.DIA * n)
def timestamp_seconds(col): return _f("timestamp_seconds", [col], _TS, lambda n: _desde(int(_D(str(n)) * 10**6)))
def timestamp_millis(col): return _f("timestamp_millis", [col], _TS, lambda n: _desde(n * 1000))


# zonas
def _utc(nom, c, tz, fn): return _x(nom, [_c(c), tz], "T-", _TS, lambda v, z: fn(_T.instante(v), _T.zona_valida(z)))


def from_utc_timestamp(timestamp, tz):
    return _utc("from_utc_timestamp", timestamp, tz, lambda v, z: v.astimezone(z).replace(tzinfo=_T.UTC))


def to_utc_timestamp(timestamp, tz):
    return _utc("to_utc_timestamp", timestamp, tz, lambda v, z: _T.situar(v.replace(tzinfo=None), z))


def convert_timezone(sourceTz, targetTz, sourceTs):
    a = current_timezone() if sourceTz is None else sourceTz
    def fn(a, b, v): return _T.situar(v, _T.zona_valida(a)).astimezone(_T.zona_valida(b)).replace(tzinfo=None)
    ts = _X.Cast(_c(sourceTs), _NTZ)
    r = _x("convert_timezone", [_c(a), _c(targetTz), ts], "---", _NTZ, fn)
    r._e.rotulo = f"convert_timezone({_c(a).nombre()}, {_c(targetTz).nombre()}, {_c(sourceTs).nombre()})"
    return r


# --- listas
def array(*c):
    r = _f("array", c, None, lambda *v: [_X.convertir(x, r._e.comun) for x in v], propaga=False, nulo=False)
    e = r._e
    class _Lista(_X.Fun):
        def tipo(self, esq):
            ts = [h.tipo(esq) for h in self.hijos]
            t = _ft.reduce(lambda a, b: a and _X.comun(a, b), ts) if ts else _Nada()
            if t is None: _X._no_encajan(self, "array", ts)
            e.comun = t
            return _Arr(t, any(h.nulo(esq) for h in self.hijos))
    e.__class__ = _Lista
    return r


def sequence(start, stop, step=None):
    """De start a stop, los dos incluidos. Con fechas, el paso es un INTERVAL, y si falta, un dia."""
    def malo():
        raise _Analisis("DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES", f'Cannot resolve "{r._e.nombre()}" due to data type mismatch: `sequence` uses the wrong parameter type. '
                        "The parameter type must conform to:\n1. The start and stop expressions must resolve to the same type.\n2. If start and stop expressions resolve to the "
                        '("TIMESTAMP" or "TIMESTAMP_NTZ" or "DATE") type, then the step expression must resolve to the ("INTERVAL" or "INTERVAL YEAR TO MONTH" or "INTERVAL DAY TO SECOND") '
                        'type.\n3. Otherwise, if start and stop expressions resolve to the "INTEGRAL" type, then the step expression must resolve to the same type.', "42K09")

    def tipo(a, b, *p):
        t = _X.comun(a, b)
        if t is None or not (_X.es_fecha(t) and all(map(_X.es_intervalo, p)) or isinstance(t, _ENT) and all(isinstance(x, _ENT) for x in p)): malo()
        r._e.t2 = t
        return _Arr(t, False)

    def fn(a, b, p=None):
        a, b = _X.convertir(a, r._e.t2), _X.convertir(b, r._e.t2)
        if isinstance(a, int):
            p = p if p is not None else 1 if a <= b else -1
            if p == 0 and a != b or a < b and p < 0 or a > b and p > 0: raise _Argumento("", f"requirement failed: Illegal sequence boundaries: {a} to {b} by {p}")
            return list(range(a, b + (1 if p > 0 else -1), p)) if p else [a]
        if p is None: p = _T.DIA if a <= b else -_T.DIA
        cero = _T.Meses(0) if isinstance(p, _T.Meses) else _dt.timedelta(0)
        if p == cero or (a < b) != (p > cero) and a != b: raise _Argumento("", f"requirement failed: Illegal sequence boundaries: {a} to {b} by {p}")
        l, k = [], 0
        while True:
            x = _T.sumar(a, _T.Meses(p.n * k) if isinstance(p, _T.Meses) else p * k)
            if (x > b) if p > cero else (x < b): return l
            l.append(x); k += 1
    r = _f("sequence", [start, stop, *([] if step is None else [step])], tipo, fn)
    return r


def _aplica(nom, c, f):
    return _Col(_X.DeLista(nom, _c(c), _A.hacer_lambda(f, *((1, 2) if nom in ("filter", "transform") else (1,)))))


def filter(col, f): return _aplica("filter", col, f)
def transform(col, f): return _aplica("transform", col, f)
def exists(col, f): return _aplica("exists", col, f)
def forall(col, f): return _aplica("forall", col, f)
def _solo_lista(nom, c, tipo, fn, **k): return _de_lista(nom, [c], tipo, fn, '"ARRAY"', **k)
def array_max(col): return _solo_lista("array_max", col, _elemento, lambda l: _bi.max((x for x in l if x is not None), default=None, key=_X.medida), nulo=True)
def array_min(col): return _solo_lista("array_min", col, _elemento, lambda l: _bi.min((x for x in l if x is not None), default=None, key=_X.medida), nulo=True)
def array_distinct(col): return _solo_lista("array_distinct", col, _igual, lambda l: list(dict.fromkeys(map(_X.igualar, l))))
def array_size(col): return _solo_lista("array_size", col, _INT, len)
def cardinality(col): return _tam("cardinality", col)


def size(c): return _tam("size", c)
def _tam(nom, c): r = _de_lista(nom, [c], _INT, len); r._e.__class__ = _X.Tam; return r
def _dentro(l, n): return l[n - 1 if n > 0 else n] if 0 < _bi.abs(n) <= len(l) else None
def _elemento(t, *_): return t.elementType


def _de_lista(nom, cols, tipo, fn, pide='("ARRAY" or "MAP")', **k):
    """Funcion cuyo primer dato tiene que ser una lista (o un mapa, si lo dice `pide`)."""
    def tipar(t, *ts):
        if _X._atomico(t):
            raise _Analisis("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{e._e.nombre()}" due to data type mismatch: The first parameter '
                            f'requires the {pide} type, however "{e._e.hijos[0].nombre()}" has the type "{t.sql}".', "42K09")
        return tipo(t, *ts) if callable(tipo) else tipo
    e = _f(nom, cols, tipar, fn, **k)
    return e


def get(col, index): return _f("get", [col, _n(index)], _elemento, lambda l, n: l[n] if 0 <= n < len(l) else None, nulo=True)


def _elem(l, n):
    if isinstance(l, dict): return l.get(n)
    if n == 0: _sin_cero()
    if _bi.abs(n) > len(l):
        if not _X.Modo.ansi: return None
        raise _Indice("INVALID_ARRAY_INDEX_IN_ELEMENT_AT", f"The index {n} is out of bounds. The array has {len(l)} elements. Use `try_element_at` "
                      "to tolerate accessing element at invalid index and return NULL instead.", "22003")
    return _dentro(l, n)


def _con_clave(nom, c, k, fn):
    """element_at y map_contains_key: en un mapa, la clave pedida tiene que ser del tipo de las suyas."""
    def tipo(t, tk):
        if isinstance(t, _Map):
            if isinstance(tk, _Nada): _A.mal_tipo(r._e, "NULL_TYPE", f"Null typed values cannot be used as arguments of `{nom}`.")
            if tk != t.keyType and not (_X.es_num(tk) and _X.es_num(t.keyType)):
                _A.mal_tipo(r._e, "MAP_FUNCTION_DIFF_TYPES", f'Input to `{nom}` should have been "MAP" followed by a value with same key type, but it\'s ["{t.sql}", "{tk.sql}"].')
        if nom == "map_contains_key": return _X.BOOL
        return t.elementType if isinstance(t, _Arr) else t.valueType
    r = _de_lista(nom, [c, k], tipo, fn, '"MAP"' if nom == "map_contains_key" else '("ARRAY" or "MAP")', nulo=None if nom == "map_contains_key" else True)
    return r


def element_at(col, extraction): return _con_clave("element_at", col, lit(extraction), _elem)
def try_element_at(col, extraction):
    return _con_clave("try_element_at", col, extraction, lambda l, n: l.get(n) if isinstance(l, dict) else _dentro(l, n) if n else _sin_cero())


def array_join(col, delimiter, null_replacement=None):
    def fn(l, d, *r): return d.join(_X.texto(x) if x is not None else r[0] for x in l if x is not None or r)
    return _de_lista("array_join", [col, lit(delimiter), *([] if null_replacement is None else [lit(null_replacement)])], _STR, fn, '"ARRAY<STRING>"')


def array_contains(col, value):
    class _Contiene(_X.Fun):
        def nulo(self, esq): return super().nulo(esq) or getattr(self.hijos[0].tipo(esq), "containsNull", False)
        def tipo(self, esq):
            if isinstance(self.hijos[1].tipo(esq), _Nada): _A.mal_tipo(self, "NULL_TYPE", "Null typed values cannot be used as arguments of `array_contains`.")
            return super().tipo(esq)
    return _Col(_Contiene("array_contains", [_c(col), _ex(value)], _X.BOOL, lambda l, x: x in l or (None if None in l else False)))


def sort_array(col, asc=True):
    def fn(l, asc):
        nulos, v = [x for x in l if x is None], sorted((x for x in l if x is not None), key=_X.medida, reverse=not asc)
        return nulos + v if asc else v + nulos
    def tipo(t, _):
        _X.sin_orden(r._e, "sort_array", t.elementType)
        return t
    r = _de_lista("sort_array", [col, lit(asc)], tipo, fn, '"ARRAY"')
    return r


def slice(x, start, length):
    def fn(l, i, n): return l[i - 1:][:n] if i > 0 else l[i:][:n] if -i <= len(l) else []
    return _f("slice", [x, _n(start), _n(length)], lambda t, *_: t, fn)


# --- solo dentro de una ventana
def _puesto(nom, calc, tipo=None, **k): return _Col(_V.FunVentana(nom, calc, tipo, **k))
def row_number(): return _puesto("row_number", lambda fs, ks, _: list(range(1, len(fs) + 1)))
def rank(): return _puesto("RANK", lambda fs, ks, _: _V.rangos(ks))
def dense_rank(): return _puesto("DENSE_RANK", lambda fs, ks, _: _V.rangos(ks, True))
def percent_rank(): return _puesto("PERCENT_RANK", lambda fs, ks, _: [(r - 1) / (len(ks) - 1) if len(ks) > 1 else 0.0 for r in _V.rangos(ks)], _DBL)
def cume_dist(): return _puesto("cume_dist", lambda fs, ks, _: [_bis.bisect_right(ks, k) / len(ks) for k in ks], _DBL, marco=_V.PARES)


def ntile(n):
    """Reparte las filas en n grupos seguidos, del 1 al n."""
    n = _py(n)

    class _Grupos(_V.FunVentana):
        def dentro(self, esq):
            if n <= 0: raise _Analisis("DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE", f'Cannot resolve "ntile({n})" due to data type mismatch: The buckets must be between (0, 2147483647] (current value = {n}).', "42K09")
            return super().dentro(esq)
    e = _Grupos("ntile", lambda fs, ks, _: _V.repartir(len(fs), n), rotulo=f"ntile({n})")
    e.n = n
    return _Col(e)


def _vecina(nom, col, offset, default): return _Col(_V.Vecina(nom, _c(col), _py(offset), _e(default)))
def lag(col, offset=1, default=None): return _vecina("lag", col, offset, default)
def lead(col, offset=1, default=None): return _vecina("lead", col, offset, default)


def nth_value(col, offset, ignoreNulls=False):
    c, n = _c(col), _py(offset)

    def tipo(t):
        if n <= 0: raise _Analisis("DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE", f'Cannot resolve "nth_value({c.nombre()}, {n})" due to data type mismatch: The offset must be between (0, 9223372036854775807] (current value = {n}L).', "42K09")
        return t
    return _agr("nth_value", c, tipo, lambda v: v[n - 1] if len(v) >= n else None, con_nulos=not ignoreNulls, rotulo=f"nth_value({c.nombre()}, {n})",
                reps=f"nth_value({c.rep()}, {n}, {str(bool(ignoreNulls)).lower()})")


# de una fila, varias. Las que acaban en _outer conservan las filas sin elementos
def _genera(nom, *c): return _Col(_A.Generador(nom, [_c(x) for x in c]))
def explode(c): return _genera("explode", c)
def explode_outer(col): return _genera("explode_outer", col)
def posexplode(col): return _genera("posexplode", col)
def posexplode_outer(col): return _genera("posexplode_outer", col)
def inline(col): return _genera("inline", col)
def inline_outer(col): return _genera("inline_outer", col)
def stack(*cols): return _Col(_A.Apila("stack", [_c(c) for c in cols]))
def json_tuple(col, *fields): return _Col(_A.TuplaJson("json_tuple", [_c(col), *map(_ex, fields)]))


# dos listas
def _misma(nom, fn, tipo=None):
    """Dos listas con elementos del mismo tipo."""
    def f(col1, col2):
        def tipar(a, b):
            if not isinstance(a, _Arr) or not isinstance(b, _Arr) or a.elementType != b.elementType:
                raise _Analisis("DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES", f'Cannot resolve "{r._e.nombre()}" due to data type mismatch: Input to function `{nom}` should have '
                                f'been two "ARRAY" with same element type, but it\'s ["{a.sql}", "{b.sql}"].', "42K09")
            return tipo or _Arr(a.elementType, a.containsNull or b.containsNull)
        r = _f(nom, [col1, col2], tipar, fn)
        return r
    return f


def array_except(col1, col2): return _quita_de(col1, col2)
_quita_de = _misma("array_except", lambda a, b: [x for x in dict.fromkeys(map(_X.igualar, a)) if x not in b])
array_union = _misma("array_union", lambda a, b: list(dict.fromkeys(map(_X.igualar, a + b))))
array_intersect = _misma("array_intersect", lambda a, b: [x for x in dict.fromkeys(map(_X.igualar, a)) if x in b])
arrays_overlap = _misma("arrays_overlap", lambda a, b: any(x is not None and x in b for x in a) or (None if a and b and None in a + b else False), _X.BOOL)
def array_compact(col): return _solo_lista("array_compact", col, lambda t: _Arr(t.elementType, False), lambda l: [x for x in l if x is not None])
def array_position(col, value): return _de_lista("array_position", [col, lit(value)], _LONG, lambda l, x: l.index(x) + 1 if x in l else 0, '"ARRAY"')
def array_remove(col, element): return _de_lista("array_remove", [col, lit(element)], lambda t, _: t, lambda l, x: [y for y in l if y != x], '"ARRAY"')


# --- estructuras
def struct(*cols):
    """Varias columnas en una. Al ordenar o comparar, manda la primera, y con empate, la siguiente."""
    return _Col(_X.Estructura([_c(c) for c in (cols[0] if len(cols) == 1 and isinstance(cols[0], (list, tuple)) else cols)]))


class _ConNombres(_X.Fun):
    def tipo(self, esq):
        n = len(self.hijos)
        if n % 2 or not n: _A.cuantos("named_struct", "2n (n > 0)", n)
        if malos := [h.nombre() for h in self.hijos[::2] if not isinstance(getattr(h, "v", None), str)]:
            _A.mal_tipo(self, "CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING", "Only foldable `STRING` expressions are allowed to appear at odd position, but they are [" + ", ".join(f'"{m}"' for m in malos) + "].")
        self.ns = [h.v for h in self.hijos[::2]]
        return _Estr([_Campo(m, h.tipo(esq), h.nulo(esq)) for m, h in zip(self.ns, self.hijos[1::2])])

    def ev(self, f):
        from pyspark.sql._nucleo import Row
        return Row._de(self.ns, [h.ev(f) for h in self.hijos[1::2]])


def named_struct(*cols): return _Col(_ConNombres("named_struct", [_c(c) for c in cols], None, None, False, nulo=False))


# --- mapas
def create_map(*cols): return _Col(_A.CreaMapa([_c(c) for c in (cols[0] if len(cols) == 1 and isinstance(cols[0], (list, tuple, set)) else cols)]))
def _de_mapa(nom, c, tipo, fn, **k):
    def tipar(t):
        if not isinstance(t, _Map): _X._pide(r._e, 0, '"MAP"', r._e.hijos[0], t)
        return tipo(t)
    r = _f(nom, [c], tipar, fn, **k)
    return r


def _pareja(t): return _Estr([_Campo("key", t.keyType, False), _Campo("value", t.valueType, t.valueContainsNull)])
def _parejas(m):
    from pyspark.sql._nucleo import Row
    return [Row._de(["key", "value"], p) for p in m.items()]


def map_keys(col): return _de_mapa("map_keys", col, lambda t: _Arr(t.keyType, False), list)
def map_values(col): return _de_mapa("map_values", col, lambda t: _Arr(t.valueType, t.valueContainsNull), lambda m: list(m.values()))
def map_entries(col): return _de_mapa("map_entries", col, lambda t: _Arr(_pareja(t), False), _parejas)
def map_contains_key(col, value): return _con_clave("map_contains_key", col, lit(value), lambda m, k: k in m)


def map_from_arrays(col1, col2):
    def tipo(a, b):
        for k, t in enumerate((a, b)):
            if not isinstance(t, _Arr): _X._pide(r._e, k, '"ARRAY"', r._e.hijos[k], t)
        return _Map(a.elementType, b.elementType, b.containsNull)

    def fn(a, b):
        if len(a) != len(b): raise _Ejecucion("", "The key array and value array of MapData must have the same length.")
        return _A.hacer_mapa(zip(a, b))
    r = _f("map_from_arrays", [col1, col2], tipo, fn)
    return r


def map_from_entries(col):
    def tipo(t):
        e = getattr(t, "elementType", None)
        if not isinstance(e, _Estr) or len(e) != 2: _X._pide(r._e, 0, '"ARRAY" of pair "STRUCT"', r._e.hijos[0], t)
        r._e._n = None if not t.containsNull else True
        return _Map(e[0].dataType, e[1].dataType, e[1].nullable)
    r = _f("map_from_entries", [col], tipo, lambda l: None if None in l else _A.hacer_mapa(l))
    return r


def map_concat(*cols):
    cs = [_c(c) for c in (cols[0] if len(cols) == 1 and isinstance(cols[0], (list, tuple, set)) else cols)]

    def tipo(*ts):
        if not ts: return _Map(_STR, _STR, False)
        if not all(isinstance(t, _Map) for t in ts):
            _A.mal_tipo(r._e, "MAP_CONCAT_DIFF_TYPES", "The `map_concat` should all be of type map, but it's [" + ", ".join(f'"{t.sql}"' for t in ts) + "].")
        t = _ft.reduce(lambda a, b: a and _X.comun(a, b), ts)
        if t is None: _X._no_encajan(r._e, "map_concat", ts)
        return t
    r = _f("map_concat", cs, tipo, lambda *ms: _A.hacer_mapa(p for m in ms for p in m.items()))
    return r


def str_to_map(text, pairDelim=None, keyValueDelim=None):
    """'a:1,b:2' -> un mapa de textos. Sin separador de clave, el valor queda en nulo."""
    def fn(s, p, k): return _A.hacer_mapa((x[0], x[1] if len(x) > 1 else None) for x in (_R.compilar(k).split(t, 1) for t in _R.compilar(p).split(s)))
    return _f("str_to_map", [text, _X.Lit(",") if pairDelim is None else pairDelim, _X.Lit(":") if keyValueDelim is None else keyValueDelim], _Map(_STR, _STR), fn)


def map_filter(col, f): return _Col(_A.DeMapa("map_filter", [_c(col)], [_A.hacer_lambda(f, 2)]))
def transform_keys(col, f): return _Col(_A.DeMapa("transform_keys", [_c(col)], [_A.hacer_lambda(f, 2)]))
def transform_values(col, f): return _Col(_A.DeMapa("transform_values", [_c(col)], [_A.hacer_lambda(f, 2)]))
def map_zip_with(col1, col2, f): return _Col(_A.DosMapas("map_zip_with", [_c(col1), _c(col2)], [_A.hacer_lambda(f, 3)]))


# --- recorrer listas
def _acumula(nom, c, cero, junta, fin):
    e = _A.Acumula(nom, [_c(c), _c(cero)], [_A.hacer_lambda(junta, 2), _A.hacer_lambda(fin or (lambda x: x), 1)])
    e.sin_fin = fin is None
    return _Col(e)
def aggregate(col, initialValue, merge, finish=None): return _acumula("aggregate", col, initialValue, merge, finish)
def reduce(col, initialValue, merge, finish=None): return _acumula("reduce", col, initialValue, merge, finish)
def zip_with(left, right, f): return _Col(_A.Empareja("zip_with", [_c(left), _c(right)], [_A.hacer_lambda(f, 2)]))


_V1 = "namedlambdavariable()"
_NATURAL = (f"lambdafunction((IF((({_V1} IS NULL) AND ({_V1} IS NULL)), 0, (IF(({_V1} IS NULL), 1, (IF(({_V1} IS NULL), -1, (IF(({_V1} < {_V1}), -1, (IF(({_V1} > {_V1}), 1, 0)))))))))), {_V1}, {_V1})")


def array_sort(col, comparator=None):
    """De menor a mayor, con los nulos al final; o como diga una lambda que compara dos elementos."""
    c = _c(col)
    if comparator is not None: return _Col(_A.Ordena("array_sort", [c], [_A.hacer_lambda(comparator, 2)]))

    def tipo(t):
        if isinstance(t, _Arr): _X.sin_orden(r._e, "array_sort", t.elementType)
        return t
    r = _de_lista("array_sort", [c], tipo, lambda l: sorted((x for x in l if x is not None), key=_X.medida) + [x for x in l if x is None], '"ARRAY"')
    r._e.rotulo, r._e.reps = f"array_sort({c.nombre()}, {_NATURAL})", f"array_sort({c.rep()})"
    return r


def flatten(col):
    def tipo(t):
        if not isinstance(t, _Arr) or not isinstance(t.elementType, _Arr): _X._pide(r._e, 0, '"ARRAY" of "ARRAY"', r._e.hijos[0], t)
        r._e._n = True if t.containsNull else None
        return t.elementType
    r = _f("flatten", [col], tipo, lambda l: None if None in l else [x for y in l for x in y])
    return r


def arrays_zip(*cols):
    """Varias listas, en una de estructuras: la primera con la primera, la segunda con la segunda..."""
    from itertools import zip_longest
    class _Cremallera(_X.Fun):
        def tipo(self, esq):
            ts = [h.tipo(esq) for h in self.hijos]
            for k, t in enumerate(ts):
                if not isinstance(t, (_Arr, _Nada)): _X._pide(self, k, '"ARRAY"', self.hijos[k], t)
            self.ns = [n if (n := _X.nombre_campo(h, k)) != f"col{k + 1}" else str(k) for k, h in enumerate(self.hijos)]
            return _Arr(_Estr([_Campo(n, getattr(t, "elementType", t)) for n, t in zip(self.ns, ts)]), False)

        def ev(self, f):
            from pyspark.sql._nucleo import Row
            v = [h.ev(f) for h in self.hijos]
            return None if None in v else [Row._de(self.ns, x) for x in zip_longest(*v)]
    return _Col(_Cremallera("arrays_zip", [_c(c) for c in cols], None, None))


class _Repite(_X.Fun):
    def tipo(self, esq): return _Arr(self.hijos[0].tipo(esq), self.hijos[0].nulo(esq))
    def nulo(self, esq): return self.hijos[1].nulo(esq)
    def ev(self, f):
        x, n = (h.ev(f) for h in self.hijos)
        return None if n is None else [x] * _bi.max(n, 0)


def array_repeat(col, count): return _Col(_Repite("array_repeat", [_ex(col) if not isinstance(col, str) else _c(col), _n(count)._e if isinstance(count, int) else _c(count)], None, None))


class _Mete(_X.Fun):
    """array_append, array_prepend y array_insert: la lista con un elemento mas."""
    def tipo(self, esq):
        t, *_, x = (h.tipo(esq) for h in self.hijos)
        if not isinstance(t, _Arr): _X._pide(self, 0, '"ARRAY"', self.hijos[0], t)
        self.c = _X.comun(t.elementType, x)
        if self.c is None or (t.elementType == _STR) != (x == _STR) and not isinstance(x, _Nada):
            _A.mal_tipo(self, "ARRAY_FUNCTION_DIFF_TYPES", f'Input to `{self.nom}` should have been "ARRAY" followed by a value with same element type, but it\'s ["{t.sql}", "{x.sql}"].')
        return _Arr(self.c, t.containsNull or self.hijos[-1].nulo(esq) or self.nom == "array_insert")

    def nulo(self, esq): return self.hijos[0].nulo(esq)

    def ev(self, f):
        l, *p, x = (h.ev(f) for h in self.hijos)
        if l is None or None in p: return None
        l, x = [_X.convertir(y, self.c) for y in l], _X.convertir(x, self.c)
        if self.nom == "array_append": return [*l, x]
        if self.nom == "array_prepend": return [x, *l]
        n = p[0]
        if n == 0: _sin_cero()
        if n < 0:
            k = len(l) + n + 1
            return [*l[:k], x, *l[k:]] if k >= 0 else [x, *[None] * -k, *l]
        return [*l[:n - 1], *[None] * (n - 1 - len(l)), x, *l[n - 1:]]


def array_append(col, value): return _Col(_Mete("array_append", [_c(col), _ex(value)], None, None))
def array_prepend(col, value): return _Col(_Mete("array_prepend", [_c(col), _ex(value)], None, None))
def array_insert(arr, pos, value): return _Col(_Mete("array_insert", [_c(arr), _n(pos)._e if isinstance(pos, int) else _c(pos), _ex(value)], None, None))


# --- JSON
def _con_json(nom, cols, fn, tipo=_STR, **k):
    """Funcion que lee un texto JSON. Si no es valido, nulo."""
    def f(s, *p):
        try: v = _J.leer(s)
        except _J.Malo: return None
        return fn(v, *p)
    r = _f(nom, cols, None, f, nulo=True, **k)
    def tipar(t, *_):
        if not isinstance(t, (_Str, _Nada)): _X._pide(r._e, 0, '"STRING"', r._e.hijos[0], t)
        return tipo
    r._e._t = tipar
    return r


def _por_ruta(v, p):
    pasos = _J.ruta(p)
    return None if pasos is None else _J.buscar(v, pasos)


def get_json_object(col, path): return _con_json("get_json_object", [col, lit(path)], _por_ruta)
def json_array_length(col): return _con_json("json_array_length", [col], lambda v: len(v) if isinstance(v, list) and not isinstance(v, _J.Objeto) else None, _INT)
def json_object_keys(col): return _con_json("json_object_keys", [col], lambda v: [k for k, _ in v] if isinstance(v, _J.Objeto) else None, _Arr(_STR))


def from_json(col, schema=_FALTA, options=None):
    if schema is _FALTA: _A.cuantos("from_json", "[2, 3]", 1)
    if isinstance(schema, _Col):
        e = schema._e
        if not isinstance(e, _X.Lit) and e.cols() or isinstance(e, _X.Col):
            raise _Analisis("INVALID_SCHEMA.NON_STRING_LITERAL", f'The input schema "{e.nombre()}" is not a valid schema string. The input expression must be string literal and not null.', "42K07")
        rep, schema = e.rep(), e.ligar(_Estr([])).ev(())
    else: rep = f"'{schema}'" if isinstance(schema, str) else schema.json()
    return _Col(_A.LeeJson(_c(col), _A.leer_esquema(schema) if isinstance(schema, str) else schema, _A.opciones(options), rep))


def schema_of_json(json, options=None):
    """El esquema de un JSON de ejemplo, escrito como lo pide from_json."""
    e = _ex(json)
    def fn(s):
        try: return _A.sin_vacios(_A.esquema_de(_J.leer(s))).sql
        except _J.Malo: raise _Ejecucion("MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION", f"Malformed records are detected in record parsing: {s}.", "22023") from None

    def tipo(t):
        if e.cols(): _A.mal_tipo(r._e, "NON_FOLDABLE_INPUT", f'the input `json` should be a foldable "STRING" expression; however, got "{e.nombre()}".')
        return _STR
    r = _f("schema_of_json", [e], tipo, fn, nulo=False)
    return r


def to_json(col, options=None):
    ops = _A.opciones(options)
    if "pretty" in ops: raise _NoSim("La opcion pretty de to_json")

    def tipo(t):
        if _X._atomico(t) and not isinstance(t, _Var): _A.mal_tipo(r._e, "INVALID_JSON_SCHEMA", f'Input schema "{t.sql}" must be a struct, an array, a map or a variant.')
        return _STR
    r = _f("to_json", [col], tipo, lambda v: _A.a_json(v, ops), nulo=True)
    return r


# --- CSV y ficheros
def from_csv(col, schema, options=None):
    from pyspark.sql._ficheros import LeeCsv
    if isinstance(schema, _Col): rep, schema = schema._e.rep(), schema._e.ligar(_Estr([])).ev(())
    else: rep = f"'{schema}'" if isinstance(schema, str) else schema.json()
    e = _A.leer_esquema(schema) if isinstance(schema, str) else schema
    for f in e:
        if isinstance(f.dataType, (_Arr, _Map, _Estr)): raise _NoVale("UNSUPPORTED_DATATYPE", f'Unsupported data type "{f.dataType.sql}".', "0A000")
    return _Col(LeeCsv(_c(col), e, _A.opciones(options), rep))


def to_csv(col, options=None):
    from pyspark.sql._ficheros import Csv
    c = Csv(_A.opciones(options), True)

    def tipo(t):
        if not isinstance(t, _Estr): _A.mal_tipo(r._e, "UNSUPPORTED_INPUT_TYPE", f'The input of `to_csv` can\'t be "{t.sql}" type data.')
        r._e.ts = [f.dataType for f in t]
        return _STR
    r = _f("to_csv", [col], tipo, None)
    r._e.fn = lambda v: c.escribir(v, r._e.ts)
    return r


def schema_of_csv(csv, options=None):
    """El esquema de un CSV de ejemplo, escrito como lo pide from_csv."""
    from pyspark.sql._ficheros import Csv
    c = Csv({**_A.opciones(options), "inferschema": "true"})
    return _f("schema_of_csv", [_ex(csv)], _STR, lambda s: c.esquema([(None, s)]).sql, nulo=False)


def input_file_name():
    """La ruta del fichero del que viene cada fila."""
    from pyspark.sql._ficheros import NombreFichero
    return _Col(NombreFichero())


# --- VARIANT
def _variante(nom, c, prueba):
    def fn(s):
        try: return _J.VariantVal(_J.a_variante(_J.leer(s, False)))
        except _J.Malo:
            if prueba: return None
            raise _Ejecucion("MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION", f"Malformed records are detected in record parsing: {s}.\nParse Mode: FAILFAST. To process malformed records as null "
                             "result, use `try_parse_json`.", "22023") from None

    def tipo(t):
        if not isinstance(t, (_Str, _Nada)): _X._pide(r._e, 0, '"STRING"', r._e.hijos[0], t)
        return _Var()
    r = _f(nom, [c], tipo, fn, **({"nulo": True} if prueba else {}))
    return r


def parse_json(col): return _variante("parse_json", col, False)
def try_parse_json(col): return _variante("try_parse_json", col, True)


def _saca(nom, v, path, targetType):
    v, p, t = _c(v), _ex(path), _py(targetType)
    return _Col(_A.DeVariante(nom, v, p, None if t is None else _X.desde_ddl(t), f"{nom}({v.rep()}, {p.rep()}" + ("" if t is None else f", '{t}'") + ")"))


def variant_get(v, path, targetType=None): return _saca("variant_get", v, path, targetType)
def try_variant_get(v, path, targetType=None): return _saca("try_variant_get", v, path, targetType)


def _sobre_variante(nom, c, tipo, fn, **k):
    def tipar(t):
        if not isinstance(t, (_Var, _Nada)): _X._pide(r._e, 0, '"VARIANT"', r._e.hijos[0], t)
        return tipo
    r = _f(nom, [c], tipar, fn, **k)
    return r


def is_variant_null(v): return _sobre_variante("is_variant_null", v, _X.BOOL, lambda x: x is not None and x.v is None, propaga=False, nulo=False)
def schema_of_variant(v): return _sobre_variante("schema_of_variant", v, _STR, lambda x: _A.escribir_forma(_A.forma(x.v)))
def schema_of_variant_agg(v):
    return _agr("schema_of_variant_agg", v, _STR, lambda l: _A.escribir_forma(_ft.reduce(_A.juntar_formas, (_A.forma(x.v) for x in l), "VOID")), vacio=True)


_SQL.update({"stack": stack, "variant_explode": lambda c: _Col(_A.AbreVariante("variant_explode", [_c(c)])), "variant_explode_outer": lambda c: _Col(_A.AbreVariante("variant_explode_outer", [_c(c)])),
             "map": create_map, "struct": lambda *c: _Col(_X.Estructura([_c(x) for x in c]))})


def hash(*cols):
    """El numero con el que Spark reparte las filas."""
    from pyspark.sql._disco import Resumen
    return _Col(Resumen([_c(c) for c in cols]))


def xxhash64(*cols):
    """Como hash(), con 64 bits: casi imposible que dos valores distintos coincidan."""
    from pyspark.sql._disco import Resumen
    return _Col(Resumen([_c(c) for c in cols], "xxhash64"))


def monotonically_increasing_id():
    from pyspark.sql._disco import NumeroFila
    return _Col(NumeroFila())


def spark_partition_id():
    from pyspark.sql._disco import NumeroParte
    return _Col(NumeroParte())


_SQL.update({"uuid": uuid, "hash": hash, "xxhash64": xxhash64, "monotonically_increasing_id": monotonically_increasing_id, "spark_partition_id": spark_partition_id})


# --- ventanas de tiempo
def _texto_de(n, v):
    if type(v) is not str or not v: raise _ErrTipo("NOT_EXPECTED_TYPE", f"Argument `{n}` should be str, got {type(v).__name__}.")
    return v


def window(timeColumn, windowDuration, slideDuration=None, startTime=None):
    """La franja de tiempo en la que cae cada fila: de diez en diez minutos, por ejemplo. Con `slideDuration` las franjas se solapan."""
    from pyspark.sql._tiempo import Tramo
    for n, v in (("windowDuration", windowDuration), ("slideDuration", slideDuration), ("startTime", startTime)):
        if n == "windowDuration" or v: _texto_de(n, v)
    return _Col(Tramo(_c(timeColumn), windowDuration, slideDuration or None, startTime or None))


def session_window(timeColumn, gapDuration):
    """Filas seguidas, sin un hueco mayor que `gapDuration` entre ellas."""
    from pyspark.sql._tiempo import Sesion
    if not isinstance(gapDuration, _Col): _texto_de("gapDuration", gapDuration)
    return _Col(Sesion(_c(timeColumn), gapDuration._e if isinstance(gapDuration, _Col) else gapDuration))


def window_time(windowColumn):
    from pyspark.sql._tiempo import Hora
    return _Col(Hora(_c(windowColumn)))


def _ventana_sql(c, d, s=None, i=None): return window(c, _py(d), None if s is None else _py(s), None if i is None else _py(i))
_SQL.update({"window": _ventana_sql, "session_window": lambda c, g: session_window(c, g if isinstance(_py(g), _X.Expr) else _py(g)), "window_time": window_time})


# --- parar a proposito
def _mensaje(m):
    if not isinstance(m, (str, _Col)): raise _ErrTipo("NOT_EXPECTED_TYPE", f"Argument `errMsg` should be Column or str, got {type(m).__name__}.")
    return m._e if isinstance(m, _Col) else _X.Lit(m)


def raise_error(errMsg): return _Col(_X.Aviso(_mensaje(errMsg)))
def assert_true(col, errMsg=None):
    """Nulo si la condicion se cumple. Si es falsa o nula, para."""
    c = _c(col)
    return _Col(_X.Aviso(_X.Lit(f"'{c.nombre()}' is not true!") if errMsg is None else _mensaje(errMsg), c))


def _por_bits(nom, col, op):
    def tipar(t):
        if isinstance(t, _Nada): return _INT
        if not isinstance(t, _ENT): _X._pide(r._e, 0, '"INTEGRAL"', r._e.hijos[0], t)
        return t
    r = _agr(nom, col, tipar, lambda v: _ft.reduce(op, v) if v else None)
    return r


def bit_and(col): return _por_bits("bit_and", col, lambda a, b: a & b)
def bit_or(col): return _por_bits("bit_or", col, lambda a, b: a | b)
def bit_xor(col): return _por_bits("bit_xor", col, lambda a, b: a ^ b)


_SQL.update({"raise_error": raise_error, "assert_true": assert_true, "bit_and": bit_and, "bit_or": bit_or, "bit_xor": bit_xor})


# --- funciones propias
def udf(f=None, returnType=_STR, *, useArrow=None):
    """Convierte una funcion de Python en una funcion de columnas. Se puede usar como decorador."""
    from pyspark.sql import _udf as U
    if f is None or isinstance(f, (str, _Tipo)): t = returnType if f is None else f; return lambda g: U.crear(g, t, U.tipo_de_udf(useArrow))
    return U.crear(f, returnType, U.tipo_de_udf(useArrow))


def call_udf(udfName, *cols): return _Col(_X._funcion(udfName.lower(), [_c(c) for c in cols]))
call_function = call_udf


from pyspark.sql._pandas import PandasUDFType, pandas_udf  # noqa: E402,F401
from pyspark.sql._udtf import udtf  # noqa: E402,F401


_PENDIENTES = {"arrow_udf", "arrow_udtf", "to_variant_object", "shuffle", "sentences",
               "conv", "bin", "sin", "cos", "tan", "width_bucket", "uniform", "make_interval", "make_dt_interval", "make_ym_interval",
               "histogram_numeric", "count_min_sketch"}


def __getattr__(n):
    if n in _PENDIENTES: raise _NoSim(f"F.{n}()")
    raise AttributeError(f"module 'pyspark.sql.functions' has no attribute '{n}'")
