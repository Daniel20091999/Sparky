"""Funciones de columna. Lo que falta avisa de que existe en Spark real.

Este modulo redefine sum, max, min, round y abs: dentro se usan siempre los de _bi.
"""
import builtins as _bi
import datetime as _dt
import functools as _ft
import hashlib as _hl
import math as _m
import re as _re
from decimal import ROUND_HALF_UP as _HU, Decimal as _D

from pyspark.errors import (AnalysisException as _Analisis, DateTimeException as _Fecha, ArrayIndexOutOfBoundsException as _Indice, IllegalArgumentException as _Argumento,
                            NoSimulado as _NoSim, PySparkTypeError as _ErrTipo, RegexException as _Regex, SparkRuntimeException as _Ejecucion)
from pyspark.sql import _expr as _X, _fechas as _T, _regex as _R
from pyspark.sql._nucleo import Column as _Col, Explota as _Explota, _c as _columna, _e, Sorteo as _Sorteo, _semilla
from pyspark.sql.types import (ArrayType as _Arr, DateType as _Date, DecimalType as _Dec, DoubleType as _Dbl,
                               IntegerType as _Int, LongType as _Long, StringType as _Str,
                               TimestampNTZType as _Ntz, TimestampType as _Ts, ENTEROS as _ENT)

_LITERALES = {"round", "substring", "concat_ws", "lpad", "rpad", "date_format"}   # argumentos python, no columnas
_NO_SQL = {"col", "column", "lit", "expr", "udf", "asc", "desc", "when", "broadcast"}
_INT, _LONG, _DBL, _STR, _DATE, _TS, _NTZ = _Int(), _Long(), _Dbl(), _Str(), _Date(), _Ts(), _Ntz()
_FALTA = object()


def _c(c):
    if isinstance(c, _X.Expr): return c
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
def _num(v): return [float(x) if isinstance(x, str) else x.timestamp() if isinstance(x, _dt.datetime) else x for x in v]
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
def _sumable(nom, c, tipo, fn):
    def tipar(t):
        if t == _DATE: _X._pide(r._e, 0, '"NUMERIC" or "ANSI INTERVAL"', r._e.hijos[0], t)
        return tipo(t)
    r = _agr(nom, c, tipar, fn)
    return r


def sum(c): return _sumable("sum", c, _tsum, _suma)
def sum_distinct(c): return _agr("sum", c, _tsum, _suma, distinto=True)
def avg(c): return _sumable("avg", c, _tavg, _media)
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
def _n(v): return lit(v) if isinstance(v, int) else _c(v)          # posiciones: un numero, o una columna por nombre
def _ex(v): return v._e if isinstance(v, _Col) else v if isinstance(v, _X.Expr) else _X.Lit(v)


def _t(nom, hijos, fn, tipo=_STR, oculto="", rotulo=None, reps=None, **k):
    """Funcion de texto: el primer dato llega ya como texto. `oculto` son argumentos que Spark solo muestra en la cabecera."""
    hijos = [_ex(h) for h in hijos]
    arg = ", ".join(h.nombre() for h in hijos)

    def tipar(*ts):
        t = ts[0]
        if not _X._atomico(t):
            raise _Analisis("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{e.nombre()}" due to data type mismatch: The first '
                            f'parameter requires the "STRING" type, however "{hijos[0].nombre()}" has the type "{t.simple.upper()}".', "42K09")
        return tipo
    e = _X.Fun(nom, hijos, tipar, lambda x, *v: fn(_X.texto(x), *v), rotulo=rotulo or (f"{nom}({arg}{oculto})" if oculto else None), reps=reps, **k)
    return _Col(e)


def upper(c): return _t("upper", [_c(c)], str.upper)
def lower(c): return _t("lower", [_c(c)], str.lower)
def ucase(str): return _t("ucase", [_c(str)], lambda s: s.upper())
def lcase(str): return _t("lcase", [_c(str)], lambda s: s.lower())
def initcap(c): return _t("initcap", [_c(c)], lambda s: " ".join(p[:1].upper() + p[1:].lower() for p in s.split(" ")))
def length(c): return _t("length", [_c(c)], len, _INT)
def char_length(str): return _t("char_length", [_c(str)], len, _INT)
def character_length(str): return _t("character_length", [_c(str)], len, _INT)
def reverse(c): return _t("reverse", [_c(c)], lambda s: s[::-1])


def _recorte(nom, lado, c, x, fn):
    if x is None: return _t(nom, [_c(c)], lambda s: fn(s, " "))
    a, b = _c(c), _c(x)
    return _t(nom, [a, b], fn, rotulo=f"TRIM({lado} {b.nombre()} FROM {a.nombre()})", reps=f"{nom}({b.rep()}, {a.rep()})")


def trim(col, trim=None): return _recorte("trim", "BOTH", col, trim, lambda s, x: s.strip(x) if x else s)
def ltrim(col, trim=None): return _recorte("ltrim", "LEADING", col, trim, lambda s, x: s.lstrip(x) if x else s)
def rtrim(col, trim=None): return _recorte("rtrim", "TRAILING", col, trim, lambda s, x: s.rstrip(x) if x else s)
def btrim(str, trim=None):
    return _t("btrim", [_c(str)] if trim is None else [_c(str), _c(trim)], lambda s, x=" ": s.strip(x) if x else s)


def concat(*c): return _f("concat", c, _STR, lambda *v: "".join(map(_X.texto, v)))


def concat_ws(sep, *c):
    def fn(s, *v): return s.join(_X.texto(y) for x in v if x is not None for y in (x if isinstance(x, list) else [x]) if y is not None)
    return _Col(_X.Fun("concat_ws", [_X.Lit(_py(sep)), *map(_c, c)], _STR, fn, propaga=False, nulo=False))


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
def md5(col): return _t("md5", [_c(col)], lambda s: _hl.md5(s.encode()).hexdigest())
def sha1(col): return _t("sha1", [_c(col)], lambda s: _hl.sha1(s.encode()).hexdigest())
def sha2(col, numBits): return _t("sha2", [_c(col), numBits], lambda s, n: _hl.new(f"sha{n or 256}", s.encode()).hexdigest())


def _formatea(patron, *v):
    """format_string: el Formatter de Java."""
    it, sal, p = iter(v), [], 0
    for m in _re.finditer(r"%(?:(\d+)\$)?([-#+ 0,(]*)(\d+)?(?:\.(\d+))?([a-zA-Z%])", patron):
        i, mar, ancho, pre, k = m.groups()
        sal.append(patron[p:m.start()]); p = m.end()
        if k in "%n": sal.append("%" if k == "%" else "\n"); continue
        x, cero = v[int(i) - 1] if i else next(it, _FALTA), "0" in mar
        entero, real = isinstance(x, int) and not isinstance(x, bool), isinstance(x, (float, _D))
        if x is _FALTA or x is not None and (k in "dxX" and not entero or k in "fe" and not real):
            raise _Argumento("", f"Format specifier '{m[0]}'" if x is _FALTA else f"{k} != {type(x).__name__}")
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
_SQL = {"trim": lambda *a: trim(*a[::-1]), "ltrim": lambda *a: ltrim(*a[::-1]), "rtrim": lambda *a: rtrim(*a[::-1]),
        "lpad": lambda c, n, p=" ": lpad(c, n, p), "rpad": lambda c, n, p=" ": rpad(c, n, p),
        "regexp_extract": lambda c, p, i=1: regexp_extract(c, p, i),
        "position": lambda x, c, p=1: position(x, c, p),
        "try_to_timestamp": lambda c, p=None: try_to_timestamp(c, p),
        **{n: lambda c, t=t: _Col(_X.Cast(_c(c), t)) for n, t in (("date", "date"), ("timestamp", "timestamp"), ("int", "int"), ("bigint", "bigint"), ("string", "string"),
                                                                 ("double", "double"), ("float", "float"), ("boolean", "boolean"))}}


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
def pmod(dividend, divisor): return _f("pmod", [_n(dividend), _n(divisor)], lambda a, b: _X.comun(a, b), lambda a, b: a % b if b else None, nulo=True)
def try_divide(left, right): return _Col(_X.DivSegura(_c(left), _c(right)))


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


def _ahora(): return _dt.datetime.now(_T.UTC)
def current_date(): return _f("current_date", [], _DATE, lambda: _T.fecha(_ahora()), nulo=False)
def current_timestamp(): return _f("current_timestamp", [], _TS, _ahora, nulo=False)
def now(): return _f("now", [], _TS, _ahora, nulo=False)
def localtimestamp(): return _f("localtimestamp", [], _NTZ, lambda: _T.local(_ahora()), nulo=False)
curdate = current_date
def current_timezone(): return _f("current_timezone", [], _STR, _T.nombre_sesion, nulo=False)


# leer: con formato manda el patron; sin formato, las reglas de cast
def _lee(nom, c, fmt, t, ayuda):
    """to_date, to_timestamp y sus versiones try_, que cambian el error por un nulo."""
    prueba, ntz = nom.startswith("try_"), t == _NTZ
    c = _c(c)

    def fn(x, p=None):
        try: return _X.convertir(_T.leer(x, p, ayuda, ntz) if p is not None and isinstance(x, str) else x, t)
        except _Fecha:
            if prueba: return None
            raise
    e = _X.Fun(nom, [c] if fmt is None else [c, _ex(fmt)], t, lambda x, *p: fn(x if isinstance(x, _dt.date) else _X.texto(x), *p))
    e.nulo = lambda esq: prueba or c.nulo(esq) or fmt is None and not _X.es_fecha(c.tipo(esq))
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
    raise _Fecha("DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION", str(e) + ".", "22023") from None


def _componer(a, m, d, h=0, mi=0, s=0):
    s = _D(str(s))
    try: return _T._resolver({"Year": a, "MonthOfYear": m, "DayOfMonth": d, "HourOfDay": h, "MinuteOfHour": mi, "SecondOfMinute": int(s), "micro": int(s % 1 * 1000000)})
    except ValueError as e: _fuera(e)


def make_date(year, month, day): return _x("make_date", [_c(year), _c(month), _c(day)], "III", _DATE, lambda *v: _componer(*v).date())
def make_timestamp(years, months, days, hours, mins, secs):
    return _x("make_timestamp", [_c(c) for c in (years, months, days, hours, mins, secs)], "IIIII-", _TS, lambda *v: _T.situar(_componer(*v)))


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
            t = _ft.reduce(lambda a, b: a and _X.comun(a, b), ts) if ts else _STR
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


_cuenta = iter(range(10**9))


def _aplica(nom, c, f):
    vs = [_X.Variable(f"{n}_{next(_cuenta)}") for n in ("x", "y", "z")[:_bi.min(f.__code__.co_argcount, 2) if hasattr(f, "__code__") else 1]]
    return _Col(_X.DeLista(nom, _c(c), _X.Lambda(_e(f(*map(_Col, vs))), vs)))


def filter(col, f): return _aplica("filter", col, f)
def transform(col, f): return _aplica("transform", col, f)
def exists(col, f): return _aplica("exists", col, f)
def forall(col, f): return _aplica("forall", col, f)
def _solo_lista(nom, c, tipo, fn, **k): return _de_lista(nom, [c], tipo, fn, '"ARRAY"', **k)
def array_max(col): return _solo_lista("array_max", col, _elemento, lambda l: _bi.max((x for x in l if x is not None), default=None, key=_X.medida), nulo=True)
def array_min(col): return _solo_lista("array_min", col, _elemento, lambda l: _bi.min((x for x in l if x is not None), default=None, key=_X.medida), nulo=True)
def array_distinct(col): return _solo_lista("array_distinct", col, _igual, lambda l: list(dict.fromkeys(map(_X.igualar, l))))
def array_size(col): return _solo_lista("array_size", col, _INT, len)
def cardinality(col): return _de_lista("cardinality", [col], _INT, len)


def array_except(col1, col2):
    def tipo(a, b):
        if not isinstance(a, _Arr) or not isinstance(b, _Arr) or a.elementType != b.elementType:
            raise _Analisis("DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES", f'Cannot resolve "{r._e.nombre()}" due to data type mismatch: Input to function `array_except` should have '
                            f'been two "ARRAY" with same element type, but it\'s ["{a.simple.upper()}", "{b.simple.upper()}"].', "42K09")
        return a
    r = _f("array_except", [col1, col2], tipo, lambda a, b: [x for x in dict.fromkeys(a) if x not in b])
    return r


def size(c): return _de_lista("size", [c], _INT, len)
def _dentro(l, n): return l[n - 1 if n > 0 else n] if 0 < _bi.abs(n) <= len(l) else None
def _elemento(t, *_): return t.elementType


def _de_lista(nom, cols, tipo, fn, pide='("ARRAY" or "MAP")', **k):
    """Funcion cuyo primer dato tiene que ser una lista (o un mapa, si lo dice `pide`)."""
    def tipar(t, *ts):
        if _X._atomico(t):
            raise _Analisis("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{e._e.nombre()}" due to data type mismatch: The first parameter '
                            f'requires the {pide} type, however "{e._e.hijos[0].nombre()}" has the type "{t.simple.upper()}".', "42K09")
        return tipo(t, *ts) if callable(tipo) else tipo
    e = _f(nom, cols, tipar, fn, **k)
    return e


def get(col, index): return _f("get", [col, _n(index)], _elemento, lambda l, n: l[n] if 0 <= n < len(l) else None, nulo=True)


def _elem(l, n):
    if isinstance(l, dict): return l.get(n)
    if n == 0: _sin_cero()
    if _bi.abs(n) > len(l):
        raise _Indice("INVALID_ARRAY_INDEX_IN_ELEMENT_AT", f"The index {n} is out of bounds. The array has {len(l)} elements. Use `try_element_at` "
                      "to tolerate accessing element at invalid index and return NULL instead.", "22003")
    return _dentro(l, n)


def element_at(col, extraction): return _de_lista("element_at", [col, lit(extraction)], lambda t, _: _X.campo(t, extraction)[0], _elem, nulo=True)
def try_element_at(col, extraction):
    return _de_lista("try_element_at", [col, extraction], lambda t, _: _X.campo(t, 0)[0],
              lambda l, n: l.get(n) if isinstance(l, dict) else _dentro(l, n) if n else _sin_cero(), nulo=True)


def array_join(col, delimiter, null_replacement=None):
    def fn(l, d, *r): return d.join(_X.texto(x) if x is not None else r[0] for x in l if x is not None or r)
    return _de_lista("array_join", [col, lit(delimiter), *([] if null_replacement is None else [lit(null_replacement)])], _STR, fn, '"ARRAY<STRING>"')


def array_contains(col, value):
    return _f("array_contains", [col, lit(value)], _X.BOOL, lambda l, x: x in l or (None if None in l else False))


def sort_array(col, asc=True):
    def fn(l, asc):
        nulos, v = [x for x in l if x is None], sorted((x for x in l if x is not None), key=_X.medida, reverse=not asc)
        return nulos + v if asc else v + nulos
    return _de_lista("sort_array", [col, lit(asc)], lambda t, _: t, fn, '"ARRAY"')


def slice(x, start, length):
    def fn(l, i, n): return l[i - 1:][:n] if i > 0 else l[i:][:n] if -i <= len(l) else []
    return _f("slice", [x, _n(start), _n(length)], lambda t, *_: t, fn)


def explode(c): return _Col(_Explota(_c(c)))


_PENDIENTES = {"udf", "pandas_udf", "broadcast", "row_number", "rank", "dense_rank", "lag", "lead", "ntile", "window", "from_json",
               "to_json", "struct", "create_map", "grouping", "monotonically_increasing_id", "randn", "hash", "sentences", "to_char", "to_number", "spark_partition_id",
               "input_file_name", "percentile_approx", "corr", "pow", "bround", "format_number", "posexplode", "explode_outer", "array_sort", "array_position", "array_remove",
               "arrays_zip", "try_to_number", "median", "mode", "aggregate", "reduce", "make_interval", "make_dt_interval", "make_ym_interval", "window_time", "session_window",
               "zip_with", "array_union", "array_intersect"}


def __getattr__(n):
    if n in _PENDIENTES: raise _NoSim(f"F.{n}()")
    raise AttributeError(f"module 'pyspark.sql.functions' has no attribute '{n}'")
