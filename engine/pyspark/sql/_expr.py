"""Expresiones: nombre (como lo escribe Spark), tipo y evaluacion con logica de tres valores."""
import datetime as dt
import functools
import math
import re
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal

from pyspark.errors import (AnalysisException, ArithmeticException, ArrayIndexOutOfBoundsException, DateTimeException, NoSimulado, NumberFormatException, ParseException,
                             RegexException, SparkRuntimeException)
from pyspark.sql import _fechas, _regex
from pyspark.sql.types import *  # noqa: F403
from pyspark.sql.types import ENTEROS, _BITS, _atomico, desde_ddl, inferir

LONG, DOUBLE, STR, BOOL = LongType(), DoubleType(), StringType(), BooleanType()


def txt_double(x):
    """Double.toString de Java: notacion cientifica a partir de 10^7."""
    if math.isnan(x): return "NaN"
    if math.isinf(x): return "Infinity" if x > 0 else "-Infinity"
    if x == 0 or 1e-3 <= abs(x) < 1e7: return repr(float(x)) if "e" not in repr(x) else f"{x:f}"
    s, d, e = Decimal(repr(x)).normalize().as_tuple()
    dig = "".join(map(str, d))
    return f"{'-' if s else ''}{dig[0]}.{dig[1:] or '0'}E{e + len(dig) - 1}"


NAN = float("nan")
def es_nan(v): return isinstance(v, float) and v != v


def igualar(v):
    """Para agrupar y quitar repetidos, todos los NaN son el mismo valor, y -0.0 es 0.0."""
    if isinstance(v, tuple): return tuple(map(igualar, v)) if type(v) is tuple else v
    return v if not isinstance(v, float) else NAN if v != v else v or 0.0


def medida(v):
    """Para comparar: en Spark, NaN es igual a NaN y mayor que cualquier otro numero."""
    return v if not isinstance(v, float) else (True, 0.0) if v != v else (False, v)


def texto(v):
    if v is None: return "NULL"
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, float): return txt_double(v)
    if isinstance(v, Decimal): return f"{v:f}"
    if isinstance(v, dt.datetime): return _fechas.escribir(v)
    if isinstance(v, dt.date): return v.isoformat()
    if isinstance(v, list): return "[" + ", ".join(map(texto, v)) + "]"
    if isinstance(v, tuple): return "{" + ", ".join(map(texto, v)) + "}"
    if isinstance(v, dict): return "{" + ", ".join(f"{texto(k)} -> {texto(x)}" for k, x in v.items()) + "}"
    return str(v)


def _distancia(a, b):
    f = list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        prev, f[0] = f[0], i
        for j, y in enumerate(b, 1): prev, f[j] = f[j], min(f[j] + 1, f[j - 1] + 1, prev + (x != y))
    return f[-1]


def _partir(n):
    """Trozos de un nombre: d.ciudad son dos; `d.ciudad`, entre acentos graves, uno."""
    return [p.strip("`") for p in re.findall(r"`[^`]+`|[^.`]+", n)] or [n]


def _coincide(nombre, esq):
    """Posicion de la columna con ese nombre exacto, o None. Primero las visibles y despues las ocultas."""
    n, corte = nombre.lower(), len(esq) if esq.propios is None else esq.propios
    for a, b in ((0, corte), (corte, len(esq))):
        i = [k for k in range(a, b) if esq[k].name.lower() == n]
        if len(i) == 1 or i and esq.ids and len({id(esq.ids[k]) for k in i}) == 1: return i[0]
        if i:
            raise AnalysisException("AMBIGUOUS_REFERENCE", f"Reference `{nombre}` is ambiguous, could be: "
                                    + "[" + ", ".join(f"`{esq[k].name}`" for k in i) + "].", "42704")
    return None


def no_resuelta(partes, esq):
    n = ".".join(partes)
    sug = sorted(esq.names[:esq.propios], key=lambda c: _distancia(n.lower(), c.lower()))[:5]
    raise AnalysisException("UNRESOLVED_COLUMN.WITH_SUGGESTION", "A column, variable, or function parameter with name "
                            f"`{'`.`'.join(partes)}` cannot be resolved. Did you mean one of the following? ["
                            + ", ".join(f"`{c}`" for c in sug) + "].", "42703")


def indice(nombre, esq):
    i = _coincide(nombre, esq)
    return no_resuelta([nombre], esq) if i is None else i


class Parte:
    """Particion que se esta recorriendo. `vuelta` cambia en cada pasada: con ella vuelve a empezar rand()."""
    k, vuelta = 0, None


class Expr:
    hijos = ()
    def azarosa(self): return any(h.azarosa() for h in self.hijos)
    def nombre(self): raise NotImplementedError
    def rep(self): return self.nombre()        # como se ve en print(columna)
    def titulo(self): return self.nombre()     # como se llama la columna del resultado
    def tipo(self, esq): raise NotImplementedError
    def ev(self, fila): raise NotImplementedError
    def nulo(self, esq): return True

    def ligar(self, esq):
        """Resuelve columnas a posiciones; aqui saltan los errores de analisis."""
        import copy
        c = copy.copy(self)
        c.hijos = tuple(h.ligar(esq) for h in self.hijos)
        c.t = c.tipo(esq)
        return c

    def agregada(self): return any(h.agregada() for h in self.hijos)
    def agregadas(self): return [x for h in self.hijos for x in h.agregadas()]
    def cols(self): return [x for h in self.hijos for x in h.cols()]

    def cambiar(self, f):
        """Copia del arbol con f(columna) en lugar de cada columna."""
        import copy
        c = copy.copy(self)
        c.hijos = tuple(h.cambiar(f) for h in self.hijos)
        return c


class Col(Expr):
    """Columna por nombre. Si sale de una tabla (df.x), `ident` dice de cual: no vale otra que se llame igual."""
    def __init__(self, n, exacto=False, ident=None):
        self.n, self.ident = n, ident
        self.partes = [n] if exacto else _partir(n)

    def nombre(self): return ".".join(self.partes)
    def titulo(self): return self.partes[-1]        # select("d.ciudad") llama «ciudad» a la columna
    def cols(self): return [self]
    def cambiar(self, f): return f(self)

    def _buscar(self, esq):
        """Deja la posicion en self.i y, si es un campo dentro de una estructura, su camino. Devuelve tipo y si admite nulos."""
        self.camino = []
        if self.ident is not None:
            i = next((k for k, x in enumerate(esq.ids or []) if x is self.ident), None)
            if i is None:
                n, vis = self.rep(), esq.names[:esq.propios]
                igual = n.lower() in map(str.lower, vis)
                raise AnalysisException("MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_" + ("APPEAR_IN_OPERATION" if igual else
                                        "MISSING_FROM_INPUT"), f'Resolved attribute(s) "{n}" missing from '
                                        + ", ".join(f'"{x}"' for x in vis) + " in operator !Project. "
                                        + (f'Attribute(s) with the same name appear in the operation: "{n}".\n'
                                           "Please check if the right attribute(s) are used." if igual else ""), "XX000")
            self.i = i
            return esq[i].dataType, esq[i].nullable
        i = _coincide(self.partes[0], esq)
        if i is None or len(self.partes) > 1 and _atomico(esq[i].dataType): no_resuelta(self.partes, esq)
        self.i, t, nulo = i, esq[i].dataType, esq[i].nullable
        for p in self.partes[1:]:
            t, k, n = campo(t, p); nulo = nulo or n; self.camino.append(k)
        return t, nulo

    def tipo(self, esq): return self._buscar(esq)[0]
    def nulo(self, esq): return self._buscar(esq)[1]

    def ev(self, f):
        v = f[self.i]
        for k in self.camino: v = sacar(v, k)
        return v


def campo(t, k):
    """Tipo, clave y nulabilidad de lo que hay dentro de una estructura, un mapa o una lista."""
    if isinstance(t, StructType):
        i = next((i for i, c in enumerate(t) if c.name.lower() == str(k).lower()), None)
        if i is None:
            raise AnalysisException("FIELD_NOT_FOUND", f"No such struct field `{k}` in "
                                    + ", ".join(f"`{n}`" for n in t.names) + ".", "42704")
        return t[i].dataType, i, t[i].nullable
    if isinstance(t, MapType): return t.valueType, k, True
    if isinstance(t, ArrayType): return t.elementType, k, True
    raise AnalysisException("INVALID_EXTRACT_BASE_FIELD_TYPE", f"Can't extract a value from \"{k}\". Need a complex type "
                            f'[STRUCT, ARRAY, MAP] but got "{t.simple.upper()}".', "42000")


def sacar(v, k):
    return None if v is None else v.get(k) if isinstance(v, dict) else v[k]


class Dentro(Expr):
    """columna["campo"], para estructuras y mapas."""
    def __init__(self, h, k): self.hijos, self.k = (h,), k

    def nombre(self):
        estr = isinstance(getattr(self, "_th", None), StructType)
        return f"{self.hijos[0].nombre()}.{self.k}" if estr else f"{self.hijos[0].nombre()}[{self.k}]"
    def rep(self): return f"{self.hijos[0].rep()}[{self.k!r}]"

    def tipo(self, esq):
        self._th = self.hijos[0].tipo(esq)
        if _atomico(self._th): campo(self._th, self.hijos[0].nombre())      # el error nombra la columna
        t, self.clave, _ = campo(self._th, self.k)
        return t

    def nulo(self, esq): return True
    def ev(self, f):
        v = self.hijos[0].ev(f)
        if isinstance(v, list) and not 0 <= self.clave < len(v):
            raise ArrayIndexOutOfBoundsException("INVALID_ARRAY_INDEX", f"The index {self.clave} is out of bounds. The array has {len(v)} elements. "
                                                 "Use the SQL function `get()` to tolerate accessing element at invalid index and return "
                                                 "NULL instead.", "22003")
        return sacar(v, self.clave)


class Lit(Expr):
    def __init__(self, v, crudo=False):
        if not crudo and isinstance(v, dt.datetime): v = _fechas.entrar(v)
        if type(v) is dt.timedelta: v = _fechas.Lapso.de(v)
        self.v = v
        t = inferir(v)
        if isinstance(t, LongType) and -2**31 <= v < 2**31: t = IntegerType()
        if isinstance(t, DecimalType):
            _, d, e = v.as_tuple(); t = DecimalType(max(len(d), -e), max(-e, 0))
        self._t = t
    def nombre(self):
        if isinstance(self.v, dt.datetime): return f"TIMESTAMP '{texto(self.v)}'"
        return f"DATE '{self.v}'" if isinstance(self.v, dt.date) else texto(self.v)
    def rep(self):
        if isinstance(self.v, dt.datetime) and not self.v.microsecond: return texto(self.v) + ".0"
        return f"'{self.v}'" if isinstance(self.v, str) else texto(self.v)
    def tipo(self, esq): return self._t
    def nulo(self, esq): return self.v is None
    def ev(self, f): return self.v


class Alias(Expr):
    def __init__(self, h, n): self.hijos, self.n = (h,), n
    def nombre(self): return f"{self.hijos[0].nombre()} AS {self.n}"        # dentro de otra expresion
    def titulo(self): return self.n
    def rep(self): return f"{self.hijos[0].rep()} AS {self.n}"
    def tipo(self, esq): return self.hijos[0].tipo(esq)
    def nulo(self, esq): return self.hijos[0].nulo(esq)
    def ev(self, f): return self.hijos[0].ev(f)


def es_num(t): return isinstance(t, NumericType)
def es_fecha(t): return isinstance(t, (DateType, TimestampType, TimestampNTZType))
def es_intervalo(t): return isinstance(t, (DayTimeIntervalType, YearMonthIntervalType))


def comun(a, b):
    """Tipo al que Spark lleva dos operandos."""
    if a == b or isinstance(b, NullType): return a
    if isinstance(a, NullType): return b
    if es_num(a) and es_num(b):
        if any(isinstance(x, (DoubleType, FloatType)) for x in (a, b)): return DOUBLE
        if isinstance(a, DecimalType) or isinstance(b, DecimalType):
            a, b = a_decimal(a), a_decimal(b)
            s = max(a.scale, b.scale)
            return DecimalType(min(38, max(a.precision - a.scale, b.precision - b.scale) + s), s)
        return max((a, b), key=lambda t: ENTEROS.index(type(t)))
    if isinstance(a, StringType) and es_num(b): return LONG if isinstance(b, ENTEROS) else DOUBLE
    if isinstance(b, StringType) and es_num(a): return comun(b, a)
    if isinstance(a, StringType): return b
    if isinstance(b, StringType): return a
    if es_fecha(a) and es_fecha(b): return next(t for t in (TimestampType(), TimestampNTZType()) if t in (a, b))
    if isinstance(a, DayTimeIntervalType) and isinstance(b, DayTimeIntervalType): return DayTimeIntervalType()
    if isinstance(a, YearMonthIntervalType) and isinstance(b, YearMonthIntervalType): return YearMonthIntervalType()
    return None


def a_decimal(t):
    if isinstance(t, DecimalType): return t
    return DecimalType({ByteType: 3, ShortType: 5, IntegerType: 10, LongType: 20}[type(t)], 0)


def _mal(v, t):
    raise (SparkRuntimeException if isinstance(t, BooleanType) else DateTimeException if es_fecha(t)
           else NumberFormatException)("CAST_INVALID_INPUT", f"The value '{v}' of the type \"STRING\" cannot be cast to "
                                f"\"{t.simple.upper()}\" because it is malformed. Correct the value as per the syntax, or "
                                "change its target type. Use `try_cast` to tolerate malformed input and return NULL "
                                "instead.", "22018")


def convertir(v, t):
    if v is None: return None
    if isinstance(t, StringType): return texto(v)
    if isinstance(v, str):
        s = v.strip()
        try:
            if isinstance(t, ENTEROS):
                if not re.fullmatch(r"[+-]?\d+", s): _mal(v, t)
                return int(s)
            if isinstance(t, (DoubleType, FloatType)): return float(s)
            if isinstance(t, DecimalType): return Decimal(s).quantize(Decimal(1).scaleb(-t.scale), ROUND_HALF_UP)
            if isinstance(t, DateType): return _fechas.leer_fecha(s)
            if es_fecha(t): return _fechas.leer_instante(s, isinstance(t, TimestampNTZType))
            if isinstance(t, BooleanType): return {"true": True, "false": False, "1": True, "0": False}[s.lower()]
        except (ValueError, ArithmeticError, KeyError): _mal(v, t)
    if isinstance(v, float) and not math.isfinite(v):
        if isinstance(t, DecimalType): return None
        if isinstance(t, ENTEROS):
            raise ArithmeticException("CAST_OVERFLOW", f'The value {texto(v)} of the type "DOUBLE" cannot be cast to "{t.simple.upper()}" '
                                      "due to an overflow. Use `try_cast` to tolerate overflow and return NULL instead.", "22003")
    if isinstance(t, TimestampType) and isinstance(v, (int, float, Decimal)): return _fechas.EPOCA + dt.timedelta(microseconds=int(Decimal(v) * 1000000))
    if isinstance(v, _fechas.Lapso) and isinstance(t, ENTEROS): return v // (_fechas.DIA if v.campos == ("DAY", "DAY") else _fechas.SEG)
    if isinstance(v, dt.datetime) and es_num(t):
        v = Decimal((v - _fechas.EPOCA) // _fechas.MICRO) / 1000000
        if isinstance(t, ENTEROS): v = math.floor(v)
    if isinstance(t, ENTEROS): return int(v)
    if isinstance(t, (DoubleType, FloatType)): return float(v)
    if isinstance(t, DecimalType):
        r = Decimal(repr(v) if isinstance(v, float) else int(v) if isinstance(v, bool) else v).quantize(
            Decimal(1).scaleb(-t.scale), ROUND_HALF_UP)
        return r or r.copy_abs()               # un decimal no tiene cero negativo
    if isinstance(t, BooleanType): return bool(v)
    if isinstance(t, DateType): return _fechas.fecha(v)
    if isinstance(t, TimestampType): return _fechas.instante(v)
    if isinstance(t, TimestampNTZType): return _fechas.local(v)
    return v


def _tipos_mal(e, a, b):
    raise AnalysisException("DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES", f'Cannot resolve "{e.nombre()}" due to data type '
                            f"mismatch: the left and right operands of the binary operator have incompatible types "
                            f'("{a.simple.upper()}" and "{b.simple.upper()}").', "42K09")


def _no_encajan(e, que, tipos):
    raise AnalysisException("DATATYPE_MISMATCH.DATA_DIFF_TYPES", f'Cannot resolve "{e.nombre()}" due to data type mismatch: '
                            f"Input to `{que}` should all be the same type, but it's ["
                            + ", ".join(f'"{t.simple.upper()}"' for t in tipos) + "].", "42K09")


def _pide(e, k, tipos, h, t):
    """El argumento k (desde 0) no es del tipo que toca."""
    raise AnalysisException("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{e.nombre()}" due to data type mismatch: The '
                            f'{("first", "second", "third", "fourth", "fifth")[min(k, 4)]} parameter requires the {tipos} type, however '
                            f'"{h.nombre()}" has the type "{t.simple.upper()}".', "42K09")


PEQUES = '("INT" or "SMALLINT" or "TINYINT")'


class Arit(Expr):
    modo = None          # suma o resta de calendario: dias, meses, resta, ajusta (fecha con intervalo), junta y escala (intervalos)
    def __init__(self, op, a, b): self.op, self.hijos = op, (a, b)

    def nombre(self):
        a, b = (h.nombre() for h in self.hijos)
        if self.modo == "dias": return f"date_{'add' if self.op == '+' else 'sub'}({a}, {b})"
        if self.modo == "dias del intervalo":
            b = f"extractansiintervaldays({b})"
            return f"date_add({a}, {b if self.op == '+' else f'(- {b})'})"
        if self.modo == "ajusta": return f"{a} {self.op} {b}"
        return f"({a} {self.op} {b})"

    def _calendario(self, a, b):
        """Tipo del resultado si hay fechas o intervalos; None si es aritmetica normal."""
        x, y = self.hijos
        self.modo = None
        if self.op == "*" and es_intervalo(b): self.hijos, a, b, x, y = (y, x), b, a, y, x
        if self.op in "*/" and es_intervalo(a) and es_num(b):
            self.modo = "escala"
            return type(a)()
        if self.op not in "+-" or not (es_fecha(a) or es_fecha(b) or es_intervalo(a) or es_intervalo(b)): return None
        if self.op == "+" and (isinstance(b, DateType) and not es_fecha(a) or es_fecha(b) and es_intervalo(a)):
            self.hijos, a, b, x, y = (y, x), b, a, y, x
        if es_intervalo(b):
            if es_fecha(a) or isinstance(a, StringType) and isinstance(b, DayTimeIntervalType):
                dias = isinstance(a, DateType) and b == DayTimeIntervalType("DAY")
                self.modo = "dias del intervalo" if dias else "ajusta"
                return TimestampType() if isinstance(a, DateType) and not dias and isinstance(b, DayTimeIntervalType) else a
            if type(a) is type(b):
                self.modo = "junta"
                return comun(a, b)
            return None
        if self.op == "-" and (es_fecha(a) or es_fecha(b)) and all(es_fecha(t) or isinstance(t, StringType) for t in (a, b)):
            self.modo = "resta"
            return DayTimeIntervalType("DAY") if DateType() in (a, b) and not {TimestampType(), TimestampNTZType()} & {a, b} else DayTimeIntervalType()
        if isinstance(a, DateType) and not isinstance(b, NullType):
            self.modo = "dias"
            if not isinstance(b, (ByteType, ShortType, IntegerType)):
                if isinstance(b, DecimalType): b = DOUBLE
                _pide(self, 1, PEQUES, y, DateType() if isinstance(b, StringType) else b)
            return a
        if self.op == "-" and isinstance(b, DateType) and es_num(a): _pide(self, 0, '"DATE"', x, a)
        return None

    def _ev_calendario(self, a, b):
        sig = 1 if self.op == "+" else -1
        if self.modo == "dias": return a + _fechas.DIA * (sig * b)
        if self.modo in ("ajusta", "dias del intervalo"):
            if isinstance(a, str): return texto(_fechas.sumar(_fechas.instante(a), b * sig))
            if isinstance(a, dt.datetime) or self.modo != "ajusta" or isinstance(b, _fechas.Meses): return _fechas.sumar(a, b if sig > 0 else -b)
            return _fechas.sumar(_fechas.instante(a), b if sig > 0 else -b)
        if self.modo == "resta":
            if self.c.campos == ("DAY", "DAY"): r = _fechas.fecha(a) - _fechas.fecha(b)
            else: r = _fechas.local(a) - _fechas.local(b)
            return _fechas.Lapso.de(r, self.c.campos)
        if isinstance(a, _fechas.Meses): return _fechas.Meses(a.n + sig * b.n if self.modo == "junta" else round(a.n * b if self.op == "*" else a.n / b), self.c.campos)
        return _fechas.Lapso.de(a + b * sig if self.modo == "junta" else a * float(b) if self.op == "*" else a / float(b), self.c.campos)

    def rep(self): return f"{self.op}({self.hijos[0].rep()}, {self.hijos[1].rep()})"

    def tipo(self, esq):
        a, b = (h.tipo(esq) for h in self.hijos)
        if c := self._calendario(a, b): self.c = c; return c
        c = comun(a, b)
        if isinstance(c, StringType):
            raise AnalysisException("DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE", f'Cannot resolve "{self.nombre()}" due to data '
                                    'type mismatch: the binary operator requires the input type ("NUMERIC" or "INTERVAL DAY '
                                    'TO SECOND" or "INTERVAL YEAR TO MONTH" or "INTERVAL"), not "STRING".', "42K09")
        if c is None or not (es_num(c) or isinstance(c, NullType)): _tipos_mal(self, a, b)
        if isinstance(c, DecimalType):
            a, b = (a_decimal(Lit(Decimal(h.v))._t) if isinstance(h, Lit) and isinstance(h.v, int) else a_decimal(t)
                    for h, t in zip(self.hijos, (a, b)))
            p1, s1, p2, s2 = a.precision, a.scale, b.precision, b.scale
            if self.op == "*": p, s = p1 + p2 + 1, s1 + s2
            elif self.op == "/": s = max(6, s1 + p2 + 1); p = p1 - s1 + s2 + s
            elif self.op == "%": s = max(s1, s2); p = min(p1 - s1, p2 - s2) + s
            else: s = max(s1, s2); p = max(p1 - s1, p2 - s2) + s + 1
            if p > 38: s = max(38 - (p - s), min(s, 6)); p = 38
            c = DecimalType(p, s)
        elif self.op == "/": c = DOUBLE
        self.c = c
        return c

    def nulo(self, esq):          # dividir puede dar NULL aunque los operandos no lo admitan
        t = self.tipo(esq)
        if self.modo: return any(h.nulo(esq) or isinstance(h.tipo(esq), StringType) for h in self.hijos)
        return self.op in "/%" or isinstance(t, DecimalType) or any(h.nulo(esq) for h in self.hijos)

    def ev(self, f):
        a, b = (h.ev(f) for h in self.hijos)
        if a is None or b is None: return None
        if self.modo: return self._ev_calendario(a, b)
        if isinstance(self.c, DecimalType): a, b = (Decimal(x) for x in (a, b))
        else: a, b = convertir(a, self.c), convertir(b, self.c)
        if self.op in "/%" and b == 0:
            raise ArithmeticException("DIVIDE_BY_ZERO", "Division by zero. Use `try_divide` to tolerate divisor being 0 "
                                      "and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to "
                                      "bypass this error.", "22012")
        r = (a + b if self.op == "+" else a - b if self.op == "-" else a * b if self.op == "*"
             else a / b if self.op == "/" else (math.fmod(a, b) if isinstance(a, float) else a - b * int(a / b)))
        return r.quantize(Decimal(1).scaleb(-self.c.scale), ROUND_HALF_UP) if isinstance(self.c, DecimalType) else r


class Comp(Expr):
    def __init__(self, op, a, b): self.op, self.hijos = op, (a, b)

    def nombre(self):
        a, b = (h.nombre() for h in self.hijos)
        return f"(NOT ({a} = {b}))" if self.op == "!=" else f"({a} {self.op} {b})"

    def rep(self):
        r = ", ".join(h.rep() for h in self.hijos)
        return f"!(=({r}))" if self.op == "!=" else f"{self.op}({r})"

    def tipo(self, esq):
        a, b = (h.tipo(esq) for h in self.hijos)
        self.c = comun(a, b)
        if self.c is None: _tipos_mal(self, a, b)
        return BOOL

    def nulo(self, esq): return self.op != "<=>" and any(h.nulo(esq) for h in self.hijos)

    def ev(self, f):
        a, b = (h.ev(f) for h in self.hijos)
        if a is None or b is None: return a is b if self.op == "<=>" else None
        if isinstance(self.c, DecimalType): a, b = Decimal(a), Decimal(b)
        else: a, b = (medida(convertir(x, self.c)) for x in (a, b))
        return {"=": a == b, "<=>": a == b, "!=": a != b, "<": a < b, ">": a > b, "<=": a <= b, ">=": a >= b}[self.op]


class Logica(Expr):
    def __init__(self, op, a, b): self.op, self.hijos = op, (a, b)
    def nombre(self): return f"({self.hijos[0].nombre()} {self.op} {self.hijos[1].nombre()})"
    def rep(self): return f"{self.op.lower()}({self.hijos[0].rep()}, {self.hijos[1].rep()})"

    def tipo(self, esq):
        a, b = (h.tipo(esq) for h in self.hijos)
        c = comun(a, b)          # un texto junto a un booleano se intenta convertir al ejecutar
        if not isinstance(c, (BooleanType, NullType)): _tipos_mal(self, a, b)
        return BOOL

    def nulo(self, esq): return any(h.nulo(esq) for h in self.hijos)

    def ev(self, f):
        a, b = (convertir(h.ev(f), BOOL) for h in self.hijos)
        corta = self.op == "OR"
        if a is corta or b is corta: return corta
        return None if a is None or b is None else not corta


class Fun(Expr):
    """Funcion de fila. fn recibe valores; si propaga y hay algun NULL, devuelve NULL."""
    def __init__(self, nom, hijos, tipo, fn, propaga=True, rotulo=None, nulo=None, une=False, reps=None):
        self.nom, self.hijos, self._t, self.fn, self.propaga = nom, tuple(hijos), tipo, fn, propaga
        self.une = une      # como coalesce: solo es NULL si lo son todos
        self.rotulo, self._n, self.reps = rotulo, nulo, reps      # reps: como se ve al imprimirla, si no es lo normal

    def nombre(self): return self.rotulo or f"{self.nom}({', '.join(h.nombre() for h in self.hijos)})"
    def rep(self):
        if self.reps: return self.reps
        n = {"not": "!", "isnull": "isNull", "isnotnull": "isNotNull", "isnan": "isNaN"}.get(self.nom, self.nom.lower())
        return f"{n}({', '.join(h.rep() for h in self.hijos)})"
    def nulo(self, esq):
        return (all if self.une else any)(h.nulo(esq) for h in self.hijos) if self._n is None else self._n
    def tipo(self, esq):
        return self._t(*[h.tipo(esq) for h in self.hijos]) if callable(self._t) else self._t

    def ev(self, f):
        v = [h.ev(f) for h in self.hijos]
        return None if self.propaga and any(x is None for x in v) else self.fn(*v)


def Extremo(nom, hijos, elige):
    """greatest y least: el mayor o el menor de la fila, sin contar los nulos."""
    def tipo(*ts):
        if any(isinstance(t, StringType) for t in ts) and not all(isinstance(t, (StringType, NullType)) for t in ts): _no_encajan(e, nom, ts)
        t = functools.reduce(lambda a, b: a and comun(a, b), ts)
        if t is None: _no_encajan(e, nom, ts)
        e.c = t
        return t
    def fn(*v):
        v = [convertir(x, e.c) for x in v if x is not None]
        return elige(v, key=medida) if v else None
    e = Fun(nom, hijos, tipo, fn, propaga=False, une=True)
    return e


class Union(Expr):
    """coalesce y su familia: el primer valor que no es NULL, llevado al tipo comun. `nom` es como se llamo."""
    def __init__(self, hijos, nom="coalesce", visibles=None): self.hijos, self.nom, self.vis = tuple(hijos), nom, visibles or len(hijos)
    def _con(self, n): return f"{self.nom}({', '.join(n(h) for h in self.hijos[:self.vis])})"
    def nombre(self): return self._con(lambda h: h.nombre())
    def rep(self): return self._con(lambda h: h.rep())

    def tipo(self, esq):
        if not self.hijos:
            raise AnalysisException("WRONG_NUM_ARGS.WITHOUT_SUGGESTION", "The `coalesce` requires > 0 parameters but the actual number "
                                    "is 0. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.", "42605")
        ts = [h.tipo(esq) for h in self.hijos]
        self.c = functools.reduce(lambda a, b: a and comun(a, b), ts)
        if self.c is None:
            raise AnalysisException("DATATYPE_MISMATCH.DATA_DIFF_TYPES", f'Cannot resolve "coalesce({", ".join(h.nombre() for h in self.hijos)})" '
                                    "due to data type mismatch: Input to `coalesce` should all be the same type, but it's ("
                                    + " or ".join(f'"{t.simple.upper()}"' for t in ts) + ").", "42K09")
        return self.c

    def nulo(self, esq):          # un texto que hay que convertir a fecha o numero puede acabar en NULL
        c = self.tipo(esq)
        return all(h.nulo(esq) or isinstance(h.tipo(esq), StringType) and not isinstance(c, StringType) for h in self.hijos)

    def ev(self, f):
        return next((convertir(v, self.c) for v in (h.ev(f) for h in self.hijos) if v is not None), None)


class NuloSi(Expr):
    """nullif(a, b): NULL si son iguales; si no, a."""
    def __init__(self, a, b): self.hijos = (a, b)
    def nombre(self): return f"nullif({self.hijos[0].nombre()}, {self.hijos[1].nombre()})"
    def rep(self): return f"nullif({self.hijos[0].rep()}, {self.hijos[1].rep()})"

    def tipo(self, esq):
        a, b = (h.tipo(esq) for h in self.hijos)
        self.igual = Comp("=", *self.hijos)
        self.igual.c = comun(a, b)
        if self.igual.c is None: _tipos_mal(Comp("=", Fun("commonexpressionref", [], a, None), self.hijos[1]), a, b)
        return a

    def ev(self, f):
        self.igual.hijos = self.hijos          # en un agg, los hijos llegan ya calculados
        return None if self.igual.ev(f) else self.hijos[0].ev(f)


class DivSegura(Arit):
    """try_divide: dividir entre cero da NULL en lugar de un error."""
    def __init__(self, a, b): super().__init__("/", a, b)
    def nombre(self): return f"try_divide({self.hijos[0].nombre()}, {self.hijos[1].nombre()})"
    def rep(self): return f"try_divide({self.hijos[0].rep()}, {self.hijos[1].rep()})"
    def ev(self, f): return None if self.hijos[1].ev(f) == 0 else super().ev(f)


class Par(Fun):
    """Los dos datos de max_by y min_by."""
    def __init__(self, a, b): super().__init__("par", [a, b], lambda x, _: x, lambda *v: v, False, f"{a.nombre()}, {b.nombre()}")
    def rep(self): return ", ".join(h.rep() for h in self.hijos)


def No(h): return Fun("not", [h], BOOL, lambda x: not x, rotulo=f"(NOT {h.nombre()})")
def EsNulo(h): return Fun("isnull", [h], BOOL, lambda x: x is None, False, f"({h.nombre()} IS NULL)", False)
def NoNulo(h): return Fun("isnotnull", [h], BOOL, lambda x: x is not None, False, f"({h.nombre()} IS NOT NULL)", False)
def Neg(h):
    intervalo = isinstance(getattr(h, "v", None), (_fechas.Lapso, _fechas.Meses))
    return Fun("negative", [h], lambda t: t, lambda x: _fechas.Lapso.de(-x, x.campos) if isinstance(x, _fechas.Lapso) else -x,
               rotulo=f"(- {h.nombre()})" if intervalo else None)


def _sin_cast(e, a, b):
    """Conversiones que Spark no admite nunca entre fechas, numeros y booleanos."""
    fechas, txt = (es_fecha(a), es_fecha(b)), f'Cannot resolve "{e.nombre()}" due to data type mismatch: cannot cast "{a.simple.upper()}" to "{b.simple.upper()}"'
    if DateType() in (a, b) and (es_num(a) or es_num(b)):
        raise AnalysisException("DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION", f'{txt}.\nTo convert values from "{a.simple.upper()}" to "{b.simple.upper()}", '
                                f"you can use the functions `{'UNIX_DATE' if fechas[0] else 'DATE_FROM_UNIX_DATE'}` instead.", "42K09")
    if any(fechas) and BOOL in (a, b):
        if b == DateType(): raise AnalysisException("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", txt + ".", "42K09")
        raise AnalysisException("DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION", f'{txt} with ANSI mode on.\nIf you have to cast "{a.simple.upper()}" to '
                                f'"{b.simple.upper()}", you can set "spark.sql.ansi.enabled" as \'false\'.', "42K09")


class Conversion(Fun):
    """cast y try_cast. Un texto que se lee como fecha puede acabar en nulo."""
    def __init__(self, h, t, prueba=False):
        def fn(x):
            if not prueba: return convertir(x, t)
            try: r = convertir(x, t)
            except (DateTimeException, NumberFormatException, SparkRuntimeException, ArithmeticException): return None
            return None if isinstance(t, ENTEROS) and not -2**(_BITS[type(t)]) <= r < 2**_BITS[type(t)] else r
        super().__init__("try_cast" if prueba else "cast", [h], t, fn)
        self.prueba = prueba

    def nombre(self): return f"{self.nom.upper()}({self.hijos[0].nombre()} AS {self._t.simple.upper()})"
    def rep(self): return f"{self.nom.upper()}({self.hijos[0].rep()} AS {self._t.simple.upper()})"

    def tipo(self, esq):
        _sin_cast(self, self.hijos[0].tipo(esq), self._t)
        return self._t

    def nulo(self, esq):
        a = self.hijos[0].tipo(esq)
        return self.hijos[0].nulo(esq) or isinstance(a, StringType) and (es_fecha(self._t) or self.prueba and not isinstance(self._t, StringType))


def Cast(h, t, prueba=False): return Conversion(h, desde_ddl(t) if isinstance(t, str) else t, prueba)


class FunFecha(Fun):
    """Funcion de fechas. `clases` dice que es cada argumento: D fecha, T fecha y hora, I entero, E entero pequeño y - lo que sea."""
    def __init__(self, nom, hijos, clases, tipo, fn, pide=None, **k):
        super().__init__(nom, hijos, tipo, fn, **k)
        self.clases, self.pide = clases, pide

    def tipo(self, esq):
        for k, (c, h) in enumerate(zip(self.clases, self.hijos)):
            t = h.tipo(esq)
            if isinstance(t, NullType) or c == "-": continue
            if c in "DT" and not es_fecha(t) and not isinstance(t, StringType): _pide(self, k, self.pide or ('"DATE"' if c == "D" else '"TIMESTAMP"'), h, t)
            if c == "E" and not (isinstance(t, (ByteType, ShortType, IntegerType)) or isinstance(h, Lit) and isinstance(t, StringType)): _pide(self, k, PEQUES, h, DOUBLE if isinstance(t, DecimalType) else t)
        return super().tipo(esq)

    def nulo(self, esq):
        return super().nulo(esq) or self._n is None and any(c in "DT" and isinstance(h.tipo(esq), StringType) for c, h in zip(self.clases, self.hijos))

    def ev(self, f):
        v = [h.ev(f) for h in self.hijos]
        if any(x is None for x in v): return None
        por = {"D": DateType(), "I": LONG, "E": LONG}
        return self.fn(*[convertir(x, por[c]) if c in por else convertir(x, TimestampType()) if c == "T" and isinstance(x, str) else x for x, c in zip(v, self.clases)])


class Variable(Expr):
    """El parametro de una lambda. Todas las copias comparten `caja`, donde estan su tipo y su valor de ahora."""
    def __init__(self, n): self.n, self.caja = n, {}
    def nombre(self): return "namedlambdavariable()"
    def rep(self): return self.n
    def tipo(self, esq): return self.caja["t"]
    def nulo(self, esq): return self.caja["nulo"]
    def ev(self, f): return self.caja["v"]


class Lambda(Expr):
    def __init__(self, cuerpo, vs): self.hijos, self.vs = (cuerpo,), vs
    def nombre(self): return f"lambdafunction({', '.join(x.nombre() for x in (*self.hijos, *self.vs))})"
    def rep(self): return (self.vs[0].n if len(self.vs) == 1 else f"({', '.join(v.n for v in self.vs)})") + f" -> {self.hijos[0].rep()}"
    def tipo(self, esq): return self.hijos[0].tipo(esq)
    def nulo(self, esq): return self.hijos[0].nulo(esq)
    def ev(self, f): return self.hijos[0].ev(f)

    def con(self, f, *vals):
        for v, x in zip(self.vs, vals): v.caja["v"] = x
        return self.hijos[0].ev(f)


class DeLista(Expr):
    """filter, transform, exists y forall: aplican una lambda a cada elemento de una lista."""
    def __init__(self, nom, lista, lam): self.nom, self.hijos = nom, (lista, lam)
    def nombre(self): return f"{self.nom}({self.hijos[0].nombre()}, {self.hijos[1].nombre()})"
    def rep(self): return f"{self.nom}({self.hijos[0].rep()}, {self.hijos[1].rep()})"

    def _preparar(self, esq):
        t = self.hijos[0].tipo(esq)
        if not isinstance(t, ArrayType):
            p = self.hijos[1]
            for v in p.vs: v.caja.update(t=NullType(), nulo=True)
            _pide(self, 0, '"ARRAY"', self.hijos[0], t)
        for v, a, b in zip(self.hijos[1].vs, (t.elementType, IntegerType()), (t.containsNull, False)): v.caja.update(t=a, nulo=b)
        return t

    def ligar(self, esq):
        self._preparar(esq)
        return super().ligar(esq)

    def tipo(self, esq):
        t, c = self._preparar(esq), self.hijos[1].tipo(esq)
        if self.nom == "transform": return ArrayType(c, self.hijos[1].nulo(esq))
        if not isinstance(c, (BooleanType, NullType)): _pide(self, 1, '"BOOLEAN"', self.hijos[1], c)
        return t if self.nom == "filter" else BOOL

    def nulo(self, esq):
        self._preparar(esq)
        return self.hijos[0].nulo(esq) or self.nom in ("exists", "forall") and self.hijos[1].nulo(esq)

    def ev(self, f):
        l, lam = self.hijos[0].ev(f), self.hijos[1]
        if l is None: return None
        r = [lam.con(f, x, i) for i, x in enumerate(l)]
        if self.nom == "transform": return r
        if self.nom == "filter": return [x for x, si in zip(l, r) if si]
        gana = self.nom == "exists"
        return gana if gana in r else None if None in r else not gana


def En(h, vals):
    def tipo(*ts):
        t = functools.reduce(lambda a, b: a and comun(a, b), ts)
        if t is None: _no_encajan(e, "in", ts)
        e.c = t
        return BOOL
    def fn(x, *vs):
        if not vs: return False                 # la lista vacia no contiene nada, ni siquiera lo desconocido
        if x is None: return None
        x, vs = (Decimal(x), [None if v is None else Decimal(v) for v in vs]) if isinstance(e.c, DecimalType) else (
            convertir(x, e.c), [convertir(v, e.c) for v in vs])
        return True if x in [v for v in vs if v is not None] else None if None in vs else False
    e = Fun("in", [h, *vals], tipo, fn, False, f"({h.nombre()} IN ({', '.join(v.nombre() for v in vals)}))")
    return e


def Like(h, p, igual=False):
    """LIKE, o ILIKE si `igual` da lo mismo mayusculas que minusculas. La barra invertida quita su valor a % y _."""
    def fn(x, pat):
        if igual: x, pat = texto(x).lower(), pat.lower()
        r = "".join(re.escape(c[1]) if len(c) > 1 else ".*" if c == "%" else "." if c == "_" else re.escape(c)
                    for c in re.findall(r"\\.|.", pat, re.S))
        return re.fullmatch(r, texto(x), re.S) is not None
    n = "ilike" if igual else "like"
    return Fun(n, [h, p], BOOL, fn, rotulo=f"{n}({h.nombre()}, {p.nombre()})" if igual else f"{h.nombre()} LIKE {p.nombre()}")


def RLike(h, p, nom="rlike"):
    """Busca el patron en cualquier parte del texto."""
    def fn(x, pat):
        try: return _regex.compilar(pat).search(texto(x)) is not None
        except _regex.Invalido:
            raise RegexException("INVALID_PARAMETER_VALUE.PATTERN", "The value of parameter(s) `regexp` in `RLIKE` is "
                                 f"invalid: '{pat}'.", "22023") from None
    return Fun(nom, [h, p], BOOL, fn, rotulo=f"{nom.upper()}({h.nombre()}, {p.nombre()})")


class Caso(Expr):
    """CASE WHEN. hijos = c1, v1, c2, v2, ..., [sino]"""
    def __init__(self, ramas, sino=None):
        self.n = len(ramas)
        self.hijos = tuple(x for r in ramas for x in r) + ((sino,) if sino is not None else ())
        self.con_sino = sino is not None

    def ramas(self): return [(self.hijos[2 * i], self.hijos[2 * i + 1]) for i in range(self.n)]

    def nombre(self):
        return self._escribir(lambda e: e.nombre())
    def rep(self): return self._escribir(lambda e: e.rep())

    def _escribir(self, n):
        s = "CASE " + " ".join(f"WHEN {n(c)} THEN {n(v)}" for c, v in self.ramas())
        return s + (f" ELSE {n(self.hijos[-1])}" if self.con_sino else "") + " END"

    def tipo(self, esq):
        for i, (c, _) in enumerate(self.ramas()):
            t = c.tipo(esq)
            if not isinstance(t, (BooleanType, NullType)):
                raise AnalysisException("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{self.nombre()}" due to data '
                                        f'type mismatch: The {("first", "second", "third", "fourth", "fifth")[min(i, 4)]} parameter '
                                        f'requires the "BOOLEAN" type, however "{c.nombre()}" has the type "{t.simple.upper()}".', "42K09")
        ts = [h.tipo(esq) for h in [v for _, v in self.ramas()] + ([self.hijos[-1]] if self.con_sino else [])]
        t = functools.reduce(lambda a, b: a and comun(a, b), ts)
        if t is None: _no_encajan(self, "casewhen", ts)
        return t

    def nulo(self, esq):
        return not self.con_sino or any(v.nulo(esq) for v in [v for _, v in self.ramas()] + [self.hijos[-1]])

    def ev(self, f):
        for c, v in self.ramas():
            if c.ev(f): return convertir(v.ev(f), self.t)
        return convertir(self.hijos[-1].ev(f), self.t) if self.con_sino else None


class Agr(Expr):
    """Agregacion. fn recibe la lista de valores no nulos."""
    def __init__(self, nom, h, tipo, fn, distinto=False, con_nulos=False, rotulo=None):
        self.nom, self.hijos, self._t, self.fn = nom, (h,), tipo, fn
        self.distinto, self.con_nulos, self.rotulo = distinto, con_nulos, rotulo

    def nombre(self):
        return self.rotulo or f"{self.nom}({'DISTINCT ' if self.distinto else ''}{self.hijos[0].nombre()})"
    def rep(self): return "count(*)" if self.rotulo else f"{self.nom}({self.hijos[0].rep()})"
    def tipo(self, esq): return self._t(self.hijos[0].tipo(esq))
    def nulo(self, esq): return self.nom not in ("count", "collect_list", "collect_set", "approx_count_distinct")
    def agregada(self): return True
    def agregadas(self): return [self]
    def ev_grupo(self, filas):
        v = [self.hijos[0].ev(f) for f in filas]
        if not self.con_nulos: v = [x for x in v if x is not None]
        if self.distinto: v = list(dict.fromkeys(map(igualar, v)))
        return self.fn(v)


class Orden:
    def __init__(self, e, asc=True, nulos_primero=None):
        self.e, self.asc = e, asc
        self.np = asc if nulos_primero is None else nulos_primero
    def rep(self): return f"{self.e.rep()} {'ASC' if self.asc else 'DESC'} NULLS {'FIRST' if self.np else 'LAST'}"


# ---- Analizador de expresiones SQL (filter("importe > 10"), selectExpr, expr) ----
_TOK = re.compile(r"\s*(?:(\d+\.\d+(?:[eE][+-]?\d+)?|\d+)|'((?:[^'\\]|''|\\.)*)'|\"([^\"]*)\"|(`[^`]+`|[A-Za-z_]\w*)"
                  r"|(<=>|->|<>|!=|<=|>=|==|\|\||[-+*/%()<>=,.\[\]]))")
_RESERVADAS = {"and", "or", "not", "in", "is", "like", "ilike", "rlike", "regexp", "between", "then", "else", "end", "when", "as", "asc", "desc", "from"}


def _sin_barras(s):
    """En un texto SQL la barra invertida protege al caracter siguiente: por eso un patron necesita dos."""
    return re.sub(r"\\(.)", lambda m: {"n": "\n", "t": "\t", "%": "\\%", "_": "\\_"}.get(m[1], m[1]), s, flags=re.S)


class Analizador:
    def __init__(self, s):
        self.s, self.t, self.i = s, [], 0
        p, s2 = 0, s.rstrip()
        while p < len(s2):
            m = _TOK.match(s2, p)
            if not m: self.error(s2[p:].strip()[:10])
            k = m.lastindex
            self.t.append((("num", "str", "str", "id", "op")[k - 1], m[k])); p = m.end()

    def error(self, cerca=None):
        cerca = cerca or (f"'{self.t[self.i][1]}'" if self.i < len(self.t) else "end of input")
        raise ParseException("PARSE_SYNTAX_ERROR", f"Syntax error at or near {cerca}.", "42601")

    def mira(self, *vals):
        if self.i >= len(self.t): return None
        k, v = self.t[self.i]
        v = v.lower() if k in ("id", "op") else None
        return v if v in vals else None

    def toma(self, *vals):
        v = self.mira(*vals)
        if v is not None: self.i += 1
        return v

    def exige(self, v):
        if not self.toma(v): self.error()

    def completo(self, alias=False):
        e = self.o()
        if self.i + 1 == len(self.t) and self.mira("as"): pass          # «id as» llama «as» a la columna
        else: self.toma("as") if alias else None
        if alias and self.i < len(self.t) and self.t[self.i][0] == "id":
            e = Alias(e, self.t[self.i][1].strip("`")); self.i += 1
        if self.i < len(self.t): self.error()
        return e

    def o(self):
        e = self.y()
        while self.toma("or"): e = Logica("OR", e, self.y())
        return e

    def y(self):
        e = self.no()
        while self.toma("and"): e = Logica("AND", e, self.no())
        return e

    def no(self): return No(self.no()) if self.toma("not") else self.comp()

    def comp(self):
        e = self.suma()
        if self.toma("is"):
            neg = self.toma("not")
            if self.toma("distinct"):
                self.exige("from"); r = Comp("<=>", e, self.suma())
                return r if neg else No(r)
            self.exige("null")
            return NoNulo(e) if neg else EsNulo(e)
        neg = self.toma("not")
        if self.toma("in"):
            self.exige("("); v = [self.o()]
            while self.toma(","): v.append(self.o())
            self.exige(")"); r = En(e, v)
        elif self.toma("like"): r = Like(e, self.suma())
        elif self.toma("ilike"): r = Like(e, self.suma(), True)
        elif self.toma("rlike", "regexp"): r = RLike(e, self.suma())
        elif self.toma("between"):
            a = self.suma(); self.exige("and")
            r = Logica("AND", Comp(">=", e, a), Comp("<=", e, self.suma()))
        elif neg: self.error()
        else:
            op = self.toma("=", "==", "!=", "<>", "<", ">", "<=", ">=", "<=>")
            return Comp({"==": "=", "<>": "!="}.get(op, op), e, self.suma()) if op else e
        return No(r) if neg else r

    def suma(self):
        e = self.prod()
        while op := self.toma("+", "-", "||"):
            e = _funcion("concat", [e, self.prod()]) if op == "||" else Arit(op, e, self.prod())
        return e

    def prod(self):
        e = self.uno()
        while op := self.toma("*", "/", "%"): e = Arit(op, e, self.uno())
        return e

    def uno(self):
        if self.toma("-"):
            e = self.uno()
            return Lit(-e.v) if isinstance(e, Lit) and not isinstance(e.v, (_fechas.Lapso, _fechas.Meses)) else Neg(e)
        e = self.atomo()
        while self.toma("["):                    # lista[0], mapa['clave']
            k = self.o(); self.exige("]")
            if not isinstance(k, Lit): self.error()
            e = Dentro(e, k.v)
        return e

    def atomo(self):
        if self.toma("("):
            e = self.o(); self.exige(")"); return e
        if self.i >= len(self.t): self.error()
        k, v = self.t[self.i]
        if k == "op" or (k == "id" and v.lower() in _RESERVADAS): self.error()
        self.i += 1
        if k == "num": return Lit(Decimal(v) if "." in v else int(v))
        if k == "str": return Lit(_sin_barras(v.replace("''", "'")))
        b = v.lower()
        if b in ("true", "false"): return Lit(b == "true")
        if b == "null": return Lit(None)
        if b == "case":
            base = None if self.mira("when") else self.o()
            ramas, sino = [], None
            while self.toma("when"):
                c = self.o(); self.exige("then")
                ramas.append((Comp("=", base, c) if base else c, self.o()))
            if self.toma("else"): sino = self.o()
            self.exige("end"); return Caso(ramas, sino)
        if b in ("date", "timestamp", "timestamp_ntz") and self.es("str"):
            v = self.t[self.i][1]; self.i += 1
            t = {"date": DateType, "timestamp": TimestampType}.get(b, TimestampNTZType)()
            try: return Lit(convertir(v, t), True)
            except DateTimeException:
                raise ParseException("INVALID_TYPED_LITERAL", f"The value of the typed literal \"{t.simple.upper()}\" is invalid: '{v}'.", "42604") from None
        if b == "interval" and (self.es("num", "str") or self.mira("-")): return Lit(self.intervalo(), True)
        if b in ("cast", "try_cast") and self.toma("("):
            e = self.o(); self.exige("as"); t = ""
            while not (self.mira(")") and t.count("(") == t.count(")")): 
                if self.i >= len(self.t): self.error()
                t += self.t[self.i][1]; self.i += 1
            self.exige(")"); return Cast(e, t, b == "try_cast")
        if self.toma("("):
            lado = self.toma("both", "leading", "trailing") if b == "trim" else None
            if lado:                             # trim(BOTH 'x' FROM texto)
                x = None if self.mira("from") else self.suma()
                self.exige("from"); e = self.o(); self.exige(")")
                return _funcion({"both": "trim", "leading": "ltrim", "trailing": "rtrim"}[lado], [e] if x is None else [x, e])
            if b in ("substring", "position"):   # substring(texto FROM 1 FOR 2), position('x' IN texto)
                e = self.suma()
                if self.toma("in"): x = self.o(); self.exige(")"); return _funcion("locate", [e, x])
                if self.toma("from"):
                    d = self.o(); n = self.o() if self.toma("for") else Lit(2**31 - 1)
                    self.exige(")"); return _funcion("substring", [e, d, n])
                args = [e]
                while self.toma(","): args.append(self.o())
                self.exige(")"); return _funcion(b, args)
            if b == "extract":                   # extract(year FROM fecha)
                c = self.t[self.i][1]; self.i += 1
                self.exige("from"); e = self.o(); self.exige(")"); return _funcion("extract", [Lit(c), e])
            if b in ("timestampadd", "timestampdiff", "dateadd", "datediff", "date_add", "date_diff") and self.mira(*(u.lower() for u in _fechas.UNIDADES)) \
                    and self.i + 1 < len(self.t) and self.t[self.i + 1][1] == ",":
                u = self.t[self.i][1]; self.i += 2
                x = self.o(); self.exige(","); y = self.o(); self.exige(")")
                return _funcion("timestamp_add" if "add" in b else "timestamp_diff", [Lit(u.upper()), x, y])
            args, dis = [], self.toma("distinct")
            if self.toma("*"): args = ["*"]
            elif not self.mira(")"):
                args.append(self.o())
                while self.toma(","): args.append(self.lam() or self.o())
            self.exige(")"); return _funcion(b, args, bool(dis))
        if b in ("current_date", "current_timestamp", "localtimestamp") and not self.mira("."): return _funcion(b, [])
        while self.mira(".") and self.i + 1 < len(self.t) and self.t[self.i + 1][0] == "id":
            v += "." + self.t[self.i + 1][1]; self.i += 2
        return Col(v)


    def es(self, *k): return self.i < len(self.t) and self.t[self.i][0] in k

    def lam(self):
        """x -> expresion, como segundo argumento de filter o transform."""
        if not self.es("id") or self.i + 1 >= len(self.t) or self.t[self.i + 1][1] != "->": return None
        n = self.t[self.i][1].lower(); self.i += 2
        cuerpo = self.o()
        return lambda x: _columna(cuerpo.cambiar(lambda c: x._e if c.nombre().lower() == n else c))

    def intervalo(self):
        """interval 1 month, interval '2' days, interval 1 day 6 hours, interval '1-2' year to month."""
        partes, orden = [], ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"]
        def unidad():
            u = self.t[self.i][1].upper() if self.es("id") else ""
            u = u[:-1] if u.endswith("S") else u
            if u not in (*orden, "WEEK"): self.error()
            self.i += 1
            return u
        while self.es("num", "str") or self.mira("-") and partes == []:
            sig = "-" if self.toma("-") else ""
            v = sig + self.t[self.i][1].strip(); self.i += 1
            if m := re.findall(r"(-?[\d.]+)\s+([A-Za-z]+?)s?(?=\s|$)", v): partes += [(a, b.upper()) for a, b in m]; continue
            u = unidad()
            if self.es("id") and self.t[self.i][1].lower() == "to":
                self.i += 1; hasta = unidad()
                v, neg = v.lstrip("-"), v.startswith("-")
                campos = orden[orden.index(u):orden.index(hasta) + 1]
                partes += [("-" * neg + x, c) for x, c in zip(re.split(r"[-: ]", v), campos)]
            else: partes.append((v, u))
        us = [u if u != "WEEK" else "DAY" for _, u in partes]
        campos = (min(us, key=orden.index), max(us, key=orden.index))
        if {"YEAR", "MONTH"} & set(us):
            if {*orden[2:]} & set(us): raise NoSimulado("Un intervalo que mezcla meses y dias")
            return _fechas.Meses(sum(int(v) * (12 if u == "YEAR" else 1) for v, u in partes), campos)
        k = {"WEEK": 604800, "DAY": 86400, "HOUR": 3600, "MINUTE": 60, "SECOND": 1}
        return _fechas.Lapso.de(sum((dt.timedelta(microseconds=int(Decimal(v) * k[u] * 1000000)) for v, u in partes), dt.timedelta(0)), campos)


def _columna(e):
    from pyspark.sql._nucleo import Column
    return Column(e)


def _funcion(n, args, distinto=False):
    from pyspark.sql import functions as F
    from pyspark.sql._nucleo import Column
    if n == "count" and distinto: n = "count_distinct"
    f = F._SQL.get(n) or (getattr(F, n, None) if n not in F._NO_SQL and not n.startswith("_") else None)
    if f is None:
        raise AnalysisException("UNRESOLVED_ROUTINE", f"Cannot resolve routine `{n}` on search path "
                                "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`].", "42883")
    return f(*[a if callable(a) or isinstance(a, str) else a.v if isinstance(a, Lit) and n in F._LITERALES and i else Column(a)
               for i, a in enumerate(args)])._e


def analizar(s, alias=False): return Analizador(s).completo(alias)
