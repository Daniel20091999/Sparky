"""Expresiones: nombre (como lo escribe Spark), tipo y evaluacion con logica de tres valores."""
import copy
import datetime as dt
import functools
import math
import re
from decimal import Decimal

from pyspark.errors import (AnalysisException, ArithmeticException, ArrayIndexOutOfBoundsException, DateTimeException, NoSimulado, NumberFormatException, ParseException,
                             RegexException, SparkRuntimeException)
from pyspark.sql import _fechas, _regex
from pyspark.sql._json import VariantVal, texto_variante
from pyspark.sql.types import *  # noqa: F403
from pyspark.sql.types import CTX, ENTEROS, _BITS, Flotante, _atomico, a_escala, cabe, desde_ddl, inferir

LONG, DOUBLE, STR, BOOL = LongType(), DoubleType(), StringType(), BooleanType()


class Modo:
    """spark.sql.ansi.enabled. Con ANSI, un calculo imposible es un error; sin el, un nulo o un numero que ha dado la vuelta.
    Cada tabla recuerda el modo con el que se creo (ver _nucleo)."""
    ansi = True


SALTAR = 'If necessary set "spark.sql.ansi.enabled" to "false" to bypass this error'


def desborda(intento=None, texto="overflow"):
    raise ArithmeticException("ARITHMETIC_OVERFLOW", f"{texto}. " + (f"Use '{intento}' to tolerate overflow and return NULL instead. " if intento else "") + SALTAR + ".", "22003")


def vuelta(n, t):
    """Un entero que no cabe da la vuelta, como el cuentakilometros de un coche."""
    k = 2 ** _BITS[type(t)]
    return (n + k) % (2 * k) - k


def en_rango(n, t): return -2 ** _BITS[type(t)] <= n < 2 ** _BITS[type(t)]


def entero(n, t, intento=None, texto="overflow"):
    """Resultado de una cuenta con enteros, si cabe en su tipo."""
    if en_rango(n, t): return n
    return desborda(intento, texto) if Modo.ansi else vuelta(n, t)


def decimal(v, t):
    """Resultado exacto llevado a su tipo decimal, si cabe."""
    r = a_escala(v, t.scale)
    if cabe(r, t): return r
    if not Modo.ansi: return None
    raise ArithmeticException("NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION", f" {v:f} cannot be represented as Decimal({t.precision}, {t.scale}). {SALTAR}, and return NULL instead.", "22003")


def txt_double(x):
    """Double.toString de Java: notacion cientifica a partir de 10^7."""
    if isinstance(x, Flotante): x = x.corto()
    if math.isnan(x): return "NaN"
    if math.isinf(x): return "Infinity" if x > 0 else "-Infinity"
    if x == 0 or 1e-3 <= abs(x) < 1e7: return repr(float(x)) if "e" not in repr(x) else f"{x:f}"
    s, d, e = Decimal(repr(x)).normalize().as_tuple()
    dig = "".join(map(str, d))
    return f"{'-' if s else ''}{dig[0]}.{dig[1:] or '0'}E{e + len(dig) - 1}"


NAN = float("nan")
def es_nan(v): return isinstance(v, float) and v != v


class Lista(list):
    """Una lista o un mapa que sirven de clave al agrupar."""
    def __hash__(self): return hash(tuple(self))


class Mapa(dict):
    def __hash__(self): return hash(frozenset(self.items()))


HORA = [None]          # la de la acción en marcha

def igualar(v):
    """Para agrupar y quitar repetidos, todos los NaN son el mismo valor, y -0.0 es 0.0."""
    if isinstance(v, tuple): return tuple(map(igualar, v)) if type(v) is tuple else v._de(v.__fields__, map(igualar, v)) if hasattr(v, "_de") else v
    if isinstance(v, list): return Lista(map(igualar, v))
    if isinstance(v, dict): return Mapa((igualar(k), igualar(x)) for k, x in v.items())
    return v if not isinstance(v, float) else NAN if v != v else v or 0.0


def medida(v):
    """Para ordenar y comparar: en Spark, NaN es igual a NaN y mayor que cualquier otro numero."""
    if hasattr(v, "fila"): v = v.fila()          # un vector de pyspark.ml se compara por lo que lleva dentro
    if isinstance(v, (tuple, list)): return tuple((0,) if x is None else (1, medida(x)) for x in v)          # campo a campo; el nulo, primero
    return v if not isinstance(v, float) else (True, 0.0) if v != v else (False, v)


def texto(v, nulo="NULL"):
    """`nulo` es como se escribe lo que falta: show() pone NULL, y al convertir una lista en texto sale null."""
    if v is None: return nulo
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, float): return txt_double(v)
    if isinstance(v, Decimal): return f"{v:f}"
    if isinstance(v, dt.datetime): return _fechas.escribir(v)
    if isinstance(v, dt.date): return v.isoformat()
    if isinstance(v, list): return "[" + ", ".join(texto(x, nulo) for x in v) + "]"
    if isinstance(v, tuple): return "{" + ", ".join(texto(x, nulo) for x in v) + "}"
    if isinstance(v, dict): return "{" + ", ".join(f"{texto(k)} -> {texto(x, nulo)}" for k, x in v.items()) + "}"
    if isinstance(v, VariantVal): return texto_variante(v.v)
    if isinstance(v, bytes): return "[" + " ".join(f"{b:02X}" for b in v) + "]"
    return v.java() if hasattr(v, "java") else str(v)          # los vectores de pyspark.ml


def _distancia(a, b):
    f = list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        prev, f[0] = f[0], i
        for j, y in enumerate(b, 1): prev, f[j] = f[j], min(f[j] + 1, f[j - 1] + 1, prev + (x != y))
    return f[-1]


def _partir(n):
    """Trozos de un nombre: d.ciudad son dos; `d.ciudad`, entre acentos graves, uno."""
    return [p.strip("`") for p in re.findall(r"`[^`]+`|[^.`]+", n)] or [n]


def _calif(esq, k):
    """Nombre completo de una columna: con el alias de su tabla delante, si lo tiene (df.alias("m"))."""
    q = esq.quals[k] if esq.quals else None
    return [q, esq[k].name] if q else [esq[k].name]


def _sql(partes): return "`" + "`.`".join(partes) + "`"


def _coincide(nombre, esq, tabla=None):
    """Posicion de la columna con ese nombre exacto, o None. Primero las visibles y despues las ocultas.
    Con `tabla`, solo las de la tabla con ese alias."""
    n, corte = nombre.lower(), len(esq) if esq.propios is None else esq.propios
    for a, b in ((0, corte), (corte, len(esq))):
        i = [k for k in range(a, b) if esq[k].name.lower() == n
             and (tabla is None or esq.quals and (esq.quals[k] or "").lower() == tabla.lower())]
        if len(i) == 1 or i and esq.ids and len({id(esq.ids[k]) for k in i}) == 1: return i[0]
        if i:
            pedida = [tabla, nombre] if tabla else [nombre]
            raise AnalysisException("AMBIGUOUS_REFERENCE", f"Reference {_sql(pedida)} is ambiguous, could be: "
                                    + "[" + ", ".join(sorted(_sql(_calif(esq, k)) for k in i)) + "].", "42704")
    return None


def ambigua_propia(nombres):
    """Una columna de df tras unir df consigo mismo: Spark no sabe de que lado es."""
    return AnalysisException("", f"Column {', '.join(nombres)} are ambiguous. It's probably because you joined several Datasets together, and some of "
                             "these Datasets are the same. This column points to one of the Datasets but Spark is unable to figure out which one. "
                             "Please alias the Datasets with different names via `Dataset.as` before joining them, and specify the column using "
                             'qualified name, e.g. `df.as("a").join(df.as("b"), $"a.id" > $"b.id")`. You can also set '
                             "spark.sql.analyzer.failAmbiguousSelfJoin to false to disable this check.")


def no_resuelta(partes, esq):
    """Como Spark: las candidatas, por nombre; despues, por parecido con lo pedido. Con varias tablas cuenta tambien el alias."""
    n = _sql(partes).lower()
    vis = sorted(range(len(esq) if esq.propios is None else esq.propios), key=lambda k: esq[k].name)
    if not vis: raise AnalysisException("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", f"A column, variable, or function parameter with name {_sql(partes)} cannot be resolved.", "42703")
    cands = {k: _calif(esq, k) for k in vis}
    if len({tuple(c[:-1]) for c in cands.values()}) < 2 and len(partes) == 1: cands = {k: c[-1:] for k, c in cands.items()}       # una sola tabla: sin alias
    sug = sorted(vis, key=lambda k: _distancia(n, _sql(cands[k]).lower()))[:5]
    raise AnalysisException("UNRESOLVED_COLUMN.WITH_SUGGESTION", "A column, variable, or function parameter with name "
                            f"{_sql(partes)} cannot be resolved. Did you mean one of the following? ["
                            + ", ".join(_sql(cands[k]) for k in sug) + "].", "42703")


def indice(nombre, esq):
    i = _coincide(nombre, esq)
    return no_resuelta([nombre], esq) if i is None else i


class Parte:
    """Particion que se esta recorriendo. `vuelta` cambia en cada pasada: con ella vuelve a empezar rand()."""
    k, vuelta = 0, None


class Id:
    """La identidad de una columna. Lleva un numero, el que se ve en los planes (importe#7), que se da la primera vez que se escribe."""
    __slots__ = ("_n",)
    k = 0
    def __init__(self): self._n = None
    def __deepcopy__(self, _): return self
    @property
    def n(self):
        if self._n is None: self._n, Id.k = Id.k, Id.k + 1
        return self._n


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
    def arbol(self): return [self] + [x for h in self.hijos for x in h.arbol()]
    def ventanas(self): return [x for h in self.hijos for x in h.ventanas()]          # funciones con OVER

    def cambiar(self, f):
        """Copia del arbol con f(columna) en lugar de cada columna."""
        import copy
        c = copy.copy(self)
        c.hijos = tuple(h.cambiar(f) for h in self.hijos)
        return c


class Col(Expr):
    """Columna por nombre. Si sale de una tabla (df.x), `ident` dice de cual: no vale otra que se llame igual."""
    pedida = False          # la ha escrito el alumno (df.x): solo esas pueden ser ambiguas tras un autojoin

    def __init__(self, n, exacto=False, ident=None):
        self.n, self.ident = n, ident
        self.partes = [n] if exacto else _partir(n)

    def nombre(self): return ".".join(self.partes[1:] if getattr(self, "_con_tabla", False) else self.partes)        # sum(m.importe) se llama sum(importe)
    def titulo(self): return self.partes[-1]        # select("d.ciudad") llama «ciudad» a la columna
    def cols(self): return [self]
    def cambiar(self, f): return f(self)

    def _buscar(self, esq):
        """Deja la posicion en self.i y, si es un campo dentro de una estructura, su camino. Devuelve tipo y si admite nulos."""
        self.camino = []
        if self.ident is not None:
            if self.pedida and self.ident in esq.dobles: raise ambigua_propia([self.n])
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
        i, resto, self._con_tabla = None, self.partes[1:], False
        if len(self.partes) > 1 and esq.quals:          # m.importe: la columna importe de la tabla con alias m
            i = _coincide(self.partes[1], esq, self.partes[0])
            if i is not None: resto, self._con_tabla = self.partes[2:], True
            for k in range(1, len(self.partes) - 1):          # riesgos.movs.importe: tambien con la base de datos delante
                if i is None and (i := _coincide(self.partes[k + 1], esq, self.partes[k])) is not None: resto, self._con_tabla = self.partes[k + 2:], True
        if i is None:
            i = _coincide(self.partes[0], esq)
            if i is None: no_resuelta(self.partes, esq)
            if resto and _atomico(esq[i].dataType): campo(esq[i].dataType, self.partes[0])
        self.i, t, nulo = i, esq[i].dataType, esq[i].nullable
        for p in resto:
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
    if isinstance(t, ArrayType) and isinstance(t.elementType, StructType) and isinstance(k, str):          # lista.campo: ese campo de cada elemento
        x, i, n = campo(t.elementType, k)
        return ArrayType(x, t.containsNull or n), DeCada(i), t.containsNull
    if isinstance(t, ArrayType): return t.elementType, k, True
    raise AnalysisException("INVALID_EXTRACT_BASE_FIELD_TYPE", f"Can't extract a value from \"{k}\". Need a complex type "
                            f"[STRUCT, ARRAY, MAP] but got {t.sql if t.sql.startswith('UDT(') else f'{chr(34)}{t.sql}{chr(34)}'}.", "42000")


class DeCada(int):
    """Posicion de un campo que se saca de cada elemento de una lista."""


def sacar(v, k):
    if isinstance(k, DeCada) and v is not None: return [None if x is None else x[k] for x in v]
    return None if v is None else v.get(k) if isinstance(v, dict) else v[k]


class Dentro(Expr):
    """columna["campo"], para estructuras y mapas. La clave puede ser otra columna: mapa[col("moneda")]."""
    def __init__(self, h, k):
        if isinstance(k, Lit): k = k.v
        self.hijos, self.k = ((h, k), None) if isinstance(k, Expr) else ((h,), k)

    def de_campo(self):
        """¿Es un campo de una estructura (o de cada una de una lista), y no una posicion o una clave?"""
        t = getattr(self, "_th", None)
        return isinstance(t, StructType) or isinstance(t, ArrayType) and isinstance(self.k, str)

    def nombre(self):
        if self.de_campo(): return f"{self.hijos[0].nombre()}.{self.k}"
        return f"{self.hijos[0].nombre()}[{self.hijos[1].nombre() if len(self.hijos) > 1 else texto(self.k)}]"
    def rep(self): return f"{self.hijos[0].rep()}[{self.hijos[1].rep() if len(self.hijos) > 1 else repr(self.k)}]"

    def tipo(self, esq):
        self._th = self.hijos[0].tipo(esq)
        if _atomico(self._th): campo(self._th, self.hijos[0].nombre())      # el error nombra la columna
        if len(self.hijos) > 1: self.hijos[1].tipo(esq)
        t, self.clave, self._nc = campo(self._th, self.k)
        if getattr(self.hijos[0], "nom", "") == "array" and isinstance(self.k, int) and 0 <= self.k < len(self.hijos[0].hijos): self._nc = self.hijos[0].hijos[self.k].nulo(esq)
        else: self._nc = self._nc or not isinstance(self._th, StructType)
        return t

    def nulo(self, esq):
        self.tipo(esq)
        return self.hijos[0].nulo(esq) or self._nc

    def ev(self, f):
        v, clave = self.hijos[0].ev(f), self.clave
        if len(self.hijos) > 1: clave = self.hijos[1].ev(f)
        if v is None or clave is None: return None
        if isinstance(self._th, MapType): return v.get(convertir(clave, self._th.keyType))
        if clave is not self.clave: self = copy.copy(self); self.clave = clave
        if isinstance(v, list) and not isinstance(self.clave, DeCada) and not 0 <= self.clave < len(v):
            if not Modo.ansi: return None
            raise ArrayIndexOutOfBoundsException("INVALID_ARRAY_INDEX", f"The index {self.clave} is out of bounds. The array has {len(v)} elements. "
                                                 "Use the SQL function `get()` to tolerate accessing element at invalid index and return "
                                                 "NULL instead.", "22003")
        return sacar(v, self.clave)


class Lit(Expr):
    def __init__(self, v, crudo=False, t=None):
        if isinstance(v, Decimal) and v.as_tuple().exponent > 0: v = a_escala(v, 0)
        if t is not None: self.v, self._t = v, t; return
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
        return f"DATE '{self.v}'" if isinstance(self.v, dt.date) else str(self.v) if isinstance(self.v, Decimal) else texto(self.v)
    def rep(self):
        if isinstance(self.v, dt.datetime) and not self.v.microsecond: return texto(self.v) + ".0"
        return f"'{self.v}'" if isinstance(self.v, str) else texto(self.v)
    def tipo(self, esq): return self._t
    def nulo(self, esq): return self.v is None
    def ev(self, f): return self.v


class Alias(Expr):
    notas = None          # sus metadatos, si se le han puesto
    def __init__(self, h, n, notas=None):
        self.hijos, self.n = (h,), n
        if notas is not None: self.notas = notas
    def nombre(self): return f"{self.hijos[0].nombre()} AS {self.n}"        # dentro de otra expresion
    def titulo(self): return self.n
    def rep(self): return f"{self.hijos[0].rep()} AS {self.n}"
    def tipo(self, esq): return self.hijos[0].tipo(esq)
    def nulo(self, esq): return self.hijos[0].nulo(esq)
    def ev(self, f): return self.hijos[0].ev(f)


class AliasVarios(Expr):
    """posexplode(x) AS (pos, valor): un nombre para cada columna que saca un generador."""
    def __init__(self, h, ns): self.hijos, self.ns = (h,), list(ns)
    def nombre(self): return f"{self.hijos[0].nombre()} AS ({', '.join(self.ns)})"
    def rep(self): return f"{self.hijos[0].rep()} AS ({', '.join(self.ns)})"
    def nulo(self, esq): return self.hijos[0].nulo(esq)

    def tipo(self, esq):
        if not hasattr(self.hijos[0], "columnas"):
            raise AnalysisException("MULTI_ALIAS_WITHOUT_GENERATOR", f"Multi part aliasing ({', '.join(self.ns)}) is not supported with \"{self.hijos[0].nombre()}\" as it is not a generator function.", "42K0E")
        return self.hijos[0].tipo(esq)


def es_num(t): return isinstance(t, NumericType)
def es_fecha(t): return isinstance(t, (DateType, TimestampType, TimestampNTZType))
def es_intervalo(t): return isinstance(t, (DayTimeIntervalType, YearMonthIntervalType))


def comun(a, b, uso="lista"):
    """Tipo al que Spark lleva dos operandos. Sin ANSI, un texto junto a un numero depende del `uso`: lista, cuenta o compara."""
    if not Modo.ansi and StringType() in (a, b) and a != b and (es_num(a) or es_num(b)):
        n = b if es_num(b) else a
        return STR if uso == "lista" else n if uso == "compara" and isinstance(n, ENTEROS) else DOUBLE
    if a == b or isinstance(b, NullType): return a
    if isinstance(a, NullType): return b
    if not _atomico(a) and type(a) is type(b): return _comun_dentro(a, b, uso)
    if es_num(a) and es_num(b):
        if any(isinstance(x, (DoubleType, FloatType)) for x in (a, b)): return DOUBLE
        if isinstance(a, DecimalType) or isinstance(b, DecimalType):
            a, b = a_decimal(a), a_decimal(b)
            s = max(a.scale, b.scale)
            return DecimalType(min(38, max(a.precision - a.scale, b.precision - b.scale) + s), s)
        return max((a, b), key=lambda t: ENTEROS.index(type(t)))
    if isinstance(a, StringType) and es_num(b): return LONG if isinstance(b, ENTEROS) else DOUBLE
    if isinstance(b, StringType) and es_num(a): return comun(b, a)
    if isinstance(a, StringType): return None if isinstance(b, (ArrayType, MapType, StructType)) else b
    if isinstance(b, StringType): return comun(b, a)
    if es_fecha(a) and es_fecha(b): return next(t for t in (TimestampType(), TimestampNTZType()) if t in (a, b))
    if isinstance(a, DayTimeIntervalType) and isinstance(b, DayTimeIntervalType): return DayTimeIntervalType()
    if isinstance(a, YearMonthIntervalType) and isinstance(b, YearMonthIntervalType): return YearMonthIntervalType()
    return None


def _comun_dentro(a, b, uso):
    if isinstance(a, ArrayType):
        t = comun(a.elementType, b.elementType)
        return t and ArrayType(t, a.containsNull or b.containsNull)
    if isinstance(a, MapType):
        k, v = comun(a.keyType, b.keyType), comun(a.valueType, b.valueType)
        return k and v and MapType(k, v, a.valueContainsNull or b.valueContainsNull)
    if len(a) != len(b) or uso != "compara" and [n.lower() for n in a.names] != [n.lower() for n in b.names]: return None          # al comparar dan igual los nombres
    ts = [comun(x.dataType, y.dataType) for x, y in zip(a, b)]
    return None if None in ts else StructType([StructField(x.name, t, x.nullable or y.nullable) for x, y, t in zip(a, b, ts)])


def misma_forma(a, b):
    """¿El mismo tipo, sin mirar que admite nulos?"""
    return a.simple == b.simple


def a_decimal(t):
    if isinstance(t, DecimalType): return t
    return DecimalType({ByteType: 3, ShortType: 5, IntegerType: 10, LongType: 20}[type(t)], 0)


def _mal(v, t):
    if not Modo.ansi: return None
    raise (SparkRuntimeException if isinstance(t, BooleanType) else DateTimeException if es_fecha(t)
           else NumberFormatException)("CAST_INVALID_INPUT", f"The value '{v}' of the type \"STRING\" cannot be cast to "
                                f"\"{t.sql}\" because it is malformed. Correct the value as per the syntax, or "
                                "change its target type. Use `try_cast` to tolerate malformed input and return NULL "
                                "instead.", "22018")


_ESPACIOS = "".join(map(chr, range(33)))          # lo que Spark quita al leer un numero: el espacio duro no
_SI_NO = {**dict.fromkeys(("true", "t", "yes", "y", "1"), True), **dict.fromkeys(("false", "f", "no", "n", "0"), False)}


def _de_texto(v, t):
    s = v.strip(_ESPACIOS)
    if isinstance(t, ENTEROS):
        if not re.fullmatch(r"[+-]?\d+" if Modo.ansi else r"[+-]?(\d+\.?\d*|\.\d+)", s, re.A): return _mal(v, t)
        n = int(s.split(".")[0] or 0)
        return n if en_rango(n, t) else _mal(v, t)
    try:
        if es_num(t):
            if re.fullmatch(r"[+-]?(inf|infinity|nan)", s, re.I) and not isinstance(t, DecimalType): n = float(s)
            elif re.fullmatch(r"[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?" + ("" if isinstance(t, DecimalType) else "[df]?"), s, re.A | re.I): n = s.rstrip("dDfF")
            else: return _mal(v, t)
            return decimal(Decimal(n), t) if isinstance(t, DecimalType) else Flotante(float(n)) if isinstance(t, FloatType) else float(n)
        if isinstance(t, DateType): return _fechas.leer_fecha(v.strip())
        if es_fecha(t): return _fechas.leer_instante(v.strip(), isinstance(t, TimestampNTZType))
        if isinstance(t, BooleanType): return _SI_NO[s.lower()]
    except (ValueError, KeyError): return _mal(v, t)
    except DateTimeException:
        if Modo.ansi: raise
        return None
    return v


def _a_entero(v, t, de):
    """De un numero a un entero: se queda con la parte entera, y despues mira si cabe."""
    malo = isinstance(v, float) and not math.isfinite(v)
    n = 0 if malo else int(v)
    if not malo and en_rango(n, t): return n
    if Modo.ansi:
        de = de or (DOUBLE if isinstance(v, float) else inferir(v))
        marca = "" if malo else "BD" if isinstance(de, DecimalType) else {"DOUBLE": "D", "BIGINT": "L", "SMALLINT": "S", "TINYINT": "Y"}.get(de.sql, "")
        raise ArithmeticException("CAST_OVERFLOW", f'The value {texto(v)}{marca} of the type "{de.sql}" cannot be cast to "{t.sql}" '
                                  "due to an overflow. Use `try_cast` to tolerate overflow and return NULL instead.", "22003")
    if not isinstance(v, float): return vuelta(n, t)
    if v != v: return 0
    tope = LONG if isinstance(t, LongType) else IntegerType()          # sin ANSI, un double se queda en el tope del entero
    k = 2 ** _BITS[type(tope)]
    return vuelta(max(-k, min(k - 1, n if not malo else k if v > 0 else -k)), t)


def convertir(v, t, de=None):
    """Lleva un valor a otro tipo. `de` es su tipo de partida, si se conoce: solo hace falta para el mensaje de error."""
    if v is None: return None
    if isinstance(v, VariantVal):
        from pyspark.sql._anidados import sacar_variante
        return sacar_variante(v.v, t)
    if isinstance(t, StringType): return v.decode("utf-8", "replace") if isinstance(v, bytes) else texto(v, "null")
    if isinstance(t, BinaryType): return v if isinstance(v, bytes) else v.encode()
    if isinstance(t, ArrayType): return [convertir(x, t.elementType) for x in v]
    if isinstance(t, MapType): return {convertir(k, t.keyType): convertir(x, t.valueType) for k, x in v.items()}
    if isinstance(t, StructType):
        from pyspark.sql._nucleo import Row
        return Row._de(t.names, [convertir(x, c.dataType) for x, c in zip(v, t)])
    if isinstance(t, VariantType): return VariantVal(v)
    if isinstance(v, str): return _de_texto(v, t)
    if isinstance(t, TimestampType) and isinstance(v, (int, float, Decimal)): return _fechas.EPOCA + dt.timedelta(microseconds=int(Decimal(v) * 1000000))
    if isinstance(v, _fechas.Lapso) and isinstance(t, ENTEROS): return v // (_fechas.DIA if v.campos == ("DAY", "DAY") else _fechas.SEG)
    if isinstance(v, dt.datetime) and es_num(t):
        v = Decimal((v - _fechas.EPOCA) // _fechas.MICRO) / 1000000
        if isinstance(t, ENTEROS): v = math.floor(v)
    if isinstance(t, ENTEROS): return _a_entero(v, t, de)
    if isinstance(t, DoubleType): return float(v)
    if isinstance(t, FloatType): return Flotante(v)
    if isinstance(t, DecimalType):
        if isinstance(v, float) and not math.isfinite(v): return None
        return decimal(Decimal(repr(float(v)).removesuffix(".0") if isinstance(v, float) else int(v) if isinstance(v, bool) else v), t)
    if isinstance(t, BooleanType): return bool(v)
    if isinstance(t, DateType): return _fechas.fecha(v)
    if isinstance(t, TimestampType): return _fechas.instante(v)
    if isinstance(t, TimestampNTZType): return _fechas.local(v)
    return v


def cabe_siempre(a, b):
    """¿Todos los valores del tipo a caben en el tipo b sin perder nada?"""
    if a == b or isinstance(b, StringType): return True
    if isinstance(b, DecimalType):
        if not isinstance(a, (DecimalType, *ENTEROS)): return False
        a = a_decimal(a)
        return b.scale >= a.scale and b.precision - b.scale >= a.precision - a.scale
    orden = [*ENTEROS, FloatType, DoubleType]
    if type(a) in orden and type(b) in orden: return orden.index(type(a)) <= orden.index(type(b))
    return isinstance(a, DateType) and es_fecha(b)


def puede_anular(a, b):
    """¿Convertir de a a b puede dar un nulo, segun Spark?"""
    if isinstance(a, VariantType): return True
    if a == b or isinstance(b, StringType) or isinstance(a, NullType): return False
    if isinstance(a, StringType): return not isinstance(b, BinaryType)
    if isinstance(b, DecimalType):
        if isinstance(a, BooleanType) or cabe_siempre(a, b): return False
        return not (isinstance(a, DecimalType) and b.precision - b.scale > a.precision - a.scale)
    return isinstance(a, (DecimalType, DoubleType, FloatType)) and isinstance(b, ENTEROS)


def nulo_al_llevar(hijos, c, esq): return any(h.nulo(esq) or es_num(c) and isinstance(h.tipo(esq), StringType) for h in hijos)


def _tipos_mal(e, a, b):
    raise AnalysisException("DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES", f'Cannot resolve "{e.nombre()}" due to data type '
                            f"mismatch: the left and right operands of the binary operator have incompatible types "
                            f'("{a.sql}" and "{b.sql}").', "42K09")


def _no_encajan(e, que, tipos):
    ns = [f'"{t.sql}"' for t in tipos]
    raise AnalysisException("DATATYPE_MISMATCH.DATA_DIFF_TYPES", f'Cannot resolve "{e.nombre()}" due to data type mismatch: '
                            f"Input to `{que}` should all be the same type, but it's " + (f"({' or '.join(ns)})." if que == "array" else f"[{', '.join(ns)}]."), "42K09")


def _pide(e, k, tipos, h, t):
    """El argumento k (desde 0) no es del tipo que toca."""
    raise AnalysisException("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{e.nombre()}" due to data type mismatch: The '
                            f'{("first", "second", "third", "fourth", "fifth")[min(k, 4)]} parameter requires the {tipos} type, however '
                            f'"{h.nombre()}" has the type "{t.sql}".', "42K09")


PEQUES = '("INT" or "SMALLINT" or "TINYINT")'


class Arit(Expr):
    nom = None           # como funcion: mod(a, b), try_add(a, b)
    modo = None          # suma o resta de calendario: dias, meses, resta, ajusta (fecha con intervalo), junta y escala (intervalos)
    def __init__(self, op, a, b): self.op, self.hijos = op, (a, b)

    def nombre(self):
        a, b = (h.nombre() for h in self.hijos)
        if self.nom: return f"{self.nom}({a}, {b})"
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

    def rep(self): return f"{self.nom or self.op}({self.hijos[0].rep()}, {self.hijos[1].rep()})"

    def tipo(self, esq):
        a, b = (h.tipo(esq) for h in self.hijos)
        if c := self._calendario(a, b): self.c = c; return c
        c = comun(a, b, "cuenta")
        if isinstance(c, StringType) and not Modo.ansi: c = DOUBLE
        if isinstance(c, StringType):
            pide = {"+": '("NUMERIC" or "INTERVAL DAY TO SECOND" or "INTERVAL YEAR TO MONTH" or "INTERVAL")', "/": '("DOUBLE" or "DECIMAL")',
                    "div": '("BIGINT" or "DECIMAL" or "INTERVAL YEAR TO MONTH" or "INTERVAL DAY TO SECOND")'}
            raise AnalysisException("DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE", f'Cannot resolve "{self.nombre()}" due to data type mismatch: the binary '
                                    f"""operator requires the input type {pide.get("+" if self.op == "-" else self.op, '"NUMERIC"')}, not "STRING".""", "42K09")
        if c is None or not (es_num(c) or isinstance(c, NullType)): _tipos_mal(self, a, b)
        if self.op == "div": self.c = c if isinstance(c, DecimalType) else LONG; return LONG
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
        return self.op in ("/", "%", "div") or not Modo.ansi and isinstance(t, DecimalType) or nulo_al_llevar(self.hijos, t, esq)

    def ev(self, f):
        a, b = (h.ev(f) for h in self.hijos)
        if a is None or b is None: return None
        if self.modo: return self._ev_calendario(a, b)
        dec = isinstance(self.c, DecimalType)
        if dec: a, b = (Decimal(x) for x in (a, b))
        else: a, b = convertir(a, self.c), convertir(b, self.c)
        if a is None or b is None: return None
        if self.op in ("/", "%", "div") and b == 0:
            if not Modo.ansi: return None
            que = ("REMAINDER", "Remainder", "mod") if self.op == "%" else ("DIVIDE", "Division", "divide")
            raise ArithmeticException(f"{que[0]}_BY_ZERO", f"{que[1]} by zero. Use `try_{que[2]}` to tolerate divisor being 0 and return NULL instead. {SALTAR}.", "22012")
        if dec:
            r = {"+": CTX.add, "-": CTX.subtract, "*": CTX.multiply, "/": CTX.divide, "%": CTX.remainder, "div": CTX.divide_int}[self.op](a, b)
            return int(r) if self.op == "div" else decimal(r, self.c)
        if self.op == "div": return entero(abs(a) // abs(b) * (1 if (a < 0) == (b < 0) else -1), LONG)
        if isinstance(self.c, ENTEROS):
            if self.op == "%": return (abs(a) % abs(b)) * (-1 if a < 0 else 1)
            r = a + b if self.op == "+" else a - b if self.op == "-" else a * b
            f = {"+": "try_add", "-": "try_subtract", "*": "try_multiply"}[self.op]
            if Modo.ansi and isinstance(self.c, (ByteType, ShortType)) and not en_rango(r, self.c):
                raise ArithmeticException("BINARY_ARITHMETIC_OVERFLOW", f"{a}S {self.op} {b}S caused overflow. Use `{f}` to ignore overflow problem and return NULL.", "22003")
            return entero(r, self.c, f)
        if self.op in "/%": return a / b if self.op == "/" else math.fmod(a, b)
        try: r = a + b if self.op == "+" else a - b if self.op == "-" else a * b
        except OverflowError: r = float("inf")
        return Flotante(r) if isinstance(self.c, FloatType) else r


def con_tipo(t, *clases):
    """¿Hay alguno de esos tipos dentro de este?"""
    if isinstance(t, clases): return True
    if isinstance(t, ArrayType): return con_tipo(t.elementType, *clases)
    if isinstance(t, MapType): return con_tipo(t.keyType, *clases) or con_tipo(t.valueType, *clases)
    return isinstance(t, StructType) and any(con_tipo(f.dataType, *clases) for f in t)


def sin_orden(e, que, t, visto=None):
    """Un mapa o un VARIANT no se pueden comparar ni ordenar."""
    if con_tipo(t, MapType, VariantType):
        raise AnalysisException("DATATYPE_MISMATCH.INVALID_ORDERING_TYPE", f'Cannot resolve "{e.nombre()}" due to data type mismatch: The `{que}` does not support ordering on type "{(visto or t).sql}".', "42K09")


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
        self.c = comun(a, b, "compara")
        if self.c is None: _tipos_mal(self, a, b)
        sin_orden(self, self.op, self.c, a)
        return BOOL

    def nulo(self, esq): return self.op != "<=>" and nulo_al_llevar(self.hijos, comun(*(h.tipo(esq) for h in self.hijos), "compara"), esq)

    def ev(self, f):
        a, b = (h.ev(f) for h in self.hijos)
        if a is None or b is None: return a is b if self.op == "<=>" else None
        if isinstance(self.c, DecimalType): a, b = Decimal(a), Decimal(b)
        else:
            a, b = (convertir(x, self.c) for x in (a, b))
            if a is None or b is None: return a is b if self.op == "<=>" else None
            a, b = medida(a), medida(b)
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

    def nombre(self):
        ns = [h.nombre() for h in self.hijos]
        return self.rotulo(*ns) if callable(self.rotulo) else self.rotulo or f"{self.nom}({', '.join(ns)})"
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


class Tam(Fun):
    """size y cardinality: sin ANSI, como en Spark 3, el tamaño de un nulo es -1."""
    def nulo(self, esq): return Modo.ansi and super().nulo(esq)
    def ev(self, f): return -1 if (v := self.hijos[0].ev(f)) is None and not Modo.ansi else None if v is None else len(v)


class Aviso(Fun):
    """raise_error y assert_true: detienen el trabajo con el mensaje del alumno. Como en Spark, solo saltan si alguien pide esa columna."""
    def __init__(self, msg, cond=None):
        def salta(*v):
            if cond is not None and v[0]: return None
            raise SparkRuntimeException("USER_RAISED_EXCEPTION", texto(v[-1], "null"), "P0001")
        rotulo = f"raise_error(USER_RAISED_EXCEPTION, map(errorMessage, {msg.nombre()}))"
        super().__init__("raise_error" if cond is None else "assert_true", [msg] if cond is None else [cond, msg], NullType(), salta, propaga=False, nulo=True,
                         rotulo=rotulo if cond is None else f"assert_true({cond.nombre()}, {msg.nombre()})")
        self.dentro = rotulo

    def tipo(self, esq):
        t0 = super().tipo(esq)
        if self.nom == "assert_true":
            t, c = self.hijos[0].tipo(esq), self.hijos[0].nombre()
            if not isinstance(t, (BooleanType, NullType)):
                raise AnalysisException("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "(IF({c}, NULL, {self.dentro}))" due to data type mismatch: The first parameter requires the "BOOLEAN" type, however "{c}" has the type "{t.sql}".', "42K09")
        return t0


def avisa(e): return any(isinstance(x, Aviso) or getattr(x, "puede_saltar", False) for x in e.arbol())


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
                                    + " or ".join(f'"{t.sql}"' for t in ts) + ").", "42K09")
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


class Segura(Arit):
    """try_add, try_divide...: lo que seria un error da NULL."""
    def __init__(self, nom, op, a, b): super().__init__(op, a, b); self.nom = nom
    def nulo(self, esq): return True

    def ev(self, f):
        antes, Modo.ansi = Modo.ansi, True
        try: return super().ev(f)
        except (ArithmeticException, NumberFormatException): return None
        finally: Modo.ansi = antes


class Par(Fun):
    """Los dos datos de max_by y min_by, o de corr si `propaga`: sin uno de los dos, no hay par."""
    def __init__(self, a, b, propaga=False): super().__init__("par", [a, b], lambda x, _: x, lambda *v: v, propaga, f"{a.nombre()}, {b.nombre()}")
    def rep(self): return ", ".join(h.rep() for h in self.hijos)


def No(h): return Fun("not", [h], BOOL, lambda x: not x, rotulo=lambda a: f"(NOT {a})")
def EsNulo(h): return Fun("isnull", [h], BOOL, lambda x: x is None, False, lambda a: f"({a} IS NULL)", False)
def NoNulo(h): return Fun("isnotnull", [h], BOOL, lambda x: x is not None, False, lambda a: f"({a} IS NOT NULL)", False)
def Neg(h, signo=False):
    """-columna. `signo` es escribirlo en SQL con el simbolo."""
    return Numerica("negative", [h], lambda x, t: _fechas.Lapso.de(-x, x.campos) if isinstance(x, _fechas.Lapso) else entero(-x, t) if isinstance(t, ENTEROS) else x if x == 0 and isinstance(x, Decimal) else -x,
                    rotulo=f"(- {h.nombre()})" if signo or isinstance(getattr(h, "v", None), (_fechas.Lapso, _fechas.Meses)) else None)


class Numerica(Fun):
    """Funcion cuyo primer dato es un numero. Un texto se lee antes como double. fn recibe el valor, su tipo y los demas datos."""
    def __init__(self, nom, hijos, fn, tipo=None, **k): super().__init__(nom, hijos, tipo, fn, **k)

    def tipo(self, esq):
        t = self.hijos[0].tipo(esq)
        self.de = DOUBLE if isinstance(t, (StringType, NullType)) else t
        return self._t(self.de) if callable(self._t) else self._t or self.de

    def ev(self, f):
        x, *v = (h.ev(f) for h in self.hijos)
        x = convertir(x, DOUBLE) if isinstance(x, str) else x
        return None if x is None or None in v else self.fn(x, self.de, *v)


def _sin_cast(e, a, b):
    """Conversiones que Spark no admite nunca: entre fechas, numeros y booleanos, y de lo simple a lo compuesto."""
    if not (_atomico(a) and _atomico(b)) or VariantType() in (a, b):
        def cabe(a, b):
            if a == b or isinstance(a, NullType) or isinstance(b, StringType) or isinstance(a, VariantType): return True
            if isinstance(b, VariantType): return _atomico(a) and not isinstance(a, NullType)
            if _atomico(a) and _atomico(b): return _sin_cast(e, a, b) is None
            if type(a) is not type(b): return False
            if isinstance(a, ArrayType): return cabe(a.elementType, b.elementType)
            if isinstance(a, MapType): return cabe(a.keyType, b.keyType) and cabe(a.valueType, b.valueType)
            return len(a) == len(b) and all(cabe(x.dataType, y.dataType) for x, y in zip(a, b))
        if not cabe(a, b): raise AnalysisException("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", f'Cannot resolve "{e.nombre()}" due to data type mismatch: cannot cast "{a.sql}" to "{b.sql}".', "42K09")
        return
    fechas, txt = (es_fecha(a), es_fecha(b)), f'Cannot resolve "{e.nombre()}" due to data type mismatch: cannot cast "{a.sql}" to "{b.sql}"'
    if DateType() in (a, b) and (es_num(a) or es_num(b)):
        if not Modo.ansi: raise AnalysisException("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", txt + ".", "42K09")
        raise AnalysisException("DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION", f'{txt}.\nTo convert values from "{a.sql}" to "{b.sql}", '
                                f"you can use the functions `{'UNIX_DATE' if fechas[0] else 'DATE_FROM_UNIX_DATE'}` instead.", "42K09")
    if isinstance(b, BinaryType) and not isinstance(a, (BinaryType, StringType, NullType)):
        if any(fechas) or not isinstance(a, ENTEROS): raise AnalysisException("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", txt + ".", "42K09")
        raise AnalysisException("DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION", f'{txt} with ANSI mode on.\nIf you have to cast "{a.sql}" to "BINARY", you can set "spark.sql.ansi.enabled" as \'false\'.', "42K09")
    if any(fechas) and BOOL in (a, b):
        if b == DateType(): raise AnalysisException("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", txt + ".", "42K09")
        raise AnalysisException("DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION", f'{txt} with ANSI mode on.\nIf you have to cast "{a.sql}" to '
                                f'"{b.sql}", you can set "spark.sql.ansi.enabled" as \'false\'.', "42K09")


class Conversion(Fun):
    """cast y try_cast. Un texto que se lee como fecha puede acabar en nulo."""
    def __init__(self, h, t, prueba=False):
        super().__init__("try_cast" if prueba else "cast", [h], t, None)
        self.prueba = prueba

    def nombre(self): return f"{self.nom.upper()}({self.hijos[0].nombre()} AS {self._t.sql})" if _atomico(self._t) else self.hijos[0].nombre()
    def rep(self): return f"{self.nom.upper()}({self.hijos[0].rep()} AS {self._t.sql})"

    def tipo(self, esq):
        self.de = self.hijos[0].tipo(esq)
        _sin_cast(self, self.de, self._t)
        return self._t

    def ev(self, f):
        x = self.hijos[0].ev(f)
        if not self.prueba: return convertir(x, self._t, self.de)
        if x is not None and not (_atomico(self._t) and _atomico(self.de)) or isinstance(x, VariantVal): return tolerante(x, self._t)
        antes, Modo.ansi = Modo.ansi, True
        try: return convertir(x, self._t)
        except (DateTimeException, NumberFormatException, SparkRuntimeException, ArithmeticException): return None
        finally: Modo.ansi = antes

    def nulo(self, esq):
        a = self.hijos[0].tipo(esq)
        return self.hijos[0].nulo(esq) or puede_anular(a, self._t) or self.prueba and not cabe_siempre(a, self._t)


def tolerante(v, t):
    """try_cast de algo compuesto: lo que no se puede convertir se queda en nulo, y lo demas se conserva."""
    if isinstance(v, VariantVal):
        from pyspark.sql._anidados import sacar_variante
        return sacar_variante(v.v, t, True)
    if isinstance(v, list) and isinstance(t, ArrayType): return [tolerante(x, t.elementType) for x in v]
    if isinstance(v, dict) and isinstance(t, MapType): return {tolerante(k, t.keyType): tolerante(x, t.valueType) for k, x in v.items()}
    if isinstance(v, tuple) and isinstance(t, StructType): return v._de(t.names, [tolerante(x, c.dataType) for x, c in zip(v, t)])
    antes, Modo.ansi = Modo.ansi, True
    try: return convertir(v, t)
    except (DateTimeException, NumberFormatException, SparkRuntimeException, ArithmeticException): return None
    finally: Modo.ansi = antes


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
    def nombre(self): return self.n if self.caja.get("crudo") else "namedlambdavariable()"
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
            for v in p.vs: v.caja.update(t=NullType(), nulo=True, crudo=True)
            try: _pide(self, 0, '"ARRAY"', self.hijos[0], t)
            finally:
                for v in p.vs: v.caja.pop("crudo")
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


def nombre_campo(h, k):
    """Como se llama dentro de una estructura el dato que ocupa el puesto k, si no se le pone nombre."""
    if isinstance(h, (Col, Alias)): return h.titulo()
    if isinstance(h, Dentro) and h.de_campo(): return str(h.k)
    return getattr(h, "n", None) if type(h).__name__ in ("Variable", "Lateral") else f"col{k + 1}"


class Estructura(Fun):
    """struct(a, b). Una tupla escrita entre parentesis es lo mismo, y Spark la llama named_struct."""
    def __init__(self, hijos, tupla=False): super().__init__("struct", hijos, None, None, False, nulo=False); self.tupla = tupla

    def nombre(self):
        if not self.tupla: return super().nombre()
        return "named_struct(" + ", ".join(f"{nombre_campo(h, k)}, {h.nombre()}" for k, h in enumerate(self.hijos)) + ")"

    def tipo(self, esq):
        ts = [h.tipo(esq) for h in self.hijos]
        self.campos = [nombre_campo(h, k) for k, h in enumerate(self.hijos)]
        return StructType([StructField(n, t, h.nulo(esq)) for n, t, h in zip(self.campos, ts, self.hijos)])

    def ev(self, f):
        from pyspark.sql._nucleo import Row
        return Row._de(self.campos, [h.ev(f) for h in self.hijos])


def En(h, vals):
    def tipo(*ts):
        t = functools.reduce(lambda a, b: a and comun(a, b, "lista" if _atomico(a) else "compara"), ts)
        if t is None: _no_encajan(e, "in", ts)
        e.c = t
        return BOOL
    def fn(x, *vs):
        if not vs: return False                 # la lista vacia no contiene nada, ni siquiera lo desconocido
        if x is None: return None
        x, vs = (Decimal(x), [None if v is None else Decimal(v) for v in vs]) if isinstance(e.c, DecimalType) else (
            convertir(x, e.c), [convertir(v, e.c) for v in vs])
        return True if x in [v for v in vs if v is not None] else None if None in vs else False
    e = Fun("in", [h, *vals], tipo, fn, False, lambda a, *vs: f"({a} IN ({', '.join(vs)}))")
    return e


def Like(h, p, igual=False):
    """LIKE, o ILIKE si `igual` da lo mismo mayusculas que minusculas. La barra invertida quita su valor a % y _."""
    def fn(x, pat):
        if igual: x, pat = texto(x).lower(), pat.lower()
        r = "".join(re.escape(c[1]) if len(c) > 1 else ".*" if c == "%" else "." if c == "_" else re.escape(c)
                    for c in re.findall(r"\\.|.", pat, re.S))
        return re.fullmatch(r, texto(x), re.S) is not None
    n = "ilike" if igual else "like"
    return Fun(n, [h, p], BOOL, fn, rotulo=lambda a, b: f"{n}({a}, {b})" if igual else f"{a} LIKE {b}")


def RLike(h, p, nom="rlike"):
    """Busca el patron en cualquier parte del texto."""
    def fn(x, pat):
        try: return _regex.compilar(pat).search(texto(x)) is not None
        except _regex.Invalido:
            raise RegexException("INVALID_PARAMETER_VALUE.PATTERN", "The value of parameter(s) `regexp` in `RLIKE` is "
                                 f"invalid: '{pat}'.", "22023") from None
    return Fun(nom, [h, p], BOOL, fn, rotulo=lambda a, b: f"{nom.upper()}({a}, {b})")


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
                                        f'requires the "BOOLEAN" type, however "{c.nombre()}" has the type "{t.sql}".', "42K09")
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
    """Agregacion. fn recibe la lista de valores no nulos o, si `partes`, una lista por particion, para resumir como Spark.
    hijos = el dato, el filtro (FILTER) si lo hay, y las columnas de WITHIN GROUP."""
    estrella = False          # count("*"), que pivot no admite
    filtro, orden = False, ()

    def __init__(self, nom, h, tipo, fn, distinto=False, con_nulos=False, rotulo=None, partes=False, reps=None, vacio=False):
        self.nom, self.hijos, self._t, self.fn = nom, (h,), tipo, fn
        self.distinto, self.con_nulos, self.rotulo, self.partes, self.reps, self.vacio = distinto, con_nulos, rotulo, partes, reps, vacio

    def con_filtro(self, c):
        self.hijos, self.filtro = (self.hijos[0], c), True
        return self

    def nombre(self):
        n = self.rotulo or f"{self.nom}({'DISTINCT ' if self.distinto else ''}{self.hijos[0].nombre()})"
        if self.orden: n += f" WITHIN GROUP (ORDER BY {', '.join(o.nombre() for o in self.orden)})"
        return n + (f" FILTER (WHERE {self.hijos[1].nombre()})" if self.filtro else "")
    def rep(self): return self.reps or f"{self.nom}({self.hijos[0].rep()})"

    def tipo(self, esq):
        if self.hijos[0].agregada():
            raise AnalysisException("NESTED_AGGREGATE_FUNCTION", "It is not allowed to use an aggregate function in the argument of another aggregate "
                                    "function. Please use the inner aggregate function in a sub-query.", "42607")
        t = self.t0 = self.hijos[0].tipo(esq)
        return self._t(t) if callable(self._t) else self._t

    def ligar(self, esq):
        c = super().ligar(esq)
        c.orden = [Orden(o.e.ligar(esq), o.asc, o.np) for o in self.orden]
        return c

    def nulo(self, esq): return not self.vacio
    def agregada(self): return True
    def agregadas(self): return [self]

    def ev_grupo(self, filas):
        partes = getattr(filas, "parte", None) or [0] * len(filas)
        v = [(f, k) for f, k in zip(filas, partes) if not self.filtro or self.hijos[1].ev(f)]
        for o in reversed(self.orden): v.sort(key=lambda x: clave_orden(o.e.ev(x[0]), o.asc, o.np))
        v = [(self.hijos[0].ev(f), k) for f, k in v]
        if not self.con_nulos: v = [x for x in v if x[0] is not None]
        if self.distinto: return self.fn(list(dict.fromkeys(igualar(x) for x, _ in v)))
        if not self.partes: return self.fn([x for x, _ in v])
        trozos = {}          # resumenes parciales, uno por particion
        for x, k in v: trozos.setdefault(k, []).append(x)
        return self.fn(list(trozos.values()))


class Agrupado(Expr):
    """grouping(columna) y grouping_id(): que columnas ha resumido rollup o cube en esta fila. El valor lo pone GroupedData."""
    claves = None          # las del rollup que se esta preparando
    def __init__(self, nom, hijos): self.nom, self.hijos = nom, tuple(hijos)
    def nombre(self): return f"{self.nom}({', '.join(h.nombre() for h in self.hijos)})"
    def rep(self): return f"{self.nom}({', '.join(h.rep() for h in self.hijos)})"
    def nulo(self, esq): return False
    def agregada(self): return True
    def agregadas(self): return [self]

    def tipo(self, esq):
        cs = Agrupado.claves
        if cs is None: raise AnalysisException("UNSUPPORTED_GROUPING_EXPRESSION", "grouping()/grouping_id() can only be used with GroupingSets/Cube/Rollup.", "42K0E")
        mios = [h.nombre().lower() for h in self.hijos]
        for h in self.hijos: h.tipo(esq)
        if self.nom == "grouping" and mios[0] not in cs:
            raise AnalysisException("GROUPING_COLUMN_MISMATCH", f"Column of grouping ({self.hijos[0].nombre()}) can't be found in grouping columns {','.join(cs)}.", "42803")
        if self.nom == "grouping_id" and mios and mios != cs:
            raise AnalysisException("GROUPING_ID_COLUMN_MISMATCH", f"Columns of grouping_id ({','.join(h.nombre() for h in self.hijos)}) does not match grouping columns ({','.join(cs)}).", "42803")
        self.bit = len(cs) - 1 - cs.index(mios[0]) if self.nom == "grouping" else None
        return ByteType() if self.nom == "grouping" else LONG

    def valor(self, gid): return gid if self.bit is None else gid >> self.bit & 1


@functools.total_ordering
class _Inv:
    def __init__(self, v): self.v = v
    def __eq__(self, o): return self.v == o.v
    def __lt__(self, o): return o.v < self.v


def clave_orden(v, asc, np):
    if v is None: return (0 if np else 2, 0)
    v = medida(v)
    return (1, v if asc else _Inv(v))


class Orden:
    def __init__(self, e, asc=True, nulos_primero=None):
        self.e, self.asc = e, asc
        self.np = asc if nulos_primero is None else nulos_primero
    def nombre(self): return f"{self.e.nombre()} {'ASC' if self.asc else 'DESC'} NULLS {'FIRST' if self.np else 'LAST'}"
    def rep(self): return f"{self.e.rep()} {'ASC' if self.asc else 'DESC'} NULLS {'FIRST' if self.np else 'LAST'}"


# ---- Analizador de expresiones SQL (filter("importe > 10"), selectExpr, expr) ----
_NUM = r"(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?(?:[bB][dD]|[lLsSyYdDfF])?(?![\w])|\d+"
_HUECO = r"(?:\s|--[^\n]*(?:\n|$)|/\*(?!\+).*?\*/)*"          # espacios y comentarios
_TOK = re.compile(rf"{_HUECO}(?:({_NUM})|" + r"'((?:[^'\\]|''|\\.)*)'|\"([^\"]*)\"|(`[^`]+`|[A-Za-z_]\w*)"
                  r"|(/\*\+.*?\*/)|(<=>|=>|->|<>|!=|<=|>=|==|\|\||\|>|::|[-+*/%()<>=,.\[\]:?;]))", re.S)
_RESERVADAS = {"and", "or", "not", "in", "is", "like", "ilike", "rlike", "regexp", "between", "then", "else", "end", "when", "as", "asc", "desc", "from"}


def _sin_barras(s):
    """En un texto SQL la barra invertida protege al caracter siguiente: por eso un patron necesita dos."""
    return re.sub(r"\\(.)", lambda m: {"n": "\n", "t": "\t", "%": "\\%", "_": "\\_"}.get(m[1], m[1]), s, flags=re.S)


def _en_arbol(op, es):
    """a AND b AND c AND d se lee (a AND b) AND (c AND d): Spark reparte las condiciones por mitades."""
    if len(es) == 1: return es[0]
    m = (len(es) + 1) // 2 if len(es) != 2 else 1
    return Logica(op, _en_arbol(op, es[:m]), _en_arbol(op, es[m:]))


class Analizador:
    params_lambda = {}          # las variables de las lambdas que rodean a lo que se esta leyendo
    def __init__(self, s):
        self.s, self.t, self.i, self.pos = s, [], 0, []          # pos: donde empieza cada pieza del texto
        p, s2 = 0, s.rstrip()
        while p < len(s2) and not re.compile(_HUECO, re.S).fullmatch(s2, p):
            m = _TOK.match(s2, p)
            if not m: self.i = len(self.t); self.pos.append(p); self.error(s2[p:].strip()[:10])
            k = m.lastindex
            self.t.append((("num", "str", "str", "id", "hint", "op")[k - 1], m[k])); self.pos.append(m.start(k) - (k in (2, 3))); p = m.end()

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
        if alias and self.mira("("): e = AliasVarios(e, self.entre_comas())
        elif alias and self.i < len(self.t) and self.t[self.i][0] == "id":
            e = Alias(e, self.t[self.i][1].strip("`")); self.i += 1
        if self.i < len(self.t): self.error()
        e._sql = True          # escrita como texto: en el plan sin resolver se ve asi
        return e

    def entre_comas(self):
        """(a, b): una lista de nombres."""
        self.exige("("); ns = []
        while not ns or self.toma(","):
            if not self.es("id"): self.error()
            ns.append(self.t[self.i][1].strip("`")); self.i += 1
        self.exige(")")
        return ns

    def o(self):
        es = [self.y()]
        while self.toma("or"): es.append(self.y())
        return _en_arbol("OR", es)

    def y(self):
        es = [self.no()]
        while self.toma("and"): es.append(self.no())
        return _en_arbol("AND", es)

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
        if self.toma("in"): r = self.en(e)
        elif self.toma("like"): r = Like(e, self.suma())
        elif self.toma("ilike"): r = Like(e, self.suma(), True)
        elif self.toma("rlike", "regexp"): r = RLike(e, self.suma())
        elif self.toma("between"):
            a = self.suma(); self.exige("and")
            r = Logica("AND", Comp(">=", e, a), Comp("<=", e, self.suma()))
            r._entre = True          # en el plan se ve como between(...)
        elif neg: self.error()
        else:
            op = self.toma("=", "==", "!=", "<>", "<", ">", "<=", ">=", "<=>")
            return Comp({"==": "=", "<>": "!="}.get(op, op), e, self.suma()) if op else e
        return No(r) if neg else r

    def en(self, e):
        self.exige("("); v = [self.o()]
        while self.toma(","): v.append(self.o())
        self.exige(")")
        return En(e, v)

    def suma(self):
        e = self.prod()
        while op := self.toma("+", "-", "||"):
            e = _funcion("concat", [e, self.prod()]) if op == "||" else Arit(op, e, self.prod())
        return e

    def prod(self):
        e = self.uno()
        while op := self.toma("*", "/", "%", "div"): e = Arit(op, e, self.uno())
        return e

    def uno(self):
        if self.toma("-"):
            if self.es("num"): self.i += 1; return self.numero("-" + self.t[self.i - 1][1])
            return Neg(self.uno(), True)
        if self.toma("+"): return _funcion("positive", [self.uno()])
        e = self.atomo()
        while que := self.toma("[", "::", ".", ":"):       # lista[0], mapa['clave'], importe::int, get(lista, 0).campo, variante:campo
            if que == "::": e = Cast(e, self.tipo_escrito()); continue
            if que == ":": e = self.ruta(e); continue
            if que == ".":
                if not self.es("id"): self.error()
                e = Dentro(e, self.t[self.i][1].strip("`")); self.i += 1; continue
            k = self.o(); self.exige("]")
            e = Dentro(e, k)
        return e

    def ruta(self, e):
        """v:cliente.telefonos[0], sobre una columna VARIANT. La columna toma el nombre del ultimo campo."""
        from pyspark.sql._anidados import DeVariante
        p, ult = "$", None
        while True:
            if p == "$" and not self.mira("[") or self.toma("."):
                if not self.es("id"): self.error()
                ult = self.t[self.i][1].strip("`"); self.i += 1
                p += f".{ult}" if re.fullmatch(r"\w+", ult) else f"['{ult}']"
            elif self.toma("["):
                if not self.es("num", "str"): self.error()
                k, v = self.t[self.i]; self.i += 1; self.exige("]")
                p += f"[{v}]" if k == "num" else f"['{v}']"
                if k == "str": ult = v
            else: break
        r = DeVariante("variant_get", e, Lit(p))
        return Alias(r, ult) if ult else r

    def tipo_escrito(self):
        if not self.es("id"): self.error()
        t = self.t[self.i][1]; self.i += 1
        if self.mira("(") and t.lower() in ("decimal", "dec", "numeric"):
            while not t.endswith(")"):
                if self.i >= len(self.t): self.error()
                t += self.t[self.i][1]; self.i += 1
        elif self.mira("<") and t.lower() in ("array", "map", "struct"):
            while t.count("<") > t.count(">") or "<" not in t:
                if self.i >= len(self.t): self.error()
                t += self.t[self.i][1]; self.i += 1
        return t

    def atomo(self):
        if self.toma("("):
            es = [self.o()]
            while self.toma(","): es.append(self.o())
            self.exige(")"); return es[0] if len(es) == 1 else Estructura(es, True)
        if self.i >= len(self.t): self.error()
        k, v = self.t[self.i]
        if k == "op" or (k == "id" and v.lower() in _RESERVADAS): self.error()
        self.i += 1
        if k == "num": return self.numero(v)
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
                raise ParseException("INVALID_TYPED_LITERAL", f"The value of the typed literal \"{t.sql}\" is invalid: '{v}'.", "42604") from None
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
            if self.mira("*") and b == "count": self.i += 1; args = ["*"]
            elif not self.mira(")"):
                args.append(self.arg())
                while self.toma(","): args.append(self.lam() or self.arg())
            self.exige(")"); return self.cola(b, args, bool(dis))
        if b in ("current_date", "current_timestamp", "localtimestamp") and not self.mira("."): return _funcion(b, [])
        while self.mira(".") and self.i + 1 < len(self.t) and self.t[self.i + 1][0] == "id":
            v += "." + self.t[self.i + 1][1]; self.i += 2
        primera, *resto = _partir(v)
        if primera.lower() in self.params_lambda: return functools.reduce(Dentro, resto, self.params_lambda[primera.lower()])
        return Col(v)


    def arg(self):
        """Un argumento: una expresion, quiza con nombre (struct(id AS cliente)), o * y tabla.*, que son varias columnas."""
        k = self.i
        if self.toma("*"): return Col("*")
        if self.es("id") and self.i + 1 < len(self.t) and self.t[self.i + 1][1] == "=>":          # f(x, tasa => 4)
            from pyspark.sql._udf import ConNombre
            n = self.t[self.i][1].strip("`"); self.i += 2
            return ConNombre(self.o(), n)
        while self.es("id") and self.i + 1 < len(self.t) and self.t[self.i + 1][1] == ".":
            self.i += 2
            if self.toma("*"): return Col("".join(v for _, v in self.t[k:self.i]))
        self.i = k
        e = self.o()
        if self.toma("as"):
            if not self.es("id"): self.error()
            e = Alias(e, self.t[self.i][1].strip("`")); self.i += 1
        return e

    def cola(self, b, args, dis):
        """Lo que puede seguir a una agregacion: WITHIN GROUP (ORDER BY ...) y FILTER (WHERE ...)."""
        orden = []
        if self.mira("within"):
            self.i += 1; self.exige("group"); self.exige("("); self.exige("order"); self.exige("by")
            orden = self.ordenes(); self.exige(")")
        e = _funcion(b, args, dis, orden)
        if self.mira("filter") and self.i + 1 < len(self.t) and self.t[self.i + 1][1] == "(":
            self.i += 2; self.exige("where"); c = self.o(); self.exige(")")
            if not isinstance(e, Agr): self.error()
            e = e.con_filtro(c)
        if self.toma("ignore", "respect") == "ignore": e.ignora = True; e.con_nulos = False
        if self.t[self.i - 1][1].lower() in ("ignore", "respect"): self.exige("nulls")
        return self.ventana(e) if self.toma("over") else e

    def ventana(self, e):
        """OVER (PARTITION BY ... ORDER BY ... ROWS BETWEEN ... AND ...)"""
        from pyspark.sql.window import Ventana
        return Ventana(e, self.espec())

    def espec(self):
        """Lo que va entre los parentesis de OVER, o detras de WINDOW nombre AS."""
        from pyspark.sql.window import ACTUAL, Borde, Marco, WindowSpec, _sin_limite
        def borde():
            if self.toma("unbounded"): return _sin_limite(self.lado() == "preceding")
            if self.toma("current"): self.exige("row"); return ACTUAL
            x = self.suma(); lado = self.lado()
            if not isinstance(x, Lit): self.error()
            t = f"{x.nombre()} {lado.upper()}"
            return Borde(x.v if lado == "following" else -x.v, t, t, str(x.v))
        self.exige("("); partes, orden, marco = [], [], None
        if self.toma("partition"):
            self.exige("by"); partes.append(self.o())
            while self.toma(","): partes.append(self.o())
        if self.toma("order"): self.exige("by"); orden = self.ordenes()
        if tipo := self.toma("rows", "range"):
            if self.toma("between"): a = borde(); self.exige("and"); marco = Marco(tipo.upper(), a, borde())
            else: marco = Marco(tipo.upper(), borde(), ACTUAL)
            marco.sql = True
        self.exige(")")
        return WindowSpec(partes, orden, marco)

    def lado(self):
        v = self.toma("preceding", "following")
        return v or self.error()

    def ordenes(self):
        sal = []
        while not sal or self.toma(","):
            e, baja = self.o(), self.toma("asc", "desc") == "desc"
            np = self.toma("first", "last") == "first" if self.toma("nulls") else None
            sal.append(Orden(e, not baja, np))
        return sal

    def numero(self, v):
        """10, 10L, 1.5 (decimal), 1.5D o 1e3 (double), 1.5BD."""
        n, marca = re.fullmatch(r"(.*?)([a-zA-Z]*)", v).groups()
        marca = marca.upper() if marca.upper() != "E" else ""
        if marca in ("L", "S", "Y"):
            t = {"L": LONG, "S": ShortType(), "Y": ByteType()}[marca]
            if not re.fullmatch(r"-?\d+", n) or not en_rango(int(n), t): self.error(v)
            return Lit(int(n), t=t)
        if marca == "F": return Lit(Flotante(float(n)), t=FloatType())
        if marca == "D" or not marca and re.search("[eE]", n): return Lit(float(n))
        return Lit(int(n)) if not marca and re.fullmatch(r"-?\d+", n) else Lit(Decimal(n))

    def es(self, *k): return self.i < len(self.t) and self.t[self.i][0] in k

    def lam(self):
        """x -> expresion o (x, y) -> expresion, como argumento de filter, transform, aggregate..."""
        k = self.i
        if self.mira("("):
            while k < len(self.t) and self.t[k][1] != ")": k += 1
        if k + 1 >= len(self.t) or self.t[k + 1][1] != "->" or not self.mira("(") and not self.es("id"): return None
        ns = self.entre_comas() if self.mira("(") else [self.t[self.i][1]]
        self.i = k + 2
        vs, antes = [Variable(n) for n in ns], self.params_lambda
        self.params_lambda = {**antes, **{n.lower(): v for n, v in zip(ns, vs)}}
        try: return Lambda(self.o(), vs)
        finally: self.params_lambda = antes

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


def _funcion(n, args, distinto=False, orden=()):
    from pyspark.sql import functions as F
    from pyspark.sql._nucleo import Column
    if distinto: n = {"count": "count_distinct", "sum": "sum_distinct", "listagg": "listagg_distinct", "string_agg": "string_agg_distinct"}.get(n, n)
    if n == "count" and args == ["*"]: args = [Lit(1)]
    if n in ("percentile_cont", "percentile_disc") and orden: return F._percentil_en_orden(n, _valor_fijo(args[0]), orden[0])._e
    f = F._SQL.get(n) or (getattr(F, n, None) if n not in F._NO_SQL and not n.startswith("_") else None)
    if f is None:
        from pyspark.sql import _udf, _udtf
        if (e := _udf.registrada(n, args) or _udtf.registrada(n, args)) is not None: return e
        raise AnalysisException("UNRESOLVED_ROUTINE", f"Cannot resolve routine `{n}` on search path "
                                "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`].", "42883")
    e = f(*[a if isinstance(a, (Lambda, str)) else _valor_fijo(a) if n in F._LITERALES and i else Column(a) for i, a in enumerate(args)])._e
    if orden and isinstance(e, Agr):
        e.orden = list(orden)
        if e.rotulo: e.rotulo = e.rotulo.replace("string_agg(", "listagg(", 1)          # Spark lo escribe asi
    return e


def _valor_fijo(a):
    """Un literal, o array(...) de literales, como valor de Python. Lo demas sigue siendo una columna."""
    if isinstance(a, Lit): return float(a.v) if isinstance(a.v, Decimal) else a.v
    if getattr(a, "nom", "") == "array" and all(isinstance(h, Lit) for h in a.hijos): return [_valor_fijo(h) for h in a.hijos]
    return _columna(a)


def _sesion():
    from pyspark.sql._nucleo import SparkSession
    return SparkSession._activa


def analizar(s, alias=False):
    if re.search(r"\(\s*(select|with)\b", s, re.I):          # filter("id IN (SELECT ...)")
        from pyspark.sql._consulta import Lector
        return Lector(s).completo(alias)
    return Analizador(s).completo(alias)
