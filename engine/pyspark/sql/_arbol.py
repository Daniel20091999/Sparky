"""Los arboles de un plan: expresiones (E) y operaciones (P), con el texto que les pone Spark.

Cada tabla sabe con que operacion se hizo (`_log`). De ahi salen el plan que escribe el alumno (Parsed) y el que Spark
entiende (Analyzed). Lo que hace el optimizador esta en _optimiza.py, y el plan fisico, en _fisico.py.
"""
import copy
import datetime as dt
import functools
import math
import re
from decimal import Decimal

from pyspark.sql import _expr as X, _fechas
from pyspark.sql.types import (ArrayType, BinaryType, BooleanType, ByteType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType, NullType, NumericType,
                               ShortType, StringType, StructType, TimestampNTZType, TimestampType)

LARGO, DOBLE, SI_NO, TEXTO, FECHA, INSTANTE, BYTES = LongType(), DoubleType(), BooleanType(), StringType(), DateType(), TimestampType(), BinaryType()


class Raro(Exception):
    """El plan lleva algo que aqui no se sabe escribir como Spark."""


class SinPlan(Raro):
    """Ni siquiera aproximado: explain() lo dice con NoSimulado. Lo demas, como cache(), sigue sin mirar el plan."""


# ---------------------------------------------------------------- Expresiones
class E:
    """Un nodo. `op` dice que es, `h` son sus hijos, `t` su tipo, `v` lo demas y `n` si puede ser nulo."""
    __slots__ = ("op", "h", "t", "v", "n", "_k")
    def __init__(self, op, h=(), t=None, v=None, n=True): self.op, self.h, self.t, self.v, self.n, self._k = op, tuple(h), t, v, n, None

    def clave(self):
        """Dos expresiones con la misma clave son la misma."""
        if self._k is None: self._k = (self.op, self.v[1] if self.op == "col" else self.v[:4] if self.op == "udf" else (repr(self.v), self.t.simple if self.op in ("lit", "cast") else ""), *(x.clave() for x in self.h))
        return self._k
    def __eq__(self, o): return isinstance(o, E) and self.clave() == o.clave()
    def __hash__(self): return hash(self.clave())

    def con(self, h):
        """El mismo nodo con otros hijos."""
        h = tuple(h)
        return self if all(a is b for a, b in zip(h, self.h)) and len(h) == len(self.h) else E(self.op, h, self.t, self.v, self.n)

    def cols(self): return [self] if self.op == "col" else [c for x in self.h for c in x.cols()]
    def arbol(self): return [self] + [y for x in self.h for y in x.arbol()]
    def cambia(self, f):
        """De abajo arriba, f(nodo) en lugar de cada nodo."""
        return f(self.con(x.cambia(f) for x in self.h))
    def __str__(self): return escribe(self)


def col(n, i, t, nulo=True): return E("col", (), t, (n, i), nulo)
def lit(v, t): return E("lit", (), t, v, v is None)
def alias(h, n, i): return E("alias", (h,), h.t, (n, i), h.n)
def cast(h, t): return h if h.t == t or h.t.simple == t.simple else E("cast", (h,), t, None, h.n or X.puede_anular(h.t, t))
def y(es):
    """Varias condiciones unidas por AND, de izquierda a derecha."""
    es = list(es)
    r = es[0]
    for e in es[1:]: r = E("bin", (r, e), SI_NO, "AND", r.n or e.n)
    return r
def no(e): return E("no", (e,), SI_NO, None, e.n)
def no_nula(c): return E("fn", (c,), SI_NO, "isnotnull", False)
def partes(e): return partes(e.h[0]) + partes(e.h[1]) if e.op == "bin" and e.v == "AND" else [e]
def salida(e): return e if e.op == "col" else col(e.v[0], e.v[1], e.t, e.n)          # la columna que ve quien venga detras
def suelta(e): return e.h[0] if e.op == "alias" else e


def valor(v, t):
    if v is None: return "null"
    if isinstance(v, bool): return str(v).lower()
    if isinstance(v, float): return X.txt_double(v)
    if isinstance(v, str): return v
    if isinstance(v, bytes): return "0x" + v.hex().upper()
    if isinstance(t, (DoubleType, FloatType)): return X.txt_double(float(v))
    return X.texto(v)


def _args(e): return ", ".join(map(escribe, e.h))


def escribe(e):
    op = e.op
    if op == "col": return f"{e.v[0]}#{e.v[1].n}{'L' if isinstance(e.t, LongType) else ''}"
    if op == "lit": return valor(e.v, e.t)
    if op == "udf":          # e.v: su nombre, como se ejecuta, la funcion, los argumentos que van por su nombre y su numero
        k = len(e.h) - len(e.v[3])
        return f"{e.v[0]}({', '.join([*map(escribe, e.h[:k]), *(f'{n} => {escribe(h)}' for n, h in zip(e.v[3], e.h[k:]))])})#{e.v[4].n}{'L' if isinstance(e.t, LongType) else ''}"
    if op == "alias": return f"{escribe(e.h[0])} AS {e.v[0]}#{e.v[1].n}{'L' if isinstance(e.t, LongType) else ''}"
    if op == "cast": return f"cast({escribe(e.h[0])} as {e.t.simple})"
    if op == "try_cast": return f"try_cast({escribe(e.h[0])} as {e.t.simple})"
    if op == "bin": return f"({escribe(e.h[0])} {e.v} {escribe(e.h[1])})"
    if op == "no": return f"NOT {escribe(e.h[0])}"
    if op == "en": return f"{escribe(e.h[0])} IN ({','.join(map(escribe, e.h[1:]))})"
    if op == "enset": return f"{escribe(e.h[0])} INSET {', '.join(e.v)}"
    if op == "consulta": return f"{escribe(e.h[0])} IN (list#{e.v[1].n} [])"
    if op == "poda": return f"dynamicpruning#{e.v[1].n} [{escribe(e.h[0])}]"          # e.v: la otra tabla, su numero, que clave es y todas las claves
    if op == "like": return f"{escribe(e.h[0])} LIKE {escribe(e.h[1])}"
    if op == "campo": return f"{escribe(e.h[0])}.{e.v}"
    if op == "caso":
        n = len(e.h) // 2
        return "CASE " + " ".join(f"WHEN {escribe(e.h[2 * i])} THEN {escribe(e.h[2 * i + 1])}" for i in range(n)) + (f" ELSE {escribe(e.h[-1])}" if len(e.h) % 2 else "") + " END"
    if op == "agr": return f"{e.v[2]}{e.v[0]}({'distinct ' if e.v[1] else ''}{_args(e)}{e.v[3]})"
    if op == "orden": return f"{escribe(e.h[0])} {'ASC' if e.v[0] else 'DESC'} NULLS {'FIRST' if e.v[1] else 'LAST'}"
    if op == "ventana":
        f, *resto = e.h
        return f"{escribe(f)} windowspecdefinition({', '.join([*map(escribe, resto), e.v[1]])})"
    if op == "si": return f"if ({escribe(e.h[0])}) {escribe(e.h[1])} else {escribe(e.h[2])}"
    if op == "fn" and e.v == "negative": return f"-{_args(e)}"
    if op == "fn" and e.v == "MakeDecimal": return f"MakeDecimal({_args(e)},{e.t.precision},{e.t.scale})"
    if op == "fn" and e.v == "uuid": return f"uuid(Some({e.h[0].v}))"
    if op == "fn": return f"{e.v}({_args(e)})"
    if op == "entre": return f"between({', '.join(map(escribe, e.h[:3]))})"          # el cuarto hijo es la cuenta que hay debajo
    if op == "java": return f"static_invoke({e.v[0]}({', '.join([*map(escribe, e.h), *e.v[1]])}))"          # las que Spark ejecuta llamando a Java
    if op == "fija": return f"{e.v[0]}({', '.join([*map(escribe, e.h), *e.v[1]])})"          # con argumentos que solo se ven en el plan
    raise Raro(op)


def lista(es, sep=", "): return "[" + sep.join(map(escribe, es)) + "]"


# Funciones que en el plan se escriben igual que en el codigo, contrastadas con Spark 4.3. `T` son las que con un nulo dan siempre nulo
T = {"upper", "lower", "length", "year", "month", "dayofmonth", "quarter", "dayofweek", "hour", "minute", "second", "abs", "substring", "sqrt", "date_add", "date_sub", "datediff",
     "last_day", "initcap", "reverse", "exp", "floor", "ceil", "add_months", "instr", "startswith", "endswith", "contains", "round", "negative", "dayofyear", "weekofyear", "translate", "signum", "power", "ln", "lpad", "rpad",
     "regexp_extract", "split", "rlike", "bround", "substr", "trunc"}
OTRAS = {"concat", "coalesce", "greatest", "least", "isnull", "isnotnull", "isnan", "nanvl", "map", "array", "concat_ws"}
_COMO = {"startswith": "StartsWith", "endswith": "EndsWith", "contains": "Contains", "ceil": "CEIL", "floor": "FLOOR", "signum": "SIGNUM", "power": "POWER", "sqrt": "SQRT", "exp": "EXP", "rlike": "RLIKE"}
_TOPES = {"greatest", "least"}


AZAR = {"rand", "uuid", "monotonically_increasing_id"}


def azarosa(e): return any(x.op == "fn" and x.v in AZAR or x.op == "udf" and not x.v[2].deterministic for x in e.arbol())
def propias(e): return [x for x in e.arbol() if x.op == "udf"]
def _zona(): return f"Some({X._sesion().conf.get('spark.sql.session.timeZone')})"


def _lleva(h, t):
    """El hijo, convertido al tipo con el que se calcula."""
    return h if t is None or isinstance(t, NullType) or h.t.simple == t.simple else E("lit", (), t, None, True) if h.op == "lit" and h.v is None else cast(h, t)


def _rama(h, t):
    """Lo mismo en una rama de un CASE, un IF o un coalesce: ahi el nulo se convierte a la vista."""
    return E("cast", (h,), t, None, True) if h.op == "lit" and h.v is None and isinstance(h.t, NullType) and not isinstance(t, NullType) else _lleva(h, t)


def de_x(e, ents):
    """Una expresion ya ligada, con las columnas de `ents`."""
    def hijos(): return [de_x(h, ents) for h in e.hijos]
    if isinstance(e, X.Col):
        c = ents[e.i]
        if not e.camino: return c
        t, r = c.t, c
        for k in e.camino:
            if not isinstance(t, StructType) or isinstance(k, X.DeCada): raise Raro("dentro")
            f = t[k]; t, r = f.dataType, E("campo", (r,), f.dataType, f.name, r.n or f.nullable)
        return r
    if isinstance(e, X.Lit):
        v = e.v
        if isinstance(v, (dt.datetime, _fechas.Lapso, _fechas.Meses, list, dict, tuple, bytes)): raise Raro("literal")
        return lit(v, e._t)
    if isinstance(e, X.Alias): return de_x(e.hijos[0], ents)
    clase = type(e).__name__
    if clase == "EnConsulta":          # cuenta IN (SELECT ...)
        if e.usa or len(e.d.columns) != 1 or e.cs[0] != e.d.schema[0].dataType: raise Raro("subconsulta")
        a = de_x(e.hijos[0], ents)
        if a.t.simple != e.cs[0].simple: raise Raro("subconsulta")
        return E("consulta", (a,), SI_NO, (logico(e.d), e._id), True)
    if clase == "Lateral": raise Raro("lateral")
    if isinstance(e, X.Segura): raise Raro(e.nom)
    if isinstance(e, X.Arit):
        a, b = hijos()
        if e.modo == "dias": return E("fn", (a, b), e.t, "date_add" if e.op == "+" else "date_sub", a.n or b.n)
        if e.modo or e.nom: raise Raro("calendario" if e.modo else e.nom)
        if isinstance(e.c, DecimalType):
            a, b = (h if isinstance(h.t, DecimalType) else cast(h, X.a_decimal(X.Lit(Decimal(h.v))._t) if h.op == "lit" else X.a_decimal(h.t)) for h in (a, b))
            return E("bin", (a, b), e.t, e.op, True)
        return E("bin", (_lleva(a, e.c), _lleva(b, e.c)), e.t, e.op, a.n or b.n or e.op in ("/", "%", "div"))
    if isinstance(e, X.Comp):
        a, b = hijos()
        c = e.c
        if isinstance(c, DecimalType):
            i, d = (a, b) if b.op == "lit" else (b, a)
            if e.op in ("=", "!=") and type(i.t) in (IntegerType, ShortType, ByteType, LongType) and d.op == "lit" and d.v is not None:
                a, b = (cast(h, X.a_decimal(h.t)) if h is i else h for h in (a, b))
            if isinstance(i.t, (IntegerType, ShortType, ByteType, LongType)) and d.op == "lit" and d.v is not None and e.op in _GIRA:          # n > 1.5: Spark lo cambia ya aqui por n > 1
                op = e.op if i is a else _GIRA[e.op]
                v = lit(math.floor(d.v) if op in (">", "<=") else math.ceil(d.v), LARGO)
                i = cast(i, LARGO)
                return E("bin", (i, v) if i.h and a.op != "lit" or b.op == "lit" else (v, i), SI_NO, e.op, i.n)
            if isinstance(i.t, DecimalType) and type(d.t) in (IntegerType, LongType) and d.op == "lit" and d.v is not None:          # importe > 5: el 5 ocupa lo justo, un decimal(1,0)
                n = cast(d, X.a_decimal(X.Lit(Decimal(d.v))._t))
                a, b, c = *(n if h is d else h for h in (a, b)), X.comun(i.t, n.t, "comparar")
        a, b = _lleva(a, c), _lleva(b, c)
        r = E("bin", (a, b), SI_NO, "=" if e.op == "!=" else e.op, e.op != "<=>" and (a.n or b.n))
        return no(r) if e.op == "!=" else r
    if isinstance(e, X.Logica):
        a, b = hijos()
        if getattr(e, "_entre", False):
            r = E("bin", (a, b), SI_NO, "AND", a.n or b.n)
            return E("entre", (*(de_x(x, ents) for x in (e.hijos[0].hijos[0], e.hijos[0].hijos[1], e.hijos[1].hijos[1])), r), SI_NO, None, r.n)
        return E("bin", (_lleva(a, SI_NO), _lleva(b, SI_NO)), SI_NO, e.op, a.n or b.n)
    if isinstance(e, X.Conversion):
        h, = hijos()
        if e.prueba: return E("try_cast", (h,), e._t)
        return E("cast", (h,), e._t, None, h.n or X.puede_anular(h.t, e._t))
    if isinstance(e, X.Union):
        if e.nom not in ("coalesce", "nvl", "ifnull"): raise Raro(e.nom)
        hs = hijos()[:e.vis]
        return E("fn", [(_rama if e.nom == "coalesce" else _lleva)(h, e.c) for h in hs], e.c, e.nom, all(h.n for h in hs))
    if isinstance(e, X.NuloSi):
        a, b = hijos()
        if a.t.simple != b.t.simple: raise Raro("nullif")
        return E("fn", (a, b), a.t, "nullif", True)
    if isinstance(e, X.Caso):
        hs, n = hijos(), e.n
        hs = [h if i % 2 == 0 and i < 2 * n else _rama(h, e.t) for i, h in enumerate(hs)]
        return E("caso", hs, e.t, None, len(hs) % 2 == 0 or any(h.n for h in hs[1::2] + hs[-1:]))
    if hasattr(e, "u"): return E("udf", hijos(), e.u.returnType, (e.u._nombre, e.u.evalType, e.u, tuple(e.claves), e._id), True)
    if isinstance(e, X.Agr): return agregacion(e, [de_x(h, ents) for x in e.hijos for h in (x.hijos if type(x) is X.Par else [x])])
    if clase == "Ventana": return ventana(e, ents)
    if clase == "NumeroFila": return E("fn", (), LARGO, "monotonically_increasing_id", False)
    if clase == "Sorteo" and e.nombre().startswith("rand("): return E("fn", (lit(e.s, LARGO),), DOBLE, "rand", False)
    if clase == "Uuid": return E("fn", (lit(e.s, LARGO),), TEXTO, "uuid", False)
    if isinstance(e, X.Fun):
        nom, hs = e.nom if e.nom == "isnotnull" else e.nom.lower(), hijos()
        if nom == "if":
            c, a, b = hs[0].h[0], *(_rama(h, e.t) for h in hs[0].h[1:])
            return E("si", (c, a, b), e.t, None, a.n or b.n)
        if clase == "Estructura":
            if any(h.op != "col" for h in hs): raise Raro(nom)
            return E("fn", [x for f, h in zip(e.t, hs) for x in (lit(f.name, TEXTO), h)], e.t, "struct", False)
        if nom in ("size", "cardinality"): return E("fija", hs, e.t, (nom, [str(not X.Modo.ansi).lower()]), X.Modo.ansi and hs[0].n)
        if nom == "hash": return E("fija", hs, e.t, ("hash", ["42"]), False)
        if nom == "current_date": return E("fija", (), FECHA, (nom, [_zona()]), False)
        if nom in ("ltrim", "rtrim") and len(hs) == 1: return E("fija", hs, TEXTO, (nom, ["None"]), hs[0].n)
        if nom == "regexp_replace" and len(hs) == 3: return E("fija", hs, TEXTO, (nom, ["1"]), any(h.n for h in hs))
        if nom in ("md5", "sha2", "sha1", "sha", "crc32"): return E("fn", [_lleva(hs[0], BYTES), *hs[1:]], e.t, "sha" if nom == "sha1" else nom, hs[0].n)
        if nom in ("hmac", "aes_encrypt", "aes_decrypt"): return E("fn", [_lleva(h, BYTES) if i < 2 or i > 3 else h for i, h in enumerate(hs)], BYTES, nom, True)
        if nom == "try_aes_decrypt": return E("fn", hs, BYTES, nom, True)
        if nom == "base64": return E("fn", [_lleva(hs[0], BYTES)], TEXTO, nom, hs[0].n)
        if nom == "unbase64": return E("fija", hs, BYTES, (nom, ["false"]), hs[0].n)
        if nom == "unhex": return E("fija", hs, BYTES, (nom, ["false"]), True)
        if nom in ("hex", "mask"): return E("fn", hs, e.t, nom, nom != "hex" or hs[0].n)
        if nom in ("hour", "minute", "second"): return E("fija", [_lleva(hs[0], INSTANTE)], e.t, (nom, [_zona()]), hs[0].n)
        if nom == "left" and len(hs) == 2: return E("fn", (hs[0], lit(1, hs[1].t), hs[1]), TEXTO, "substring", hs[0].n)
        if nom in ("pmod", "replace"): return E("fn", hs, e.t, nom, any(h.n for h in hs))
        if nom == "months_between": return E("fija", [*(_lleva(h, INSTANTE) for h in hs[:2]), *hs[2:]], e.t, (nom, [_zona()]), True)
        if nom == "date_trunc": return E("fija", [hs[0], _lleva(hs[1], INSTANTE)], e.t, (nom, [_zona()]), True)
        if nom == "date_format": return E("fija", [_lleva(hs[0], INSTANTE), hs[1]], e.t, (nom, [_zona()]), True)
        if nom == "to_timestamp" and len(hs) == 1: return E("fija", hs, INSTANTE, (nom, ["None", "TimestampType", _zona(), "true"]), True)
        if nom == "not": return no(hs[0])
        if nom == "in":
            c = functools.reduce(lambda a, b: X.comun(a, b, "lista"), [h.t for h in hs]) if len({h.t.simple for h in hs}) > 1 else None
            fechas = isinstance(c, DateType) and any(h.t != c for h in hs)          # Spark pone aqui un cast tambien a la columna, aunque ya sea una fecha
            hs = [E("cast", (h,), c, None, h.n) if fechas else _lleva(h, c) for h in hs]
            return E("en", hs, SI_NO, None, any(h.n for h in hs))
        if nom == "like": return E("like", hs, SI_NO, None, any(h.n for h in hs))
        if nom == "trim" and len(hs) == 1: return E("fija", hs, TEXTO, ("trim", ["None"]), hs[0].n)
        if nom == "to_date" and len(hs) == 1: return E("fija", hs, FECHA, ("to_date", ["None", _zona(), "true"]), True)
        if nom in ("year", "month", "dayofmonth", "quarter", "dayofweek", "last_day", "dayofyear", "weekofyear", "datediff", "date_add", "date_sub", "add_months", "trunc"):
            hs = [_lleva(h, FECHA) if i == 0 or nom == "datediff" else h for i, h in enumerate(hs)]
        if nom in ("sqrt", "exp", "power", "ln", "nanvl", "signum"): hs = [_lleva(h, DOBLE) for h in hs]
        if nom in _TOPES: hs = [_lleva(h, e.t) for h in hs]
        if nom not in T and nom not in OTRAS: raise Raro(nom)
        if nom == "round" and isinstance(hs[0].t, DecimalType) or nom == "substr" and len(hs) != 3: raise Raro(nom)
        return E("fn", hs, e.t, _COMO.get(nom, nom), e._n if e._n is not None else all(h.n for h in hs) if nom in _TOPES else any(h.n for h in hs))
    raise Raro(clase)


_GIRA = {">": "<", "<": ">", ">=": "<=", "<=": ">="}
_AGR = {"max_by", "min_by", "sum", "count", "avg", "max", "min", "first", "last", "stddev", "variance", "collect_list", "collect_set"}


def agregacion(e, hs):
    nom = {"mean": "avg", "first_value": "first", "last_value": "last", "count_distinct": "count"}.get(e.nom, e.nom)
    if nom not in _AGR or e.orden or e.filtro: raise Raro(e.nom)
    h = hs[0]
    if nom == "count" and h.op != "col" and h.op == "lit": h = lit(1, IntegerType())
    if nom in ("max_by", "min_by"): return E("agr", hs[:2], e.t, (nom, e.distinto, "", ""), True)
    if h.op == "fn" and h.v == "struct" and nom not in ("max", "min"): raise Raro("count de varias")
    if nom in ("sum", "avg", "stddev", "variance") and not isinstance(h.t, NumericType): h = _lleva(h, DOBLE)
    if nom in ("stddev", "variance"): h = _lleva(h, DOBLE)
    if nom in ("first", "last") and not e.con_nulos: raise Raro("ignoreNulls")
    cola = {"first": ", false", "last": ", false", "collect_list": ", 0, 0, true", "collect_set": ", 0, 0, true"}.get(nom, "")
    return E("agr", (h,), e.t, (nom, e.distinto, "", cola), nom != "count" and nom[:7] != "collect")


def ventana(e, ents):
    f, ps, os = e.hijos[0], e.partes(), e.orden()
    ps, os = [de_x(p, ents) for p in ps], [E("orden", (de_x(o.e, ents),), None, (o.asc, o.np)) for o in os]
    if isinstance(f, X.Agr): g = de_x(f, ents)
    else:
        nom = f.nom.lower()
        if nom in ("rank", "dense_rank", "percent_rank"): g = E("fn", [o.h[0] for o in os], f.t, nom, False)
        elif nom in ("row_number", "cume_dist"): g = E("fn", (), f.t, nom, False)
        elif nom == "ntile": g = E("fn", (lit(f.n, IntegerType()),), f.t, nom, False)
        elif nom in ("lag", "lead") and not f.ignora: g = E("fija", (de_x(f.hijos[0], ents),), f.t, (nom, [str(f.salto), valor(getattr(f.hijos[1], "v", None), f.t)]), True)
        else: raise Raro(nom)
    return E("ventana", (g, *ps, *os), g.t, (len(ps), e._marco().interno()), g.n)


# ---------------------------------------------------------------- Lo que escribe el alumno, antes de mirar las tablas
_SIMBOLOS = {"!=": "=", "div": "div"}


def crudo(e, sql=False):
    """Como se ve una expresion sin resolver: 'importe es una columna que Spark aun no ha buscado."""
    sql = sql or getattr(e, "_sql", False)
    def h(k): return crudo(e.hijos[k], sql)
    def todos(es=None): return ", ".join(crudo(x, sql) for x in (e.hijos if es is None else es))
    if isinstance(e, X.Col):
        if e.partes[-1] == "*": return "*" if len(e.partes) == 1 else f"{'.'.join(e.partes[:-1])}.*"
        if e.ident is not None: return f"{e.n}#{e.ident.n}{'L' if getattr(e, '_largo', False) else ''}"
        return "'" + ".".join(e.partes)
    if isinstance(e, X.Lit):
        if isinstance(e.v, (dt.datetime, _fechas.Lapso, _fechas.Meses, list, dict, tuple, bytes)): raise Raro("literal")
        return valor(e.v, e._t)
    if isinstance(e, X.Alias): return f"{h(0)} AS {e.n}#{_hueco(e).n}"
    if isinstance(e, X.Conversion): return f"{e.nom}({h(0)} as {e._t.simple})"
    if isinstance(e, X.Segura): return f"'{e.nom}({todos()})"
    if isinstance(e, X.Arit) and e.nom: raise Raro(e.nom)
    if isinstance(e, (X.Arit, X.Comp)):
        if sql: return f"NOT ({h(0)} = {h(1)})" if e.op == "!=" else f"({h(0)} {e.op} {h(1)})"
        return f"'`!`('`=`({h(0)}, {h(1)}))" if e.op == "!=" else f"'`{e.op}`({h(0)}, {h(1)})"
    if getattr(e, "_entre", False): return f"'between({crudo(e.hijos[0].hijos[0], sql)}, {crudo(e.hijos[0].hijos[1], sql)}, {crudo(e.hijos[1].hijos[1], sql)})"
    if isinstance(e, X.Logica): return f"({h(0)} {e.op} {h(1)})" if sql else f"'{e.op.lower()}({h(0)}, {h(1)})"
    if isinstance(e, X.Caso): return "CASE " + " ".join(f"WHEN {crudo(a, sql)} THEN {crudo(b, sql)}" for a, b in e.ramas()) + (f" ELSE {h(-1)}" if e.con_sino else "") + " END"
    if hasattr(e, "u"):          # una funcion propia: desde Python ya va resuelta; desde SQL, todavia hay que buscarla
        k = len(e.hijos) - len(e.claves)
        t = ", ".join([*(h(i) for i in range(k)), *(f"{n} => {h(k + i)}" for i, n in enumerate(e.claves))])
        return f"'{e.u._nombre}({t})" if sql else f"{e.u._nombre}({t})#{e._id.n}{'L' if isinstance(e.u.returnType, LongType) else ''}"
    if isinstance(e, X.Agr):
        if e.orden or e.filtro: raise Raro(e.nom)
        if e.nom == "count" and getattr(e, "estrella", False): return "'count(1)" if sql else "'count(*)"
        return f"'{ {'mean': 'avg', 'count_distinct': 'count'}.get(e.nom, e.nom)}({'distinct ' if e.distinto else ''}{h(0)}{', false' if e.nom in ('first', 'last') and not sql else ''})"
    if type(e).__name__ == "Ventana":
        f = e.hijos[0]
        dentro = crudo(f, sql) if isinstance(f, X.Agr) else f"'{f.nom.lower()}({', '.join([crudo(f.hijos[0], sql), str(f.n), valor(getattr(f.hijos[1], 'v', None), None), 'false']) if f.nom.lower() in ('lag', 'lead') else f.n if f.nom.lower() == 'ntile' else ''})"
        marco = e.marco.interno() if e.marco else "unspecifiedframe$()"
        return f"{dentro} windowspecdefinition({', '.join([*(crudo(p, sql) for p in e.partes()), *(crudo_orden(o, sql) for o in e.orden()), marco])})"
    if isinstance(e, X.Union): return f"'{e.nom}({todos(e.hijos[:e.vis])})"
    if type(e).__name__ == "Uuid": return "'uuid()"
    if type(e).__name__ == "NumeroFila": return "'monotonically_increasing_id()"
    if type(e).__name__ == "Sorteo" and e.nombre().startswith("rand("): return f"'rand({e.s})"
    if isinstance(e, X.NuloSi): return f"'nullif({todos()})"
    if isinstance(e, X.Fun):
        if e.nom == "if": a, b = e.hijos[0].ramas()[0]; return f"'if({', '.join(crudo(x, sql) for x in (a, b, e.hijos[0].hijos[-1]))})"
        if type(e) is X.Par: return todos()
        if e.nom == "isnan" and not sql: return f"'isNaN({todos()})"
        if e.nom == "not": return f"NOT {h(0)}" if sql else f"'`!`({h(0)})"
        if e.nom == "in": return f"{h(0)} IN ({','.join(crudo(x, sql) for x in e.hijos[1:])})" if sql else f"'in({todos()})"
        if e.nom == "like" and sql: return f"{h(0)} LIKE {h(1)}"
        if e.nom in ("isnull", "isnotnull"): return f"{e.nom}({h(0)})" if sql else f"'{ {'isnull': 'isNull', 'isnotnull': 'isNotNull'}[e.nom]}({h(0)})"
        if e.nom == "hmac" and e.reps: return f"'hmac({todos(e.hijos[:2])})"
        return f"'{e.nom.lower() if e.nom.isupper() else e.nom}({todos()})"
    if type(e).__name__ == "EnConsulta": return f"{h(0)} IN (list#{_hueco(e).n} [])"
    raise Raro(type(e).__name__)


def _nums(r):
    """Los numeros que han acabado teniendo las columnas de una tabla: el alias ya lo lleva puesto antes de resolver."""
    return dict(zip(r.schema.names, r.schema.ids))


def _hueco(e):
    """El numero que Spark ya le da a un alias al escribirlo."""
    if not hasattr(e, "_id"): e._id = X.Id()
    return e._id


def crudo_orden(o, sql=False): return f"{crudo(o.e, sql)} {'ASC' if o.asc else 'DESC'} NULLS {'FIRST' if o.np else 'LAST'}"


def crudo_columna(e, sql=False, nums={}):
    """Una columna de un select: si no tiene nombre todavia, Spark lo deja apuntado."""
    if isinstance(e, X.Alias) and e.n in nums: return f"{crudo(e.hijos[0], sql or getattr(e, '_sql', False))} AS {e.n}#{nums[e.n].n}"
    if isinstance(e, (X.Col, X.Alias)): return crudo(e, sql)
    if type(e).__name__ == "AliasVarios": raise Raro("varios nombres")
    return f"unresolvedalias({crudo(e, sql)})"


def por_resolver(t): return "'" in t or "unresolved" in t


# ---------------------------------------------------------------- Operaciones
_HOJA = {"ref", "rel", "rdd", "rango", "vacia", "mem", "una"}
PROPIAS = ("mapin", "mapgr", "mapco")          # las que le dan las filas a una funcion de Python y salen con otras columnas
JOINS = {"inner": "Inner", "cross": "Cross", "full": "FullOuter", "left": "LeftOuter", "right": "RightOuter", "semi": "LeftSemi", "anti": "LeftAnti"}


class P:
    """Una operacion del plan logico. `h` son las de debajo, `dfs` las tablas que la tienen por plan, y lo demas depende de cual sea."""
    def __init__(self, op, h=(), **d): self.op, self.h, self.dfs = op, tuple(h), (); self.__dict__.update(d)

    def con(self, h=None, **d):
        r = copy.copy(self)
        r.__dict__.pop("_sale", None); r.__dict__.pop("_est", None)
        if h is not None: r.h = tuple(h)
        r.dfs = ()
        r.__dict__.update(d)
        return r

    @property
    def sale(self):
        """Las columnas que salen de esta operacion."""
        if "_sale" not in self.__dict__: self._sale = self._salida()
        return self._sale

    def _salida(self):
        op = self.op
        if op in _HOJA or op in PROPIAS: return self.cols
        if op == "eval": return self.h[0].sale + self.nuevas
        if op in ("proy", "agr"): return [salida(e) for e in self.lista]
        if op == "union": return [col(*c.v, c.t, any(h.sale[i].n for h in self.h)) for i, c in enumerate(self.h[0].sale)]
        if op == "join":
            a, b = (h.sale for h in self.h)
            if self.tipo in ("semi", "anti"): return a
            def quiza(cs, si): return [col(*c.v, c.t, c.n or si) for c in cs]
            return quiza(a, self.tipo in ("right", "full")) + quiza(b, self.tipo in ("left", "full"))
        if op == "vent": return self.h[0].sale + [salida(e) for e in self.lista]
        if op == "filtro":          # lo que el filtro exige ya no puede ser nulo
            return self.h[0].sale
        return self.h[0].sale

    def exprs(self):
        op = self.op
        if op == "proy": return self.lista
        if op == "filtro": return [self.cond]
        if op == "agr": return self.claves + self.lista
        if op == "sort": return self.ords
        if op == "join": return [self.cond] if self.cond else []
        if op == "vent": return self.lista + self.partes + self.ords
        if op == "repe": return self.exs
        if op == "dedup": return self.claves
        if op == "tope": return self.partes + self.ords
        if op == "eval": return self.lista
        if op in PROPIAS: return [*self.__dict__.get("claves", ()), *self.__dict__.get("claves2", ()), self.fun]
        return []

    def rotulo(self):
        """El texto de su linea."""
        op = self.op
        if op == "rel" and self.fmt == "jdbc": return f"Relation [{','.join(map(escribe, self.cols))}] {self.nombre}"
        if op == "rel" and self.fmt == "python": return f"RelationV2[{', '.join(map(escribe, self.cols))}] {self.nombre}"
        if op == "rel": return f"Relation {self.nombre or ''}[{','.join(map(escribe, self.cols))}] {self.fmt}"
        if op == "rdd": return f"LogicalRDD {lista(self.cols)}, false"
        if op == "rango": return f"Range ({self.a}, {self.b}, step={self.paso}{'' if self.sin_n else f', splits=Some({self.n})'})"
        if op == "vacia": return f"LocalRelation <empty>, {lista(self.cols)}"
        if op == "una": return "OneRowRelation"
        if op == "mem": n = self.nivel; return f"InMemoryRelation {lista(self.cols)}, StorageLevel({''.join(t + ', ' for t, si in (('disk', n.useDisk), ('memory', n.useMemory), ('offheap', n.useOffHeap), ('deserialized', n.deserialized)) if si)}{n.replication} replicas)"
        if op == "proy": return "Project" + (f" {lista(self.lista)}" if self.lista else "")
        if op == "filtro": return f"Filter {self.cond}" + (": boolean" if self.cond.op == "col" else "")
        if op == "muestra": return f"Sample {self.a}, {self.b}, false, {self.semilla}, Bernoulli"
        if op == "agr": return "Aggregate " + ", ".join(lista(x) for x in (self.claves, self.lista) if x)
        if op == "sort": return f"Sort {lista(self.ords)}, {str(self.todo).lower()}"
        if op == "gl": return f"GlobalLimit {self.n}"
        if op == "ll": return f"LocalLimit {self.n}"
        if op == "union": return "Union false, false"
        if op == "join": return f"Join {JOINS[self.tipo]}" + (f", {self.cond}" if self.cond else "") + "".join(f", {l}Hint=(strategy={p})" for l, p in zip(("left", "right"), getattr(self, "pistas", (None, None))) if p)
        if op == "vent": return f"Window {lista(self.lista)}" + "".join(f", {lista(x)}" for x in (self.partes, self.ords) if x)
        if op == "tope": return f"WindowGroupLimit {lista(self.partes)}, {lista(self.ords)}, {self.fun}, {self.n}"
        if op == "eval": return f"{self.pieza} {lista(self.lista)}, {lista(self.nuevas)}" + ("" if self.tipo == 100 else f", {self.tipo}")
        if op == "mapin": return f"MapInPandas {self.fun}, {lista(self.cols)}, false"
        if op == "mapgr": return f"FlatMapGroupsInPandas {lista(self.claves)}, {self.fun}, {lista(self.cols)}"
        if op == "mapco": return f"FlatMapCoGroupsInPandas {lista(self.claves)}, {lista(self.claves2)}, {self.fun}, {lista(self.cols)}"
        if op == "with": return "WithCTE"
        if op == "def": return f"CTERelationDef {self.n}, false"
        if op == "ref": return f"CTERelationRef {self.n}, true, {lista(self.cols)}, false, false"
        if op in ("alias", "cte"): return f"SubqueryAlias {self.nombre}"
        if op == "vista": return f"View (`{self.nombre}`, {lista(self.h[0].sale)})"
        if op == "dist": return "Distinct"
        if op == "dedup": return f"Deduplicate {lista(self.claves)}"
        if op == "rep": return f"Repartition {self.n}, {str(self.mezcla).lower()}"
        if op == "repe": return f"RepartitionByExpression {lista(self.exs)}" + (f", {self.n}" if self.n else "")
        if op == "pista": return f"ResolvedHint (strategy={self.que})"
        raise Raro(op)

    def rama(self): return [n for h in self.h for n in [h, *h.rama()]]


def _consultas(p): return [e.v[0] for x in p.exprs() for e in x.arbol() if e.op in ("consulta", "poda")] if p.op == "filtro" else []


def con_with(p):
    """WITH, como lo ve el analizador: cada tabla se define una vez, arriba, y donde se usa solo hay una referencia."""
    defs = []
    def ref(q):
        if q.op != "cte": return q.con([ref(h) for h in q.h]) if q.h else q
        k = next((i for i, d in enumerate(defs) if d.nombre == q.nombre), None)
        if k is None:
            d = q.con([ref(h) for h in q.h])
            defs.append(d); k = len(defs) - 1
        return q.con([P("ref", cols=q.sale, n=k)])
    r = ref(p)
    return P("with", [*(P("def", [d], n=k) for k, d in enumerate(defs)), r]) if defs else p


def dibuja(p, texto):
    """El arbol en lineas: texto(nodo) es la de cada uno."""
    sal = [texto(p)]
    hs = p.h
    for q in _consultas(p): sal += [(":  +- " if k == 0 else ":     ") + l for k, l in enumerate(dibuja(q, texto))]
    for i, h in enumerate(hs):
        ls, ult = dibuja(h, texto), i == len(hs) - 1
        sal += [("+- " if ult else ":- ") + ls[0]] + [("   " if ult else ":  ") + l for l in ls[1:]]
    if p.op == "mem": sal += [("   +- " if i == 0 else "      ") + l for i, l in enumerate(p.dentro())]
    return sal


def cambia_plan(p, f):
    """De abajo arriba, f(nodo) en lugar de cada operacion."""
    h = [cambia_plan(x, f) for x in p.h]
    return f(p if all(a is b for a, b in zip(h, p.h)) else p.con(h))


def sustituye(e, m):
    """La expresion con cada columna cambiada por lo que diga el diccionario {identidad: expresion}."""
    return e.cambia(lambda x: m.get(x.v[1], x) if x.op == "col" else x)


def con_exprs(p, f):
    """La operacion con f(expresion) en cada una de las suyas."""
    d = {k: [f(e) for e in p.__dict__[k]] for k in ("lista", "claves", "claves2", "ords", "partes", "exs", "cols", "nuevas") if isinstance(p.__dict__.get(k), list)}
    for k in ("cond", "fun"):
        if isinstance(p.__dict__.get(k), E): d[k] = f(p.__dict__[k])
    return p.con(**d) if d else p


def renueva(p, mapa):
    """El mismo plan con otras identidades: la segunda vez que sale una tabla, sus columnas llevan otros numeros."""
    def otra(i):
        if i not in mapa: mapa[i] = X.Id()
        return mapa[i]
    def ex(e): return e.cambia(lambda x: E(x.op, x.h, x.t, (x.v[0], otra(x.v[1])), x.n) if x.op in ("col", "alias") else x)
    def uno(q):
        r = con_exprs(q, ex)
        r.dfs = q.dfs
        return r
    return cambia_plan(p, uno)


def hojas(p): return [n for n in [p, *p.rama()] if n.op in _HOJA]


# ---------------------------------------------------------------- De un DataFrame a su plan
def columnas(esq): return [col(f.name, i, f.dataType, f.nullable) for f, i in zip(esq, esq.ids)]


def logico(df):
    """El plan ya resuelto de una tabla (Analyzed)."""
    if df._arb is None:
        if df._log is None: raise Raro("operacion")
        p = df._log()
        p = copy.copy(p)
        p.dfs = (*p.dfs, df)
        df._arb = p
    return df._arb


def proyeccion(d, lig, esq):
    """El plan de un select, con sus ventanas si las hay."""
    ents, abajo = columnas(d.schema), logico(d)
    def una(l, i, n, e): return e if e.op == "col" and isinstance(l, X.Col) else alias(e, n, i)
    if not any(l.ventanas() for l in lig):
        return P("proy", [abajo], lista=[una(l, i, f.name, de_x(l, ents)) for l, i, f in zip(lig, esq.ids, esq)])
    # Las ventanas van en su propia operacion: debajo, las columnas que hacen falta, y encima, el resultado
    es = [de_x(l, ents) for l in lig]
    normales = [None if any(x.op == "ventana" for x in e.arbol()) else una(l, k, f.name, e) for l, k, f, e in zip(lig, esq.ids, esq, es)]
    grupos, fin, base, sacadas, n = {}, [], [], [], 0
    for e in normales:
        if e is not None and (e.op != "col" or e not in base): base.append(e)
    def saca(h):
        """sum(importe * 2) over (...): la cuenta de dentro se hace antes, en su propia columna."""
        if h.op == "lit" or not h.cols(): return h
        ya = {b.h[0]: salida(b) for b in sacadas if b.op == "alias"}
        if h in ya: return ya[h]
        a = h if h.op == "col" else alias(h, f"_w{len(sacadas)}", X.Id())
        if all(salida(b).v[1] is not salida(a).v[1] for b in base + sacadas): sacadas.append(a)
        return salida(a)
    def aparta(x):
        """La ventana, con sus cuentas ya hechas debajo."""
        k = 1 + x.v[0]
        return x.con([x.h[0].con(map(saca, x.h[0].h)), *map(saca, x.h[1:k]), *(o.con(map(saca, o.h)) for o in x.h[k:])])
    def apunta(x, a):
        if any(h.op != "col" for h in x.h[1:1 + x.v[0]]) or any(o.h[0].op != "col" for o in x.h[1 + x.v[0]:]): raise Raro("ventana por una expresion")
        grupos.setdefault((tuple(x.h[1:1 + x.v[0]]), tuple(x.h[1 + x.v[0]:])), []).append(a)
    for e, normal, i, f in zip(es, normales, esq.ids, esq):
        if normal is not None: fin.append(salida(normal)); continue
        def de_dentro(x):
            nonlocal n
            if x.op != "ventana": return x
            a = alias(aparta(x), f"_we{n}", X.Id()); n += 1
            apunta(a.h[0], a)
            return salida(a)
        if e.op == "ventana": a = alias(aparta(e), f.name, i); apunta(a.h[0], a); fin.append(salida(a))
        else: fin.append(alias(e.cambia(de_dentro), f.name, i))
    base += sacadas
    p = P("proy", [abajo], lista=base)
    nuevas = []
    for (ps, os), g in grupos.items():
        p = P("vent", [p], lista=g, partes=list(ps), ords=list(os)); nuevas += [salida(a) for a in g]
    sueltas = [e for e in fin if e.op == "alias"]
    p = P("proy", [p], lista=[salida(e) for e in base] + nuevas + (sueltas or nuevas))
    return P("proy", [p], lista=[salida(e) for e in fin])


def agrupacion(d, claves, ex, esq):
    """El plan de un groupBy().agg(): las claves y las cuentas, ya ligadas."""
    ents, nk = columnas(d.schema), len(claves)
    ks = [de_x(k, ents) for k in claves]
    def con_clave(e, n, i): return alias(e, n, i)
    cs = [k if isinstance(c, X.Col) else alias(k, f.name, i) for c, k, f, i in zip(claves, ks, esq, esq.ids)]
    return P("agr", [logico(d)], claves=ks, lista=cs + [con_clave(de_x(l, ents), f.name, i) for l, f, i in zip(ex, list(esq)[nk:], esq.ids[nk:])])


def ordenes(ords, lig, ents): return [E("orden", (de_x(l, ents),), None, (o.asc, o.np)) for o, l in zip(ords, lig)]


# ---------------------------------------------------------------- La consulta SQL sin resolver
def _capa(op, p): return [op, "+- " + p[0]] + ["   " + x for x in p[1:]]


def _dos(op, a, b): return [op, ":- " + a[0]] + [":  " + x for x in a[1:]] + ["+- " + b[0]] + ["   " + x for x in b[1:]]


def sin_resolver(q, nums={}):
    """El texto de spark.sql, convertido en arbol sin mirar todavia si las tablas y las columnas existen."""
    from pyspark.sql._consulta import es_posicion
    def ex(e): return crudo(e, True)
    if q.que == "consulta":
        if q.salto is not None: raise Raro("OFFSET")
        p = sin_resolver(q.cuerpo, nums)
        if q.orden:
            if any(o.e is None or es_posicion(o.e) for o in q.orden): raise Raro("ORDER BY por posicion")
            p = _capa(f"'Sort [{', '.join(crudo_orden(o, True) for o in q.orden)}], true", p)
        if q.limite is not None:
            marca = "'" if por_resolver("\n".join(p)) else ""
            p = _capa(f"{marca}GlobalLimit {ex(q.limite)}", _capa(f"{marca}LocalLimit {ex(q.limite)}", p))
        if q.ctes:
            sal = [f"CTE [{', '.join(c.nombre for c in q.ctes)}]"]
            for c in q.ctes:
                if c.cols: raise Raro("nombres de un WITH")
                sal += [f"{':  ' if k else ':  '}{'+- ' if k == 0 else '   '}{x}" for k, x in enumerate(_capa(f"'SubqueryAlias {c.nombre}", sin_resolver(c.q, _nums(c.r) if hasattr(c, "r") else {})))]
            p = sal + ["+- " + p[0]] + ["   " + x for x in p[1:]]
        return p
    if q.que == "select":
        if q.juegos is not None or q.cualifica is not None or q.claves == "todas": raise Raro("GROUP BY")
        p = sin_resolver(q.de) if q.de else ["OneRowRelation"]
        if q.donde is not None:
            op = _marca("Filter", ex(q.donde))
            dentro = [l for x in q.donde.arbol() if type(x).__name__ == "EnConsulta" for k, l in enumerate(sin_resolver(x.q)) for l in [(":  +- " if k == 0 else ":     ") + l]]
            p = [op, *dentro, *_capa(op, p)[1:]]
        cs = [crudo_columna(e, True, nums) for e in q.items]
        if q.claves:
            if any(map(es_posicion, q.claves)): raise Raro("GROUP BY por posicion")
            p = _capa(f"'Aggregate [{', '.join(map(ex, q.claves))}], [{', '.join(cs)}]", p)
        if q.teniendo is not None:
            if not q.claves: raise Raro("HAVING")
            p = _capa(f"'UnresolvedHaving {ex(q.teniendo)}", p)
        if not q.claves: p = _capa(("" if p == ["OneRowRelation"] and not por_resolver(", ".join(cs)) else "'") + f"Project [{', '.join(cs)}]", p)
        if q.distinto: p = _capa("'Distinct", p)
        for n, ts in reversed(q.pistas.escritas if q.pistas else ()): p = _capa(f"'UnresolvedHint {n}, [{', '.join(chr(39) + x for x in ts)}]", p)
        return p
    if q.que == "conjunto":
        if q.op != "union": raise Raro(q.op)
        p = _dos("'Union false, false", sin_resolver(q.a), sin_resolver(q.b))
        return p if q.todo else _capa("'Distinct", p)
    def mote(p):
        if getattr(q, "cols", None): raise Raro("nombres de columnas")
        return _capa(f"'SubqueryAlias {q.alias}", p) if q.alias else p
    if q.que == "tabla": return mote([f"'UnresolvedRelation [{', '.join(q.partes)}], [], false"])
    if q.que == "sub": return mote(sin_resolver(q.q)) if q.alias else _capa("'SubqueryAlias __auto_generated_subquery_name", sin_resolver(q.q))
    if q.que == "union":
        if q.natural: raise Raro("NATURAL JOIN")
        t = JOINS[q.tipo]
        c = f"UsingJoin({t}, [{', '.join(q.using)}])" if q.using else t + (f", {ex(q.on)}" if q.on is not None else "")
        return _dos(f"'Join {c}", sin_resolver(q.a), sin_resolver(q.b))
    raise Raro(q.que)


def capa(op, *hijos):
    """Una operacion escrita por el alumno, sobre tablas que Spark ya entiende."""
    ls = [dibuja(logico(d), P.rotulo) for d in hijos]
    return _capa(op, *ls) if len(ls) == 1 else _dos(op, *ls)


def _marca(op, t): return f"{chr(39) if por_resolver(t) else ''}{op} {t}"


def escrito_select(r, cs):
    t = f"[{', '.join(crudo_columna(c, False, _nums(r)) for c in cs)}]"
    return f"'Project {t}" if "*" in t else _marca("Project", t)
def escrito_orden(ords, todo=True): return _marca("Sort", f"[{', '.join(map(crudo_orden, ords))}], {str(todo).lower()}")


def escrito_grupo(r, claves, ex):
    n = _nums(r)
    ks = [f"[{', '.join(crudo_columna(k, False, n) for k in claves)}]"] if claves else []
    return "'Aggregate " + ", ".join([*ks, f"[{', '.join(crudo_columna(c, False, n) for c in [*claves, *ex])}]"])


def agrupada_sql(g, teniendo, fin, r, ords, propias):
    """El plan de un GROUP BY: `g` es la tabla agrupada con cada cuenta en su columna; `fin`, lo que pide el SELECT; `teniendo` y `ords`, el HAVING y el ORDER BY."""
    a, ents = logico(g), columnas(g.schema)
    cuentas = {e.v[1]: e.h[0] for e in a.lista if e.op == "alias"}
    def llena(e): return sustituye(e, cuentas)
    lista = []
    for l, i, n in zip(fin, r.schema.ids, propias):
        e = llena(de_x(l, ents))
        lista.append(e if e.op == "col" and e.v[1] is i else alias(e, n, i))
    base, extra = {suelta(e): salida(e) for e in reversed(lista)}, []
    def fuera(e):
        """La expresion, con lo que ya calcula el Aggregate cambiado por su columna."""
        def f(x):
            if x in base: return base[x]
            if x.op != "agr": return x
            c = alias(x, escribe_sql(x), X.Id())
            extra.append(c); base[x] = salida(c)
            return base[x]
        def baja(x): return f(x) if x in base or x.op == "agr" else x.con(baja(h) for h in x.h)
        return baja(llena(e))
    cond = fuera(de_x(teniendo, ents)) if teniendo is not None else None
    os = [E("orden", (fuera(de_x(o.e, ents)),), None, (o.asc, o.np)) for o in ords]
    p = P("agr", a.h, claves=a.claves, lista=lista + extra)
    if cond is not None: p = P("filtro", [p], cond=cond)
    if os: p = P("sort", [p], ords=os, todo=True)
    return P("proy", [p], lista=[salida(e) for e in lista]) if extra else p


def escribe_sql(e): return f"{e.v[0]}({'DISTINCT ' if e.v[1] else ''}{', '.join(x.v[0] if x.op == 'col' else escribe(x) for x in e.h)})"


def no_nulos(k, cs): return E("fn", (lit(k, IntegerType()), *cs), SI_NO, "atleastnnonnulls", False)


def junta(a, b, esq):
    """El plan de una union: los dos lados con los mismos tipos, y sin identidades repetidas."""
    pa, pb = logico(a), logico(b)
    if {c.v[1] for h in hojas(pa) for c in h.sale} & {c.v[1] for h in hojas(pb) for c in h.sale}: pb = renueva(pb, {})
    def lado(p, ids):
        if all(c.t.simple == f.dataType.simple for c, f in zip(p.sale, esq)): return p
        return P("proy", [p], lista=[c if c.t.simple == f.dataType.simple else alias(cast(c, f.dataType), c.v[0], i) for c, f, i in zip(p.sale, esq, ids)])
    pa, pb = lado(pa, esq.ids), lado(pb, [X.Id() for _ in esq])
    return P("union", [*(pa.h if pa.op == "union" else [pa]), pb])


def rellena(d, valores, esq):
    """fillna: cada columna que cambia es un coalesce con el valor de relleno. Da el plan y como lo deja escrito Spark."""
    lista, crudos = [], []
    for c, v, i in zip(columnas(d.schema), valores, esq.ids):
        if v is None: lista.append(c); crudos.append(escribe(c)); continue
        t = TEXTO if isinstance(v, str) else SI_NO if isinstance(v, bool) else IntegerType() if isinstance(v, int) else DOBLE
        nan = isinstance(c.t, (DoubleType, FloatType))
        x = E("fn", (c, cast(lit(None, NullType()), c.t)), c.t, "nanvl", True) if nan else c
        pon = E("cast", (lit(v, t),), c.t, None, X.puede_anular(t, c.t))
        lista.append(alias(E("fn", (x, pon), c.t, "coalesce", x.n and pon.n), c.v[0], i))
        crudos.append(f"'coalesce({f'{chr(39)}nanvl({c}, null)' if nan else c}, {pon}) AS {salida(lista[-1])}".removesuffix("L" if isinstance(c.t, LongType) else ""))
    return P("proy", [logico(d)], lista=lista), f"{chr(39) if any(v is not None for v in valores) else ''}Project [{', '.join(crudos)}]"


def cambiados(d, m, toca, esq):
    """replace con textos: un CASE por columna."""
    lista = []
    for k, (c, i) in enumerate(zip(columnas(d.schema), esq.ids)):
        if k not in toca or not isinstance(c.t, StringType): lista.append(c); continue
        if not all(isinstance(x, str) for x in [*m, *m.values()]): raise Raro("replace")
        ramas = [x for a, b in m.items() for x in (E("bin", (c, lit(a, TEXTO)), SI_NO, "=", c.n), E("cast", (lit(b, TEXTO),), TEXTO, None, False))]
        lista.append(alias(E("caso", [*ramas, c], TEXTO, None, c.n), c.v[0], i))
    return P("proy", [logico(d)], lista=lista)


def cruce(izq, der, tipo, lig):
    """El plan de un join con su condicion ya ligada."""
    return P("join", [logico(izq), logico(der)], tipo=tipo, cond=None if lig is None else de_x(lig, columnas(izq.schema) + columnas(der.schema)), pistas=(None, None))


def escrito_union(a, b):
    pa, pb = logico(a), logico(b)
    return dibuja(P("union", [*(pa.h if pa.op == "union" else [pa]), pb]), P.rotulo)
