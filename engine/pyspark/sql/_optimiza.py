"""El optimizador: del plan que se entiende (Analyzed) al que se ejecuta (Optimized), con las reglas de Catalyst.

Cada regla cambia un trozo del arbol por otro que da lo mismo y cuesta menos. Se repiten hasta que ninguna cambia nada.
"""
import datetime as dt
import re
from decimal import ROUND_HALF_UP, Decimal

from pyspark.sql import _coste, _expr as X, _memoria as M
from pyspark.sql._arbol import (AZAR, E, P, PROPIAS, Raro, SI_NO, alias, azarosa, cambia_plan, cast, col, con_exprs, escribe, lit, logico, no, no_nula, partes, propias, salida, suelta, sustituye, y)
from pyspark.sql._arbol import BYTES
from pyspark.sql.types import (BooleanType, ByteType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, NumericType, ShortType, StringType, TimestampNTZType, TimestampType)

NULO, VERDAD, MENTIRA = lit(None, SI_NO), lit(True, SI_NO), lit(False, SI_NO)
_ENTEROS = [ByteType, ShortType, IntegerType, LongType]
_AL_REVES = {">": "<=", "<": ">=", ">=": "<", "<=": ">"}
_ESPEJO = {">": "<", "<": ">", ">=": "<=", "<=": ">=", "=": "="}


# ---------------------------------------------------------------- Expresiones: lo que se puede calcular ya, se calcula
def _es(e, v): return e.op == "lit" and e.v is v
def _cuenta(op, a, b, t):
    if op in ("=", "<", ">", "<=", ">=", "<=>"): return {"=": a == b, "<=>": a == b, "<": a < b, ">": a > b, "<=": a <= b, ">=": a >= b}[op]
    if op == "||": return a + b
    if op in ("/", "%", "div") and not b: raise Raro("division por cero")
    if op == "%": return X.math.fmod(a, b) if isinstance(a, float) else (abs(a) % abs(b)) * (-1 if a < 0 else 1)
    if op == "div": return int(Decimal(a) / Decimal(b))
    return {"+": lambda: a + b, "-": lambda: a - b, "*": lambda: a * b, "/": lambda: a / b}[op]()


_JAVA = {"hmac": "hmac", "aes_encrypt": "aesEncrypt", "aes_decrypt": "aesDecrypt", "try_aes_decrypt": "aesDecrypt", "base64": "Base64.encode"}
_FN = {"upper": str.upper, "lower": str.lower, "length": len, "year": lambda d: d.year, "month": lambda d: d.month, "dayofmonth": lambda d: d.day, "abs": abs, "concat": lambda *v: "".join(v),
       "StartsWith": lambda a, b: a.startswith(b), "EndsWith": lambda a, b: a.endswith(b), "Contains": lambda a, b: b in a}


def pliega(e): return e.cambia(_pliega)


def _pliega(e):
    op, h = e.op, e.h
    fijos = bool(h) and all(x.op == "lit" for x in h)
    if op == "entre": return h[3]
    if op == "cast":
        if h[0].t.simple == e.t.simple: return h[0]
        return lit(X.convertir(h[0].v, e.t, h[0].t), e.t) if fijos else e
    if op == "fija" and e.v[0] in ("to_date", "to_timestamp"): return _pliega(E("cast", h, e.t, None, True))
    if op == "fija" and e.v[0] == "current_date": return lit(X.convertir(dt.datetime.now(dt.timezone.utc), DateType(), TimestampType()), DateType())
    if op == "fija" and e.v[0] == "size" and h[0].op == "fn" and h[0].v == "array": return lit(len(h[0].h), e.t)
    if op == "si" and h[0].op == "lit": return h[1] if h[0].v is True else h[2]
    if op == "bin":
        a, b = h
        if e.v == "AND":
            if _es(a, True) or a == b: return b
            if _es(b, True): return a
            if _es(a, False) or _es(b, False): return MENTIRA
            vistas = list(dict.fromkeys(partes(e)))
            return e if len(vistas) == len(partes(e)) else y(vistas)
        if e.v == "OR":
            if _es(a, True) or _es(b, True): return VERDAD
            if _es(a, False) or a == b: return b
            if _es(b, False): return a
            pa, pb = partes(a), partes(b)          # (x AND y) OR (x AND z) es x AND (y OR z)
            if not (juntas := [c for c in pa if c in pb]): return e
            pa, pb = [c for c in pa if c not in juntas], [c for c in pb if c not in juntas]
            return y(juntas + ([E("bin", (y(pa), y(pb)), SI_NO, "OR", e.n)] if pa and pb else []))
        if fijos:
            if None in (a.v, b.v): return lit(None, e.t)
            return lit(_cuenta(e.v, a.v, b.v, e.t), e.t)
        if any(x.op == "lit" and x.v is None for x in h):
            if e.v != "<=>": return lit(None, e.t)
            return _pliega(E("fn", (b if a.op == "lit" else a,), SI_NO, "isnull", False))
        if type(e.t) in _ENTEROS and e.v in ("+", "*"):          # n + 0 y n * 1 son n
            for x, z in ((a, b), (b, a)):
                if z.op == "lit" and z.v == (e.v == "*"): return x
        if e.v == "=":
            for x, z in ((a, b), (b, a)):
                if _es(z, True): return x
                if _es(z, False): return _pliega(no(x))
        for x, z in ((a, b), (b, a)):
            if x.op in ("caso", "si") and z.op == "lit" and sum(v.op != "lit" for v in _valores(x)) < 2: return _caso_con(x, lambda v: _pliega(E("bin", (v, z) if x is a else (z, v), e.t, e.v, v.n)), e.t)
        return _sin_cast(e)
    if op == "no":
        a = h[0]
        if a.op == "lit": return lit(None if a.v is None else not a.v, SI_NO)
        if a.op == "no": return a.h[0]
        if a.op in ("caso", "si") and sum(v.op != "lit" for v in _valores(a)) < 2: return _caso_con(a, lambda v: _pliega(no(v)), SI_NO)
        if a.op == "bin":
            if a.v in _AL_REVES: return E("bin", a.h, SI_NO, _AL_REVES[a.v], a.n)
            if a.v in ("AND", "OR"): return _pliega(E("bin", [_pliega(no(x)) for x in a.h], SI_NO, "OR" if a.v == "AND" else "AND", a.n))
        if a.op == "fn" and a.v in ("isnull", "isnotnull"): return _pliega(E("fn", a.h, SI_NO, "isnotnull" if a.v == "isnull" else "isnull", False))
        return e
    if op == "en":
        vs = list(dict.fromkeys(h[1:]))
        if h[0].op == "cast" and isinstance(h[0].t, DecimalType) and isinstance(de := h[0].h[0].t, DecimalType) and all(v.op == "lit" and v.v is not None and v.v == v.v.quantize(Decimal(1).scaleb(-de.scale)) for v in vs):
            return _pliega(e.con([h[0].h[0], *(lit(v.v.quantize(Decimal(1).scaleb(-de.scale)), de) for v in vs)]))
        if h[0].op != "lit" and len(vs) == 1: return _pliega(E("bin", (h[0], vs[0]), SI_NO, "=", e.n))
        if len(vs) > 10 and all(v.op == "lit" for v in vs): return E("enset", h[:1], SI_NO, sorted(escribe(v) for v in vs), e.n)
        return e.con([h[0], *vs])
    if op == "like" and h[1].op == "lit" and h[1].v is not None:
        m = re.fullmatch(r"(%?)([^%_\\]*)(%?)", h[1].v)
        if not m or not m[2]:
            if m and h[1].v == "%": return no_nula(h[0])
            return e
        x = lit(m[2], StringType())
        if not m[1] and not m[3]: return E("bin", (h[0], x), SI_NO, "=", e.n)
        return E("fn", (h[0], x), SI_NO, "Contains" if m[1] and m[3] else "StartsWith" if m[3] else "EndsWith", e.n)
    if op == "fn":
        if e.v in ("isnotnull", "isnull"):
            si = e.v == "isnotnull"
            if h[0].op == "lit": return lit((h[0].v is not None) == si, SI_NO)
            if h[0].op in ("caso", "si") and sum(v.op != "lit" for v in _valores(h[0])) < 2 and (h[0].op == "si" or len(h[0].h) % 2): return _caso_con(h[0], lambda v: _pliega(e.con([v])), SI_NO)
            if not h[0].n: return lit(si, SI_NO)
            return e
        if e.v == "coalesce":
            hs = [x for x in h if not (x.op == "lit" and x.v is None)]
            corte = next((i for i, x in enumerate(hs) if not x.n), len(hs) - 1)
            hs = hs[:corte + 1]
            return lit(None, e.t) if not hs else hs[0] if len(hs) == 1 else e.con(hs)
        if e.v in ("nvl", "ifnull"): return _pliega(E("fn", h, e.t, "coalesce", e.n))
        if e.v == "nullif": return _pliega(E("si", (_pliega(E("bin", h, SI_NO, "=", h[0].n or h[1].n)), lit(None, e.t), h[0]), e.t))
        if e.v in _JAVA:
            j = lambda c, hs, *k: E("java", hs, e.t, (c, k), e.n)
            if e.v == "base64": return j("Base64.encode", h, "true")
            if e.v == "try_aes_decrypt": return E("fn", [E("java", [_pliega(E("cast", (x,), BYTES, None, x.n)) if i in (0, 1, 4) else x for i, x in enumerate(h)], e.t, ("ExpressionImplUtils.aesDecrypt", ()), True)], e.t, "tryeval", True)
            return j("ExpressionImplUtils." + _JAVA[e.v], h)
        if e.v in ("array", "nanvl", "ntile", "tryeval") or e.v in AZAR: return e
        if fijos:
            if any(x.v is None for x in h): return lit(None, e.t)
            if e.v in _FN: return lit(_FN[e.v](*(x.v for x in h)), e.t)
            raise Raro(f"{e.v} con literales")
    if op == "caso":
        n = len(h) // 2
        ramas = [(h[2 * i], h[2 * i + 1]) for i in range(n) if not (h[2 * i].op == "lit" and h[2 * i].v is not True)]
        if ramas and _es(ramas[0][0], True): return ramas[0][1]
        if not ramas: return h[-1] if len(h) % 2 else lit(None, e.t)
        if len(h) % 2 and h[-1].op == "lit" and h[-1].v is None: return _pliega(e.con(h[:-1]))
        if len(ramas) < n: return e.con([x for r in ramas for x in r] + ([h[-1]] if len(h) % 2 else []))
    return e


def _valores(c): return list(c.h[1:]) if c.op == "si" else [*c.h[1::2], *(c.h[-1:] if len(c.h) % 2 else [])]


def _caso_con(c, da, t):
    """CASE WHEN n > 1 THEN 'a' ELSE 'b' END = 'a' es preguntar si n > 1: la comparacion entra en cada rama. Compensa si como mucho una rama hay que calcularla."""
    vs = [da(v) for v in _valores(c)]
    if t is SI_NO and len(vs) == 2 and len(c.h) == 3 and all(v.op == "lit" and v.v is not None for v in vs): return _si_o_no(c.h[0], *vs)
    if c.op == "si": return E("si", (c.h[0], *vs), t, None, any(v.n for v in vs))
    n = len(c.h) // 2
    return E("caso", [x for i in range(n) for x in (c.h[2 * i], vs[i])] + vs[n:], t, None, True)


def _si_o_no(cond, si, sino):
    if si.v == sino.v: return si
    x = E("bin", (cond, VERDAD), SI_NO, "<=>", False) if cond.n else cond
    return x if si.v else no(x)


def _es_nulo(e):
    """En un filtro, un nulo es lo mismo que un no."""
    if e.op not in ("caso", "si") or e.t.simple != "boolean": return e
    vs = _valores(e)
    if any(_es(v, None) for v in vs): return _es_nulo(e.con([MENTIRA if _es(v, None) and (e.op == "si" and i or i % 2 or i == len(e.h) - 1) else v for i, v in enumerate(e.h)]))
    fijas = all(v.op == "lit" for v in vs)
    if e.op == "caso" and len(e.h) % 2 == 0 and fijas: return _es_nulo(e.con([*e.h, MENTIRA]))
    return _si_o_no(e.h[0], *vs) if fijas and len(e.h) == 3 else e


def _sin_cast(e):
    """cast(n as bigint) > 5 se cambia por n > 5: asi el filtro se puede mandar a los ficheros."""
    a, b = e.h
    if e.v not in _ESPEJO: return e
    if a.op == "lit" and b.op == "cast":
        r = _sin_cast(E("bin", (b, a), SI_NO, _ESPEJO[e.v], e.n))
        return E("bin", (r.h[1], r.h[0]), SI_NO, e.v, e.n) if r.op == "bin" and r.h[0].op != "cast" else e
    if a.op != "cast" or b.op != "lit" or b.v is None: return e
    de, t = a.h[0].t, a.t
    if isinstance(t, DecimalType) and a.h[0].op == "cast" and type(a.h[0].h[0].t) in _ENTEROS:          # n = 2.0
        if b.v != int(b.v): raise Raro("un entero igual a un decimal")
        n = a.h[0].h[0]
        return E("bin", (n, lit(int(b.v), n.t)), SI_NO, e.v, e.n)
    if isinstance(de, DecimalType) and isinstance(t, DecimalType):          # cast(importe as decimal(11,3)) > 1.234
        w = b.v.quantize(Decimal(1).scaleb(-de.scale), ROUND_HALF_UP)
        if t.scale < de.scale or t.precision - t.scale < de.precision - de.scale or abs(w) >= 10 ** (de.precision - de.scale): raise Raro("un decimal fuera de rango")
        if w != b.v and e.v not in _AL_REVES: raise Raro("un decimal igual a otro con mas cifras")
        op = e.v if w == b.v else {">": ">=", ">=": ">=", "<": "<", "<=": "<"}[e.v] if w > b.v else {">": ">", ">=": ">", "<": "<=", "<=": "<="}[e.v]
        return E("bin", (a.h[0], lit(w, de)), SI_NO, op, e.n)
    if type(de) not in _ENTEROS or type(t) not in _ENTEROS[_ENTEROS.index(type(de)):] + [DoubleType]: return e
    if isinstance(de, LongType) and isinstance(t, DoubleType): return e
    v, op = b.v, e.v
    if isinstance(v, float) and v != v or not X.en_rango(int(v), de): raise Raro("fuera de rango")
    w = int(v)
    if w != v:          # n > 1.5 es lo mismo que n > 1, y n < 1.5, que n <= 1
        if op not in _AL_REVES: raise Raro("un entero igual a un decimal")
        op = {">": ">", ">=": ">", "<": "<=", "<=": "<="}[op] if w < v else {">": ">=", ">=": ">=", "<": "<", "<=": "<"}[op]
    return E("bin", (a.h[0], lit(w, de)), SI_NO, op, e.n)


# ---------------------------------------------------------------- Que se sabe de las filas
_INTOLERANTES = {"upper", "lower", "length", "year", "month", "dayofmonth", "quarter", "dayofweek", "hour", "minute", "second", "abs", "substring", "SQRT", "EXP", "date_add", "date_sub", "datediff", "last_day",
                 "initcap", "reverse", "FLOOR", "CEIL", "add_months", "instr", "StartsWith", "EndsWith", "Contains", "negative", "dayofyear", "weekofyear", "isnotnull", "translate", "SIGNUM", "POWER",
                 "lpad", "rpad", "regexp_extract", "RLIKE", "substr", "md5", "date_format", "months_between", "regexp_replace", "pmod", "replace"}


def exige(e):
    """Las columnas que, si son nulas, hacen que la fila no pase."""
    if e.op == "col": return [e]
    if e.op == "campo": raise Raro("filtro por un campo de dentro")
    if e.op == "bin" and e.v in ("AND", "OR", "<=>") or e.op == "bin" and azarosa(e) or e.op == "fn" and e.v not in _INTOLERANTES: return []
    if e.op in ("bin", "no", "cast", "try_cast", "like", "fn") or e.op == "fija" and e.v[0] in _INTOLERANTES: return [c for h in e.h for c in exige(h)]
    return []


def _nulos(cs): return list(dict.fromkeys(no_nula(c) for e in cs for c in exige(e)))


def _iguales(cs):
    """Si a = b y a = 'ES01', tambien b = 'ES01'."""
    sal = []
    for e in cs:
        if e.op == "bin" and e.v == "=" and e.h[0].op == e.h[1].op == "col":
            a, b = e.h
            for de, por in ((a, b), (b, a)):
                sal += [sustituye(x, {de.v[1]: por}) for x in cs if x != e and any(c.v[1] is de.v[1] for c in x.cols()) and not any(c.v[1] is por.v[1] for c in x.cols()) and x.op != "ventana"]
    return [x for x in dict.fromkeys(sal) if x not in cs]


def sabe(p):
    """Las condiciones que cumplen todas las filas que salen de aqui."""
    def visibles(cs): ids = {c.v[1] for c in p.sale}; return [c for c in dict.fromkeys(cs) if all(x.v[1] in ids for x in c.cols())]
    op = p.op
    if not p.h: return []
    if op == "filtro": cs = sabe(p.h[0]) + partes(p.cond)
    elif op == "join":
        a, b, c = sabe(p.h[0]), sabe(p.h[1]), partes(p.cond) if p.cond else []
        cs = a + b + c if p.tipo in ("inner", "cross") else a + c if p.tipo == "semi" else a if p.tipo in ("left", "anti") else b if p.tipo == "right" else []
    elif op == "union": return []
    elif op in ("proy", "agr"):
        cs = sabe(p.h[0])
        m = {e.h[0].v[1]: salida(e) for e in p.lista if e.op == "alias" and e.h[0].op == "col"}
        cs = cs + [sustituye(c, m) for c in cs if any(x.v[1] in m for x in c.cols())]
        return visibles(cs)
    else: return visibles(sabe(p.h[0]))
    cs = cs + _iguales(cs)
    return visibles(cs + _nulos(cs))


def deduce(p):
    """InferFiltersFromConstraints: añade los filtros que se deducen de los que hay. De arriba abajo y una sola vez."""
    if p.op == "filtro":
        cs = partes(p.cond)
        ya = sabe(p.h[0]) + cs
        todo = ya + _iguales(ya)
        nuevos = [c for c in dict.fromkeys(todo + _nulos(todo)) if c not in ya]
        if nuevos: p = p.con(cond=E("bin", (y(nuevos), p.cond), SI_NO, "AND"))
    elif p.op == "join" and p.cond:
        a, b = p.h
        todo = sabe(a) + sabe(b) + partes(p.cond)
        todo = todo + _iguales(todo)
        todo = list(dict.fromkeys(todo + _nulos(todo)))
        def lado(x):
            ids, ya = {c.v[1] for c in x.sale}, sabe(x)
            n = [c for c in todo if c.cols() and all(z.v[1] in ids for z in c.cols()) and c not in ya]
            return P("filtro", [x], cond=y(n)) if n else x
        if p.tipo in ("inner", "cross", "semi", "right"): a = lado(a)
        if p.tipo in ("inner", "cross", "semi", "left", "anti"): b = lado(b)
        if a is not p.h[0] or b is not p.h[1]: p = p.con([a, b])
    return p.con([deduce(h) for h in p.h]) if p.h else p


# ---------------------------------------------------------------- Reglas sobre operaciones
def _filtra(cs, p): return P("filtro", [p], cond=y(cs)) if cs else p
def _de(e, cols): ids = {c.v[1] for c in cols}; return all(c.v[1] in ids for c in e.cols())
def _alias(es): return {e.v[1]: e.h[0] for e in es if e.op == "alias"}
def _barata(e): return e.op in ("col", "lit", "campo", "udf") or e.op == "alias" and _barata(e.h[0])


def _se_juntan(arriba, abajo):
    """¿Compensa fundir dos select? No, si una cuenta de abajo se usa varias veces arriba: se haria varias veces."""
    if any(e.op == "alias" and azarosa(e) for e in abajo): return all(e.op == "col" for e in arriba)
    caras = {e.v[1] for e in abajo if e.op == "alias" and not _barata(e.h[0])}
    usos = [c.v[1] for e in arriba for c in e.cols() if c.v[1] in caras]
    return len(usos) == len(set(usos))


def _funde(arriba, abajo):
    m = _alias(abajo)
    def una(e):
        if e.op == "col": return alias(m[e.v[1]], *e.v) if e.v[1] in m else e
        return sustituye(e, m)
    return [una(e) for e in arriba]


def empuja(p):
    """De arriba abajo: los filtros, lo mas cerca posible de los datos."""
    while (q := _empuja(p)) is not p: p = q
    h = [empuja(x) for x in p.h]
    return p if all(a is b for a, b in zip(h, p.h)) else p.con(h)


def _empuja(p):
    if p.op == "join" and p.cond: return _condicion_abajo(p)
    if p.op != "filtro": return p
    d, cs = p.h[0], partes(p.cond)
    if azarosa(p.cond) and d.op != "proy" or d.op == "proy" and any(map(azarosa, d.lista)): return p
    if d.op == "filtro":
        suyas = partes(d.cond)
        resto = [c for c in cs if c not in suyas]
        return d.con(cond=E("bin", (d.cond, y(resto)), SI_NO, "AND")) if resto else d
    if d.op == "proy": return d.con([P("filtro", d.h, cond=sustituye(p.cond, _alias(d.lista)))])
    if d.op == "agr" and d.claves:
        m = _alias(d.lista)
        def va(c): return all(not any(x.op == "agr" for x in m[k.v[1]].arbol()) if k.v[1] in m else True for k in c.cols())
        si = [c for c in cs if va(c)]
        if si: return _filtra([c for c in cs if c not in si], d.con([_filtra([sustituye(c, m) for c in si], d.h[0])]))
    if d.op == "vent":
        si = [c for c in cs if d.partes and _de(c, [x for x in d.partes if x.op == "col"])]
        if si: return _filtra([c for c in cs if c not in si], d.con([_filtra(si, d.h[0])]))
    if d.op == "union": return d.con([P("filtro", [h], cond=sustituye(p.cond, {a.v[1]: b for a, b in zip(d.sale, h.sale)})) for h in d.h])
    if d.op == "eval":
        if any(map(azarosa, d.lista)): return p
        si = [c for c in cs if _de(c, d.h[0].sale)]
        return _filtra([c for c in cs if c not in si], d.con([_filtra(si, d.h[0])])) if si else p
    if d.op in ("sort", "rep", "repe"): return d.con([p.con(d.h)])
    if d.op == "join":
        a, b = d.h
        ia, ib = [c for c in cs if _de(c, a.sale)], [c for c in cs if _de(c, b.sale)]
        ib = [c for c in ib if c not in ia]
        resto = [c for c in cs if c not in ia and c not in ib]
        if d.tipo in ("left", "right", "full"):
            mata_b, mata_a = any(_de(x, b.sale) for c in cs for x in exige(c)), any(_de(x, a.sale) for c in cs for x in exige(c))
            t = {"left": "inner" if mata_b else "left", "right": "inner" if mata_a else "right", "full": "inner" if mata_a and mata_b else "left" if mata_a else "right" if mata_b else "full"}[d.tipo]
            if t != d.tipo: return p.con([d.con(tipo=t)])
        if d.tipo in ("inner", "cross"): return d.con([_filtra(ia, a), _filtra(ib, b)], cond=y(resto + ([d.cond] if d.cond else [])) if resto or d.cond else None)
        if d.tipo in ("left", "semi", "anti") and ia: return _filtra([c for c in cs if c not in ia], d.con([_filtra(ia, a), b]))
        if d.tipo == "right" and ib: return _filtra([c for c in cs if c not in ib], d.con([a, _filtra(ib, b)]))
    return p


def _condicion_abajo(p):
    a, b = p.h
    cs = partes(p.cond)
    ia = [c for c in cs if c.cols() and _de(c, a.sale)] if p.tipo in ("inner", "cross", "semi", "right") else []
    ib = [c for c in cs if c.cols() and _de(c, b.sale)] if p.tipo in ("inner", "cross", "semi", "left", "anti") else []
    resto = [c for c in cs if c not in ia and c not in ib]
    suyas = {"left": a, "anti": a, "right": b}.get(p.tipo)          # lo que no puede bajar porque es del lado que se conserva entero va delante
    if suyas is not None: resto = [c for c in resto if _de(c, suyas.sale)] + [c for c in resto if not _de(c, suyas.sale)]
    if not ia and not ib: return p if resto == cs else p.con(cond=y(resto))
    return p.con([_filtra(ia, a), _filtra(ib, b)], cond=y(resto) if resto else None)


def _sin_orden(p, todo=True):
    """Quita los sort que se quedan sin efecto porque lo de encima vuelve a mover o a ordenar las filas."""
    if p.op == "sort" and (todo or not p.todo): return _sin_orden(p.h[0], todo)
    if p.op in ("proy", "filtro"):
        h = _sin_orden(p.h[0], todo)
        return p if h is p.h[0] else p.con([h])
    return p


def _da_igual(a):
    """¿Da lo mismo en que orden lleguen las filas a esta cuenta?"""
    nom, t = a.v[0], a.h[0].t
    return nom in ("min", "max", "count") or nom in ("sum", "avg", "stddev", "variance") and not isinstance(t, (DoubleType, FloatType))


def _misma(c, llenas): return c.op == "bin" and c.v in ("=", "<=", ">=") and c.h[0] == c.h[1] and c.h[0] in llenas          # n = n, si n no es nula, siempre se cumple


def simplifica(p):
    """Una pasada de reglas pequeñas, de abajo arriba."""
    def una(p):
        p = con_exprs(p, pliega) if p.op in ("proy", "filtro", "agr", "sort", "join", "vent", "repe") else p
        op, d = p.op, p.h[0] if p.h else None
        if op == "filtro":
            if any(_es_nulo(c) is not c for c in partes(p.cond)): p = p.con(cond=y(map(_es_nulo, partes(p.cond))))
            llenas = {c.h[0] for c in partes(p.cond) if c.op == "fn" and c.v == "isnotnull"}
            if any(_misma(c, llenas) for c in partes(p.cond)): p = p.con(cond=y([c for c in partes(p.cond) if not _misma(c, llenas)]))
            if _es(p.cond, True): return d
            if p.cond.op == "lit": return P("vacia", cols=p.sale)
        if d is not None and d.op == "vacia":
            if op in ("proy", "sort", "gl", "ll", "vent", "rep", "repe", "filtro", "muestra") or op == "agr" and p.claves: return P("vacia", cols=p.sale)
        if op == "join":
            va, vb = (h.op == "vacia" for h in p.h)
            if p.cond and p.cond.op == "lit" and p.cond.v is True: p = p.con(cond=None)
            if p.tipo in ("inner", "cross") and (va or vb) or p.tipo == "semi" and (va or vb) or p.tipo in ("left", "anti") and va or p.tipo == "right" and vb: return P("vacia", cols=p.sale)
            if p.tipo == "anti" and vb: return p.h[0]
            if va or vb: raise Raro("join con una tabla vacia")
            h = [_sin_orden(x) for x in p.h]
            if any(a is not b for a, b in zip(h, p.h)): return p.con(h)
        if op == "union":
            if any(h.op == "vacia" for h in p.h): raise Raro("union con una tabla vacia")
            if any(h.op == "union" for h in p.h): return p.con([x for h in p.h for x in (h.h if h.op == "union" else [h])])
        if op == "proy":
            if d.op == "proy" and _se_juntan(p.lista, d.lista): return una(P("proy", d.h, lista=_funde(p.lista, d.lista)))
            if d.op == "agr" and _se_juntan(p.lista, d.lista): return una(d.con(lista=_funde(p.lista, d.lista)))
            if [e.v[1] if e.op == "col" else e for e in p.lista] == [c.v[1] for c in d.sale]: return d
        if op == "agr" and d.op == "agr" and d.claves and not any(a.op == "agr" for q in (p, d) for e in q.lista for a in e.arbol()) and all(suelta(e).op == "col" for e in d.lista):
            m = _alias(d.lista)          # quitar los repetidos dos veces es quitarlos una
            return p.con(d.h, claves=[sustituye(k, m) for k in p.claves], lista=_funde(p.lista, d.lista))
        if op == "agr" and all(_da_igual(a) for e in p.lista for a in e.arbol() if a.op == "agr"):
            h = _sin_orden(d)
            if h is not d: return p.con([h])
        if op in ("sort", "rep", "repe"):
            h = _sin_orden(d, getattr(p, "todo", True))
            if h is not d: return p.con([h])
        if op in ("rep", "repe") and d.op in ("rep", "repe"):
            if getattr(p, "mezcla", True): return p.con(d.h)
            return d if d.n and p.n >= d.n else p if getattr(d, "mezcla", True) else p.con(d.h)
        if op == "gl" and d.op == "ll" and d.h[0].op == "gl":
            n = min(p.n, d.h[0].n)
            return p.con([d.con(d.h[0].h[0].h, n=n)], n=n)
        if op == "ll":          # si solo hacen falta 3 filas, que cada tabla lea 3 como mucho
            def topada(h): return h if h.op in ("gl", "ll") or h.op == "rango" and len(range(h.a, h.b, h.paso)) <= p.n else P("ll", [h], n=p.n)
            def con_tope(j): lados = (0,) if j.tipo == "left" else (1,) if j.tipo == "right" else (0, 1) if j.tipo in ("inner", "cross") and not j.cond else (); return j.con([topada(h) if i in lados else h for i, h in enumerate(j.h)])
            if d.op == "union": return p.con([d.con(map(topada, d.h))])
            if d.op == "join": return p.con([con_tope(d)])
            if d.op == "proy" and d.h[0].op == "join": return p.con([d.con([con_tope(d.h[0])])])
        return p
    return cambia_plan(p, una)


# ---------------------------------------------------------------- Columnas: solo las que hacen falta
def _ids(es): return {c.v[1] for e in es for c in e.cols()}


def ajusta(p, pide):
    """El plan con las columnas de `pide` y ninguna mas."""
    if p.op == "proy": return poda(p.con(lista=[e for e in p.lista if e.v[1] in pide]))
    if p.op == "agr":
        return poda(p.con(lista=[e for e in p.lista if e.v[1] in pide]))
    if p.op == "union":
        k = [i for i, c in enumerate(p.sale) if c.v[1] in pide]
        return p.con([ajusta(h, {h.sale[i].v[1] for i in k}) for h in p.h])
    usa = _ids(p.exprs())
    if p.op in ("ll", "gl") or p.op in ("sort", "repe", "rep") and usa <= pide:
        return p.con([ajusta(p.h[0], pide)])
    q = poda(p, pide)
    if {c.v[1] for c in q.sale} <= pide: return q
    return P("proy", [q], lista=[c for c in q.sale if c.v[1] in pide])


def poda(p, pide=None):
    """Lo mismo, sin poner un select encima: puede que salgan columnas de mas."""
    pide = {c.v[1] for c in p.sale} if pide is None else pide
    usa = _ids(p.exprs())
    if not p.h: return p
    if p.op == "proy":
        if p.h[0].op in ("proy", "ll", "gl", "sort", "rep", "repe", "union", "agr") and not (p.h[0].op in ("sort", "rep", "repe") and not _ids(p.h[0].exprs()) <= usa): return p.con([ajusta(p.h[0], usa)])
        return p.con([poda(p.h[0], usa)])
    if p.op == "filtro":
        return p.con([(ajusta if p.h[0].op in ("agr", "union", "proy") else poda)(p.h[0], pide | usa)])
    if p.op == "agr": return p.con([ajusta(p.h[0], usa)])
    if p.op == "join":
        todo, der = pide | usa, usa if p.tipo in ("semi", "anti") else pide | usa
        return p.con([ajusta(p.h[0], todo & {c.v[1] for c in p.h[0].sale}), ajusta(p.h[1], der & {c.v[1] for c in p.h[1].sale})])
    if p.op == "vent":
        l = [e for e in p.lista if e.v[1] in pide]
        if not l: return ajusta(p.h[0], pide)
        q = p.con(lista=l)
        return q.con([ajusta(p.h[0], (pide | _ids(q.exprs())) & {c.v[1] for c in p.h[0].sale})])
    if p.op == "union" or p.op in PROPIAS: return p.con([poda(h) for h in p.h])
    if p.op == "eval": return p.con([ajusta(p.h[0], (pide | usa) & {c.v[1] for c in p.h[0].sale})])
    return p.con([ajusta(p.h[0], pide | usa)])


# ---------------------------------------------------------------- Reglas del principio y del final
def _guardada(p): return next((g for d in p.dfs if (g := M.busca(d))), None)


def prepara(p):
    """Quita lo que solo servia para entender la consulta: alias, vistas y pistas. Y lo que ya esta en memoria se lee de alli."""
    if d := _guardada(p): return en_memoria(p, d)
    if p.op in ("alias", "vista", "pista", "cte"): return prepara(p.h[0])
    if p.op == "join":
        def pista(q):
            if _guardada(q): return None
            if q.op == "pista": return q.que
            return pista(q.h[0]) if len(q.h) == 1 else None
        p = p.con(pistas=tuple(map(pista, p.h)))
    if p.h:
        p, m = p.con([prepara(h) for h in p.h]), {}
        for h in p.h: m.update(getattr(h, "cambian", {}))
        if m: p = con_exprs(p, lambda e: sustituye(e, m)).con(cambian=m)
    if p.op == "dist": return P("agr", p.h, claves=p.sale, lista=p.sale)
    if p.op == "dedup":
        suyas = _ids(p.claves)
        if len(suyas) == len(p.sale): return P("agr", p.h, claves=p.claves, lista=p.sale)
        def primera(c): return c if c.v[1] in suyas else alias(E("agr", (c,), c.t, ("first", False, "", ", false"), True), c.v[0], X.Id())
        l = [primera(c) for c in p.sale]          # las columnas que no son clave estrenan numero, y todo lo de encima pasa a usarlo
        return P("agr", p.h, claves=p.claves, lista=l, cambian={**getattr(p, "cambian", {}), **{c.v[1]: salida(e) for c, e in zip(p.sale, l) if e.op == "alias"}})
    return p


def en_memoria(p, g):
    """La tabla esta en cache: se lee de alli, sin mas optimizar. Debajo se dibuja el plan con el que se guardo."""
    from pyspark.sql._fisico import fisico, lineas
    def sin_cache(f, p=p):
        with M.como_al_guardar(g): return f(optimiza(p))
    return P("mem", cols=p.sale, nivel=g.nivel, nombre=g.nombre, dentro=lambda: sin_cache(lambda q: lineas(fisico(q, g.df.sparkSession)), p if g.nombre else logico(g.df)), tam=lambda: sin_cache(tamano))


def _agrupa_por_cuentas(p):
    """groupBy(upper(pais)): la cuenta se hace antes, una vez por fila, y se agrupa por su resultado."""
    if p.op != "agr" or all(k.op in ("col", "lit") for k in p.claves): return p
    m, extra, claves = {}, [], []
    for k in p.claves:
        if k.op in ("col", "lit"): claves.append(k); continue
        a = alias(k, "_groupingexpression", X.Id())
        m[k] = salida(a); extra.append(a); claves.append(salida(a))
    lista = []
    for e in p.lista:
        if e.op == "alias" and e.h[0] in m: lista.append(alias(m[e.h[0]], *e.v)); continue
        lista.append(e.cambia(lambda x: m.get(x, x)))
    usa = _ids([k for k in p.claves if k.op == "col"]) | _ids(lista)
    d = p.h[0]
    abajo = [c for c in d.sale if c.v[1] in usa]
    q = P("proy", [d], lista=abajo + extra)
    if d.op == "proy" and _se_juntan(q.lista, d.lista): q = P("proy", d.h, lista=_funde(q.lista, d.lista))
    return P("agr", [q], claves=claves, lista=lista)


def _decimales(p):
    """Sumar decimales pequeños: se suman como enteros (los centimos) y al final se vuelve a poner la coma."""
    if p.op not in ("agr", "vent"): return p
    def uno(e):
        if e.op != "agr" or not isinstance(e.h[0].t, DecimalType) or e.v[0] not in ("sum", "avg"): return e
        t, x = e.h[0].t, E("fn", e.h, LongType(), "UnscaledValue", e.h[0].n)
        if e.v[0] == "sum" and t.precision + 10 <= 18: return E("fn", (E("agr", (x,), LongType(), e.v, True),), DecimalType(t.precision + 10, t.scale), "MakeDecimal", True)
        if e.v[0] == "avg" and t.precision + 4 <= 15:
            return E("cast", (E("bin", (E("agr", (x,), DoubleType(), e.v, True), lit(10.0 ** t.scale, DoubleType())), DoubleType(), "/", True),), DecimalType(t.precision + 4, t.scale + 4), None, True)
        return e
    return p.con(lista=[e.cambia(uno) for e in p.lista])


def _tope(p):
    """Un filtro sobre row_number() <= 3: cada particion puede quedarse antes solo con sus primeras."""
    if p.op != "filtro" or p.h[0].op != "vent": return p
    v = p.h[0]
    if not all(e.h[0].v[1].endswith("unboundedpreceding$(), currentrow$())") for e in v.lista): return p
    mejor = None
    for c in partes(p.cond):
        if c.op != "bin" or c.v not in ("=", "<", "<=") or c.h[0].op != "col" or c.h[1].op != "lit": continue
        e = next((e for e in v.lista if e.v[1] is c.h[0].v[1]), None)
        if e is None or e.h[0].h[0].op != "fn" or e.h[0].h[0].v not in ("row_number", "rank", "dense_rank"): continue
        n = c.h[1].v - (c.v == "<")
        if mejor is None or n < mejor[0]: mejor = (n, e.h[0].h[0])
    if mejor is None: return p
    if not v.partes: raise Raro("los primeros de una ventana sin particiones")
    return p.con([v.con([P("tope", v.h, partes=v.partes, ords=v.ords, fun=escribe(mejor[1]), n=mejor[0])])])


def _en_consulta(p):
    """cuenta IN (SELECT ...): un semi join con el resultado de la consulta."""
    if p.op != "filtro" or not any(c.op == "consulta" for c in p.cond.arbol()): return p
    d, resto = p.h[0], []
    if any(c.op == "no" and c.h[0].op == "consulta" for c in partes(p.cond)): return _no_en_consulta(p)
    for c in partes(p.cond):
        if c.op != "consulta":
            if any(x.op == "consulta" for x in c.arbol()): raise Raro("una subconsulta dentro de otra condicion")
            resto.append(c); continue
        q = _fases(c.v[0], False)
        d = P("join", [d, q], tipo="semi", cond=E("bin", (c.h[0], q.sale[0]), SI_NO, "=", True), pistas=(None, None))
    if resto: d = d.con([_filtra(resto, d.h[0]), d.h[1]]) if d.h[0].op != "join" else P("filtro", [d], cond=y(resto))
    return d


def _no_en_consulta(p):
    """cuenta NOT IN (SELECT ...): si la consulta devuelve un nulo, no pasa ninguna fila. De ahi el isnull."""
    if len(partes(p.cond)) > 1: raise Raro("NOT IN con mas condiciones")
    c = p.cond.h[0]
    q = _fases(c.v[0], False)
    e = E("bin", (c.h[0], q.sale[0]), SI_NO, "=", True)
    if not (c.h[0].n or q.sale[0].n): return P("join", [p.h[0], q], tipo="anti", cond=e, pistas=(None, None))
    return P("join", [p.h[0], q], tipo="anti", cond=E("bin", (e, E("fn", (e,), SI_NO, "isnull", False)), SI_NO, "OR"), pistas=(None, None))


def _hasta_el_final(p, reglas):
    for _ in range(100):
        antes = forma(p)
        for r in reglas: p = r(p)
        if forma(p) == antes: return p
    return p


def forma(p): return (p.op, p.rotulo() if p.op != "mem" else id(p), *map(forma, p.h))


def optimiza(p):
    o = _fases(p)
    if _coste.activo() and str(X._sesion().conf.get("spark.sql.cbo.joinReorder.enabled", False)).lower() == "true" and sum(n.op == "join" for n in [o, *o.rama()]) > 1: raise Raro("cambiar el orden de los join")
    from pyspark.sql import _poda
    return _poda.pon(o, X._sesion().conf)


def _fases(p, fin=True):
    con_consulta = any(e.op == "consulta" for q in [p, *p.rama()] for x in q.exprs() for e in x.arbol())
    reglas = [empuja, simplifica]
    p = _hasta_el_final(prepara(p), reglas)
    p = _hasta_el_final(deduce(p), reglas)
    p = _hasta_el_final(poda(p), [simplifica])
    if con_consulta: p = _hasta_el_final(poda(cambia_plan(p, _en_consulta)), [simplifica])
    p = cambia_plan(p, _agrupa_por_cuentas)
    p = cambia_plan(cambia_plan(p, _decimales), _tope)
    if not any(propias(e) for q in [p, *p.rama()] if q.op not in PROPIAS for e in q.exprs()): return p
    p = cambia_plan(poda(cambia_plan(cambia_plan(p, _tras_agrupar), _saca_propias)), _tope_abajo)
    return _hasta_el_final(_hasta_el_final(p, [empuja]), [simplifica])


def _tope_abajo(p):
    """Si solo hacen falta 3 filas, la funcion solo recibe 3 de cada particion."""
    if p.op != "ll": return p
    d = p.h[0]
    def baja(u): return u if u.h[0].op in ("ll", "gl") and u.h[0].n <= p.n else u.con([P("ll", u.h, n=p.n)])
    if d.op == "eval": return p.con([baja(d)])
    if d.op == "proy" and d.h[0].op == "eval": return p.con([d.con([baja(d.h[0])])])
    return p


def _escalar(e): return e.op == "udf" and e.v[1] != 202


def _tras_agrupar(p):
    """Una funcion propia con el resultado de un groupBy se llama despues, con lo ya agrupado."""
    if p.op != "agr": return p
    def suya(e): return e.op == "agr" or e in p.claves
    def toca(e): return any(_escalar(x) and (not x.cols() or any(map(suya, x.arbol()))) for x in e.arbol())
    if not any(map(toca, p.lista)): return p
    abajo, arriba = [], []
    def baja(e):
        if not suya(e): return e.con(baja(h) for h in e.h)
        abajo.append(e if e.op == "col" else alias(e, "agg", X.Id()))
        return salida(abajo[-1])
    for e in p.lista:
        if toca(e): arriba.append(baja(e))
        else: abajo.append(e); arriba.append(salida(e))
    return P("proy", [p.con(lista=abajo)], lista=arriba)


def _directas(es):
    """Las funciones propias que se pueden llamar ya: sus argumentos no llevan otra, salvo que sea del mismo tipo y vayan encadenadas."""
    tipo = []
    def va(u): return u.h[0].v[1] == u.v[1] and va(u.h[0]) if len(u.h) == 1 and _escalar(u.h[0]) else not any(_escalar(x) for h in u.h for x in h.arbol())
    def busca(e):
        if _escalar(e) and va(e) and (not tipo or e.v[1] == tipo[0] != 204): tipo.append(e.v[1]); return [e]
        return [x for h in e.h for x in busca(h)]
    return list(dict.fromkeys(x for e in es for x in busca(e)))


def _saca_propias(p):
    """Python trabaja aparte: cada funcion propia sale de su expresion y se calcula antes, en una pieza suya."""
    if p.op in PROPIAS or p.op == "eval": return p
    us = _directas(p.exprs())
    if not us: return p
    m, hs = {}, []
    for h in p.h:
        suyas = [u for u in us if _de(u, h.sale) and u not in m]
        if not suyas: hs.append(h); continue
        nuevas = [col(f"pythonUDF{k}", X.Id(), u.t) for k, u in enumerate(suyas)]
        m.update(zip(suyas, nuevas))
        t = suyas[0].v[1]
        hs.append(P("eval", [h], lista=suyas, nuevas=nuevas, tipo=t, pieza="BatchEvalPython" if t == 100 else "ArrowEvalPython"))
    if len(m) < len(us): raise Raro("una función propia con columnas de las dos tablas")
    def pon(e): return m[e] if e.op == "udf" and e in m else e.con(pon(h) for h in e.h)
    q = _saca_propias(con_exprs(p, pon).con(hs))
    return q if [c.v[1] for c in q.sale] == [c.v[1] for c in p.sale] else P("proy", [q], lista=p.sale)


# ---------------------------------------------------------------- Cuanto ocupara el resultado
_ANCHO = {IntegerType: 4, LongType: 8, DoubleType: 8, FloatType: 4, StringType: 20, DateType: 4, BooleanType: 1, ShortType: 2, ByteType: 1, TimestampType: 8, TimestampNTZType: 8}


def ancho(cs):
    def uno(t):
        if isinstance(t, DecimalType): return 8 if t.precision <= 18 else 16
        if type(t) not in _ANCHO: raise Raro("ancho")
        return _ANCHO[type(t)]
    return 8 + sum(uno(c.t) for c in cs)


def estima(p):
    """(bytes, filas, datos de las columnas): lo que calcula Spark sin mirar los datos. Las filas, solo si se saben; si no, None."""
    if "_est" not in p.__dict__:
        r = _coste.estima(p, [estima(h) for h in p.h]) if _coste.activo() else None
        if r is None: r = _estima(p); r = (*r, estima(p.h[0])[2] if p.op in ("sort", "rep", "repe") else {}) if len(r) == 2 else r
        p._est = r
    return p._est


def tamano(p): return estima(p)[0]


def _estima(p):
    op = p.op
    if op in ("rel", "mem"): return (p.tam() if callable(p.tam) else p.tam), None
    if op == "rdd": return 2**63 - 1, None
    if op == "rango": n = len(range(p.a, p.b, p.paso)); return max(1, 8 * n), n
    if op == "vacia": return 1, 0
    if op == "una": return 1, 1
    a = estima(p.h[0])
    def unaria(): return max(1, a[0] * ancho(p.sale) // ancho(p.h[0].sale))
    if op == "proy": return unaria(), a[1]
    if op == "agr": return (ancho(p.sale), 1) if not p.claves else (unaria(), None)
    if op == "filtro": return unaria(), None
    if op == "gl": n = p.n if a[1] is None else min(p.n, a[1]); return max(1, n * ancho(p.sale)), n
    if op == "ll": return a[:2]
    if op == "union":
        es = list(map(estima, p.h))
        return sum(e[0] for e in es), sum(e[1] for e in es) if all(e[1] is not None for e in es) else None
    if op == "join": return (a[0] if p.tipo in ("semi", "anti") else a[0] * tamano(p.h[1])), None
    if op == "vent": return unaria(), a[1]
    if op == "mapco": return a[0] * tamano(p.h[1]), None
    if op == "eval" or op in PROPIAS: return a[0], None
    return a


def bytes_de(n):
    """2415 -> 2.4 KiB"""
    if n >= 2**11 * 2**60:
        d = f"{Decimal(n):.2E}"
        m = re.fullmatch(r"(.*?)E\+?(-?\d+)", d)
        return f"{m[1]}E+{m[2]} B"
    for k, u in ((60, "EiB"), (50, "PiB"), (40, "TiB"), (30, "GiB"), (20, "MiB"), (10, "KiB")):
        if n >= 2 << k: return f"{n / 2**k:.1f} {u}"
    return f"{float(n):.1f} B"


def estadisticas(p):
    b, f, _ = estima(p)
    return f"Statistics(sizeInBytes={bytes_de(b)}" + (f", rowCount={f if f < 1000 else f'{Decimal(f):.2E}'}" if f is not None else "") + ")"
