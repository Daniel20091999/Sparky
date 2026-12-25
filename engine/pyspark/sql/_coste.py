"""El optimizador por coste (spark.sql.cbo.enabled): cuantas filas saldran de cada operacion, segun lo que apunto ANALYZE TABLE.

Son las mismas cuentas que hace Spark: supone que los valores estan repartidos por igual y que una columna no tiene que ver con otra.
"""
import math
from decimal import Decimal

from pyspark.sql import _expr as X
from pyspark.sql._arbol import Raro, partes, suelta
from pyspark.sql.types import DateType, DecimalType, NumericType, StringType, TimestampType


def activo(): return str(X._sesion().conf.get("spark.sql.cbo.enabled", False)).lower() == "true"


class Dato:
    """Lo que se sabe de una columna: el menor y el mayor, cuantos nulos, cuantos valores distintos y cuanto ocupa de media."""
    def __init__(self, menor, mayor, nulos, distintos, media, tope): self.menor, self.mayor, self.nulos, self.distintos, self.media, self.tope = menor, mayor, nulos, distintos, media, tope
    def con(self, **d):
        r = Dato(*(self.__dict__[k] for k in ("menor", "mayor", "nulos", "distintos", "media", "tope")))
        r.__dict__.update(d)
        return r


def mira(valores, t):
    """Los datos de una columna, contando sus valores como ANALYZE TABLE ... FOR COLUMNS."""
    from pyspark.sql import _resumen
    from pyspark.sql.types import BooleanType, ByteType, IntegerType, ShortType
    llenos = [v for v in valores if v is not None]
    if not llenos or not isinstance(t, (NumericType, StringType, DateType, TimestampType, BooleanType)): return None
    n = min(_resumen.aproximado(llenos, .05, isinstance(t, (ByteType, ShortType, IntegerType, DateType, BooleanType))), len(llenos))          # se cuentan por encima: puede fallar en un 5 %
    if isinstance(t, StringType): largos = list(map(len, llenos)); return Dato(None, None, len(valores) - len(llenos), n, -(-sum(largos) // len(largos)), max(largos))
    from pyspark.sql._optimiza import ancho
    w = ancho1(t)
    return Dato(min(llenos), max(llenos), len(valores) - len(llenos), n, w, w)


def ancho1(t):
    from pyspark.sql._optimiza import _ANCHO
    if isinstance(t, DecimalType): return 8 if t.precision <= 18 else 16
    if type(t) not in _ANCHO: raise Raro("ancho")
    return _ANCHO[type(t)]


def bytes_filas(filas, cs, datos):
    """Ocho bytes por fila y lo que ocupe cada columna; un texto lleva doce mas."""
    def uno(c):
        d = datos.get(c.v[1])
        return ancho1(c.t) if d is None else d.media + 12 if isinstance(c.t, StringType) else d.media
    return max(1, filas * (8 + sum(map(uno, cs))))


def _num(v): return float((v - type(v)(1970, 1, 1)).days) if hasattr(v, "toordinal") and not hasattr(v, "hour") else v.timestamp() if hasattr(v, "timestamp") else float(v)
def _baja(antes, despues, distintos): return math.ceil(Decimal(distintos) * despues / antes) if despues < antes else distintos


# ---------------------------------------------------------------- Filtros
class _Criba:
    def __init__(self, filas, datos): self.filas, self.datos = filas, dict(datos)

    def parte(self, e, apunta=True):
        """Que parte de las filas pasa: entre 0 y 1. None es que no se sabe, y entonces se cuentan todas."""
        def sabe(p): return 1.0 if p is None else p
        if e.op == "bin" and e.v == "AND": a = sabe(self.parte(e.h[0], apunta)); return a * sabe(self.parte(e.h[1], apunta))
        if e.op == "bin" and e.v == "OR":
            a, b = (sabe(self.parte(h, False)) for h in e.h)
            return a + b - a * b
        if e.op == "no": p = self.parte(e.h[0], False); return None if p is None else 1.0 - p
        if e.op == "fn" and e.v in ("isnull", "isnotnull") and e.h[0].op == "col": return self.nulos(e.h[0], e.v == "isnull", apunta)
        if e.op == "bin" and e.h[0].op == "col" and e.h[1].op == "lit": return self.compara(e.v, e.h[0], e.h[1].v, apunta)
        if e.op == "bin" and e.h[1].op == "col" and e.h[0].op == "lit": return self.compara({">": "<", "<": ">", ">=": "<=", "<=": ">="}.get(e.v, e.v), e.h[1], e.h[0].v, apunta)
        if e.op == "bin" and e.h[0].op == e.h[1].op == "col": raise Raro("comparar dos columnas con el optimizador por coste")
        if e.op == "en" and e.h[0].op == "col" and all(h.op == "lit" for h in e.h[1:]): return self.lista(e.h[0], [h.v for h in e.h[1:]], apunta)
        if e.op == "enset" or e.op == "col": raise Raro("ese filtro con el optimizador por coste")
        return None

    def nulos(self, c, si, apunta):
        d = self.datos.get(c.v[1])
        if d is None: return None
        p = float(Decimal(d.nulos) / self.filas) if self.filas else 0.0
        if apunta: self.datos[c.v[1]] = d.con(distintos=0, menor=None, mayor=None) if si else d.con(nulos=0)
        return p if si else 1.0 - p

    def compara(self, op, c, v, apunta):
        d = self.datos.get(c.v[1])
        if d is None or v is None: return None
        texto = isinstance(c.t, StringType)
        if op in ("=", "<=>"):
            if not texto and (d.menor is None or not _num(d.menor) <= _num(v) <= _num(d.mayor)): return 0.0
            if apunta: self.datos[c.v[1]] = d.con(distintos=1, menor=None if texto else v, mayor=None if texto else v, nulos=0)
            return 1.0 / d.distintos if d.distintos else 0.0
        if texto or d.menor is None: return None
        a, b, x, n = _num(d.menor), _num(d.mayor), _num(v), float(d.distintos)
        nada, todo = {"<": (x <= a, x > b), "<=": (x < a, x >= b), ">": (x >= b, x < a), ">=": (x > b, x <= a)}[op]
        if nada: return 0.0
        if todo: return 1.0
        p = {"<": lambda: 1.0 - 1.0 / n if x == b else (x - a) / (b - a), "<=": lambda: 1.0 / n if x == a else (x - a) / (b - a),
             ">": lambda: 1.0 - 1.0 / n if x == a else (b - x) / (b - a), ">=": lambda: 1.0 / n if x == b else (b - x) / (b - a)}[op]()
        if apunta: self.datos[c.v[1]] = d.con(distintos=math.ceil(n * p), nulos=0, **{"menor" if op[0] == ">" else "mayor": v})
        return p

    def lista(self, c, vs, apunta):
        d = self.datos.get(c.v[1])
        if d is None: return None
        if isinstance(c.t, StringType): n, nuevos = min(d.distintos, len(set(vs))), {}
        else:
            vs = [v for v in set(vs) if d.menor is not None and _num(d.menor) <= _num(v) <= _num(d.mayor)]
            if not vs: return 0.0
            n, nuevos = min(d.distintos, len(vs)), dict(menor=min(vs), mayor=max(vs))
        if apunta: self.datos[c.v[1]] = d.con(distintos=n, nulos=0, **nuevos)
        return min(n / d.distintos, 1.0) if d.distintos else 0.0


def filtro(p, a):
    _, filas, datos = a
    c = _Criba(filas, datos)
    parte = c.parte(p.cond)
    n = math.ceil(Decimal(filas) * Decimal(repr(1.0 if parte is None else parte)))
    nuevos = {i: d.con(distintos=_baja(filas, n, datos[i].distintos)) if d.distintos > 1 else d for i, d in c.datos.items()}
    return bytes_filas(n, p.sale, nuevos), n, nuevos


# ---------------------------------------------------------------- Join
def cruza(p, a, b):
    (_, fa, da), (_, fb, db) = a, b
    if p.tipo in ("semi", "anti"): return bytes_filas(fa, p.sale, da), fa, da
    ia, juntos, claves, n = {c.v[1] for c in p.h[0].sale}, {**da, **db}, {}, None
    ib = {c.v[1] for c in p.h[1].sale}
    for c in partes(p.cond) if p.cond else []:
        if c.op != "bin" or c.v != "=" or any(h.op != "col" for h in c.h): continue
        x, z = c.h if c.h[0].v[1] in ia else c.h[::-1]
        if x.v[1] not in ia or z.v[1] not in ib or x.v[1] not in da or z.v[1] not in db: continue
        u, v = da[x.v[1]], db[z.v[1]]
        texto = isinstance(x.t, StringType)
        if not texto and (u.menor is None or v.menor is None or _num(u.mayor) < _num(v.menor) or _num(v.mayor) < _num(u.menor)): n = 0; continue
        este = math.ceil(Decimal(fa * fb) / max(u.distintos, v.distintos))
        d = Dato(None if texto else max(u.menor, v.menor), None if texto else min(u.mayor, v.mayor), 0, min(u.distintos, v.distintos), (u.media + v.media) // 2, min(u.tope, v.tope))
        claves[x.v[1]] = claves[z.v[1]] = d
        n = este if n is None else min(n, este)
    n = fa * fb if n is None else n
    sal = {"left": max(fa, n), "right": max(fb, n), "full": max(fa, n) + max(fb, n) - n}.get(p.tipo, n)
    if n == 0 and sal: raise Raro("un join sin coincidencias con el optimizador por coste")
    if n == fa * fb: datos = juntos
    else:
        fijo = {"left": da, "right": db, "full": juntos}.get(p.tipo, {})
        datos = {i: d if i in fijo else claves[i] if i in claves else d.con(distintos=_baja(fa if i in ia else fb, sal, d.distintos)) for i, d in juntos.items()}
    return bytes_filas(sal, p.sale, datos), sal, datos


def agrupa(p, a):
    _, filas, datos = a
    if any(k.op != "col" or k.v[1] not in datos for k in p.claves): return None
    n = 1
    for k in p.claves: d = datos[k.v[1]]; n *= d.distintos + (d.nulos > 0)
    n = min(n, filas) if p.claves else 1
    sal = _pasan(p.lista, datos)
    return bytes_filas(n, p.sale, sal), n, sal


def _pasan(es, datos): return {e.v[1]: datos[suelta(e).v[1]] for e in es if suelta(e).op == "col" and suelta(e).v[1] in datos}


def estima(p, hijos):
    """(bytes, filas, datos de cada columna), o None si no hay con que calcularlo."""
    if p.op == "rel":
        t = getattr(p.fuente, "_ficha", None)
        if t is None or t.filas is None: return None
        datos = {c.v[1]: t.datos[c.v[0].lower()] for c in p.cols if c.v[0].lower() in t.datos}
        return bytes_filas(t.filas, p.cols, datos), t.filas, datos
    if not hijos or any(h[1] is None for h in hijos): return None
    a = hijos[0]
    if p.op == "filtro": return filtro(p, a)
    if p.op == "proy": sal = _pasan(p.lista, a[2]); return bytes_filas(a[1], p.sale, sal), a[1], sal
    if p.op == "agr": return agrupa(p, a)
    if p.op == "join": return cruza(p, *hijos)
    return None
