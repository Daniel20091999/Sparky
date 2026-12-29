"""Leer menos: que filtros bajan hasta los ficheros, como se escriben en el plan y en que cubo cae cada fila.

Los filtros viajan ya ligados. Cada tabla sabe pasar a la de abajo los que le llegan (`_baja`); la que no sabe, los para.
"""
import copy
import datetime as dt
import re
import struct
from decimal import Decimal

from pyspark.sql import _expr as X, _fechas
from pyspark.sql.types import ArrayType, DateType, DecimalType, FloatType, IntegerType, LongType, MapType, NumericType, StringType, StructType

INT, LONG = IntegerType(), LongType()


def partes_y(e): return partes_y(e.hijos[0]) + partes_y(e.hijos[1]) if isinstance(e, X.Logica) and e.op == "AND" else [e]


def _simple(e): return not any(c.camino for c in e.cols()) and not any(type(x).__name__ == "Propia" for x in e.arbol()) and not e.azarosa() and not e.ventanas() and not e.agregada()


def desplazar(e, n):
    """La misma condicion para una tabla que empieza n columnas despues."""
    def mueve(c): c = copy.copy(c); c.i -= n; return c
    return e.cambiar(mueve)


def por_debajo(conds, lig):
    """Las condiciones sobre el resultado de un select, dichas con las columnas de debajo. Las que no se pueden, se quedan arriba."""
    def suelta(l): return suelta(l.hijos[0]) if isinstance(l, X.Alias) else l
    sal = []
    for e in conds:
        if not _simple(e): continue
        nuevas = [suelta(lig[c.i]) if c.i < len(lig) else None for c in e.cols()]
        if any(n is None or not _simple(n) or not isinstance(n, X.Col) and _opaca(n) for n in nuevas): continue
        sal.append(e.cambiar(lambda c: suelta(lig[c.i])))
    return sal


def _opaca(e):
    """¿Lleva algo que no sea una cuenta normal con columnas? (_metadata, input_file_name...)"""
    return any(type(x).__module__.endswith(("_ficheros", "_anidados")) or type(x).__name__ in ("Lateral", "Sorteo", "NumeroParte", "NumeroFila") for x in e.arbol())


def _exige(e):
    """Las columnas que no pueden ser nulas para que la condicion se cumpla."""
    if isinstance(e, X.Comp): return [] if e.op == "<=>" else _dentro(e)
    if isinstance(e, X.Fun):
        if e.nom == "not": return _exige(e.hijos[0]) if isinstance(e.hijos[0], X.Comp) else []
        if e.nom in ("isnotnull", "like", "startswith", "endswith", "contains", "rlike"): return _dentro(e)
    return []


def _dentro(e):
    if isinstance(e, X.Col): return [e]
    if isinstance(e, (X.Caso, X.Union)) or isinstance(e, X.Fun) and not e.propaga and e.nom not in ("cast", "isnotnull"): return []
    return [c for h in e.hijos for c in _dentro(h)]


def _con_no_nulos(conds):
    """Primero, que no sean nulas las columnas; despues, las condiciones, sin repetir."""
    cols, vistas = [], set()
    for e in conds:
        for c in _exige(e):
            if c.i not in vistas: vistas.add(c.i); cols.append(c)
    sal = {}
    for e in conds:
        if not (isinstance(e, X.Fun) and e.nom == "isnotnull" and isinstance(e.hijos[0], X.Col)): sal.setdefault(e.nombre(), e)
    return cols, list(sal.values())


def _literal(v, t):
    """El valor con el que se compara, del tipo de la columna; None si no se puede sin cambiarlo."""
    if v is None: return None
    try: r = X.convertir(v, t)
    except Exception: return None
    return None if isinstance(t, NumericType) and isinstance(v, (int, float, Decimal)) and r != v else r


def _col_y_dato(e):
    a, b = e.hijos
    op = getattr(e, "op", None)
    if isinstance(b, X.Col) and isinstance(a, X.Lit): a, b, op = b, a, {"<": ">", ">": "<", "<=": ">=", ">=": "<="}.get(op, op)
    if not isinstance(a, X.Col): return None
    while isinstance(b, X.Fun) and b.nom == "cast" and isinstance(b.hijos[0], X.Lit): b = X.Lit(_literal(b.hijos[0].v, b.t))
    return (a, b, op) if isinstance(b, X.Lit) else None


_NOMBRE = {"=": "EqualTo", "<=>": "EqualNullSafe", ">": "GreaterThan", ">=": "GreaterThanOrEqual", "<": "LessThan", "<=": "LessThanOrEqual"}


def _empujado(e):
    """El filtro tal como lo recibe el lector de ficheros, o None si no lo entiende."""
    if isinstance(e, X.Logica):
        a, b = map(_empujado, e.hijos)
        return a and b and f"{e.op.title()}({a},{b})"
    if isinstance(e, X.Comp):
        p = _col_y_dato(e)
        v = p and _literal(p[1].v, p[0].t)
        if v is None: return None
        return f"Not(EqualTo({p[0].nombre()},{X.texto(v)}))" if p[2] == "!=" else f"{_NOMBRE[p[2]]}({p[0].nombre()},{X.texto(v)})"
    if not isinstance(e, X.Fun) or not isinstance(e.hijos[0], X.Col) and e.nom != "not": return None
    n = e.hijos[0].nombre()
    if e.nom == "not": s = _empujado(e.hijos[0]); return s and f"Not({s})"
    if e.nom == "isnull": return f"IsNull({n})"
    if e.nom == "isnotnull": return f"IsNotNull({n})"
    if e.nom == "in" and all(isinstance(h, X.Lit) for h in e.hijos[1:]):
        vs = [_literal(h.v, e.hijos[0].t) for h in e.hijos[1:]]
        return None if None in vs else f"In({n}, [{','.join(map(X.texto, vs))}])"
    if e.nom in ("startswith", "endswith", "contains") and isinstance(e.hijos[1], X.Lit):
        return f"{ {'startswith': 'StringStartsWith', 'endswith': 'StringEndsWith', 'contains': 'StringContains'}[e.nom]}({n},{e.hijos[1].v})"
    if e.nom == "like" and isinstance(e.hijos[1], X.Lit) and (m := re.fullmatch(r"(%?)([^%_\\]+)(%?)", e.hijos[1].v)):
        return f"{ {('', '%'): 'StringStartsWith', ('%', ''): 'StringEndsWith', ('%', '%'): 'StringContains', ('', ''): 'EqualTo'}[m[1], m[3]]}({n},{m[2]})"
    return None


def _de_carpeta(e):
    """El filtro de una columna que sale del nombre de la carpeta, como se lee en PartitionFilters."""
    if isinstance(e, X.Col): return e.nombre()
    if isinstance(e, X.Lit): return X.texto(e.v)
    if isinstance(e, X.Logica): return f"({_de_carpeta(e.hijos[0])} {e.op} {_de_carpeta(e.hijos[1])})"
    if isinstance(e, X.Comp):
        p = _col_y_dato(e)
        a, b, op = (_de_carpeta(p[0]), X.texto(v if (v := _literal(p[1].v, p[0].t)) is not None else p[1].v), p[2]) if p else (*map(_de_carpeta, e.hijos), e.op)
        return f"NOT ({a} = {b})" if op == "!=" else f"({a} {op} {b})"
    if isinstance(e, X.Fun):
        h = [_de_carpeta(x) for x in e.hijos]
        if e.nom in ("cast", "to_date") and e.hijos[0].t == e.t: return h[0]
        if e.nom == "cast": return f"cast({h[0]} as {e.t.simple})"
        if e.nom == "not": return f"NOT {h[0]}"
        if e.nom == "in" and isinstance(e.hijos[0], X.Col): return f"{h[0]} IN ({','.join(X.texto(_literal(x.v, e.hijos[0].t)) if isinstance(x, X.Lit) else _de_carpeta(x) for x in e.hijos[1:])})"
        return f"{e.nom}({', '.join(h)})"
    return e.nombre()


class Filtros:
    """Los filtros que llegan a una lectura, repartidos: los que miran carpetas y los que miran datos."""
    def __init__(self, conds, n):          # las n primeras columnas estan en el fichero; el resto, en el nombre de la carpeta
        conds = [e for e in conds if _simple(e) and e.cols() and not _opaca(e)]
        self.carpeta = [e for e in conds if all(c.i >= n for c in e.cols())]
        self.datos = [e for e in conds if all(c.i < n for c in e.cols())]

    def txt_carpeta(self):
        cols, es = _con_no_nulos(self.carpeta)
        return ", ".join([f"isnotnull({c.nombre()})" for c in cols] + [_de_carpeta(e) for e in es])

    def txt_datos(self):
        cols, es = _con_no_nulos(self.datos)
        return ", ".join([f"IsNotNull({c.nombre()})" for c in cols] + [s for e in es if (s := _empujado(e))])

    def vale(self, fila): return all(e.ev(fila) is True for e in self.carpeta)

    def descarta(self, lim):
        """¿Basta el pie del fichero para saber que ninguna fila cumple? lim(i) da el minimo y el maximo de la columna i, o None."""
        def puede(e):
            if isinstance(e, X.Logica): return (all if e.op == "AND" else any)([puede(h) for h in e.hijos])
            if not _empujado(e): return True
            if isinstance(e, X.Comp):
                c, v, op = _col_y_dato(e)
                l, v = lim(c.i), _literal(v.v, c.t)
                return l is None or v != v or {"<": l[0] < v, "<=": l[0] <= v, ">": l[1] > v, ">=": l[1] >= v, "=": l[0] <= v <= l[1], "<=>": l[0] <= v <= l[1], "!=": True}[op]
            if e.nom == "in": return (l := lim(e.hijos[0].i)) is None or any(l[0] <= _literal(h.v, e.hijos[0].t) <= l[1] for h in e.hijos[1:])
            return True
        return not all(map(puede, self.datos))

    def cubos(self, i, t, n):
        """Los cubos donde puede estar lo que se busca, si la tabla esta repartida en n por la columna i."""
        sal = set(range(n))
        for e in self.datos:
            vs = None
            if isinstance(e, X.Comp) and e.op == "=" and (p := _col_y_dato(e)) and p[0].i == i: vs = [p[1].v]
            if isinstance(e, X.Fun) and e.nom == "in" and isinstance(e.hijos[0], X.Col) and e.hijos[0].i == i and all(isinstance(h, X.Lit) for h in e.hijos[1:]): vs = [h.v for h in e.hijos[1:]]
            if vs is not None and None not in (vs := [_literal(v, t) for v in vs]): sal &= {resumen([v], [t]) % n for v in vs}
        return sal


# ---------------------------------------------------------------- hash() de Spark: el que reparte las filas
_M = 2**32 - 1


def _gira(x, n): return (x << n | x >> 32 - n) & _M


def murmur(b, h):
    """MurmurHash3 de 32 bits como lo hace Spark: los bytes que sobran al final entran de uno en uno, con su signo."""
    n = len(b)
    def mete(h, k):
        k = _gira(k * 0xCC9E2D51 & _M, 15) * 0x1B873593 & _M
        return (_gira(h ^ k, 13) * 5 + 0xE6546B64) & _M
    for i in range(0, n - n % 4, 4): h = mete(h, int.from_bytes(b[i:i + 4], "little"))
    for c in b[n - n % 4:]: h = mete(h, c if c < 128 else c + _M - 255)
    h ^= n
    h = (h ^ h >> 16) * 0x85EBCA6B & _M
    h = (h ^ h >> 13) * 0xC2B2AE35 & _M
    return h ^ h >> 16


def _bytes(v, t):
    if isinstance(v, bytes): return v
    if isinstance(t, StringType): return v.encode()
    if isinstance(t, FloatType): return struct.pack("<f", v or 0.0)
    if isinstance(v, float): return struct.pack("<d", v or 0.0)
    if isinstance(t, DecimalType):
        v = int(v.scaleb(t.scale))
        if t.precision > 18: return v.to_bytes(((v if v >= 0 else ~v).bit_length() + 8) // 8, "big", signed=True)
        return struct.pack("<q", v)
    if isinstance(v, dt.datetime): return struct.pack("<q", (v - (_fechas.EPOCA if v.tzinfo else dt.datetime(1970, 1, 1))) // dt.timedelta(microseconds=1))
    if isinstance(t, DateType): return struct.pack("<i", v.toordinal() - 719163)
    return struct.pack("<q" if isinstance(t, LongType) else "<i", int(v))


def _suma(v, t, h, con=murmur):
    if v is None: return h
    if isinstance(t, ArrayType):
        for x in v: h = _suma(x, t.elementType, h, con)
        return h
    if isinstance(t, StructType):
        for x, f in zip(v, t): h = _suma(x, f.dataType, h, con)
        return h
    return con(_bytes(v, t), h)


def resumen(vs, ts):
    """hash() de varios valores: un entero de 32 bits con signo."""
    h = 42
    for v, t in zip(vs, ts): h = _suma(v, t, h)
    return h - 2**32 if h >> 31 else h


def resumen64(vs, ts):
    """xxhash64() de varios valores: un entero de 64 bits con signo."""
    from pyspark.sql._resumen import _xx
    h = 42
    for v, t in zip(vs, ts): h = _suma(v, t, h, _xx)
    return h - 2**64 if h >> 63 else h


class Resumen(X.Fun):
    def __init__(self, hijos, nom="hash"): super().__init__(nom, hijos, LONG if nom == "xxhash64" else INT, None, nulo=False)

    def tipo(self, esq):
        self.ts = [h.tipo(esq) for h in self.hijos]
        if any(X.con_tipo(t, MapType) for t in self.ts):
            from pyspark.errors import AnalysisException
            raise AnalysisException("DATATYPE_MISMATCH.HASH_MAP_TYPE", f'Cannot resolve "{self.nombre()}" due to data type mismatch: Input to the function `{self.nom}` cannot contain elements of the "MAP" type.', "42K09")
        return self._t

    def ev(self, f): return (resumen64 if self.nom == "xxhash64" else resumen)([h.ev(f) for h in self.hijos], self.ts)


class NumeroParte(X.Expr):
    """spark_partition_id()"""
    def nombre(self): return "SPARK_PARTITION_ID()"
    def tipo(self, esq): return INT
    def nulo(self, esq): return False
    def azarosa(self): return True
    def ev(self, f): return X.Parte.k


class NumeroFila(X.Expr):
    """monotonically_increasing_id(): cada particion cuenta desde un numero muy distinto."""
    _vuelta = None
    def nombre(self): return "monotonically_increasing_id()"
    def tipo(self, esq): return LONG
    def nulo(self, esq): return False
    def azarosa(self): return True

    def ev(self, f):
        if self._vuelta is not X.Parte.vuelta: self._vuelta, self._n = X.Parte.vuelta, (X.Parte.k << 33) - 1
        self._n += 1
        return self._n


def reparto(filas, claves, n):
    """Las filas repartidas en n particiones segun el hash de las claves (ya ligadas)."""
    s, ts = [[] for _ in range(n)], [c.t for c in claves]
    for f in filas: s[resumen([c.ev(f) for c in claves], ts) % n].append(f)
    return s


def por_hash(filas, idx, ts, n):
    """Igual, con las claves en las columnas `idx` de cada fila."""
    s = [[] for _ in range(n)]
    for f in filas: s[resumen([f[i] for i in idx], ts) % n].append(f)
    return s


def _fila_en_memoria(f, ts):
    """Una fila como la guarda Spark en memoria (UnsafeRow): que columnas son nulas, ocho bytes por columna y, detras, los textos."""
    fijo, resto, nulos, base = b"", b"", 0, (len(ts) + 63) // 64 * 8 + 8 * len(ts)
    for k, (v, t) in enumerate(zip(f, ts)):
        if v is None: nulos |= 1 << k; fijo += bytes(8); continue
        b = _bytes(v, t) if not isinstance(t, (ArrayType, MapType, StructType)) else repr(v).encode()
        if isinstance(t, StringType) or len(b) > 8 or isinstance(t, (ArrayType, MapType, StructType)):
            fijo += struct.pack("<q", base + len(resto) << 32 | len(b)); resto += b + bytes(-len(b) % 8)
        else: fijo += b + (b"\xff" if isinstance(v, int) and v < 0 else b"\0") * (8 - len(b))
    return nulos.to_bytes((len(ts) + 63) // 64 * 8, "little") + fijo + resto


def inicio(k, n):
    """Por que particion empieza a repartir la particion k. Lo usan repartition() de las tablas y el de los RDD."""
    from pyspark.sql._nucleo import Azar
    a = Azar(k)
    r = a._bits(31)
    if n & n - 1 == 0: return n * r >> 31
    while r - (i := r % n) + n - 1 >= 2**31: r = a._bits(31)
    return i


def por_turnos(partes, n, ts):
    """repartition(n): cada particion ordena sus filas por su hash y las va dejando por turnos. Empieza en un sitio al azar, siempre el mismo."""
    def signo(f): h = murmur(_fila_en_memoria(f, ts), 42); return h - 2**32 if h >> 31 else h
    s = [[] for _ in range(n)]
    for k, p in enumerate(partes):
        i = inicio(k, n)
        for f in sorted(p, key=signo): i += 1; s[i % n].append(f)
    return s


def escapar(v):
    """El valor en el nombre de la carpeta: dia=2025-01-05. Lo que daria problemas se cambia por su codigo."""
    if v is None or (s := X.texto(v)) == "": return "__HIVE_DEFAULT_PARTITION__"
    return re.sub(r"[\x01-\x1f\"#%'*/:=?\\\x7f{\[\]^]", lambda m: f"%{ord(m[0]):02X}", s)
