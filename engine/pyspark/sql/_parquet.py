"""Ficheros Parquet de verdad, en Python puro: Spark real puede leer lo que se escribe aqui.

Un fichero lleva, por este orden: la marca PAR1; un grupo de filas, con cada columna junta (un diccionario con los valores
distintos, si ahorra sitio, y una pagina de datos comprimida); y el pie, con el esquema, donde empieza cada columna y sus
minimos y maximos. El pie va escrito en el formato compacto de Thrift.

Para lo anidado, cada valor lleva dos numeros: `d` dice hasta que nivel hay algo (el resto es nulo) y `r`, en que nivel se repite.
"""
import datetime as dt
import json
import struct
import zlib
from decimal import Decimal

from pyspark.errors import NoSimulado
from pyspark.sql import _fechas
from pyspark.sql.types import (ArrayType, BinaryType, BooleanType, ByteType, DateType, DecimalType, DoubleType, FloatType, Flotante, IntegerType, LongType, MapType, NullType, ShortType, StringType, StructType,
                               TimestampNTZType, TimestampType, desde_json)

FISICO = ["BOOLEAN", "INT32", "INT64", "INT96", "FLOAT", "DOUBLE", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"]
COMPRIME = {"none": (0, ""), "uncompressed": (0, ""), "snappy": (1, ".snappy"), "gzip": (2, ".gz")}
FILA = "org.apache.spark.sql.parquet.row.metadata"
_CERO, _DIA0, _MICRO = dt.datetime(1970, 1, 1), 719163, dt.timedelta(microseconds=1)


# ---------------------------------------------------------------- Thrift, formato compacto
def _var(n):
    s = bytearray()
    while n > 127: s.append(n & 127 | 128); n >>= 7
    s.append(n)
    return bytes(s)


def _zig(n): return _var(n << 1 if n >= 0 else (-n << 1) - 1)


def _dato(t, v):
    if t == "y": return bytes([v])
    if t in "il": return _zig(v)
    if t == "s": return _var(len(b := v if isinstance(v, bytes) else v.encode())) + b
    if t == "o": return _objeto(v)
    n = len(v)                                          # una lista: ["i", 1, 2]
    k = {"i": 5, "s": 8, "o": 12}[v[0]]
    return (bytes([n - 1 << 4 | k]) if n - 1 < 15 else bytes([0xF0 | k]) + _var(n - 1)) + b"".join(_dato(v[0], x) for x in v[1:])


def _objeto(cs):
    """Un struct: [(numero de campo, tipo, valor)]. Los campos sin valor no se escriben."""
    s, antes = b"", 0
    for i, t, v in cs:
        if v is None: continue
        k = (1 if v else 2) if t == "b" else {"y": 3, "i": 5, "l": 6, "s": 8, "a": 9, "o": 12}[t]
        s += (bytes([i - antes << 4 | k]) if i - antes < 16 else bytes([k]) + _zig(i)) + (b"" if t == "b" else _dato(t, v))
        antes = i
    return s + b"\0"


class _Lee:
    def __init__(self, b, i=0): self.b, self.i = b, i

    def var(self):
        n = k = 0
        while True:
            c = self.b[self.i]; self.i += 1
            n |= (c & 127) << k; k += 7
            if c < 128: return n

    def dato(self, k):
        if k in (1, 2): return k == 1
        if k == 3: self.i += 1; return self.b[self.i - 1]
        if k in (4, 5, 6): n = self.var(); return n >> 1 ^ -(n & 1)
        if k == 8: n = self.var(); self.i += n; return self.b[self.i - n:self.i]
        if k == 12: return self.objeto()
        if k == 9:
            c = self.b[self.i]; self.i += 1
            n = c >> 4 if c >> 4 < 15 else self.var()
            return [self.dato(c & 15) for _ in range(n)]
        raise NoSimulado("Este fichero Parquet")

    def objeto(self):
        s, i = {}, 0
        while c := self.b[self.i]:
            self.i += 1
            if c >> 4: i += c >> 4
            else: n = self.var(); i = n >> 1 ^ -(n & 1)
            s[i] = self.dato(c & 15)
        self.i += 1
        return s


# ---------------------------------------------------------------- Snappy
def comprimir(b):
    """Snappy: lo que ya ha salido antes no se repite, se dice donde estaba y cuanto ocupa."""
    s, n, visto, i, suelto = bytearray(_var(len(b))), len(b), {}, 0, 0

    def tal_cual(x):
        for j in range(0, len(x), 65536):
            t = x[j:j + 65536]; k = len(t) - 1
            s.extend((bytes([k << 2]) if k < 60 else bytes([60 << 2, k]) if k < 256 else bytes([61 << 2, k & 255, k >> 8])) + t)
    while i + 4 <= n:
        k = b[i:i + 4]
        j = visto.get(k, -1)
        visto[k] = i
        if j < 0 or i - j > 65535: i += 1; continue
        m = 4
        while i + m < n and b[i + m] == b[j + m]: m += 1
        if suelto < i: tal_cual(b[suelto:i])
        d, i, q = i - j, i + m, m
        while q:
            t = min(q, 64); q -= t
            s += bytes([d >> 8 << 5 | t - 4 << 2 | 1, d & 255]) if 4 <= t < 12 and d < 2048 else bytes([t - 1 << 2 | 2, d & 255, d >> 8])
        suelto = i
    if suelto < n: tal_cual(b[suelto:])
    return bytes(s)


def descomprimir(b):
    l = _Lee(b); l.var(); i, s = l.i, bytearray()
    while i < len(b):
        c = b[i]; i += 1
        if c & 3 == 0:
            n = c >> 2
            if n > 59: k = n - 59; n = int.from_bytes(b[i:i + k], "little"); i += k
            s += b[i:i + n + 1]; i += n + 1; continue
        if c & 3 == 1: n, d, i = (c >> 2 & 7) + 4, (c >> 5) << 8 | b[i], i + 1
        else: k = 2 if c & 3 == 2 else 4; n, d, i = (c >> 2) + 1, int.from_bytes(b[i:i + k], "little"), i + k
        if d >= n: s += s[len(s) - d:len(s) - d + n]
        else:
            for _ in range(n): s.append(s[-d])
    return bytes(s)


_PRIETA = {0: bytes, 1: comprimir, 2: lambda b: (lambda c: c.compress(b) + c.flush())(zlib.compressobj(wbits=31))}
_SUELTA = {0: bytes, 1: descomprimir, 2: lambda b: zlib.decompress(b, 47)}


# ---------------------------------------------------------------- Numeros pequeños: repetidos (RLE) o apretados en bits
def _rle(vs, w):
    s, i, n, ancho = bytearray(), 0, len(vs), (w + 7) // 8
    def iguales(i):
        j = i
        while j < n and vs[j] == vs[i]: j += 1
        return j - i
    while i < n:
        r = iguales(i)
        if r >= 8: s += _var(r << 1) + vs[i].to_bytes(ancho, "little"); i += r; continue
        a = i
        while i < n and iguales(i) < 8: i += 8
        g = (i - a) // 8; i = min(i, n)
        s += _var(g << 1 | 1) + sum(v << w * k for k, v in enumerate(vs[a:i])).to_bytes(g * w, "little") if g < 64 else b"".join(
            [_var(g << 1 | 1), *(sum(v << w * k for k, v in enumerate(vs[j:min(j + 8, i)])).to_bytes(w, "little") for j in range(a, i, 8))])
    return bytes(s)


def _de_rle(b, i, w, n):
    s, l, m = [], _Lee(b, i), (1 << w) - 1
    while len(s) < n:
        c = l.var()
        if c & 1:
            for _ in range(c >> 1):
                x = int.from_bytes(b[l.i:l.i + w], "little"); l.i += w
                s += [x >> w * k & m for k in range(8)]
        else: k = (w + 7) // 8; s += [int.from_bytes(b[l.i:l.i + k], "little")] * (c >> 1); l.i += k
    return s[:n]


# ---------------------------------------------------------------- Tipos
def _fisico(t):
    """(tipo fisico, bytes si es fijo, tipo convertido antiguo, tipo logico) de un tipo de Spark."""
    if isinstance(t, BooleanType): return 0, None, None, None
    if isinstance(t, (ByteType, ShortType)): n = 8 if isinstance(t, ByteType) else 16; return 1, None, 15 if n == 8 else 16, [(10, "o", [(1, "y", n), (2, "b", True)])]
    if isinstance(t, IntegerType): return 1, None, None, None
    if isinstance(t, DateType): return 1, None, 6, [(6, "o", [])]
    if isinstance(t, LongType): return 2, None, None, None
    if isinstance(t, (TimestampType, TimestampNTZType)):
        utc = isinstance(t, TimestampType)
        return 2, None, 10 if utc else None, [(8, "o", [(1, "b", utc), (2, "o", [(2, "o", [])])])]
    if isinstance(t, FloatType): return 4, None, None, None
    if isinstance(t, DoubleType): return 5, None, None, None
    if isinstance(t, StringType): return 6, None, 0, [(1, "o", [])]
    if isinstance(t, BinaryType): return 6, None, None, None
    if isinstance(t, DecimalType):
        n = next(k for k in range(1, 17) if 10**t.precision <= 2**(8 * k - 1))
        return 1 if t.precision < 10 else 2 if t.precision < 19 else 7, n if t.precision > 18 else None, 5, [(5, "o", [(1, "i", t.scale), (2, "i", t.precision)])]
    if isinstance(t, NullType): return 0, None, None, [(11, "o", [])]          # una columna void: todo nulos
    raise NoSimulado(f"Guardar {t.simple} en Parquet")


def _crudo(t):
    """La funcion que pasa un valor de Spark a lo que se guarda."""
    if isinstance(t, DateType): return lambda v: v.toordinal() - _DIA0
    if isinstance(t, (TimestampType, TimestampNTZType)): return lambda v: (v - (_fechas.EPOCA if v.tzinfo else _CERO)) // _MICRO
    if isinstance(t, DecimalType): return lambda v: int(v.scaleb(t.scale))
    if isinstance(t, StringType): return str.encode
    return None


def _cocido(t):
    if isinstance(t, DateType): return lambda v: dt.date.fromordinal(v + _DIA0)
    if isinstance(t, TimestampType): return lambda v: _fechas.EPOCA + v * _MICRO
    if isinstance(t, TimestampNTZType): return lambda v: _CERO + v * _MICRO
    if isinstance(t, DecimalType): return lambda v: Decimal(v).scaleb(-t.scale)
    if isinstance(t, StringType): return lambda v: v.decode("utf-8", "replace")
    if isinstance(t, FloatType): return Flotante
    return None


def _plano(f, largo, vs):
    if f == 0: return sum(1 << i for i, v in enumerate(vs) if v).to_bytes((len(vs) + 7) // 8, "little")
    if f == 6: return b"".join(struct.pack("<I", len(v)) + v for v in vs)
    if f == 7: return b"".join(v.to_bytes(largo, "big", signed=True) for v in vs)
    return struct.pack(f"<{len(vs)}{ {1: 'i', 2: 'q', 4: 'f', 5: 'd'}[f]}", *vs)


def _de_plano(f, largo, b, n):
    if f == 0: x = int.from_bytes(b, "little"); return [bool(x >> i & 1) for i in range(n)]
    if f == 6:
        s, i = [], 0
        for _ in range(n): k = struct.unpack_from("<I", b, i)[0]; s.append(b[i + 4:i + 4 + k]); i += 4 + k
        return s
    if f == 7: return [int.from_bytes(b[i * largo:(i + 1) * largo], "big", signed=True) for i in range(n)]
    c, k = {1: ("i", 4), 2: ("q", 8), 4: ("f", 4), 5: ("d", 8)}[f]
    return list(struct.unpack(f"<{n}{c}", b[:n * k]))


class Hoja:
    """Una columna del fichero: un dato suelto, o cada uno de los que hay dentro de una lista, un mapa o una estructura."""
    def __init__(self, ruta, t, d, r): self.ruta, self.t, self.d, self.r, self.ds, self.rs, self.vs = ruta, t, d, r, [], [], []


def _arbol(t, ruta, d, r, hojas, esq, nombre, repite=1):
    """Apunta en `esq` los elementos del esquema de Parquet y en `hojas`, sus columnas. Devuelve el nodo para partir y juntar filas."""
    if repite == 1: d += 1
    ruta = [*ruta, nombre]
    if hasattr(t, "sqlType"): return "v", t, *_arbol(t.sqlType(), ruta[:-1], d - (repite == 1), r, hojas, esq, nombre, repite)[2:]          # un vector: por dentro, una estructura
    if isinstance(t, StructType):
        esq.append([(3, "i", repite), (4, "s", nombre), (5, "i", len(t))])
        return "s", t, d, r, [_arbol(f.dataType, ruta, d, r, hojas, esq, f.name) for f in t]
    if isinstance(t, ArrayType):
        esq += [[(3, "i", repite), (4, "s", nombre), (5, "i", 1), (6, "i", 3), (10, "o", [(3, "o", [])])], [(3, "i", 2), (4, "s", "list"), (5, "i", 1)]]
        return "l", t, d, r, [_arbol(t.elementType, [*ruta, "list"], d + 1, r + 1, hojas, esq, "element")]
    if isinstance(t, MapType):
        esq += [[(3, "i", repite), (4, "s", nombre), (5, "i", 1), (6, "i", 1), (10, "o", [(2, "o", [])])], [(3, "i", 2), (4, "s", "key_value"), (5, "i", 2)]]
        ruta = [*ruta, "key_value"]
        return "m", t, d, r, [_arbol(t.keyType, ruta, d + 1, r + 1, hojas, esq, "key", 0), _arbol(t.valueType, ruta, d + 1, r + 1, hojas, esq, "value")]
    f, largo, conv, logico = _fisico(t)
    deci = isinstance(t, DecimalType)
    esq.append([(1, "i", f), (2, "i", largo), (3, "i", repite), (4, "s", nombre), (6, "i", conv), (7, "i", t.scale if deci else None), (8, "i", t.precision if deci else None), (10, "o", logico)])
    hojas.append(Hoja(ruta, t, d, r))
    return "h", t, d, r, [hojas[-1]]


def _hojas(nodo): return nodo[4] if nodo[0] == "h" else [h for x in nodo[4] for h in _hojas(x)]


def _partir(nodo, v, dn, r):
    """Reparte un valor entre sus columnas. `dn`: hasta donde hay algo por encima; `r`: en que nivel se repite."""
    k, _, d, rn, hijos = nodo
    if k == "h": h = hijos[0]; h.ds.append(d if v is not None else dn); h.rs.append(r); v is None or h.vs.append(v)
    elif v is None: [(h.ds.append(dn), h.rs.append(r)) for h in _hojas(nodo)]
    elif k in "sv": [_partir(x, y, d, r) for x, y in zip(hijos, v if k == "s" else v.fila())]
    elif not v: [(h.ds.append(d), h.rs.append(r)) for h in _hojas(nodo)]
    else:
        for i, e in enumerate(v if k == "l" else v.items()):
            for x, y in zip(hijos, [e] if k == "l" else e): _partir(x, y, d + 1, rn + 1 if i else r)


class _Cinta:
    """Los valores de una columna, uno detras de otro."""
    def __init__(self, ds, rs, vs): self.ds, self.rs, self.vs, self.i, self.j = ds, rs, vs, 0, 0


def _juntar(nodo, cintas):
    k, t, d, rn, hijos = nodo
    mias = [cintas[id(h)] for h in _hojas(nodo)]
    c = mias[0]
    hay = c.ds[c.i]
    if k == "h":
        c.i += 1
        if hay < d: return None
        c.j += 1
        return c.vs[c.j - 1]
    if hay < d or k not in "sv" and hay == d:
        for x in mias: x.i += 1
        return None if hay < d else [] if k == "l" else {}
    if k == "v": return t.deserialize([_juntar(x, cintas) for x in hijos])
    if k == "s":
        from pyspark.sql._nucleo import Row
        return Row._de(t.names, [_juntar(x, cintas) for x in hijos])
    s = []
    while True:
        s.append(_juntar(hijos[0], cintas) if k == "l" else tuple(_juntar(x, cintas) for x in hijos))
        if c.i >= len(c.rs) or c.rs[c.i] <= rn: return s if k == "l" else dict(s)


# ---------------------------------------------------------------- Escribir
def escribir(esq, filas, comp="snappy", marca=b"PAR1"):
    """Los bytes de un fichero con estas filas."""
    cod = COMPRIME[comp][0]
    hojas, elems, b = [], [], bytearray(marca)
    nodos = [_arbol(f.dataType, [], 0, 0, hojas, elems, f.name) for f in esq]
    for n, k in zip(nodos, range(len(esq))):
        if n[0] == "h": h, vs = n[4][0], [f[k] for f in filas]; h.vs = [v for v in vs if v is not None]; h.ds = [int(v is not None) for v in vs]
        else: [_partir(n, f[k], 0, 0) for f in filas]
    columnas, total = [], 0

    def pagina(tipo, datos, extra):
        z = _PRIETA[cod](datos)
        cab = _objeto([(1, "i", tipo), (2, "i", len(datos)), (3, "i", len(z)), extra])
        b.extend(cab + z)
        return len(cab) + len(datos), len(cab) + len(z)
    for h in hojas:
        f, largo, _, _ = _fisico(h.t)
        crudo, n = _crudo(h.t), len(h.ds)
        vs = list(map(crudo, h.vs)) if crudo else h.vs
        niveles = b"".join(struct.pack("<I", len(x)) + x for x in [_rle(l, m.bit_length()) for l, m in ((h.rs, h.r), (h.ds, h.d)) if m])
        datos, dic, enc, pos, sin, con = _plano(f, largo, vs), None, 0, len(b), 0, 0
        if f and vs:
            distintos = {v: i for i, v in enumerate(dict.fromkeys(vs))}
            d, w = _plano(f, largo, list(distintos)), max(1, (len(distintos) - 1).bit_length())
            if len(d) < 1 << 20 and len(d) + len(vs) * w // 8 < len(datos) and not any(v != v or v == 0 and isinstance(v, float) for v in distintos):
                dic, datos, enc = d, bytes([w]) + _rle([distintos[v] for v in vs], w), 2
        if dic is not None: s, c = pagina(2, dic, (7, "o", [(1, "i", len(distintos)), (2, "i", 2)])); sin += s; con += c
        donde = len(b)
        s, c = pagina(0, niveles + datos, (5, "o", [(1, "i", n), (2, "i", enc), (3, "i", 3), (4, "i", 3)])); sin += s; con += c
        medir = [v for v in vs if v == v] if f != 7 else []
        lados = [_plano(f, largo, [g(medir)])[4 if f == 6 else 0:] for g in (max, min)] if medir and len(medir) == len(vs) else [None, None]
        columnas.append([(2, "l", pos), (3, "o", [(1, "i", f), (2, "a", ["i", enc, 3]), (3, "a", ["s", *h.ruta]), (4, "i", cod), (5, "l", n), (6, "l", sin), (7, "l", con),
                         (9, "l", donde), (11, "l", pos if dic is not None else None), (12, "o", [(3, "l", n - len(vs)), (5, "s", lados[0]), (6, "s", lados[1])])])])
        total += sin
    meta = json.dumps(_admite_nulos(esq).jsonValue(), separators=(",", ":"), ensure_ascii=False)
    grupos = [[(1, "a", ["o", *columnas]), (2, "l", total), (3, "l", len(filas))]] if filas else []
    pie = _objeto([(1, "i", 1), (2, "a", ["o", [(4, "s", "spark_schema"), (5, "i", len(esq))], *elems]), (3, "l", len(filas)), (4, "a", ["o", *grupos]),
                   (5, "a", ["o", [(1, "s", "org.apache.spark.version"), (2, "s", "4.3.0")], [(1, "s", FILA), (2, "s", meta)]]), (6, "s", "parquet-mr version 1.17.0 (build sparky)"),
                   (7, "a", ["o", *[[(1, "o", [])] for _ in hojas]])])
    return bytes(b) + pie + struct.pack("<I", len(pie)) + marca


def _admite_nulos(t):
    if isinstance(t, StructType): return StructType([type(f)(f.name, _admite_nulos(f.dataType), metadata=f.metadata) for f in t])
    if isinstance(t, ArrayType): return ArrayType(_admite_nulos(t.elementType))
    if isinstance(t, MapType): return MapType(_admite_nulos(t.keyType), _admite_nulos(t.valueType))
    return t


# ---------------------------------------------------------------- Leer
class Parquet:
    """Un fichero abierto. Al abrirlo solo se mira el pie; cada columna se lee cuando se pide."""
    def __init__(self, b, marca=b"PAR1"):
        m = len(marca)
        if len(b) < 12 or b[-m:] != marca: raise ValueError(b[-m:])
        largo = struct.unpack("<I", b[-m - 4:-m])[0]
        self.b, self.pie, self.leidos = b, _Lee(b[len(b) - m - 4 - largo:]).objeto(), 0
        self.tam_pie, self.n = largo, self.pie[3]
        claves = {k[1]: k.get(2, b"") for k in self.pie.get(5, [])}
        if FILA.encode() not in claves: raise NoSimulado("Un fichero Parquet que no ha escrito Spark")
        self.esquema = desde_json(json.loads(claves[FILA.encode()]))
        self.hojas = []
        self.nodos = [_arbol(f.dataType, [], 0, 0, self.hojas, [], f.name) for f in self.esquema]
        grupos = self.pie[4]
        self.trozos = {".".join(x.decode() for x in c[3][3]): c[3] for c in grupos[0][1]} if grupos else {}

    def columna(self, k):
        """Todos los valores de la columna numero k."""
        if not self.n: return []
        nodo, cintas = self.nodos[k], {}
        for h in _hojas(nodo): cintas[id(h)] = self._cinta(h)
        if nodo[0] == "h":
            c = cintas[id(nodo[4][0])]
            if len(c.vs) == len(c.ds): return c.vs
            i = iter(c.vs)
            return [next(i) if d else None for d in c.ds]
        return [_juntar(nodo, cintas) for _ in range(self.n)]

    def _cinta(self, h):
        c = self.trozos[".".join(h.ruta)]
        f, largo, _, _ = _fisico(h.t)
        l, dic, n, ds, rs, vs = _Lee(self.b, c.get(11, c[9])), None, c[5], [], [], []
        self.leidos += c[7]
        while len(ds) < n:
            p = l.objeto()
            b = _SUELTA[c[4]](self.b[l.i:l.i + p[3]]); l.i += p[3]
            if p[1] == 2: dic = _de_plano(f, largo, b, p[7][1]); continue
            cuantos, i, ni = p[5][1], 0, []
            for m in (h.r, h.d):
                if not m: ni.append([0] * cuantos); continue
                t = struct.unpack_from("<I", b, i)[0]
                ni.append(_de_rle(b, i + 4, m.bit_length(), cuantos)); i += 4 + t
            rs += ni[0]; ds += ni[1]
            hay = sum(x == h.d for x in ni[1])
            vs += [dic[x] for x in _de_rle(b, i + 1, b[i], hay)] if p[5][2] in (2, 8) else _de_plano(f, largo, b[i:], hay)
        x = _cocido(h.t)
        return _Cinta(ds, rs, list(map(x, vs)) if x else vs)

    def limites_de(self, k):
        """Lo mismo, para la columna numero k. Las que llevan listas o estructuras no los usan."""
        if self.nodos[k][0] != "h" or isinstance(self.esquema[k].dataType, (StructType, ArrayType, MapType)): return None
        return self.limites(self.trozos[".".join(_hojas(self.nodos[k])[0].ruta)])

    def limites(self, c):
        """(minimo, maximo) de una columna, o None si no estan apuntados."""
        h, e = next(h for h in self.hojas if h.ruta == [x.decode() for x in c[3]]), c.get(12, {})
        if 5 not in e: return None
        f, largo, _, _ = _fisico(h.t)
        x = _cocido(h.t) or (lambda v: v)
        return [x(e[k] if f == 6 else _de_plano(f, largo, e[k], 1)[0]) for k in (6, 5)]


def describir(b, marca=b"PAR1"):
    """Lo que hay dentro de un fichero, para enseñarlo en la pagina."""
    from pyspark.sql import _expr as X
    p, corto = Parquet(b, marca), lambda v: (t := X.texto(v))[:18] + ("..." if len(t) > 18 else "")
    m = marca.decode()
    sal = [f"{m}  (así empieza el fichero)", "", f"Grupo de filas 1: {p.n} {'fila' if p.n == 1 else 'filas'}" if p.n else "Sin filas"]
    tabla = [["columna", "se guarda como", "bytes", "mínimo", "máximo", "nulos"]]
    for h in p.hojas if p.n else []:
        c = p.trozos[".".join(h.ruta)]
        l = p.limites(c)
        tabla.append([".".join(h.ruta), FISICO[c[1]] + (" + diccionario" if 11 in c else ""), str(c[7]), *(map(corto, l) if l else ("-", "-")), str(c.get(12, {}).get(3, 0))])
    an = [max(len(f[i]) for f in tabla) for i in range(6)]
    if p.n: sal += ["  " + "  ".join(v.rjust(a) if i in (2, 5) else v.ljust(a) for i, (v, a) in enumerate(zip(f, an))).rstrip() for f in tabla]
    if m == "ORC": sal.insert(1, "Contenido simplificado: el simulador no usa el formato real de ORC.")
    return "\n".join([*sal, "", f"Pie: {p.tam_pie} bytes con el esquema y esta misma tabla", *(f"  {f.name}: {f.dataType.simple}" for f in p.esquema), "", f"{m}  (y así acaba)"])
