"""Calculos de las agregaciones: dispersion, percentiles y recuento aproximado, con los mismos pasos que Spark.

Spark resume primero cada particion y despues junta los resumenes. El orden cambia los ultimos decimales, y aqui es el suyo.
"""
import functools
import math
import struct
from decimal import Decimal

from pyspark.errors import NoSimulado


# --- momentos: (n, media, m2, m3, m4)
def _momentos(v):
    n = a = m2 = m3 = m4 = 0.0
    for x in v:
        n += 1
        d = float(x) - a
        dn = d / n
        a += dn
        m2 += d * (d - dn)
        m3 = m3 - 3 * dn * m2 + d * (d * d - dn * dn)
        m4 = m4 - 4 * dn * m3 - 6 * dn * dn * m2 + d * (d * (d * d) - dn * (dn * dn))
    return n, a, m2, m3, m4


def _junta(p, q):
    (n1, a, p2, p3, p4), (n2, b, q2, q3, q4) = p, q
    n = n1 + n2
    d = b - a
    dn = d / n if n else 0.0
    return (n, a + dn * n2, p2 + q2 + d * dn * n1 * n2,
            p3 + q3 + dn * dn * d * n1 * n2 * (n1 - n2) + 3 * dn * (n1 * q2 - n2 * p2),
            p4 + q4 + dn * dn * dn * d * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2)
            + 6 * dn * dn * (n1 * n1 * q2 + n2 * n2 * p2) + 4 * dn * (n1 * q3 - n2 * p3))


def momentos(partes): return functools.reduce(_junta, map(_momentos, partes), (0.0,) * 5)


def varianza(partes, muestra=True, raiz=False):
    n, _, m2, _, _ = momentos(partes)
    if n == 0 or muestra and n == 1: return None
    r = m2 / (n - muestra)
    return math.sqrt(r) if raiz else r


def asimetria(partes):
    n, _, m2, m3, _ = momentos(partes)
    return None if not n or m2 == 0 else math.sqrt(n) * m3 / math.sqrt(m2 * m2 * m2)


def curtosis(partes):
    n, _, m2, _, m4 = momentos(partes)
    return None if not n or m2 == 0 else n * m4 / (m2 * m2) - 3.0


# --- dos columnas: (n, media x, media y, ck, xmk, ymk)
def _pares(v):
    n = a = b = ck = xk = yk = 0.0
    for x, y in v:
        x, y = float(x), float(y)
        n += 1
        dx, dy = x - a, y - b
        a += dx / n
        b += dy / n
        ck += dx * (y - b); xk += dx * (x - a); yk += dy * (y - b)
    return n, a, b, ck, xk, yk


def _junta_pares(p, q):
    (n1, a1, b1, c1, x1, y1), (n2, a2, b2, c2, x2, y2) = p, q
    n = n1 + n2
    dx, dy = a2 - a1, b2 - b1
    dxn, dyn = (dx / n, dy / n) if n else (0.0, 0.0)
    return n, a1 + dxn * n2, b1 + dyn * n2, c1 + c2 + dx * dyn * n1 * n2, x1 + x2 + dx * dxn * n1 * n2, y1 + y2 + dy * dyn * n1 * n2


def pares(partes): return functools.reduce(_junta_pares, map(_pares, partes), (0.0,) * 6)


def covarianza(partes, muestra=True):
    n, _, _, ck, _, _ = pares(partes)
    return None if n == 0 or muestra and n == 1 else ck / (n - muestra)


def correlacion(partes):
    n, _, _, ck, xk, yk = pares(partes)
    return None if n < 2 or xk * yk == 0 else ck / math.sqrt(xk * yk)


# --- percentiles
def exacto(v, p):
    """percentile: si cae entre dos valores, el punto intermedio. `v` ya viene ordenada."""
    if not v: return None
    k = (len(v) - 1) * p
    a, b = math.floor(k), math.ceil(k)
    if a == b or v[a] == v[b]: return float(v[a])
    return float(v[a]) + (k - a) * (float(v[b]) - float(v[a]))


class Cuantiles:
    """QuantileSummaries de Spark (Greenwald-Khanna): un resumen con margen de error. Con pocos datos, es exacto.
    Cada muestra es (valor, g, delta): g filas resumidas en ella y delta, la duda sobre su posicion."""
    def __init__(self, eps, datos=(), clave=None):
        self.eps, self.k = eps, clave or (lambda x: x)
        v = sorted(datos, key=self.k)
        self.n = len(v)
        self.s = self._comprime([(x, 1, 0 if i in (0, len(v) - 1) else math.floor(2 * eps * (i + 1))) for i, x in enumerate(v)], self.n)

    def _comprime(self, s, n):
        if not s: return s
        tope, sal, cab = 2 * self.eps * n, [], s[-1]
        for x in s[-2:0:-1]:
            if x[1] + cab[1] + cab[2] < tope: cab = (cab[0], cab[1] + x[1], cab[2])
            else: sal.append(cab); cab = x
        sal.append(cab)
        if len(s) > 1 and self.k(s[0][0]) <= self.k(cab[0]): sal.append(s[0])
        return sal[::-1]

    def junta(self, o):
        if not o.n: return self
        if not self.n: return o
        s, i, j = [], 0, 0
        ds, do = math.floor(2 * o.eps * o.n), math.floor(2 * self.eps * self.n)
        while i < len(self.s) and j < len(o.s):
            a, b = self.s[i], o.s[j]
            if self.k(a[0]) < self.k(b[0]): x, i, mas = a, i + 1, ds if j > 0 else 0
            else: x, j, mas = b, j + 1, do if i > 0 else 0
            s.append((x[0], x[1], x[2] + mas))
        r = Cuantiles(max(self.eps, o.eps), clave=self.k)
        r.n = self.n + o.n
        r.s = r._comprime(s + self.s[i:] + o.s[j:], r.n)
        return r

    def varios(self, ps):
        """Los percentiles, buscados de menor a mayor como hace Spark: cada uno empieza donde acabo el anterior."""
        if not self.n: return None
        sal, i, bajo = [None] * len(ps), 0, self.s[0][1]
        margen = max(g + d for _, g, d in self.s) // 2
        for k, p in sorted(enumerate(ps), key=lambda x: x[1]):
            if p <= self.eps: sal[k] = self.s[0][0]; continue
            if p >= 1 - self.eps: sal[k] = self.s[-1][0]; continue
            rango = math.ceil(p * self.n)
            while i < len(self.s) - 1:
                x, g, d = self.s[i]
                if bajo + d - margen <= rango <= bajo + margen: sal[k] = x; break
                i += 1; bajo += self.s[i][1]
            else: sal[k], i, bajo = self.s[-1][0], len(self.s) - 1, 0
        return sal

    def en(self, p): return self.varios([p])[0]


def cuantiles(partes, eps, clave=None):
    return functools.reduce(lambda a, b: a.junta(b), [Cuantiles(eps, p, clave) for p in partes], Cuantiles(eps, clave=clave))


# --- recuento aproximado: HyperLogLog++ sobre xxHash64
_M = 2**64 - 1
_P1, _P2, _P3, _P4, _P5 = 0x9E3779B185EBCA87, 0xC2B2AE3D27D4EB4F, 0x165667B19E3779F9, 0x85EBCA77C2B2AE63, 0x27D4EB2F165667C5
def _gira(x, n): return (x << n | x >> 64 - n) & _M


def _mezcla(h):
    h = (h ^ h >> 33) * _P2 & _M
    h = (h ^ h >> 29) * _P3 & _M
    return h ^ h >> 32


def _xx(b, semilla=42):
    """xxHash64 de unos bytes."""
    n, i = len(b), 0
    def ronda(a, x): return _gira(a + x * _P2 & _M, 31) * _P1 & _M
    if n >= 32:
        v = [semilla + _P1 + _P2 & _M, semilla + _P2 & _M, semilla, semilla - _P1 & _M]
        while i <= n - 32:
            v = [ronda(a, int.from_bytes(b[i + 8 * k:i + 8 * k + 8], "little")) for k, a in enumerate(v)]
            i += 32
        h = sum(_gira(a, r) for a, r in zip(v, (1, 7, 12, 18))) & _M
        for a in v: h = ((h ^ ronda(0, a)) * _P1 + _P4) & _M
    else: h = semilla + _P5 & _M
    h = h + n & _M
    while i <= n - 8: h = (_gira(h ^ ronda(0, int.from_bytes(b[i:i + 8], "little")), 27) * _P1 + _P4) & _M; i += 8
    if i <= n - 4: h = (_gira(h ^ int.from_bytes(b[i:i + 4], "little") * _P1 & _M, 23) * _P2 + _P3) & _M; i += 4
    for x in b[i:]: h = _gira(h ^ x * _P5 & _M, 11) * _P1 & _M
    return _mezcla(h)


def resumen64(v, corto):
    """xxhash64 de un valor de Spark. `corto`: si su tipo ocupa cuatro bytes."""
    import datetime as dt
    if isinstance(v, str): return _xx(v.encode())
    if isinstance(v, dt.datetime): v = (v - dt.datetime(1970, 1, 1, tzinfo=v.tzinfo)) // dt.timedelta(microseconds=1)
    elif isinstance(v, dt.date): v, corto = v.toordinal() - 719163, True
    if isinstance(v, float): return _xx(struct.pack("<d", float("nan") if v != v else v or 0.0))
    if isinstance(v, Decimal): v = int(v.scaleb(-v.as_tuple().exponent))
    if isinstance(v, (bool, int)): return _xx((int(v) & (2**32 - 1 if corto else _M)).to_bytes(4 if corto else 8, "little"))
    raise NoSimulado("approx_count_distinct() con este tipo de dato")


def bits(rsd): return math.ceil(2 * math.log(1.106 / rsd) / math.log(2))


def aproximado(v, rsd, corto):
    p = bits(rsd)
    m, reg = 1 << p, {}
    for x in v:
        h = resumen64(x, corto)
        w = h << p & _M | 1 << p - 1
        i = h >> 64 - p
        reg[i] = max(reg.get(i, 0), 65 - w.bit_length())
    ceros = m - len(reg)
    alfa = {4: .673, 5: .697, 6: .709}.get(p, .7213 / (1 + 1.079 / m))
    e = alfa * m * m / (ceros + sum(2.0**-r for r in reg.values()))
    umbral = [10, 20, 40, 80, 220, 400, 900, 1800, 3100, 6500, 11500, 20000, 50000, 120000, 350000]
    if ceros:
        lineal = m * math.log(m / ceros)
        if p < 19 and lineal <= umbral[p - 4] or e <= 2.5 * m: return math.floor(lineal + .5)
    if p < 19 and e < 5 * m: raise NoSimulado(f"approx_count_distinct() con unos {round(e, -2):.0f} valores distintos y este margen (prueba con un margen menor, como 0.01)")
    return math.floor(e + .5)
