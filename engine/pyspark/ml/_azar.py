"""Los generadores de números al azar que usa MLlib. Con la misma semilla sacan los mismos números que en Spark."""
import math

from pyspark.sql._nucleo import Azar

M32, M64 = 2**32 - 1, 2**64 - 1


def con_signo(x, n=32): x &= (1 << n) - 1; return x - (1 << n) if x >> n - 1 else x


class _Java:
    def entero(self): return con_signo(self._bits(32))
    def largo(self): a = self.entero(); return con_signo((a << 32) + self.entero(), 64)
    def decimal(self): a = self._bits(26); return ((a << 27) + self._bits(27)) * 2.0**-53

    def hasta(self, n):
        """Un entero entre 0 y n - 1."""
        if n & n - 1 == 0: return n * self._bits(31) >> 31
        while True:
            b = self._bits(31)
            v = b % n
            if b - v + (n - 1) < 2**31: return v


class Java(_Java):
    """java.util.Random."""
    def __init__(self, semilla): self.s = (semilla ^ 0x5DEECE66D) & (1 << 48) - 1
    def _bits(self, n): self.s = self.s * 0x5DEECE66D + 0xB & (1 << 48) - 1; return self.s >> 48 - n


class Xor(Azar, _Java):
    """El XORShift de Spark, que es más rápido."""


class Poisson:
    """Cuántas veces sale cada fila cuando se sortea con repetición, con el generador WELL19937c."""
    def __init__(self, media, semilla):
        a, b = con_signo(semilla >> 32), con_signo(semilla)
        v = [a, b]
        for i in range(2, 624): l = v[i - 2]; v.append(con_signo(1812433253 * (l ^ l >> 30) + i))
        self.v, self.i, self.media, self.p = [x & M32 for x in v], 0, media, math.exp(-media)

    def _bits(self, n):
        v, i = self.v, self.i
        a, b = (i + 623) % 624, (i + 622) % 624
        v0, m1, m2, m3 = v[i], v[(i + 70) % 624], v[(i + 179) % 624], v[(i + 449) % 624]
        z0 = v[a] & 0x80000000 ^ v[b] & 0x7FFFFFFF
        z1 = v0 ^ v0 << 25 & M32 ^ m1 ^ m1 >> 27
        z2 = m2 >> 9 ^ m3 ^ m3 >> 1
        z3 = z1 ^ z2
        z4 = z0 ^ z1 ^ z1 << 9 & M32 ^ z2 ^ z2 << 21 & M32 ^ z3 ^ z3 >> 21
        v[i], v[a] = z3, z4
        v[b] &= 0x80000000
        self.i = a
        z4 ^= z4 << 7 & 0xE46E1700
        z4 ^= z4 << 15 & 0x9B868000
        return z4 >> 32 - n

    def saca(self):
        n, r = 0, 1.0
        while n < 1000 * self.media:
            a = self._bits(26)
            r *= (a << 26 | self._bits(26)) * 2.0**-52
            if r < self.p: return n
            n += 1
        return n


def orden(claves):
    """El orden en que Scala recorre un Map de enteros con esas claves, metidas en ese orden."""
    cap = 16
    for i in range(len(claves)):
        if i + 1 >= cap * 0.75: cap *= 2
    ks = sorted(claves, key=lambda k: (k & cap - 1, k))
    if len(ks) <= 4: return ks

    def mezcla(h):
        h = h + ~(h << 9) & M32
        h ^= h >> 14
        h = h + (h << 4) & M32
        return h ^ h >> 10

    def nodo(ks, d):
        g = {}
        for k in ks: g.setdefault(mezcla(k) >> d & 31, []).append(k)
        solos = [x[0] for _, x in sorted(g.items()) if len(x) == 1]
        return solos + [k for _, x in sorted(g.items()) if len(x) > 1 for k in nodo(x, d + 5)]
    return nodo(ks, 0)
