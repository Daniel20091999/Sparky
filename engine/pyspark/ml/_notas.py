"""Las notas de un modelo: lo que se acerca, lo que acierta y lo que se le escapa. Las usan los resúmenes de entrenamiento y los evaluadores."""
import math

from pyspark.ml._comun import Medidas, exige, java
from pyspark.ml._optimos import suma


class DeNumeros:
    """Para regresiones. Recibe (predicho, real, peso)."""
    def __init__(self, filas, por_origen=False):
        m = Medidas()
        n = 0
        for p, y, w in filas: m.mas([y, y - p, p], w); n += 1
        self.count, self._m, self._o = n, m, por_origen
        self._abs = suma(w * abs(y - p) for p, y, w in filas)
        self._err, self._yy, self._pp = (suma(w * z * z for z, w in q) for q in ([(y - p, w) for p, y, w in filas], [(y, w) for _, y, w in filas], [(p, w) for p, _, w in filas]))
        self.peso = m.total
        self._medias = m.media()

    @property
    def var(self): return (self._pp + self._medias[0] ** 2 * self.peso - 2 * self._medias[0] * self._medias[2] * self.peso) / self.peso
    @property
    def mae(self): return self._abs / self.peso
    @property
    def mse(self): return self._err / self.peso
    @property
    def rmse(self): return math.sqrt(self.mse)
    @property
    def r2(self):
        t = self._yy if self._o else self._m.varianza()[0] * (self.peso - 1)
        return 1 - self._err / t if t else math.nan if not self._err else -math.inf


class DeClases:
    """Para clasificaciones. Recibe (predicho, real, peso, y si hace falta las probabilidades)."""
    def __init__(self, filas):
        self._filas, self.casillas = filas, {}
        for p, y, w, *_ in filas: self.casillas[y, p] = self.casillas.get((y, p), 0.0) + w
        self.de_clase, self.bien, self.mal = {}, {}, {}
        for (y, p), w in self.casillas.items():
            self.de_clase[y] = self.de_clase.get(y, 0.0) + w
            self.bien[y] = self.bien.get(y, 0.0) + (w if y == p else 0.0)
            self.mal[p] = self.mal.get(p, 0.0) + (w if y != p else 0.0)
        self.total = suma(self.de_clase.values())
        self.labels = sorted(self.bien)

    def _hay(self, c):
        if c not in self.bien:
            from pyspark.ml._comun import de_java
            raise de_java("evaluate", f"java.util.NoSuchElementException: key not found: {java(c)}")
    def precision(self, c): self._hay(c); t = self.bien[c] + self.mal.get(c, 0.0); return self.bien[c] / t if t else 0.0
    def recall(self, c): self._hay(c); return self.bien[c] / self.de_clase[c]
    def falsos(self, c): self._hay(c); d = self.total - self.de_clase[c]; return self.mal.get(c, 0.0) / d if d else math.nan if not self.mal.get(c) else math.inf
    def f(self, c, beta=1.0): p, r, b = self.precision(c), self.recall(c), beta * beta; return (1 + b) * p * r / (b * p + r) if p + r else 0.0
    def media(self, que): return suma(que(c) * n / self.total for c, n in self.de_clase.items())
    @property
    def acierto(self): return suma(self.bien.values()) / self.total
    @property
    def fallo(self): return suma(w for (y, p), w in self.casillas.items() if y != p) / suma(self.casillas.values())

    def log_perdida(self, eps):
        exige(0 < eps < 0.5, f"eps must be in range (0, 0.5), but got {java(eps)}")
        t = 0.0
        for _, y, w, ps in self._filas:
            p = ps[int(y)]
            t += w * (-math.log(eps) if p < eps else -math.log1p(-eps) if p > 1 - eps else -math.log(p))
        return t / suma(f[2] for f in self._filas)


class DeDos:
    """Las curvas de una clasificación de sí o no. Recibe (puntuación, real, peso) y va bajando el listón."""
    def __init__(self, filas, tramos=1000):
        c = {}
        for s, y, w in filas:
            a = c.setdefault(s, [0.0, 0.0])
            a[y <= 0.5] += w
        self.pasos, si, no, junta = [], 0.0, 0.0, len(c) // tramos if tramos else 0
        for i, s in enumerate(sorted(c, reverse=True), 1):
            si += c[s][0]; no += c[s][1]
            if junta < 2 or i % junta == 0 or i == len(c): self.pasos.append((s, si, no))
        self._si, self._no = si, no

    def precision(self): return [(s, a / (a + b) if a + b else 1.0) for s, a, b in self.pasos]
    def recall(self): return [(s, a / self._si if self._si else 0.0) for s, a, _ in self.pasos]
    def f(self, beta=1.0):
        b = beta * beta
        return [(s, (1 + b) * (p * r) / (b * p + r) if p + r else 0.0) for (s, p), (_, r) in zip(self.precision(), self.recall())]
    def roc(self): return [(0.0, 0.0), *((b / self._no if self._no else 0.0, r) for (_, _, b), (_, r) in zip(self.pasos, self.recall())), (1.0, 1.0)]
    def pr(self): ps = self.precision(); return [(0.0, ps[0][1]), *((r, p) for (_, r), (_, p) in zip(self.recall(), ps))]
    def area_roc(self): return _area(self.roc())
    def area_pr(self): return _area(self.pr())


def _area(c): return suma((x2 - x1) * (y2 + y1) / 2.0 for (x1, y1), (x2, y2) in zip(c, c[1:]))
