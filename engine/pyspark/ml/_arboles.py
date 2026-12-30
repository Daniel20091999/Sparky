"""Cómo crece un árbol de decisión, y con él los bosques y los árboles en cadena (GBT).

En cada nodo se prueban todos los cortes de todas las variables y se queda el que mejor separa. Es el mismo recorrido que hace Spark, con los mismos desempates.
"""
import bisect
import math

from pyspark.errors import IllegalArgumentException, NoSimulado
from pyspark.ml._azar import Java, Poisson, Xor, orden
from pyspark.ml._comun import DeModelo, columna, con, exige, pide_libre
from pyspark.ml._optimos import _log1p_exp, suma
from pyspark.ml._predictores import DOBLE
from pyspark.ml.linalg import DenseVector, SparseVector, Vector
from pyspark.sql import _expr as X

PEOR = -1.7976931348623157e308
EPS = 2.220446049250313e-16


# ---------------------------------------------------------------- Lo mezclado que está un grupo
class _DeClases:
    """Cuántas filas hay de cada clase, y al final cuántas filas en total sin contar pesos."""
    def __init__(self, k, entropia): self.k, self.n, self.entropia = k, k + 1, entropia
    def pon(self, s, y, veces, w): s[int(y)] += veces * w; s[-1] += veces
    def cuenta(self, s): return suma(s[:-1])

    def impureza(self, s):
        t = self.cuenta(s)
        if not t: return 0.0
        if self.entropia:
            r = 0.0
            for x in s[:-1]:
                if x: r -= x / t * (math.log(x / t) / math.log(2))
            return r
        r = 1.0
        for x in s[:-1]: r -= x / t * (x / t)
        return r

    def dice(self, s):
        if not self.cuenta(s): return 0.0
        return float(max(range(self.k), key=lambda i: s[i]))

    def centro(self, s): return self.impureza(s) if self.k > 2 else s[1]


class _DeNumeros:
    """Cuántas filas, la suma, la suma de cuadrados y las filas sin pesos: con eso basta para la varianza."""
    n = 4
    def pon(self, s, y, veces, w): p = veces * w; s[0] += p; s[1] += p * y; s[2] += p * y * y; s[3] += veces
    def cuenta(self, s): return s[0]
    def impureza(self, s): return (s[2] - s[1] * s[1] / s[0]) / s[0] if s[0] else 0.0
    def dice(self, s): return s[1] / s[0] if s[0] else 0.0
    centro = dice


# ---------------------------------------------------------------- Un nodo
class Nodo:
    """Un punto del árbol. Con izq y der pregunta algo; sin ellos es una hoja y responde."""
    __slots__ = ("dice", "impureza", "datos", "gana", "izq", "der", "var", "corte", "cats", "hoja")
    def __init__(self, dice, impureza, datos): self.dice, self.impureza, self.datos, self.izq = dice, impureza, datos, None

    def baja(self, v):
        n = self
        while n.izq is not None: n = n.izq if (v[n.var] <= n.corte if n.cats is None else v[n.var] in n.cats) else n.der
        return n

    def nodos(self): return 1 if self.izq is None else 1 + self.izq.nodos() + self.der.nodos()
    def hondo(self): return 0 if self.izq is None else 1 + max(self.izq.hondo(), self.der.hondo())
    def hojas(self): return [self] if self.izq is None else self.izq.hojas() + self.der.hojas()

    def pinta(self, s):
        p = " " * s
        if self.izq is None: return f"{p}Predict: {X.txt_double(self.dice)}\n"
        c = None if self.cats is None else "{" + ",".join(X.txt_double(float(x)) for x in sorted(self.cats)) + "}"
        si, no = (f"<= {X.txt_double(self.corte)}", f"> {X.txt_double(self.corte)}") if c is None else (f"in {c}", f"not in {c}")
        return f"{p}If (feature {self.var} {si})\n{self.izq.pinta(s + 1)}{p}Else (feature {self.var} {no})\n{self.der.pinta(s + 1)}"

    def guarda(self): return [self.dice, self.impureza, self.datos] + ([] if self.izq is None else [self.gana, self.var, self.corte, self.cats and sorted(self.cats), self.izq.guarda(), self.der.guarda()])
    @staticmethod
    def de(d):
        n = Nodo(*d[:3])
        if len(d) > 3: n.gana, n.var, n.corte, n.cats, n.izq, n.der = d[3], d[4], d[5], None if d[6] is None else set(d[6]), Nodo.de(d[7]), Nodo.de(d[8])
        return n


class _Creciendo:
    __slots__ = ("arbol", "id", "nivel", "filas", "datos", "impureza", "gana", "izq", "der", "corte", "vale")
    def __init__(self, arbol, nivel, filas, datos=None, impureza=None): self.arbol, self.nivel, self.filas, self.datos, self.impureza, self.izq, self.vale = arbol, nivel, filas, datos, impureza, None, True


# ---------------------------------------------------------------- Los cortes posibles
class Plano:
    """Lo que se decide antes de empezar: en qué tramos se parte cada variable y cuántas se miran en cada nodo."""
    def __init__(self, o, ps, cats, clases, arboles, subconjunto):
        n = sum(map(len, ps))
        if not n: raise IllegalArgumentException("", "DecisionTree requires size of input RDD > 0, but was given by empty one.")
        self.o, self.k, self.cats, self.arboles = o, clases, cats, arboles
        self.nv = nv = len(next(v for p in ps for _, _, v in p))
        exige(nv > 0, "DecisionTree requires number of features > 0, but was given an empty features vector")
        tope = min(o.getMaxBins(), n)
        if cats:
            m = max(cats.values())
            exige(m <= tope, f"DecisionTree requires maxBins (= {tope}) to be at least as large as the number of values in each categorical feature, but categorical feature "
                             f"{next(i for i, c in cats.items() if c == m)} has {m} values. Consider removing this and other categorical features with a large number of values, or add more training examples.")
        exige(clases == 0 or clases >= 2, f"DecisionTree Strategy for Classification must have numClasses >= 2, but numClasses = {clases}.")
        self.peso = suma(suma(w for _, w, _ in p) for p in ps)
        if n > max(tope * tope, 10000): raise NoSimulado("Entrenar árboles con más de 10.000 filas")
        libres = math.floor(math.log(tope // 2 + 1) / math.log(2.0) + 1) if clases > 2 else 0
        self.sueltas = {i for i, c in cats.items() if 1 < c <= libres}
        self.tramos, self.cortes = [], []
        filas = [[(y, w, v.lista() if isinstance(v, Vector) else v) for y, w, v in p] for p in ps]
        for i in range(nv):
            if i in self.sueltas:
                self.cortes.append([{j for j in range(cats[i]) if s >> j & 1} for s in range(1, 1 << cats[i] - 1)])
                self.tramos.append(len(self.cortes[i]))
            elif i in cats: self.cortes.append([]); self.tramos.append(cats[i] if cats[i] > 1 else tope)
            else: self.cortes.append(self._corta(filas, i, tope - 1)); self.tramos.append(len(self.cortes[i]) + 1)
        self.filas = [[(y, w, self._tramea(v)) for y, w, v in p] for p in filas]
        s = subconjunto.lower()
        if s == "auto": s = "all" if arboles == 1 else "sqrt" if clases else "onethird"
        self.miro = {"all": lambda: nv, "sqrt": lambda: math.ceil(math.sqrt(nv)), "log2": lambda: max(1, math.ceil(math.log(nv) / math.log(2))), "onethird": lambda: math.ceil(nv / 3.0)}.get(
            s, lambda: min(int(s), nv) if s.isdigit() else math.ceil(float(s) * nv))()

    def _corta(self, filas, i, cuantos):
        veces, n = {}, 0
        for p in filas:
            for _, w, v in p:
                if v[i]: veces[v[i]] = veces.get(v[i], 0.0) + w; n += 1
        if not veces: return []
        falta = self.peso - suma(veces.values())
        if falta > EPS * n * 100: veces[0.0] = falta
        c = sorted(veces.items())
        if len(c) - 1 <= cuantos: return [(a[0] + b[0]) / 2.0 for a, b in zip(c, c[1:])]
        paso = self.peso / (cuantos + 1)
        sal, lleva, meta = [], c[0][1], paso
        for (a, _), (b, w) in zip(c, c[1:]):
            antes, lleva = lleva, lleva + w
            if abs(antes - meta) < abs(lleva - meta): sal.append((a + b) / 2.0); meta += paso
        return sal

    def _tramea(self, v):
        r = []
        for i, x in enumerate(v):
            if i in self.cats:
                if not 0 <= x < self.cats[i]:
                    raise IllegalArgumentException("", f"DecisionTree given invalid data: Feature {i} is categorical with values in {{0,...,{self.cats[i] - 1}, but a data point gives it value {X.txt_double(x)}.")
                r.append(int(x))
            else: r.append(bisect.bisect_left(self.cortes[i], x))
        return r

    # ------------------------------------------------------------ Crecer
    def crece(self, semilla, sorteo, filas=None):
        """Los árboles. sorteo[partición][fila] dice cuántas veces entra esa fila en cada uno."""
        o, filas = self.o, filas or self.filas
        c = _DeClases(self.k, o.getImpurity().lower() == "entropy") if self.k else _DeNumeros()
        hondo, azar = o.getMaxDepth(), Java(semilla)
        copas = [_Creciendo(a, 0, [[i for i, v in enumerate(s) if v[a]] for s in sorteo]) for a in range(self.arboles)]
        pila = copas[::-1]
        while pila:
            grupo = {}
            for n in pila: grupo.setdefault(n.arbol, []).append((n, self._elige(azar)))
            pila = []
            for a in orden(list(grupo)):
                for n, variables in grupo[a]:
                    self._parte(n, variables, c, filas, sorteo)
                    if n.gana <= 0 or n.nivel == hondo: continue
                    var, corte, izq, der = n.corte
                    va = (lambda t: t in corte) if isinstance(corte, set) else (lambda t: t <= corte)
                    lados = [[], []]
                    for f, p in zip(filas, n.filas):
                        l = [], []
                        for i in p: l[0 if va(f[i][2][var]) else 1].append(i)
                        lados[0].append(l[0]); lados[1].append(l[1])
                    n.izq, n.der = (_Creciendo(a, n.nivel + 1, l, s, c.impureza(s)) for l, s in zip(lados, (izq, der)))
                    for h in (n.izq, n.der):
                        if n.nivel + 1 < hondo and abs(h.impureza) >= EPS: pila.insert(0, h)
        poda = o._de("pruneTree") if o.hasParam("pruneTree") else True
        return [self._acaba(n, c, poda) for n in copas]

    def _elige(self, azar):
        if self.miro == self.nv: return range(self.nv)
        r, x = list(range(self.miro)), Xor(azar.largo())
        for i in range(self.miro, self.nv):
            j = int(x.siguiente() * (i + 1))
            if j < self.miro: r[j] = i
        return r

    def _parte(self, n, variables, c, filas, sorteo):
        total, tablas = [0.0] * c.n, [[[0.0] * c.n for _ in range(self.tramos[v])] for v in variables]
        for q, (f, p) in enumerate(zip(filas, n.filas)):
            if not p: continue
            t1, tb = ([0.0] * c.n, [[[0.0] * c.n for _ in t] for t in tablas]) if q else (total, tablas)
            for i in p:
                y, w, ts = f[i]
                veces = sorteo[q][i][n.arbol]
                c.pon(t1, y, veces, w)
                for v, t in zip(variables, tb):
                    if v in self.sueltas:
                        for s, izq in enumerate(self.cortes[v]):
                            if ts[v] in izq: c.pon(t[s], y, veces, w)
                    else: c.pon(t[ts[v]], y, veces, w)
            if q:
                for j, x in enumerate(t1): total[j] += x
                for t, u in zip(tablas, tb):
                    for r, z in zip(t, u):
                        if z[-1]:
                            for j, x in enumerate(z): r[j] += x
        o = self.o
        minimo, peso, gana = o.getMinInstancesPerNode(), o.getMinWeightFractionPerNode() * self.peso, o.getMinInfoGain()
        mejor = None

        def mide(izq, der):
            if n.datos is None: n.datos = [a + b for a, b in zip(izq, der)]; n.impureza = c.impureza(n.datos)
            if izq[-1] < minimo or der[-1] < minimo: return PEOR
            a, b = c.cuenta(izq), c.cuenta(der)
            if a < peso or b < peso: return PEOR
            g = n.impureza - a / (a + b) * c.impureza(izq) - b / (a + b) * c.impureza(der)
            return PEOR if g < gana else g
        for v, t in zip(variables, tablas):
            m = None
            if v in self.sueltas: opciones = [(self.cortes[v][i], izq, [a - b for a, b in zip(total, izq)]) for i, izq in enumerate(t)]
            else:
                en = sorted(range(len(t)), key=lambda i: c.centro(t[i]) if c.cuenta(t[i]) else -PEOR) if v in self.cats else range(len(t))
                lleva, todo, opciones = [0.0] * c.n, [suma(s[j] for s in (t[i] for i in en)) for j in range(c.n)], []
                for q, i in enumerate(en[:-1] if v in self.cats else range(len(t) - 1)):
                    lleva = [a + b for a, b in zip(lleva, t[i])]
                    opciones.append((set(en[:q + 1]) if v in self.cats else i, lleva, [a - b for a, b in zip(todo, lleva)]))
            for corte, izq, der in opciones:
                g = mide(izq, der)
                if m is None or g > m[0]: m = g, (v, corte, izq, der)
            if m and (mejor is None or m[0] > mejor[0]): mejor = m
        if n.datos is None: n.datos, n.impureza = total, c.impureza(total)
        n.gana, n.corte = mejor or (PEOR, None)
        n.vale = n.gana != PEOR

    def _acaba(self, n, c, poda):
        s = n.datos
        if n.izq is None: return Nodo(c.dice(s), n.impureza if n.vale else -1.0, s)
        a, b = self._acaba(n.izq, c, poda), self._acaba(n.der, c, poda)
        r = Nodo(c.dice(s), n.impureza, s)
        if poda and a.izq is None and b.izq is None and a.dice == b.dice: return r
        r.gana, r.izq, r.der, r.var = n.gana, a, b, n.corte[0]
        r.cats, r.corte = (n.corte[1], None) if isinstance(n.corte[1], set) else (None, self.cortes[r.var][n.corte[1]])
        return r

    def baja(self, nodo, ts):
        """Lo mismo que Nodo.baja, con la fila ya en tramos."""
        while nodo.izq is not None:
            t = ts[nodo.var]
            nodo = nodo.izq if (t < len(self.cortes[nodo.var]) and self.cortes[nodo.var][t] <= nodo.corte if nodo.cats is None else t in nodo.cats) else nodo.der
        return nodo


# ---------------------------------------------------------------- Bosques y cadenas
def sortea(filas, parte, arboles, repite, semilla):
    """Qué filas ve cada árbol: con repetición (bootstrap), una parte o todas."""
    sal = []
    for i, p in enumerate(filas):
        if repite: z = Poisson(parte, semilla + i + 1); sal.append([[z.saca() for _ in range(arboles)] for _ in p])
        elif parte == 1.0: sal.append([[1] * arboles for _ in p])
        else: x = Xor(semilla + i + 1); sal.append([[int(x.siguiente() < parte) for _ in range(arboles)] for _ in p])
    return sal


def bosque(o, ps, cats, clases, arboles=1, subconjunto="all", parte=1.0, repite=False):
    p, s = Plano(o, ps, cats, clases, arboles, subconjunto), o.getSeed()
    return p.crece(s, sortea(p.filas, parte, arboles, repite, s)), p.nv


PERDIDAS = {"logistic": (lambda p, y: 2.0 * _log1p_exp(-2.0 * y * p), lambda p, y: -4.0 * y / (1.0 + _e(2.0 * y * p))), "squared": (lambda p, y: (y - p) * (y - p), lambda p, y: -2.0 * (y - p)),
            "absolute": (lambda p, y: abs(y - p), lambda p, y: 1.0 if y - p < 0 else -1.0)}


def _e(x):
    try: return math.exp(x)
    except OverflowError: return math.inf


def cadena(o, ps, cats, perdida):
    """Cada árbol nuevo aprende de lo que fallan los anteriores."""
    if o._de("validationIndicatorCol"): raise NoSimulado("validationIndicatorCol")
    p, s, vueltas, paso, parte = Plano(o, ps, cats, 0, 1, o.getFeatureSubsetStrategy()), o.getSeed(), o.getMaxIter(), o.getStepSize(), o.getSubsamplingRate()
    exige(vueltas > 0, f"Gradient boosting requires numIterations > 0 but was given {vueltas}.")
    arboles, pesos = p.crece(s, sortea(p.filas, parte, 1, False, s)), [1.0]
    lleva = [[p.baja(arboles[0], t).dice * 1.0 for _, _, t in q] for q in p.filas]
    for m in range(1, vueltas):
        filas = [[(-PERDIDAS[perdida][1](v, y), w, t) for (y, w, t), v in zip(q, l)] for q, l in zip(p.filas, lleva)]
        a = p.crece(s + m, sortea(p.filas, parte, 1, False, s + m), filas)[0]
        arboles.append(a); pesos.append(paso)
        lleva = [[v + p.baja(a, t).dice * paso for (_, _, t), v in zip(q, l)] for q, l in zip(p.filas, lleva)]
    return arboles, pesos, p.nv


# ---------------------------------------------------------------- Lo que comparten los modelos
def importancias(raices, nv, por_arbol=True):
    """Cuánto ha ayudado cada variable a separar, sumando 1 entre todas."""
    total = {}
    for r in raices:
        d = {}

        def suma_de(n):
            if n.izq is None: return
            peso = suma(n.datos[:-1]) if n.hoja else n.datos[0]
            d[n.var] = d.get(n.var, 0.0) + n.gana * peso
            suma_de(n.izq); suma_de(n.der)
        suma_de(r)
        t = suma(d.values()) if por_arbol else 1.0
        if t:
            for v, x in d.items(): total[v] = total.get(v, 0.0) + x / t
    t = suma(total.values())
    return SparseVector(nv, {v: x / t if t else x for v, x in total.items()})


def marca(n, clases):
    """Apunta en cada nodo si cuenta clases o números."""
    n.hoja = clases
    if n.izq is not None: marca(n.izq, clases); marca(n.der, clases)
    return n


class UnArbol:
    @property
    def numNodes(self): return self._raiz.nodos()
    @property
    def depth(self): return self._raiz.hondo()
    @property
    def toDebugString(self): return f"{self!r}\n{self._raiz.pinta(2)}"
    @property
    def featureImportances(self): return importancias([self._raiz], self.numFeatures)
    def predictLeaf(self, value): h = self._raiz.baja(value.lista()); return float(next(i for i, x in enumerate(self._raiz.hojas()) if x is h))
    def _hoja(self, v): return self._raiz.baja(v.lista())


class VariosArboles:
    @property
    def getNumTrees(self): return len(self._raices)
    @property
    def totalNumNodes(self): return sum(r.nodos() for r in self._raices)
    @property
    def treeWeights(self): return list(self._pesos)
    @property
    def toDebugString(self): return f"{self!r}\n" + "".join(f"  Tree {i} (weight {X.txt_double(w)}):\n{r.pinta(4)}" for i, (r, w) in enumerate(zip(self._raices, self._pesos)))
    @property
    def featureImportances(self): return importancias(self._raices, self.numFeatures, self._por_arbol)
    @property
    def trees(self): return [self._copyValues(self._de_uno(r)) for r in self._raices]
    def predictLeaf(self, value): v = value.lista(); return DenseVector([float(r.hojas().index(r.baja(v))) for r in self._raices])
    def _hojas(self, v): v = v.lista(); return [r.baja(v) for r in self._raices]


def con_hoja(m, df, nueva):
    """Si se ha pedido leafCol, en qué hoja ha caído cada fila."""
    n = m.getLeafCol()
    if not n: return nueva
    pide_libre(df.schema, n)
    from pyspark.ml._comun import VECTOR
    uno = isinstance(m, UnArbol)
    return con(nueva, n, DeModelo("Leaf$$Lambda", [columna(nueva, m.getFeaturesCol())], DOBLE if uno else VECTOR, m.predictLeaf, nulo=not uno))
