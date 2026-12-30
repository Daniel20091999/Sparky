"""Lo que comparten todas las piezas de pyspark.ml: declarar parámetros, comprobar columnas, las etiquetas de las columnas y los errores de Spark."""
import math

from pyspark.errors import IllegalArgumentException, NoSimulado, Py4JJavaError, SparkRuntimeException
from pyspark.ml._parametros import CLASES, FICHAS, MODELOS
from pyspark.ml.linalg import Vector, VectorUDT
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.sql import _expr as X
from pyspark.sql._nucleo import Column
from pyspark.sql.types import BooleanType, DoubleType, NumericType

VECTOR = VectorUDT()


# ---------------------------------------------------------------- Errores
def exige(si, texto):
    if not si: raise IllegalArgumentException("", "requirement failed: " + texto)


def de_java(metodo, causa): return Py4JJavaError("", f"An error occurred while calling o99.{metodo}.\n: {causa}")
def de_spark(metodo, causa): return de_java(metodo, "org.apache.spark.SparkException: " + causa)


class Fallo(Exception):
    """Lo que se queja dentro de una fila. Fuera sale como el error de Spark."""
    def __init__(self, texto, clase="org.apache.spark.SparkException"): super().__init__(texto); self.clase = clase


# ---------------------------------------------------------------- Declarar una clase con sus parámetros
def _mayuscula(n): return n[0].upper() + n[1:]


def _parametros(C, clave, con_set=None):
    _, fabrica, sin, no_set = CLASES[clave]
    for ficha in [*fabrica, *sin.split()]:
        n = ficha.split("_")[0]
        ayuda, conv = FICHAS[ficha]
        setattr(C, n, Param(Params._dummy(), n, ayuda, getattr(TypeConverters, conv)))
        def lee(self, _n=n): return self.getOrDefault(_n)
        def pone(self, value, _n=n): return self._set(**{_n: value})
        if "get" + _mayuscula(n) not in C.__dict__ and not isinstance(getattr(C, "get" + _mayuscula(n), None), property): setattr(C, "get" + _mayuscula(n), lee)
        if (n in con_set if con_set is not None else n not in no_set.split()) and "set" + _mayuscula(n) not in C.__dict__: setattr(C, "set" + _mayuscula(n), pone)
    C._fabrica = {k.split("_")[0]: v for k, v in fabrica.items()}


def _de_fabrica(o):
    for n, v in o._fabrica.items(): o._setDefault(**{n: o.uid + v[1:] if v == "@__output" else hash(type(o).__name__) if v == "@seed" else v})


def declara(clave):
    """Pone en una clase los parámetros que tiene en Spark, con su get, su set y su valor de fábrica."""
    args = CLASES[clave][0].split()

    def hace(C):
        _parametros(C, clave)

        def comprueba(self, donde, a, k):
            if a: raise TypeError("Method %s forces keyword arguments." % donde)
            for n in k:
                if n not in args: raise TypeError(f"{C.__name__}.{donde}() got an unexpected keyword argument '{n}'")

        def __init__(self, *a, **k):
            comprueba(self, "__init__", a, k)
            super(C, self).__init__()
            _de_fabrica(self)
            self._set(**k)

        def setParams(self, *a, **k): comprueba(self, "setParams", a, k); return self._set(**k)
        C.__init__, C.setParams = __init__, setParams
        return C
    return hace


def declara_modelo(clave, de):
    """Lo mismo para un modelo, que tiene los parámetros de quien lo entrenó pero deja cambiar pocos."""
    def hace(C):
        _parametros(C, de, MODELOS[clave].split())
        antes = C.__dict__.get("__init__")

        def __init__(self, *a, **k):
            super(C, self).__init__()
            _de_fabrica(self)
            if antes: antes(self, *a, **k)
        C.__init__ = __init__
        return C
    return hace


# ---------------------------------------------------------------- ¿Valen los valores?
def _entre(a, b): return lambda v: a <= v <= b
def _en(*vs): return lambda v: v in vs
def _en_min(*vs): return lambda v: v.lower() in vs
def cortes_bien(s): return len(s) > 2 and all(a < b for a, b in zip(s, s[1:]))


def _subconjunto(v):
    if v.lower() in ("auto", "all", "onethird", "sqrt", "log2"): return True
    try: return int(v) > 0
    except ValueError: pass
    try: return 0 < float(v) <= 1
    except ValueError: return False


_VALE = {"regParam": lambda v: v >= 0, "tol": lambda v: v >= 0, "maxIter": lambda v: v >= 0, "elasticNetParam": _entre(0, 1), "threshold": _entre(0, 1), "numTrees": lambda v: v >= 1, "maxDepth": _entre(0, 30),
         "maxBins": lambda v: v >= 2, "minInstancesPerNode": lambda v: v >= 1, "minInfoGain": lambda v: v >= 0, "minWeightFractionPerNode": lambda v: 0 <= v < 0.5, "subsamplingRate": lambda v: 0 < v <= 1,
         "stepSize": lambda v: 0 < v <= 1, "k": lambda v: v > 1, "initSteps": lambda v: v > 0, "initMode": _en("random", "k-means||"), "stringOrderType": _en("frequencyDesc", "frequencyAsc", "alphabetDesc", "alphabetAsc"),
         "strategy": _en("mean", "median", "mode"), "splits": cortes_bien, "splitsArray": lambda v: all(map(cortes_bien, v)), "numBuckets": lambda v: v >= 2, "numBucketsArray": lambda v: all(x >= 2 for x in v),
         "relativeError": _entre(0, 1), "family": _en_min("auto", "binomial", "multinomial"), "loss": _en("squaredError", "huber"), "epsilon": lambda v: v > 1, "featureSubsetStrategy": _subconjunto,
         "numBins": lambda v: v >= 0, "beta": lambda v: v > 0, "metricLabel": lambda v: v >= 0, "thresholds": lambda v: all(x >= 0 for x in v) and sum(x == 0 for x in v) <= 1}


def java(v):
    """Un valor como lo escribe Scala."""
    return "[" + ",".join(map(java, v)) + "]" if isinstance(v, list) else str(v).lower() if isinstance(v, bool) else X.txt_double(v) if isinstance(v, float) else str(v)


def valida(o, **mas):
    """Spark comprueba los valores al usarlos, no al ponerlos."""
    for p, v in o._paramMap.items():
        vale = mas.get(p.name) or getattr(o, "_vale", {}).get(p.name) or _VALE.get(p.name)
        if v is None or vale and not vale(v): raise IllegalArgumentException("", f"{o.uid} parameter {p.name} given invalid value {'null' if v is None else java(v)}.")


# ---------------------------------------------------------------- Columnas
def campo(esq, n):
    f = next((f for f in esq if f.name.lower() == n.lower()), None)
    if f is None:
        raise IllegalArgumentException("FIELD_NOT_FOUND", f"No such struct field `{n}` in {', '.join(f'`{c}`' for c in esq.names)}.", "42704")
    return f


def _clase_tipo(t): return f"class org.apache.spark.sql.types.{type(t).__name__}" + ("" if hasattr(t, "elementType") or hasattr(t, "fields") or hasattr(t, "precision") else "$")


def pide_vector(esq, n):
    t = campo(esq, n).dataType
    exige(isinstance(t, VectorUDT), f"Column {n} must be of type class org.apache.spark.ml.linalg.VectorUDT:{VectorUDT.CAMPOS.simple} but was actually {_clase_tipo(t)}:{t.simple}.")


def pide_numero(esq, n):
    t = campo(esq, n).dataType
    exige(isinstance(t, NumericType), f"Column {n} must be of type numeric but was actually of type {t.simple}.")


def pide_libre(esq, n, texto="Column {} already exists."): exige(not n or n not in esq.names, texto.format(n))


# ---------------------------------------------------------------- Las etiquetas de una columna: ml_attr
def etiqueta(f):
    """Lo que se sabe de una columna suelta: si son categorías, cuáles. None si nadie lo ha dicho."""
    a = (f.metadata or {}).get("ml_attr")
    return None if a is None or "num_attrs" in a or "attrs" in a else dict(a)


def grupo(f):
    """(cuántos números lleva el vector, qué se sabe de cada uno). -1 si no se sabe."""
    a = (f.metadata or {}).get("ml_attr") or {}
    if "attrs" not in a: return a.get("num_attrs", -1), None
    fs = sorted((dict(x, type=t) for t, xs in a["attrs"].items() for x in xs), key=lambda x: x["idx"])
    return len(fs), [{k: v for k, v in x.items() if k != "idx"} for x in fs]


def de_grupo(attrs):
    g = {}
    for i, a in enumerate(attrs): g.setdefault(a.get("type", "numeric"), []).append({**{k: v for k, v in a.items() if k != "type"}, "idx": i})
    return {"ml_attr": {"num_attrs": len(attrs), "attrs": {t: g[t] for t in ("nominal", "binary", "numeric") if t in g}}}


def de_tantos(n): return {"ml_attr": {"num_attrs": n}}
def cuantas(a): return 2 if a.get("type") == "binary" else len(a["vals"]) if "vals" in a else a.get("num_vals")


def categorias(f):
    """De un vector: {posición: cuántas categorías} para las que no son números corrientes."""
    sal = {}
    for i, a in enumerate(grupo(f)[1] or []):
        if a.get("type") in ("nominal", "binary"):
            if (n := cuantas(a)) is None: raise IllegalArgumentException("", f"Feature {i} is marked as Nominal (categorical), but it does not have the number of values specified.")
            sal[i] = n
    return sal


# ---------------------------------------------------------------- Calcular una columna fila a fila
class DeModelo(X.Fun):
    """Lo que un modelo calcula en cada fila. Como en Spark, si nadie pide esa columna, no se calcula."""
    puede_saltar = True

    def __init__(self, quien, hijos, tipo, fn, propaga=False, nulo=True, firma="", fija=False):
        super().__init__("UDF", hijos, tipo, fn, propaga=propaga, nulo=nulo)
        self.quien, self.firma, self.fija = quien, firma, fija

    def azarosa(self): return self.fija          # las que Spark marca como no deterministas: ningún filtro pasa por debajo

    def ev(self, f):
        try: return super().ev(f)
        except Fallo as e:
            raise de_spark("showString", f"[FAILED_EXECUTE_UDF] User defined function (`{self.quien}`: {self.firma}) failed due to: {e.clase}: {e}. SQLSTATE: 39000") from None


STRUCT = VectorUDT.CAMPOS.simple


def columna(df, n):
    """df[n], sin mirar mayúsculas."""
    return df[campo(df.schema, n).name]._e


def con(df, nueva, e, notas=None):
    """La tabla con una columna más, con sus etiquetas."""
    return df.withColumn(nueva, Column(X.Alias(e, nueva, notas)))


def a_doble(df, n):
    e = columna(df, n)
    return e if isinstance(campo(df.schema, n).dataType, DoubleType) else X.Cast(e, DoubleType())


# ---------------------------------------------------------------- Leer los datos para entrenar
def queja(texto): return SparkRuntimeException("USER_RAISED_EXCEPTION", texto, "P0001")


def _etiqueta_bien(v, clases, clasifica):
    if v is None or v != v: raise queja("Labels MUST NOT be Null or NaN")
    if not clasifica:
        if math.isinf(v): raise queja(f"Labels MUST NOT be Infinity, but got {X.txt_double(v)}")
        return v
    if clases == 2 and v not in (0, 1): raise queja(f"Labels MUST be in {{0, 1}}, but got {X.txt_double(v)}")
    n = clases or 2147483647
    if v < 0 or v >= n: raise queja(f"Labels MUST be in [0, {n}), but got {X.txt_double(v)}")
    if v != int(v): raise queja(f"Labels MUST be Integers, but got {X.txt_double(v)}")
    return v


def _vector_bien(v):
    if v is None: raise queja("Vectors MUST NOT be Null")
    if any(x != x or x in (math.inf, -math.inf) for x in v._v): raise queja(f"Vector values MUST NOT be NaN or Infinity, but got {v.java()}")
    return v


def _peso_bien(v):
    if v is None or v != v: raise queja("Weights MUST NOT be Null or NaN")
    if v < 0 or v == math.inf: raise queja(f"Weights MUST NOT be Negative or Infinity, but got {X.txt_double(v)}")
    return v


def leer(df, cols, nombre="fit"):
    """Las particiones con esas columnas, ya calculadas. cols son expresiones."""
    return df.select(*[Column(X.Alias(c, f"c{i}")) for i, c in enumerate(cols)])._ejecutar(nombre)


def instancias(o, df, clasifica, clases=None):
    """Por particiones: (etiqueta, peso, vector) de cada fila, comprobados."""
    w = o._de("weightCol")
    ps = leer(df, [a_doble(df, o._de("labelCol")), a_doble(df, w) if w else X.Lit(1.0), columna(df, o._de("featuresCol"))])
    return [[(_etiqueta_bien(y, clases, clasifica), _peso_bien(p), _vector_bien(v)) for y, p, v in q] for q in ps]


def cuantas_clases(o, df, tope=100):
    """Cuántas clases hay: lo dice la etiqueta de la columna o, si no, el valor más alto."""
    a = etiqueta(campo(df.schema, o._de("labelCol")))
    if a and a.get("type") in ("nominal", "binary") and (n := cuantas(a)): return n
    n = o._de("labelCol")
    vs = [_etiqueta_bien(y, tope, True) for p in leer(df, [a_doble(df, n)]) for y, in p]
    if not vs: raise de_spark("fit", "ML algorithm was given empty dataset.")
    return int(max(vs)) + 1


class Medidas:
    """Media, desviación, máximo y mínimo de cada posición de los vectores, sumando como lo hace Spark: los ceros se cuentan aparte."""
    def __init__(self): self.n, self.total, self.cuadrado, self.m, self.d, self.w, self.mx, self.mn = None, 0.0, 0.0, [], [], [], [], []

    def mas(self, v, w=1.0):
        if not w: return
        if self.n is None: k = self.n = len(v); self.m, self.d, self.w, self.mx, self.mn = [0.0] * k, [0.0] * k, [0.0] * k, [-math.inf] * k, [math.inf] * k
        exige(len(v) == self.n, f"Dimensions mismatch when adding new sample. Expecting {self.n} but got {len(v)}.")
        for i, x in v.pares() if isinstance(v, Vector) else enumerate(v):
            if x:
                a, s = self.m[i], self.w[i]
                b = self.m[i] = a + w * (x - a) / (s + w)
                self.d[i] += w * (x - b) * (x - a)
                self.w[i] = s + w
                if x > self.mx[i]: self.mx[i] = x
                if x < self.mn[i]: self.mn[i] = x
        self.total += w; self.cuadrado += w * w

    def junta(self, o):
        if o.n is None: return self
        if self.n is None: return o
        for i in range(self.n):
            a, b = self.w[i], o.w[i]
            if t := a + b:
                dif = o.m[i] - self.m[i]
                self.d[i] += o.d[i] + dif * dif * a * b / t
                self.m[i] += dif * b / t
                self.w[i] = t
            self.mx[i], self.mn[i] = max(self.mx[i], o.mx[i]), min(self.mn[i], o.mn[i])
        self.total += o.total; self.cuadrado += o.cuadrado
        return self

    def _hay(self): exige(self.n is not None and self.total > 0, "Nothing has been added to this summarizer.")
    def media(self): self._hay(); return [m * (w / self.total) for m, w in zip(self.m, self.w)]

    def varianza(self):
        self._hay()
        den = self.total - self.cuadrado / self.total
        if den <= 0: return [0.0] * self.n
        return [max((d + m * m * w * (self.total - w) / self.total) / den, 0.0) for d, m, w in zip(self.d, self.m, self.w)]

    def desviacion(self): return [math.sqrt(v) for v in self.varianza()]
    def maximo(self): self._hay(); return [max(x, 0.0) if w < self.total else x for x, w in zip(self.mx, self.w)]
    def minimo(self): self._hay(); return [min(x, 0.0) if w < self.total else x for x, w in zip(self.mn, self.w)]


def medidas(particiones):
    """De una lista de particiones de (vector, peso)."""
    t = Medidas()
    for p in particiones:
        m = Medidas()
        for v, w in p: m.mas(v, w)
        t = t.junta(m)
    return t


def sin_simular(modulo, nombres):
    """Lo que existe en Spark y aquí no: al nombrarlo, avisa."""
    def __getattr__(n):
        if n in nombres: raise NoSimulado(f"{modulo}.{n}")
        raise AttributeError(f"module '{modulo}' has no attribute '{n}'")
    return __getattr__


def algo(t): return isinstance(t, (NumericType, BooleanType))
