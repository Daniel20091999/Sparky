"""RDD: particiones, linaje, mezclas (shuffle), cache y tareas.

Dos pisos, como en PySpark. Abajo, `Nodo`: cada paso del linaje, con sus padres y la receta de cada particion.
Arriba, `RDD`: los metodos. Las operaciones seguidas en Python se funden en un solo nodo (`PipelinedRDD`), y su funcion
viaja a cada tarea dentro de un Paquete: por eso una tarea nunca cambia una variable del driver.
"""
import bisect
import contextlib
import copy
import functools
import heapq
import io
import math
import operator
import os
import random
import re
import sys
import traceback
import uuid
from collections import defaultdict
from itertools import chain, islice

from pyspark import accumulators
from pyspark._viaje import Paquete, portable_hash
from pyspark.errors import NoSimulado, PySparkException, PySparkRuntimeError, Py4JJavaError, PythonException
from pyspark.statcounter import StatCounter
from pyspark.storagelevel import StorageLevel
from pyspark.taskcontext import TaskContext

AQUI = os.path.dirname(os.path.abspath(__file__))


def _registro():
    from pyspark.sql._nucleo import Registro
    return Registro


# ---------------------------------------------------------------- Llamadas del alumno
class _Llamada:
    nombre = None          # el metodo que ha llamado el alumno: los que ese usa por dentro no cuentan
    sincero = False


def _sitio():
    """Donde esta la llamada: fichero y linea del codigo del alumno."""
    f = sys._getframe(1)
    while f and f.f_code.co_filename.startswith(AQUI): f = f.f_back
    return f"{f.f_code.co_filename}:{f.f_lineno}" if f else "<unknown>:0"


def _publica(m):
    @functools.wraps(m)
    def llamada(self, *a, **k):
        if _Llamada.nombre: return m(self, *a, **k)
        self.ctx._sesion._viva()
        _Llamada.nombre = m.__name__
        try: r = m(self, *a, **k)
        finally: _Llamada.nombre = None
        if r is not self and isinstance(r[0] if isinstance(r, list) and r else r, RDD): _registro().transformaciones += 1
        return r
    return llamada


def _java(causa, metodo="z:org.apache.spark.api.python.PythonRDD.collectAndServe"): return Py4JJavaError("", f"An error occurred while calling {metodo}.\n: {causa}")


# ---------------------------------------------------------------- Tareas
def _ha_fallado(e):
    """El error de una tarea, con la parte del recorrido que es del alumno."""
    if isinstance(e, (NoSimulado, Py4JJavaError)): return e
    pasos = [p for p in traceback.extract_tb(e.__traceback__) if not p.filename.startswith((AQUI, "<frozen"))]
    return PythonException("", "An exception was thrown from the Python worker:\nTraceback (most recent call last):\n" + "".join(f'  File "{p.filename}", line {p.lineno}, in {p.name}\n' for p in pasos)
                           + _como_se_llama("".join(traceback.format_exception_only(e)).rstrip()))


def _como_se_llama(t): return re.sub(r"^pyspark\.errors\.(?=PySpark)", "pyspark.errors.exceptions.base.", t)


def _etapa(n, nombre, tareas): return {"id": n, "nombre": nombre, "tareas": tareas, "hechas": 0, "fallos": 0}


def _tarea(sc, etapa, parte, f):
    """Una tarea: ve sus propias copias de todo, lo que imprime se queda en su maquina y, si falla, se repite cuando el master lo permite."""
    for intento in range(sc._intentos):
        t = TaskContext(); sc._n_tareas += 1
        t._parte, t._intento, t._etapa, t._numero = parte, intento, etapa["id"], sc._n_tareas - 1
        antes, accumulators._de_la_tarea, TaskContext._taskContext = (accumulators._de_la_tarea, TaskContext._taskContext), {}, t
        try:
            with contextlib.redirect_stdout(io.StringIO()): r = f()
        except Exception as e: fallo = e; etapa["fallos"] += 1; continue
        finally: suyos, (accumulators._de_la_tarea, TaskContext._taskContext) = accumulators._de_la_tarea, antes
        for aid, a in suyos.items(): accumulators._REGISTRO[aid].add(a._value)          # solo suman las tareas que acaban bien
        etapa["hechas"] += 1
        return r
    raise _ha_fallado(fallo) from None


class Nodo:
    """Un paso del linaje. `calcula(k)` da los elementos de la particion k."""
    mezcla = False

    def __init__(self, sc, nombre, padres, partes, calcula, sitio, reparto=None):
        self.sc, self.nombre, self.padres, self._partes, self.calcula, self.sitio, self.reparto = sc, nombre, padres, partes, calcula, sitio, reparto
        self.id, sc._n_rdds = sc._n_rdds, sc._n_rdds + 1
        self.nivel, self.guardado, self.fijo, self.pide, self.apodo, self.fichero = None, {}, None, None, None, None

    @property
    def partes(self): return self._partes if isinstance(self._partes, int) else self._partes()
    def __str__(self): return f"{self.apodo + ' ' if self.apodo else ''}{self.nombre}[{self.id}] at {self.sitio}"
    def listo(self, ks): return self.fijo is not None or self.nivel and all(k in self.guardado for k in ks)
    def antes(self): ...

    def dame(self, k):
        if self.fijo is not None: return iter(self.fijo[k].abrir())
        if not self.nivel: return self.calcula(k)
        if k not in self.guardado: self.guardado[k] = Paquete(list(self.calcula(k)))
        return iter(self.guardado[k].abrir())


class Fuente(Nodo):
    """Las filas de una tabla. Se calculan una vez por trabajo, fuera de las tareas: sus errores son de Spark, no de Python."""
    def antes(self): self.datos = self.lee()
    def _n(self): return len(self.lee())
    def _da(self, k): return iter(self.datos[k])


class Mezcla(Nodo):
    """La salida de un shuffle. Se escribe una vez, y sirve para los trabajos siguientes."""
    mezcla, salidas = True, None

    def escribir(self, etapa):
        padre, s = self.padres[0], [[] for _ in range(self.partes)]
        for k in range(padre.partes):
            for destino, cosas in _tarea(self.sc, etapa, k, lambda: list(padre.dame(k))): s[destino].extend(cosas)
        self.salidas = [Paquete(x) for x in s]


def _linaje(n, vistos=None):
    vistos = set() if vistos is None else vistos
    if id(n) in vistos: return
    vistos.add(id(n)); yield n
    for p in n.padres: yield from _linaje(p, vistos)


def _python(padre, func, sitio, conserva):
    """Un nodo que ejecuta una funcion de Python. La funcion se guarda ahora, con el valor que tengan ahora sus variables."""
    p = Paquete(func, funciones=True)

    def calcula(k):
        datos = padre.dame(k)
        return iter(p.abrir()(k, iter(list(datos)) if padre.nombre != "ParallelCollectionRDD" else datos))
    return Nodo(padre.sc, "PythonRDD", [padre], lambda: padre.partes, calcula, sitio, padre.reparto if conserva else None)


def _mezclas_de(n, sal, vistos):
    """Los shuffles que hay en el linaje, del mas antiguo al mas nuevo. Cada uno es una etapa, aunque ya este hecho y se salte."""
    if id(n) in vistos: return sal
    vistos.add(id(n))
    for p in n.padres: _mezclas_de(p, sal, vistos)
    if n.mezcla: sal.append(n)
    return sal


def _correr(sc, nodo, ks=None, nombre=None):
    """Un trabajo: primero las etapas que mezclan y aun no estan hechas; despues, la del resultado."""
    sc._sesion._viva()
    try: nodo.partes
    except Py4JJavaError as x: raise _java(str(x).split("\n: ", 1)[1]) from None          # aqui falla el trabajo, no quien cuenta las particiones
    ks, etapas, tareas, vistos = range(nodo.partes) if ks is None else ks, 1, 0, set()
    mezclas = _mezclas_de(nodo, [], set())
    fichas = {id(m): _etapa(sc._n_etapas + i, m.padres[0].sitio, m.padres[0].partes) for i, m in enumerate(mezclas)}
    fin = _etapa(sc._n_etapas + len(mezclas), nombre or f"{_Llamada.nombre or 'runJob'} at {_sitio()}", len(ks))
    trabajo = {"grupo": sc._grupo, "estado": "FAILED", "etapas": [*fichas.values(), fin]}
    if any(getattr(n, "de_mas", None) is not None for n in _linaje(nodo)): trabajo["tabla"] = True
    sc._trabajos.append(trabajo); sc._n_etapas = fin["id"] + 1

    def preparar(n, ks):
        nonlocal etapas, tareas
        if n.listo(ks) or id(n) in vistos: return
        vistos.add(id(n)); n.antes()
        if n.mezcla:
            if n.salidas is not None: return
            preparar(n.padres[0], range(n.padres[0].partes))
            n.escribir(fichas[id(n)]); etapas += 1; tareas += n.padres[0].partes
            return
        etapas += getattr(n, "de_mas", 0); tareas += 4 * getattr(n, "de_mas", 0)
        for p in n.padres: preparar(p, ks if p.partes == n.partes else range(p.partes))
    preparar(nodo, ks)
    r = [_tarea(sc, fin, k, lambda: list(nodo.dame(k))) for k in ks]
    trabajo["estado"] = "SUCCEEDED"
    _registro().job(_Llamada.nombre or "runJob", etapas, tareas + len(ks), None if "tabla" in trabajo else [[e["nombre"].split(" at ")[0], e["tareas"], not e["hechas"]] for e in trabajo["etapas"]])
    _guardar_puntos(nodo)
    return r


def _guardar_puntos(nodo):
    """checkpoint(): al acabar el primer trabajo, se guarda el RDD y se corta su linaje. El normal lo calcula otra vez."""
    if nodo.fijo is not None: return
    if nodo.pide is None:
        for p in nodo.padres: _guardar_puntos(p)
        return
    que, nodo.pide = nodo.pide, None
    ks = range(nodo.partes)
    if que == "local":
        faltan = [k for k in ks if k not in nodo.guardado]
        if faltan: _correr(nodo.sc, nodo, faltan)
        datos, nuevo = [nodo.guardado[k] for k in ks], "LocalCheckpointRDD"
    else:
        datos, nuevo = [Paquete(x) for x in _correr(nodo.sc, nodo)], "ReliableCheckpointRDD"
        carpeta = f"{nodo.sc._puntos}/rdd-{nodo.id}"
        os.makedirs(carpeta, exist_ok=True)
        for k, d in enumerate(datos):
            with open(f"{carpeta}/part-{k:05d}", "wb") as f: f.write(d.b)
        nodo.fichero = "file:" + ("" if carpeta.startswith("/") else "/") + carpeta
    n = Nodo(nodo.sc, nuevo, [], len(datos), lambda k: iter(datos[k].abrir()), f"{_Llamada.nombre} at {_sitio()}")
    nodo.fijo, nodo.padres = datos, [n]


# ---------------------------------------------------------------- Muestras
class _Muestra:
    """Los mismos sorteos que Spark, que aqui usa el generador de Python."""
    def __init__(self, semilla, *a): self.semilla, self.a = random.randint(0, 2**63 - 1) if semilla is None else semilla, a

    def func(self, k, it):
        r = random.Random(self.semilla ^ k)
        for _ in range(10): r.randint(0, 1)
        return self.elige(r, it)


def _poisson(r, media):
    if media < 20.0:
        tope, p, n = math.exp(-media), r.random(), 0
        while p > tope: n += 1; p *= r.random()
        return n
    p, n = r.expovariate(media), 0
    while p < 1.0: n += 1; p += r.expovariate(media)
    return n


class _Suelta(_Muestra):
    def elige(self, r, it):
        repite, fraccion = self.a
        for x in it:
            if repite: yield from [x] * _poisson(r, fraccion)
            elif r.random() < fraccion: yield x


class _Tramo(_Muestra):
    def elige(self, r, it):
        a, b = self.a
        return (x for x in it if a <= r.random() < b)


class _PorClave(_Muestra):
    def elige(self, r, it):
        repite, fracciones = self.a
        for k, v in it:
            if repite: yield from [(k, v)] * _poisson(r, fracciones[k])
            elif r.random() < fracciones[k]: yield k, v


# ---------------------------------------------------------------- RDD
class ResultIterable:
    """Los valores de una clave despues de groupByKey. Se recorre, y tiene len(); para verlos, list()."""
    def __init__(self, data): self.data, self.index, self.maxindex = data, 0, len(data)
    def __iter__(self): return iter(self.data)
    def __len__(self): return len(self.data)


ResultIterable.__module__ = "pyspark.resultiterable"


class Partitioner:
    def __init__(self, n, f): self.numPartitions, self.partitionFunc = n, f
    def __eq__(self, o): return isinstance(o, Partitioner) and self.numPartitions == o.numPartitions and self.partitionFunc == o.partitionFunc
    def __call__(self, k): return self.partitionFunc(k) % self.numPartitions


def _sin_parar(f):
    """Un StopIteration del alumno cortaria los datos en silencio: Spark lo convierte en un error."""
    def envuelta(*a, **k):
        try: return f(*a, **k)
        except StopIteration as e: raise PySparkRuntimeError("STOP_ITERATION_OCCURRED", f"Caught StopIteration thrown from user's code; failing the task: {e}")
    return envuelta


def _unir_valores(crea, junta):
    def f(it):
        d = {}
        for k, v in it: d[k] = junta(d[k], v) if k in d else crea(v)
        return iter(d.items())
    return f


_PENDIENTES = {"pipe", "saveAsPickleFile", "saveAsSequenceFile", "saveAsHadoopFile", "saveAsHadoopDataset", "saveAsNewAPIHadoopFile", "saveAsNewAPIHadoopDataset", "countApprox", "sumApprox",
               "meanApprox", "countApproxDistinct", "barrier", "withResources", "getResourceProfile", "collectWithJobGroup", "cleanShuffleDependencies"}


class RDD:
    def __init__(self, nodo, ctx, partitioner=None, serie="auto"):
        self._jrdd_, self.ctx, self.partitioner, self.is_cached, self.is_checkpointed, self._serie = nodo, ctx, partitioner, False, False, serie

    def __getattr__(self, n):
        if n in _PENDIENTES: raise NoSimulado(f"RDD.{n}()")
        raise AttributeError(f"'{type(self).__name__}' object has no attribute '{n}'")

    @property
    def _jrdd(self): return self._jrdd_
    @property
    def context(self): return self.ctx
    def id(self): return self._jrdd.id
    def __repr__(self): return str(self._jrdd)

    def __reduce_ex__(self, p):
        raise PySparkRuntimeError("RDD_TRANSFORM_ONLY_VALID_ON_DRIVER", "It appears that you are attempting to broadcast an RDD or reference an RDD from an \naction or transformation. RDD transformations and actions can only be invoked by the \n"
                                  "driver, not inside of other transformations; for example, \nrdd1.map(lambda x: rdd2.values.count() * x) is invalid because the values \ntransformation and count action cannot be performed inside of the rdd1.map \n"
                                  "transformation. For more information, see SPARK-5063.")

    # --- lo que usa el resto del simulador
    def _partes(self): return _partes_de(self)
    def _nodo(self, nombre, padres, partes, calcula, sitio, reparto=None): return Nodo(self.ctx, nombre, padres, partes, calcula, sitio, reparto)

    # --- recordar
    def persist(self, storageLevel=StorageLevel.MEMORY_ONLY):
        n = self._jrdd
        if n.nivel and n.nivel != storageLevel:
            from pyspark.errors import UnsupportedOperationException
            raise UnsupportedOperationException("", "Cannot change storage level of an RDD after it was already assigned a level")
        self.is_cached, n.nivel = True, storageLevel
        return self

    def cache(self): return self.persist()
    def unpersist(self, blocking=False): self.is_cached, self._jrdd.nivel, self._jrdd.guardado = False, None, {}; return self
    def getStorageLevel(self): return self._jrdd.nivel or StorageLevel.NONE

    def checkpoint(self):
        n = self._jrdd
        if not self.ctx._puntos: raise _java("org.apache.spark.SparkException: Checkpoint directory has not been set in the SparkContext", "o99.checkpoint")
        self.is_checkpointed = True
        if n.fijo is None: n.pide = "fijo"

    def localCheckpoint(self):
        n = self._jrdd
        if n.fijo is None: n.pide, n.nivel = "local", n.nivel or StorageLevel.MEMORY_AND_DISK

    def isCheckpointed(self): return self._jrdd.fijo is not None
    def isLocallyCheckpointed(self): return self._jrdd.pide == "local" or self._jrdd.fijo is not None and self._jrdd.fichero is None
    def getCheckpointFile(self): return self._jrdd.fichero

    # --- linaje
    def name(self): return self._jrdd.apodo
    def setName(self, name): self._jrdd.apodo = name; return self
    def getNumPartitions(self): return self._jrdd.partes

    def toDebugString(self):
        nivel = str(self._jrdd.nivel) if self._jrdd.nivel else ""

        def suyo(n):
            r = [f"{n} [{nivel}]"]
            if n.nivel and n.guardado: r.append(f"    CachedPartitions: {len(n.guardado)}; MemorySize: {float(sum(len(p.b) for p in n.guardado.values()))} B; DiskSize: 0.0 B")
            return r

        def hijos(n, pre): return [x for i, p in enumerate(n.padres) for x in dibujo(p, pre, n.mezcla, i == len(n.padres) - 1)]

        def dibujo(n, pre, mezcla, ultimo):
            if not mezcla: return [pre + x for x in suyo(n)] + hijos(n, pre)
            t = f"({n.partes})"; izq = (len(t) - 1) // 2
            este = pre.rstrip().removesuffix("|"); sig = este + ("  " if ultimo else "| ") + " " * izq + "|" + " " * (len(t) - izq)
            a, *b = suyo(n)
            return [f"{este}+-{t} {a}"] + [sig + x for x in b] + hijos(n, sig)
        n = self._jrdd; t = f"({n.partes})"; izq = (len(t) - 1) // 2
        sig, (a, *b) = " " * izq + "|" + " " * (len(t) - izq), suyo(n)
        return "\n".join([f"{t} {a}"] + [f"{sig} {x}" for x in b] + hijos(n, sig)).encode()

    # --- elemento a elemento
    def mapPartitionsWithIndex(self, f, preservesPartitioning=False): return PipelinedRDD(self, f, preservesPartitioning)

    def map(self, f, preservesPartitioning=False):
        f = _sin_parar(f)
        return self.mapPartitionsWithIndex(lambda _, it: map(f, it), preservesPartitioning)

    def flatMap(self, f, preservesPartitioning=False):
        f = _sin_parar(f)
        return self.mapPartitionsWithIndex(lambda _, it: chain.from_iterable(map(f, it)), preservesPartitioning)

    def filter(self, f):
        f = _sin_parar(f)
        return self.mapPartitionsWithIndex(lambda _, it: filter(f, it), True)

    def mapPartitions(self, f, preservesPartitioning=False): return self.mapPartitionsWithIndex(lambda _, it: f(it), preservesPartitioning)
    def keyBy(self, f): return self.map(lambda x: (f(x), x))
    def keys(self): return self.map(lambda x: x[0])
    def values(self): return self.map(lambda x: x[1])
    def mapValues(self, f): return self.map(lambda kv: (kv[0], f(kv[1])), True)
    def flatMapValues(self, f): return self.flatMap(lambda kv: ((kv[0], x) for x in f(kv[1])), True)
    def glom(self): return self.mapPartitions(lambda it: iter([list(it)]))

    def sample(self, withReplacement, fraction, seed=None):
        if not fraction >= 0: raise ValueError("Fraction must be nonnegative.")
        return self.mapPartitionsWithIndex(_Suelta(seed, withReplacement, fraction).func, True)

    def randomSplit(self, weights, seed=None):
        if not all(w >= 0 for w in weights): raise ValueError("Weights must be nonnegative")
        s, cortes = float(sum(weights)), [0.0]
        if not s > 0: raise ValueError("Sum of weights must be positive")
        for w in weights: cortes.append(cortes[-1] + w / s)
        if seed is None: seed = random.randint(0, 2**32 - 1)
        return [self.mapPartitionsWithIndex(_Tramo(seed, a, b).func, True) for a, b in zip(cortes, cortes[1:])]

    def takeSample(self, withReplacement, num, seed=None):
        if num < 0: raise ValueError("Sample size cannot be negative.")
        if num == 0 or self.getNumPartitions() == 0 or not (total := self.count()): return []
        r = random.Random(seed)
        if not withReplacement and num >= total: m = self.collect(); r.shuffle(m); return m
        f = num / total
        if withReplacement: f += (9 if num < 12 else 5) * math.sqrt(f / total)
        else: g = -math.log(5e-05) / total; f = min(1, f + g + math.sqrt(g * g + 2 * g * f))
        m = self.sample(withReplacement, f, seed).collect()
        while len(m) < num: m = self.sample(withReplacement, f, r.randint(0, 2**63 - 1)).collect()
        r.shuffle(m)
        return m[:num]

    def sampleByKey(self, withReplacement, fractions, seed=None): return self.mapPartitionsWithIndex(_PorClave(seed, withReplacement, fractions).func, True)

    def zipWithIndex(self):
        ini = [0]
        if self.getNumPartitions() > 1:
            for n in self.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()[:-1]: ini.append(ini[-1] + n)
        return self.mapPartitionsWithIndex(lambda k, it: ((v, i) for i, v in enumerate(it, ini[k])))

    def zipWithUniqueId(self):
        n = self.getNumPartitions()
        return self.mapPartitionsWithIndex(lambda k, it: ((v, i * n + k) for i, v in enumerate(it)))

    # --- juntar dos RDD
    def _en_serie(self, serie="auto"):
        """Entre Java y Python los datos viajan en lotes, y cada RDD usa los suyos. Si hacen falta otros, hay que pasar por Python."""
        if self._serie == serie: return self
        r = self.map(lambda x: x, True)
        r._serie = serie
        return r

    def union(self, other):
        if self._serie != other._serie: self, other = self._en_serie(), other._en_serie()
        a, b = self._jrdd, other._jrdd
        if a.reparto and a.reparto == b.reparto:          # repartidos igual: la particion k de uno va con la k del otro
            n = self._nodo("PartitionerAwareUnionRDD", [a, b], a.partes, lambda k: chain(list(a.dame(k)), list(b.dame(k))), "union at <unknown>:0", a.reparto)
        else:
            n = self._nodo("UnionRDD", [a, b], lambda: a.partes + b.partes, lambda k: iter(list(a.dame(k) if k < a.partes else b.dame(k - a.partes))), "union at <unknown>:0")
        return RDD(n, self.ctx, self.partitioner if self.partitioner == other.partitioner and a.partes == n.partes else None, self._serie)

    def __add__(self, other):
        if not isinstance(other, RDD): raise TypeError
        return self.union(other)

    def cartesian(self, other):
        a, b = self._jrdd, other._jrdd
        return RDD(self._nodo("CartesianRDD", [a, b], lambda: a.partes * b.partes, lambda k: ((x, y) for x in a.dame(k // b.partes) for y in b.dame(k % b.partes)), "cartesian at <unknown>:0"), self.ctx)

    def zip(self, other):
        a, b = self._jrdd, other._jrdd
        if a.partes != b.partes: raise ValueError("Can only zip with RDD which has the same number of partitions")

        def parejas(k):
            x, y = list(a.dame(k)), list(b.dame(k))
            if len(x) != len(y): raise ValueError("Can only zip RDDs with same number of elements in each partition")
            return zip(x, y)
        return RDD(self._nodo("ZippedPartitionsRDD2", [a, b], a.partes, parejas, "zip at <unknown>:0"), self.ctx)

    def intersection(self, other):
        return self.map(lambda v: (v, None)).cogroup(other.map(lambda v: (v, None))).filter(lambda kv: all(len(x) for x in kv[1])).keys()

    def subtract(self, other, numPartitions=None): return self.map(lambda x: (x, True)).subtractByKey(other.map(lambda x: (x, True)), numPartitions).keys()
    def subtractByKey(self, other, numPartitions=None): return self.cogroup(other, numPartitions).filter(lambda kv: len(kv[1][0]) and not len(kv[1][1])).flatMapValues(lambda x: x[0])
    def distinct(self, numPartitions=None): return self.map(lambda x: (x, None)).reduceByKey(lambda x, _: x, numPartitions).map(lambda x: x[0])

    # --- repartir
    def _por_defecto(self): return self.ctx.defaultParallelism if self.ctx._sesion.conf.get("spark.default.parallelism", None) else self.getNumPartitions()

    def partitionBy(self, numPartitions, partitionFunc=portable_hash):
        n = self._por_defecto() if numPartitions is None else numPartitions
        p = Partitioner(n, partitionFunc)
        if self.partitioner == p: return self

        def apartar(_, it):
            s = {}
            for k, v in it: s.setdefault(partitionFunc(k) % n, []).append((k, v))
            return iter(s.items())
        donde = f"{_Llamada.nombre} at {_sitio()}"
        antes = self.mapPartitionsWithIndex(apartar, True)._cerrar(donde)
        par = self._nodo("PairwiseRDD", [antes], lambda: antes.partes, antes.dame, donde)
        m = Mezcla(self.ctx, "ShuffledRDD", [par], n, None, "partitionBy at <unknown>:0")
        m.calcula = lambda k: iter(m.salidas[k].abrir())
        return RDD(self._nodo("MapPartitionsRDD", [m], n, m.dame, "mapPartitions at PythonRDD.scala:197", (n, partitionFunc)), self.ctx, p, "mezcla")

    def coalesce(self, numPartitions, shuffle=False):
        if not numPartitions > 0: raise ValueError("Number of partitions must be positive.")
        if not shuffle:
            a = self._jrdd
            def grupo(k):
                m, n = a.partes, c.partes
                return chain.from_iterable([list(a.dame(j)) for j in range(k * m // n, (k + 1) * m // n)])
            c = self._nodo("CoalescedRDD", [a], lambda: min(numPartitions, a.partes), grupo, "coalesce at <unknown>:0")
            return RDD(c, self.ctx, None, self._serie)

        from pyspark.sql._disco import inicio
        def por_turnos(k, it):          # los datos van de diez en diez, y cada particion empieza en un sitio al azar, siempre el mismo
            xs, pos, s = list(it), inicio(k, numPartitions), {}
            for i in range(0, len(xs), 10): pos += 1; s.setdefault(pos % numPartitions, []).extend(xs[i:i + 10])
            return iter(s.items())
        antes = PipelinedRDD(self._en_serie(10), por_turnos)._jrdd
        dist = self._nodo("MapPartitionsRDD", [antes], lambda: antes.partes, antes.dame, "coalesce at <unknown>:0")
        m = Mezcla(self.ctx, "ShuffledRDD", [dist], numPartitions, None, "coalesce at <unknown>:0")
        m.calcula = lambda k: iter(m.salidas[k].abrir())
        c = self._nodo("CoalescedRDD", [m], numPartitions, m.dame, "coalesce at <unknown>:0")
        return RDD(self._nodo("MapPartitionsRDD", [c], numPartitions, c.dame, "coalesce at <unknown>:0"), self.ctx)

    def repartition(self, numPartitions): return self.coalesce(numPartitions, True)

    def repartitionAndSortWithinPartitions(self, numPartitions=None, partitionFunc=portable_hash, ascending=True, keyfunc=lambda x: x):
        return self.partitionBy(self._por_defecto() if numPartitions is None else numPartitions, partitionFunc).mapPartitions(
            lambda it: iter(sorted(it, key=lambda kv: keyfunc(kv[0]), reverse=not ascending)), True)

    def sortByKey(self, ascending=True, numPartitions=None, keyfunc=lambda x: x):
        n = self._por_defecto() if numPartitions is None else numPartitions
        def ordenar(it): return iter(sorted(it, key=lambda kv: keyfunc(kv[0]), reverse=not ascending))
        if n == 1: return (self.coalesce(1) if self.getNumPartitions() > 1 else self).mapPartitions(ordenar, True)
        total = self.count()          # para decidir los tramos hay que mirar los datos: por eso ordenar ya lanza trabajos
        if not total: return self
        m = sorted(self.sample(False, min(n * 20.0 / total, 1.0), 1).map(lambda kv: kv[0]).collect(), key=keyfunc)
        topes = [m[int(len(m) * (i + 1) / n)] for i in range(n - 1)]

        def tramo(k):
            p = bisect.bisect_left(topes, keyfunc(k))
            return p if ascending else n - 1 - p
        return self.partitionBy(n, tramo).mapPartitions(ordenar, True)

    def sortBy(self, keyfunc, ascending=True, numPartitions=None): return self.keyBy(keyfunc).sortByKey(ascending, numPartitions).values()

    # --- clave y valor
    def combineByKey(self, createCombiner, mergeValue, mergeCombiners, numPartitions=None, partitionFunc=portable_hash):
        n = self._por_defecto() if numPartitions is None else numPartitions
        return self.mapPartitions(_unir_valores(createCombiner, mergeValue), True).partitionBy(n, partitionFunc).mapPartitions(_unir_valores(lambda x: x, mergeCombiners), True)

    def reduceByKey(self, func, numPartitions=None, partitionFunc=portable_hash): return self.combineByKey(lambda x: x, func, func, numPartitions, partitionFunc)

    def aggregateByKey(self, zeroValue, seqFunc, combFunc, numPartitions=None, partitionFunc=portable_hash):
        return self.combineByKey(lambda v: seqFunc(copy.deepcopy(zeroValue), v), seqFunc, combFunc, numPartitions, partitionFunc)

    def foldByKey(self, zeroValue, func, numPartitions=None, partitionFunc=portable_hash): return self.aggregateByKey(zeroValue, func, func, numPartitions, partitionFunc)

    def groupByKey(self, numPartitions=None, partitionFunc=portable_hash):
        def sumar(xs, x): xs.append(x); return xs
        def juntar(a, b): a.extend(b); return a
        return self.mapPartitions(_unir_valores(lambda x: [x], sumar), True).partitionBy(numPartitions, partitionFunc).mapPartitions(_unir_valores(lambda x: x, juntar), True).mapValues(ResultIterable)

    def groupBy(self, f, numPartitions=None, partitionFunc=portable_hash): return self.map(lambda x: (f(x), x)).groupByKey(numPartitions, partitionFunc)
    def cogroup(self, other, numPartitions=None): return self._reunir((other,), numPartitions)
    def groupWith(self, other, *others): return self._reunir((other, *others), None)

    def _reunir(self, otros, n):
        def etiqueta(i): return lambda v: (i, v)
        todos, cuantos = [r.mapValues(etiqueta(i)) for i, r in enumerate((self, *otros))], len(otros) + 1

        def separar(vs):
            s = [[] for _ in range(cuantos)]
            for i, v in vs: s[i].append(v)
            return tuple(map(ResultIterable, s))
        return functools.reduce(lambda a, b: a.union(b), todos).groupByKey(n).mapValues(separar)

    def _cruzar(self, other, n, izq, der):
        """Los valores de cada clave, todos con todos. `izq` y `der`: ¿se rellena con None ese lado si le falta la pareja?"""
        def parejas(vs):
            a, b = [], []
            for lado, v in vs: (a if lado == 1 else b).append(v)
            if izq and not a: a.append(None)
            if der and not b: b.append(None)
            return ((x, y) for x in a for y in b)
        return self.mapValues(lambda v: (1, v)).union(other.mapValues(lambda v: (2, v))).groupByKey(n).flatMapValues(parejas)

    def join(self, other, numPartitions=None): return self._cruzar(other, numPartitions, False, False)
    def leftOuterJoin(self, other, numPartitions=None): return self._cruzar(other, numPartitions, False, True)
    def rightOuterJoin(self, other, numPartitions=None): return self._cruzar(other, numPartitions, True, False)
    def fullOuterJoin(self, other, numPartitions=None): return self._cruzar(other, numPartitions, True, True)

    def lookup(self, key):
        vs = self.filter(lambda kv: kv[0] == key).values()
        return self.ctx.runJob(vs, lambda x: x, [self.partitioner(key)]) if self.partitioner is not None else vs.collect()

    # --- acciones
    def collect(self):
        self._cerrar(f"collect at {_sitio()}")
        return [x for p in _correr(self.ctx, self._jrdd) for x in p]

    def _cerrar(self, sitio): return self._jrdd
    def collectAsMap(self): return dict(self.collect())

    def toLocalIterator(self, prefetchPartitions=False):
        def uno():
            for k in range(self.getNumPartitions()): yield from _correr(self.ctx, self._jrdd, [k])[0]
        return uno()

    def reduce(self, f):
        f = _sin_parar(f)

        def func(it):
            it = iter(it)
            for primero in it: return [functools.reduce(f, it, primero)]
            return []
        vs = self.mapPartitions(func).collect()
        if vs: return functools.reduce(f, vs)
        raise ValueError("Can not reduce() empty RDD")

    def fold(self, zeroValue, op): return self.aggregate(zeroValue, op, op)

    def aggregate(self, zeroValue, seqOp, combOp):
        seqOp, combOp = _sin_parar(seqOp), _sin_parar(combOp)
        return functools.reduce(combOp, self.mapPartitions(lambda it: iter([functools.reduce(seqOp, it, zeroValue)])).collect(), zeroValue)

    def treeAggregate(self, zeroValue, seqOp, combOp, depth=2):
        if depth < 1: raise ValueError("Depth cannot be smaller than 1 but got %d." % depth)
        if self.getNumPartitions() == 0: return zeroValue
        r = self.mapPartitions(lambda it: iter([functools.reduce(seqOp, it, zeroValue)]))
        n = r.getNumPartitions(); escala = max(math.ceil(n ** (1.0 / depth)), 2)

        def por_grupos(r, m): return r.mapPartitionsWithIndex(lambda i, it: ((i % m, x) for x in it)).reduceByKey(combOp, m).values()
        while n > escala + n / escala: n /= escala; r = por_grupos(r, int(n))
        return r.reduce(combOp)

    def treeReduce(self, f, depth=2):
        if depth < 1: raise ValueError("Depth cannot be smaller than 1 but got %d." % depth)
        def op(x, y): return y if x[1] else x if y[1] else (f(x[0], y[0]), False)
        r = self.map(lambda x: (x, False)).treeAggregate((None, True), op, op, depth)
        if r[1]: raise ValueError("Cannot reduce empty RDD.")
        return r[0]

    def max(self, key=None): return self.reduce(max if key is None else lambda a, b: max(a, b, key=key))
    def min(self, key=None): return self.reduce(min if key is None else lambda a, b: min(a, b, key=key))
    def sum(self): return self.mapPartitions(lambda it: [sum(it)]).fold(0, operator.add)
    def count(self): return self.mapPartitions(lambda it: [sum(1 for _ in it)]).sum()
    def stats(self): return self.mapPartitions(lambda it: [StatCounter(it)]).reduce(lambda a, b: a.mergeStats(b))
    def mean(self): return self.stats().mean()
    def variance(self): return self.stats().variance()
    def stdev(self): return self.stats().stdev()
    def sampleStdev(self): return self.stats().sampleStdev()
    def sampleVariance(self): return self.stats().sampleVariance()

    def countByValue(self):
        def contar(it):
            d = defaultdict(int)
            for x in it: d[x] += 1
            return iter([d])

        def juntar(a, b):
            for k, v in b.items(): a[k] += v
            return a
        return self.mapPartitions(contar).reduce(juntar)

    def countByKey(self): return self.map(lambda x: x[0]).countByValue()

    def reduceByKeyLocally(self, func):
        def juntar(a, b):
            for k, v in b.items(): a[k] = func(a[k], v) if k in a else v
            return a
        return self.mapPartitions(lambda it: iter([dict(_unir_valores(lambda x: x, func)(it))])).reduce(juntar)

    def top(self, num, key=None): return self.mapPartitions(lambda it: iter([heapq.nlargest(num, it, key=key)])).reduce(lambda a, b: heapq.nlargest(num, a + b, key=key))

    def takeOrdered(self, num, key=None):
        if num < 0: raise ValueError("top N cannot be negative.")
        if num == 0 or self.getNumPartitions() == 0: return []
        return self.mapPartitions(lambda it: [heapq.nsmallest(num, it, key)]).reduce(lambda a, b: heapq.nsmallest(num, a + b, key))

    def take(self, num):
        """Mira una particion; si no basta, lanza otro trabajo con unas cuantas mas."""
        r, total, vistas = [], self.getNumPartitions(), 0
        while len(r) < num and vistas < total:
            n = 1 if not vistas else vistas * 4 if not r else min(max(int(1.5 * num * vistas / len(r)) - vistas, 1), vistas * 4)
            faltan = num - len(r)

            r += self.ctx.runJob(self, lambda it: islice(it, faltan), range(vistas, min(vistas + n, total)))
            vistas += n
        return r[:num]

    def first(self):
        if r := self.take(1): return r[0]
        raise ValueError("RDD is empty")

    def isEmpty(self): return self.getNumPartitions() == 0 or not self.take(1)

    def foreach(self, f):
        f = _sin_parar(f)

        def recorrer(it):
            for x in it: f(x)
            return iter([])
        self.mapPartitions(recorrer).count()

    def foreachPartition(self, f):
        def func(it):
            try: return iter(f(it) or [])
            except TypeError as e:
                if e.__traceback__.tb_next: raise
                return iter([])
        self.mapPartitions(func).count()

    def histogram(self, buckets):
        def malo(x): return x is None or isinstance(x, float) and math.isnan(x)
        if isinstance(buckets, int):
            if buckets < 1: raise ValueError("number of buckets must be >= 1")
            buenos = self.filter(lambda x: not malo(x))
            try: a, b = buenos.map(lambda x: (x, x)).reduce(lambda p, q: (min(p[0], q[0]), max(p[1], q[1])))
            except ValueError as e:
                if " empty " in str(e): raise ValueError("can not generate buckets from empty RDD") from None
                raise
            if a == b or buckets == 1: return [a, b], [buenos.count()]
            try: ancho = (b - a) / buckets
            except TypeError: raise TypeError("Can not generate buckets with non-number in RDD") from None
            if math.isinf(ancho): raise ValueError("Can not generate buckets with infinite value")
            if int(ancho) * buckets == b - a: ancho = int(ancho)
            buckets = [i * ancho + a for i in range(buckets)] + [b]
        elif isinstance(buckets, (list, tuple)):
            if len(buckets) < 2: raise ValueError("buckets should have more than one value")
            if any(map(malo, buckets)): raise ValueError("can not have None or NaN in buckets")
            if sorted(buckets) != list(buckets): raise ValueError("buckets should be sorted")
            if len(set(buckets)) != len(buckets): raise ValueError("buckets should not contain duplicated values")
            pasos = [y - x for x, y in zip(buckets, buckets[1:])] if not isinstance(buckets[0], str) else [0, 1]
            ancho = (buckets[-1] - buckets[0]) / (len(buckets) - 1) if max(pasos) - min(pasos) < 1e-10 else None
        else: raise TypeError("buckets should be a list or tuple or number(int or long)")

        def contar(it):
            c = [0] * len(buckets)
            for x in it:
                if not malo(x) and buckets[0] <= x <= buckets[-1]: c[int((x - buckets[0]) / ancho) if ancho else bisect.bisect_right(buckets, x) - 1] += 1
            ultimo = c.pop(); c[-1] += ultimo
            return [c]
        return buckets, self.mapPartitions(contar).reduce(lambda a, b: [x + y for x, y in zip(a, b)])

    def saveAsTextFile(self, path, compressionCodecClass=None):
        from pyspark.sql import _ficheros as Fi
        fin = {None: "", "GzipCodec": ".gz", "BZip2Codec": ".bz2", "DefaultCodec": ".deflate"}.get(compressionCodecClass and compressionCodecClass.rsplit(".", 1)[1])
        if fin is None: raise NoSimulado(f"La compresion {compressionCodecClass}")
        p = Fi._absoluta(path)
        if os.path.exists(p): raise _java(f"org.apache.hadoop.mapred.FileAlreadyExistsException: Output directory {Fi._con_file(p)} already exists", "o99.saveAsTextFile")
        partes = _correr(self.ctx, self.map(lambda x: x if isinstance(x, bytes) else str(x).encode())._jrdd)
        os.makedirs(p)
        for n, b in [(f"part-{k:05d}{fin}", {"": bytes, ".gz": Fi.gzip.compress, ".bz2": Fi.bz2.compress, ".deflate": Fi.zlib.compress}[fin](b"".join(x + b"\n" for x in xs))) for k, xs in enumerate(partes)] + [("_SUCCESS", b"")]:
            for m, c in ((n, b), (f".{n}.crc", Fi._crc(b))):
                with open(f"{p}/{m}", "wb") as f: f.write(c)

    def toDF(self, schema=None, sampleRatio=None): return self.ctx._sesion.createDataFrame(self, schema, sampleRatio)


class PipelinedRDD(RDD):
    """Varias operaciones de Python seguidas: se hacen de una vez, elemento a elemento, sin guardar nada entre medias."""
    def __init__(self, prev, func, conserva=False):
        if isinstance(prev, PipelinedRDD) and not (prev.is_cached or prev.is_checkpointed):
            antes = prev.func
            self.func, self._prev, self.conserva = (lambda k, it: func(k, antes(k, it))), prev._prev, prev.conserva and conserva
        else: self.func, self._prev, self.conserva = func, prev._jrdd, conserva
        super().__init__(None, prev.ctx, prev.partitioner if self.conserva else None)

    @property
    def _jrdd(self): return self._cerrar("RDD at PythonRDD.scala:59")

    def _cerrar(self, sitio):
        """Aqui la funcion queda fijada, con el valor que tengan ahora las variables que usa."""
        if self._jrdd_ is None: self._jrdd_ = _python(self._prev, self.func, sitio, self.conserva)
        return self._jrdd_

    def getNumPartitions(self): return self._prev.partes


for _n, _f in list(vars(RDD).items()):
    if not _n.startswith("_") and callable(_f): setattr(RDD, _n, _publica(_f))


# ---------------------------------------------------------------- Crear RDD
def paralelizar(sc, c, n=None):
    n = int(n) if n is not None else sc.defaultParallelism
    donde = "readRDDFromFile at PythonRDD.scala:326"
    if isinstance(c, range) and len(c):          # un rango no se envia: cada tarea calcula su trozo
        ini, paso, total = c[0], c.step, len(c)
        return paralelizar(sc, [], n).mapPartitionsWithIndex(lambda k, _: range(ini + int(k * total / n) * paso, ini + int((k + 1) * total / n) * paso, paso))
    c = list(c)
    t = max(1, min(len(c) // n, 1024))          # la lista viaja en lotes, y son los lotes lo que se reparte
    lotes = [c[i:i + t] for i in range(0, len(c), t)]
    partes = [Paquete([x for l in lotes[k * len(lotes) // n:(k + 1) * len(lotes) // n] for x in l]) for k in range(n)]
    return RDD(Nodo(sc, "ParallelCollectionRDD", [], n, lambda k: iter(partes[k].abrir()), donde), sc, None, t)


def _abrir(sc, ruta, metodo="z:org.apache.spark.api.python.PythonRDD.collectAndServe"):
    from pyspark.sql import _ficheros as Fi
    fs, todas = [], []
    for r in ruta.split(","):
        a = Fi._absoluta(r); hay = Fi._buscar(a) if Fi.re.search(r"[*?\[{]", a) else [a] if os.path.exists(a) else []
        if not hay: raise _java(f"org.apache.hadoop.mapred.InvalidInputException: Input {'Pattern' if a != r and '*' in r else 'path'} {'matches 0 files' if '*' in r else 'does not exist'}: {Fi._con_file(a)}", metodo)
        todas += hay
    for a in todas: fs += sorted(f"{a}/{n}" for n in os.listdir(a) if not n.startswith((".", "_"))) if os.path.isdir(a) else [a]
    if d := next((f for f in fs if os.path.isdir(f)), None): raise _java(f"java.io.IOException: Path: {Fi._con_file(d)} is a directory, which is not supported by the record reader when `mapreduce.input.fileinputformat.input.dir.recursive` is false.")
    return fs


def _descomprimir(f):
    from pyspark.sql import _ficheros as Fi
    with open(f, "rb") as h: b = h.read()
    for fin, abre in ((".gz", Fi.gzip.decompress), (".bz2", Fi.bz2.decompress), (".deflate", Fi.zlib.decompress)):
        if f.endswith(fin): return abre(b)
    return b


def texto(sc, ruta, minimo=None):
    minimo = minimo or min(sc.defaultParallelism, 2)

    def trozos(*m):
        """Los ficheros se parten por bytes, y cada linea es del trozo en el que empieza."""
        fs = _abrir(sc, ruta, *m)
        meta = max(1, sum(map(os.path.getsize, fs)) // minimo)
        for f in fs:
            t, ini = os.path.getsize(f), 0
            if not t: continue          # un fichero vacio no da ninguna particion
            if f.endswith((".gz", ".deflate")): yield f, 0, None; continue
            while (t - ini) / meta > 1.1: yield f, ini, ini + meta; ini += meta
            if ini < t: yield f, ini, None

    def lee():
        s = []
        for f, a, b in trozos():
            d, i, r = _descomprimir(f), 0, []
            for l in d.split(b"\n")[:-1 if d.endswith(b"\n") or not d else None]:
                if (i > a or not a) and (b is None or i <= b): r.append(l.removesuffix(b"\r").decode("utf-8", "replace"))
                i += len(l) + 1
            s.append(r)
            R = _registro(); R.leido[1] += len(d) if not a else 0; R.leido[0] += not a
        return s
    n = Fuente(sc, "HadoopRDD", [], lambda: len(list(trozos("o99.partitions"))), None, "textFile at <unknown>:0"); n.apodo, n.lee, n.calcula = ruta, lee, n._da
    m = Nodo(sc, "MapPartitionsRDD", [n], lambda: n.partes, n.dame, "textFile at <unknown>:0"); m.apodo = ruta
    return RDD(m, sc, None, "texto")


def textos_enteros(sc, ruta, minimo=None):
    from pyspark.sql import _ficheros as Fi

    def lee(): return [[(Fi._con_file(f), _descomprimir(f).decode("utf-8", "replace")) for f in g] for g in grupos()]
    def grupos():
        fs = _abrir(sc, ruta); m = min(minimo or min(sc.defaultParallelism, 2), len(fs))
        return [fs[k * len(fs) // m:(k + 1) * len(fs) // m] for k in range(m)]
    n = Fuente(sc, "WholeTextFileRDD", [], lambda: len(grupos()), None, "wholeTextFiles at <unknown>:0"); n.apodo, n.lee, n.calcula = ruta, lee, n._da
    return RDD(n, sc, None, "textos")


def de_tabla(df, lee, etapas):
    """df.rdd: las filas de la tabla, con sus particiones."""
    sc = df.sparkSession.sparkContext
    n = Fuente(sc, "MapPartitionsRDD", [], None, None, "javaToPython at <unknown>:0"); n._partes, n.lee, n.calcula, n.de_mas = n._n, lee, n._da, etapas - 1
    return RDD(n, sc, None, "tabla")


def _partes_de(rdd):
    """Las particiones de un RDD dentro del trabajo de una tabla: se calculan sin apuntar otro trabajo."""
    R, t = _registro(), rdd.ctx._trabajos; n, m = len(R.jobs), len(t)
    try: return _correr(rdd.ctx, rdd._jrdd)
    finally: del R.jobs[n:], t[m:]


def unir_todos(sc, rdds):
    if any(r._serie != rdds[0]._serie for r in rdds): rdds = [r._en_serie() for r in rdds]
    ns = [r._jrdd for r in rdds]
    def da(k):
        for n in ns:
            if k < n.partes: return iter(list(n.dame(k)))
            k -= n.partes
    return RDD(Nodo(sc, "UnionRDD", ns, lambda: sum(n.partes for n in ns), da, "union at <unknown>:0"), sc, None, rdds[0]._serie)
