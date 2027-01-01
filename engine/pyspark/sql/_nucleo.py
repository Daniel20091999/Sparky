"""Sesion y DataFrame. Los RDD estan en pyspark/rdd.py. Los planes son perezosos: solo una accion los ejecuta."""
import copy
import functools
import math
import os
import random
import re

from pyspark.errors import (AnalysisException, IllegalArgumentException, NoSimulado, PySparkAttributeError,
                            PySparkIndexError, PySparkRuntimeError, PySparkTypeError, PySparkValueError, UnsupportedOperationException, SparkNoSuchElementException)
from pyspark import accumulators, broadcast as _bc, rdd as R
from pyspark._viaje import _solo_driver
from pyspark.rdd import RDD  # noqa: F401
from pyspark.status import StatusTracker
from pyspark.storagelevel import StorageLevel
import datetime as _dt
from pyspark.sql import _anidados as A, _arbol as T, _disco as D, _expr as X, _fechas, _memoria as M, _tiempo as Ti, _udf as U
from pyspark.sql.types import (ArrayType, BooleanType, DataType, LongType, MapType, NullType, NumericType, StringType,
                               StructField, StructType, esquema_ddl, fusionar, guardar, inferir, nombres_de, verificar)

PARTICIONES = 4            # como master("local[4]")


class Registro:
    """Jobs lanzados por las acciones; la aplicacion los dibuja."""
    jobs = []
    transformaciones = 0
    leido = [0, 0]          # ficheros abiertos y bytes leidos

    @classmethod
    def reiniciar(cls): cls.jobs, cls.transformaciones, cls.leido = [], 0, [0, 0]

    @classmethod
    def job(cls, accion, stages, tareas, detalle=None):
        """`detalle`: las etapas de un trabajo de RDD, [nombre, tareas, ¿se ha saltado?]."""
        cls.jobs.append({"id": len(cls.jobs), "accion": accion, "stages": stages, "tareas": tareas, "detalle": detalle})


# ---------------------------------------------------------------- Row y Column
class Row(tuple):
    def __new__(cls, *a, **kw):
        if a and kw: raise PySparkValueError("CANNOT_SET_TOGETHER", "args and kwargs should not be set together.")
        r = tuple.__new__(cls, kw.values() if kw else a)
        if kw: r.__fields__ = list(kw)
        return r

    @classmethod
    def _de(cls, nombres, valores):
        r = tuple.__new__(cls, valores)
        r.__fields__ = nombres
        return r

    def __call__(self, *v): return Row._de(list(self), v)
    def __reduce__(self): return _rehacer, (self.__dict__.get("__fields__"), tuple(self))

    def __getitem__(self, k):
        if isinstance(k, str):
            try: return tuple.__getitem__(self, self.__fields__.index(k))
            except (ValueError, AttributeError): raise PySparkValueError("KEY_NOT_EXISTS", f"Key `{k}` is not exists.")
        return tuple.__getitem__(self, k)

    def __getattr__(self, n):
        if n.startswith("__"): raise AttributeError(n)
        try: return tuple.__getitem__(self, self.__fields__.index(n))
        except (ValueError, AttributeError):
            raise PySparkAttributeError("ATTRIBUTE_NOT_SUPPORTED", f"Attribute `{n}` is not supported.")

    def asDict(self, recursive=False):
        def dentro(v):
            if isinstance(v, Row): return v.asDict(True)
            if isinstance(v, list): return [dentro(x) for x in v]
            return {k: dentro(x) for k, x in v.items()} if isinstance(v, dict) else v
        return dict(zip(self.__fields__, map(dentro, self) if recursive else self))

    def __repr__(self):
        f = self.__dict__.get("__fields__")
        if f is not None: return "Row(" + ", ".join(f"{k}={v!r}" for k, v in zip(f, self)) + ")"
        return f"<Row({', '.join(map(repr, self))})>"


def _rehacer(nombres, valores): return Row(*valores) if nombres is None else Row._de(nombres, valores)


class Leida(tuple):
    """Una fila que viene de un fichero. `meta` dice de cual."""
    meta = None


def _sigue(f, valores):
    """Una fila nueva hecha a partir de f: si f venia de un fichero, esta tambien."""
    if type(f) is not Leida: return tuple(valores)
    r = Leida(valores)
    r.meta = f.meta
    return r


class Poda:
    """Que columnas necesita de cada fichero la accion en marcha. De lo que no esta apuntado se lee todo."""
    pedidas, limite = {}, None
    topes = {}          # cuantas filas bastan de cada particion, si encima hay un limit: las funciones propias no ven mas
    mandado = {}          # filtros que una tabla pasa a la de debajo mientras se calcula o se dibuja
    mide = True          # False en rdd, foreach, isEmpty...: Spark no las cuenta como consultas, y observe() no se entera
    cubo = False          # ¿aprovecha la operacion de encima que la tabla ya esta repartida en cubos?


def _sin_medir(f):
    @functools.wraps(f)
    def g(*a, **k):
        antes, Poda.mide = Poda.mide, False
        try: return f(*a, **k)
        finally: Poda.mide = antes
    return g


def _fila(nombres, f): return Row._de(nombres, [_fechas.salir(v) for v in f])       # las fechas salen en la hora del ordenador


def _e(v): return v._e if isinstance(v, Column) else X.Lit(v)


def _c(v):
    if isinstance(v, Column): return v._e
    if isinstance(v, str):
        if SparkSession._activa is None: raise PySparkRuntimeError("SESSION_OR_CONTEXT_NOT_EXISTS", "SparkContext or SparkSession should be created first.")
        return X.Col(v)
    raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `col` should be Column or str, got {type(v).__name__}.")


def _ar(op, inv=False):
    def f(self, o):
        a, b = self._e, _e(o)
        return Column(X.Arit(op, b, a) if inv else X.Arit(op, a, b))
    return f


def _cm(op): return lambda self, o: Column(X.Comp(op, self._e, _e(o)))


class Column:
    def __init__(self, e, orden=None, txt=None):
        if U.Dentro.si: raise PySparkRuntimeError("SESSION_OR_CONTEXT_NOT_EXISTS", "SparkContext or SparkSession should be created first.")          # F.upper(x) dentro de una UDF
        if SparkSession._activa is None: raise AssertionError          # F.col("x") suelto en un módulo, antes de crear la sesión: Spark real falla así, sin texto
        self._e, self._o, self._txt = e, orden, txt

    __add__, __sub__, __mul__, __truediv__, __mod__ = map(_ar, "+-*/%")
    __radd__, __rsub__, __rmul__ = _ar("+"), _ar("-", True), _ar("*")          # como en Spark, 2 * col se escribe (col * 2)
    __rtruediv__, __rmod__ = _ar("/", True), _ar("%", True)
    def __pow__(self, o): from pyspark.sql import functions as F; return F.pow(self, o)
    def __rpow__(self, o): from pyspark.sql import functions as F; return F.pow(F.lit(o), self)
    __eq__, __ne__, __lt__, __gt__, __le__, __ge__ = map(_cm, ("=", "!=", "<", ">", "<=", ">="))
    __hash__ = object.__hash__
    eqNullSafe = _cm("<=>")

    def __and__(self, o): return Column(X.Logica("AND", self._e, _e(o)))
    def __or__(self, o): return Column(X.Logica("OR", self._e, _e(o)))
    def __rand__(self, o): return Column(X.Logica("AND", self._e, _e(o)))
    def __ror__(self, o): return Column(X.Logica("OR", self._e, _e(o)))
    def __invert__(self): return Column(X.No(self._e))
    def __neg__(self): return Column(X.Neg(self._e))

    def __bool__(self):
        raise PySparkValueError("CANNOT_CONVERT_COLUMN_INTO_BOOL", "Cannot convert column into bool (offending column: "
                                f"{(self._o or self._e).rep()}): please use '&' for 'and', '|' for 'or', '~' for 'not' when building DataFrame boolean expressions.")

    def __iter__(self): raise PySparkTypeError("NOT_ITERABLE", "Column is not iterable.")

    def alias(self, *n, metadata=None):
        """Un nombre, o varios si es una funcion que saca varias columnas: posexplode(x).alias("pos", "valor")."""
        if metadata is not None and len(n) != 1: raise PySparkValueError("CANNOT_PROVIDE_METADATA", "metadata can only be provided for a single column.")
        return Column(X.Alias(self._e, n[0], metadata) if len(n) == 1 else X.AliasVarios(self._e, n))
    name = alias
    def cast(self, t): return Column(X.Cast(self._e, t))
    def try_cast(self, dataType): return Column(X.Cast(self._e, dataType, True))
    astype = cast
    def isNull(self): return Column(X.EsNulo(self._e))
    def isNotNull(self): return Column(X.NoNulo(self._e))
    def isNaN(self):
        from pyspark.sql import functions as F
        return F.isnan(self)

    def isin(self, *v):
        v = v[0] if len(v) == 1 and isinstance(v[0], (list, tuple, set)) else v
        return Column(X.En(self._e, [_e(x) for x in v]))

    def between(self, lowerBound, upperBound): return (self >= lowerBound) & (self <= upperBound)
    def like(self, p):
        if isinstance(p, Column): raise PySparkTypeError("NOT_ITERABLE", "Column is not iterable.")
        return Column(X.Like(self._e, X.Lit(p)))
    def ilike(self, p): return Column(X.Like(self._e, X.Lit(p), True))
    def rlike(self, p): return Column(X.RLike(self._e, X.Lit(p)))

    def __contains__(self, x):
        raise PySparkValueError("CANNOT_APPLY_IN_FOR_COLUMN", "Cannot apply 'in' operator against a column: please use "
                                "'contains' in a string column or 'array_contains' function for an array column.")

    def _s(self, n, o, fn): return Column(X.Fun(n, [self._e, _e(o)], X.BOOL, fn))
    def startswith(self, o): return self._s("startswith", o, lambda a, b: a.startswith(b))
    def endswith(self, o): return self._s("endswith", o, lambda a, b: a.endswith(b))
    def contains(self, o): return self._s("contains", o, lambda a, b: b in a)

    def substr(self, i, n):
        from pyspark.sql import functions as F
        if type(i) is not type(n):
            raise PySparkTypeError("NOT_SAME_TYPE", f"Argument `startPos` and `length` should be the same type, got {type(i).__name__} and {type(n).__name__}.")
        return F.substr(self, F.lit(i), F.lit(n))

    def when(self, c, v):
        if not isinstance(self._e, X.Caso):
            raise IllegalArgumentException("", "when() can only be applied on a Column previously generated by when() function")
        if self._e.con_sino: raise IllegalArgumentException("", "when() cannot be applied once otherwise() is applied")
        return Column(X.Caso(self._e.ramas() + [(c._e, _e(v))]))

    def otherwise(self, v):
        if not isinstance(self._e, X.Caso) or self._e.con_sino:
            raise IllegalArgumentException("", "otherwise() can only be applied " + ("once " if isinstance(self._e, X.Caso) else "")
                                           + "on a Column previously generated by when()")
        return Column(X.Caso(self._e.ramas(), _e(v)))

    def asc(self): return Column(self._e, X.Orden(self._e, True))
    def desc(self): return Column(self._e, X.Orden(self._e, False))
    def asc_nulls_last(self): return Column(self._e, X.Orden(self._e, True, False))
    def desc_nulls_first(self): return Column(self._e, X.Orden(self._e, False, True))
    asc_nulls_first, desc_nulls_last = asc, desc
    def outer(self):
        from pyspark.sql._udtf import Exterior
        return Column(Exterior(self._e))

    def over(self, window):
        """La funcion, calculada para cada fila sobre las filas de su ventana."""
        from pyspark.sql.window import over
        return over(self, window)
    def __repr__(self): return f"Column<'{self._txt or (self._o or self._e).rep()}'>"
    def __getitem__(self, k): return self.substr(k.start, k.stop) if isinstance(k, slice) else Column(X.Dentro(self._e, k._e if isinstance(k, Column) else k))
    getField = getItem = __getitem__

    def withField(self, fieldName, col):
        """La misma estructura con un campo mas, o con ese campo cambiado. Con puntos se llega a uno de dentro."""
        if not isinstance(fieldName, str): raise PySparkTypeError("NOT_STR", f"Argument `fieldName` should be a str, got {type(fieldName).__name__}.")
        if not isinstance(col, Column): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `col` should be Column, got {type(col).__name__}.")
        return Column(A.Actualiza.pon(self._e, X._partir(fieldName), col._e))

    def dropFields(self, *fieldNames):
        """La estructura sin esos campos. Si alguno no existe, no pasa nada."""
        return Column(functools.reduce(lambda e, n: A.Actualiza.quita(e, X._partir(n)), fieldNames, self._e))

    def __getattr__(self, n):
        """Como en Spark, col.campo entra en una estructura: por eso un metodo mal escrito no avisa hasta llamarlo."""
        if n.startswith("_"): raise AttributeError(n)
        if n in _PENDIENTES_COL: raise NoSimulado(f"Column.{n}()")
        return self[n]


_PENDIENTES_COL = {"bitwiseAND", "bitwiseOR", "bitwiseXOR",
                   "transform"}


# ---------------------------------------------------------------- Utilidades
def _trocear(filas, n):
    m = len(filas)
    return [filas[i * m // n:(i + 1) * m // n] for i in range(n)]


def _tramos(filas, ords, lig, n):
    """Las filas repartidas por tramos de valores: en la primera particion, los que van antes."""
    clave = lambda f: tuple(_clave_orden(l.ev(f), o.asc, o.np) for o, l in zip(ords, lig))
    cs, topes, meta = sorted(map(clave, filas)), [], len(filas) / n
    for i, c in enumerate(cs, 1):          # los cortes, para que cada tramo lleve mas o menos las mismas filas
        if i >= meta * (len(topes) + 1) and len(topes) < n - 1 and (not topes or c > topes[-1]): topes.append(c)
    s = [[] for _ in range(len(topes) + 1)]
    for f in filas: s[sum(clave(f) > t for t in topes)].append(f)
    return s


class Juntas(list):
    """Filas de varias particiones. `parte` dice de cual viene cada una: Spark suma primero dentro de cada particion."""
    parte = None


def con_modo(ansi, f):
    """Ejecuta f() con el modo ANSI que tenia la sesion al crear la tabla."""
    antes, X.Modo.ansi = X.Modo.ansi, ansi
    try: return f()
    finally: X.Modo.ansi = antes


_clave_orden = X.clave_orden
_VISIBLES = str.maketrans({"\n": "\\n", "\r": "\\r", "\t": "\\t", "\f": "\\f", "\b": "\\b", "\x0b": "\\v", "\x07": "\\a"})       # show() los deja a la vista
_FALTA = object()          # argumento que no se ha dado


def _lista(cs): return list(cs[0]) if len(cs) == 1 and isinstance(cs[0], (list, tuple)) else list(cs)


def _bajo(op, plan): return [op, "+- " + plan[0]] + ["   " + x for x in plan[1:]]


def _notas(l, esq):
    """Los metadatos de una columna: los suyos, o los de la columna de la que es copia."""
    while isinstance(l, X.Alias):
        if l.notas is not None: return l.notas
        l = l.hijos[0]
    if getattr(l, "copia_notas", False): return {k: v for k, v in (_notas(l.hijos[0], esq) or {}).items() if k == Ti.RETRASO}
    return esq.fields[l.i].metadata if isinstance(l, X.Col) and not l.camino else None


class Sorteo(X.Expr):
    """rand(semilla): cada particion tiene su propia serie de numeros."""
    def __init__(self, s): self.s = s; self._vuelta = None
    def nombre(self): return f"rand({self.s})"
    def rep(self): return f"rand({self.s}L)"
    def tipo(self, esq): return X.DOUBLE
    def nulo(self, esq): return False
    def azarosa(self): return True

    def ev(self, f):
        if self._vuelta is not X.Parte.vuelta: self._vuelta, self._azar = X.Parte.vuelta, Azar(self.s + X.Parte.k)
        return self._azar.siguiente()


class Campana(Sorteo):
    """randn(semilla): valores alrededor de 0, con forma de campana. Salen de dos en dos, como en Java."""
    def nombre(self): return f"randn({self.s})"
    def rep(self): return f"randn({self.s}L)"

    def ev(self, f):
        if self._vuelta is not X.Parte.vuelta: self._vuelta, self._azar, self._otro = X.Parte.vuelta, Azar(self.s + X.Parte.k), None
        if self._otro is not None: v, self._otro = self._otro, None; return v
        s = 0
        while not 0 < s < 1: a, b = 2 * self._azar.siguiente() - 1, 2 * self._azar.siguiente() - 1; s = a * a + b * b
        m = math.sqrt(-2 * math.log(s) / s); self._otro = b * m
        return a * m


class Uuid(Sorteo):
    """uuid(): un texto al azar por fila. El mismo DataFrame, pedido dos veces, da los mismos."""
    def nombre(self): return "uuid()"
    rep = nombre
    def tipo(self, esq): return StringType()

    def ev(self, f):
        import random, uuid
        if self._vuelta is not X.Parte.vuelta: self._vuelta, self._azar = X.Parte.vuelta, random.Random(self.s * 1009 + X.Parte.k)
        return str(uuid.UUID(int=self._azar.getrandbits(128), version=4))


class Azar:
    """El generador XORShift de Spark, para que las muestras con semilla coincidan con las reales."""
    def __init__(self, semilla):
        b = (semilla & (2**64 - 1)).to_bytes(8, "big")
        bajo = D.murmur(b, 0x3C074A61)
        self.s = D.murmur(b, bajo) << 32 | bajo

    def _bits(self, n):
        s = self.s
        s ^= s << 21 & 2**64 - 1
        s ^= s >> 35
        s ^= s << 4 & 2**64 - 1
        self.s = s
        return s & (1 << n) - 1

    def siguiente(self): return ((self._bits(26) << 27) + self._bits(27)) * 2.0**-53


class Lateral(X.Expr):
    """Alias creado antes en el mismo select: select((c * 2).alias("a"), col("a") + 1)."""
    def __init__(self, h, n): self.hijos, self.n = (h,), n
    def nombre(self): return f"lateralAliasReference({self.n})"
    def tipo(self, esq): return self.hijos[0].tipo(esq)
    def nulo(self, esq): return self.hijos[0].nulo(esq)
    def ev(self, f): return self.hijos[0].ev(f)


def _no_negativo(n, que):
    if n < 0:
        raise AnalysisException("INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE", f'The limit like expression "{n}" is invalid. The '
                                f"{que} expression must be equal to or greater than 0, but got {n}.", "42K0E")


def _semilla(s):
    if s is None: return random.randrange(2**63)
    return s


# ---------------------------------------------------------------- DataFrame
class DataFrame:
    def __init__(self, sesion, esq, fn, stages, plan, padre=None):
        """fn() devuelve la lista de particiones; plan() las lineas del plan fisico."""
        self.sparkSession, self.schema, self._fn, self._stages = sesion, esq, fn, stages
        self._plan = lambda: self._bajando(plan)
        self._baja = None              # reparte entre las tablas de debajo los filtros que llegan de arriba: conds -> {tabla: conds}
        self._reparto = None           # (columnas, n): en que particiones esta cada fila, si se sabe; con una tabla en cubos, (columnas, n, True)
        self._orden = None             # si acaba de ordenarse: (la tabla sin ordenar, el orden)
        self._tam = padre._tam if padre is not None else math.inf          # bytes, para decidir si un join la copia entera
        self._padre, self._marcada, self._firma = padre, False, False          # ¿ha pasado por cache()?, y su plan sin nombres, para saber si otra es la misma
        self._log = self._arb = self._crudo = None          # para explain: que operacion es, su plan logico ya hecho y como la escribio el alumno
        self._de_select = False          # ¿es un select sin ventanas?
        self._observa = None       # observe(): lo que calcula sus metricas
        self._pista = None         # hint(): broadcast, merge, shuffle_hash o shuffle_replicate_nl
        self._usando = False           # join con nombres de columna: select(der.id) llega a la copia oculta de la clave
        self._amp = None        # rehace esta tabla con columnas ocultas del padre (ver _con_ocultas)
        self._pide = None       # recibe las columnas que hacen falta de esta tabla y pide a su padre las que necesita el
        self._con_meta, self._mez = (padre._con_meta, padre._mez) if padre is not None else (False, False)        # ¿tiene _metadata?, ¿se han movido ya las filas?
        self._fl = padre._fl if padre is not None else ()          # si sale de un flujo: sus fuentes y lo que se ha hecho con ellas (_flujos.py)
        if esq.ids is None: esq.ids = [X.Id() for _ in esq]
        if padre is not None:
            Registro.transformaciones += 1
            if padre.schema.dobles and esq is not padre.schema: esq.dobles = esq.dobles | padre.schema.dobles

    def _partes(self):
        g = M.busca(self)
        if g is None: return self._bajando(self._fn)
        if g.datos is None: g.datos = self._bajando(self._fn)
        return g.datos

    @property
    def isStreaming(self): return bool(self._fl)
    @property
    def _cacheado(self): return M.busca(self) is not None

    def _bajando(self, f):
        """f(), con los filtros de encima ya repartidos para las tablas de debajo. Donde nadie los pasa, no llegan: asi nunca falta una fila."""
        self._conds, antes = [] if self._cacheado else Poda.mandado.get(self, []), Poda.mandado
        Poda.mandado = self._baja(self._conds) if self._baja else {}
        try: return f()
        finally: Poda.mandado = antes

    def _igual_que(self, d):
        """Las mismas filas y columnas que d: los filtros y el reparto pasan tal cual."""
        self._baja, self._reparto, self._tam, self._fl = lambda cs: {d: cs}, d._reparto, d._tam, d._fl
        return self

    def _podar(self, ids=None):
        """Antes de ejecutar: `ids` son las columnas que hacen falta (None, todas). La orden baja hasta los ficheros."""
        if self._cacheado: ids = None
        if self._pide: self._pide(ids)
        elif self._padre is not None: self._padre._podar()

    def _pidiendo(self, exprs, propias=True):
        """Deja dicho que esta tabla necesita de su padre las columnas de exprs, ya ligadas y, con `propias`, las que le pidan a ella."""
        d = self._padre
        suyas = {d.schema.ids[c.i] for e in exprs for c in e.cols()}
        self._pide = lambda ids: d._podar((None if ids is None else ids | suyas) if propias else suyas)
        return self

    def _del_padre(self, ids, padre=None, desde=0):
        """Las columnas de `ids` con la identidad que tienen en el padre, que las lleva en el mismo orden a partir de `desde`."""
        suyas = (padre or self._padre).schema.ids
        return None if ids is None else {a for a, b in zip(suyas, self.schema.ids[desde:]) if b in ids}

    def _ejecutar(self, nombre, ids=None, antes=None):
        """Las particiones con sus filas. Apunta el trabajo."""
        self.sparkSession._viva()
        if self._fl: Fl.no_se_puede(self)
        Poda.pedidas, antigua = {}, X.HORA[0]
        X.HORA[0] = antigua or _dt.datetime.now(_dt.timezone.utc)          # current_timestamp vale lo mismo en todas las filas
        try:
            self._podar(ids)
            if antes: antes()
            p = self._partes()
        finally: Poda.pedidas = {}; X.HORA[0] = antigua
        Registro.job(nombre, self._stages, len(p) + PARTICIONES * (self._stages - 1))
        sc = self.sparkSession.sparkContext; sc._trabajos.append({"grupo": sc._grupo, "tabla": True})
        return p

    def _accion(self, nombre, ids=None): return [f for x in self._ejecutar(nombre, ids) for f in x]

    def _es(self, log):
        """Deja dicho que operacion es, para explain(). `log()` da su plan logico."""
        self._log = log
        return self

    def _escrito(self, par, *hijos):
        """Y como la escribio el alumno: `par()` da el texto de su linea, y `hijos` son las tablas de debajo."""
        self._crudo = lambda: T.capa(par(), *hijos)
        return self

    def _sobre(self, op, **d):
        """El plan logico de una operacion sin expresiones encima de esta tabla."""
        return lambda: T.P(op, [T.logico(self)], **d)

    def _sobre_x(self, op, lig): return lambda: T.P(op, [T.logico(self)], cond=T.de_x(lig, T.columnas(self.schema)))

    def _derivado(self, esq, fn, op, extra=0):
        return DataFrame(self.sparkSession, esq, fn, self._stages + extra, lambda: _bajo(op, self._plan()), self)

    def _estrecho(self, esq, porparte, op):
        def fn():
            sal = []
            for k, p in enumerate(self._partes()):
                X.Parte.k, X.Parte.vuelta = k, object()
                sal.append(con_modo(ansi, lambda: porparte(p)))
            return sal
        ansi = X.Modo.ansi
        return self._derivado(esq, fn, op)

    def _repartida(self, ids):
        """¿Estan ya juntas las filas con las mismas claves? Entonces no hay que moverlas."""
        return self._reparto is not None and all(any(x is y for y in ids) for x in self._reparto[0])

    def _con_cubos(self, si):
        antes, Poda.cubo = Poda.cubo, si
        try: return self._plan()
        finally: Poda.cubo = antes

    def _adaptativa(self):
        """Con la ejecucion adaptativa, Spark junta despues de un shuffle las particiones pequeñas. Aqui todas lo son: queda una."""
        return str(self.sparkSession.conf.get("spark.sql.adaptive.enabled", True)).lower() == "true"

    def _ancho(self, esq, fn, op, reparte="SinglePartition", antes=None, quieta=False, separa=None):
        """Transformacion ancha: junta filas de todas las particiones (shuffle), salvo que ya esten juntas (`quieta`).
        Sin la ejecucion adaptativa, `separa(filas, n)` dice en que particiones quedan las del resultado."""
        ansi = X.Modo.ansi
        def todo():
            ps = self._partes()
            if quieta:          # nada se mueve: cada particion, por su cuenta
                sal = []
                for k, p in enumerate(ps): fs = Juntas(p); fs.parte = [k] * len(p); sal.append(con_modo(ansi, lambda: fn(fs)))
                return sal
            filas = Juntas(f for p in ps for f in p)
            filas.parte = [k for k, p in enumerate(ps) for _ in p]
            r = con_modo(ansi, lambda: fn(filas))
            return separa(r, self._mezclas()) if separa and not self._adaptativa() else [r]
        def plan():
            p = self._con_cubos(quieta)
            if antes: p = _bajo(antes, p)
            return _bajo(op, p if quieta else _bajo(f"Exchange {reparte}", p))
        r = DataFrame(self.sparkSession, esq, todo, self._stages + (not quieta), plan, self)
        r._con_meta, r._mez = False, True
        return r

    # --- metadatos
    @property
    def columns(self): return self.schema.names
    @property
    def dtypes(self): return [(f.name, f.dataType.simple) for f in self.schema]

    @property
    def rdd(self):
        if self._fl: Fl.no_se_puede(self)
        n = self.columns
        def partes():          # tambien aqui se leen solo las columnas que hacen falta
            antes, mide, Poda.pedidas, Poda.mide = Poda.pedidas, Poda.mide, {}, False
            try: self._podar(); return self._partes()
            finally: Poda.pedidas, Poda.mide = antes, mide
        return R.de_tabla(self, lambda: [[_fila(n, f) for f in p] for p in partes()], self._stages)

    @property
    def write(self):
        if self._fl: raise AnalysisException("CALL_ON_STREAMING_DATASET_UNSUPPORTED", "The method `write` can not be called on streaming Dataset/DataFrame.", "42KDE")
        from pyspark.sql._ficheros import DataFrameWriter
        return DataFrameWriter(self)

    @property
    def writeStream(self):
        from pyspark.sql.streaming import DataStreamWriter
        if not self._fl: raise AnalysisException("WRITE_STREAM_NOT_ALLOWED", "`writeStream` can be called only on streaming Dataset/DataFrame.", "42601")
        return DataStreamWriter(self)

    def inputFiles(self):
        """Los ficheros de los que sale esta tabla."""
        d = self
        while d is not None and not hasattr(d, "_fs"): d = d._padre
        return d.inputFiles() if d is not None else []

    def _meta(self, exprs):
        """Cambia _metadata e input_file_name() por lo que saben las filas de su fichero."""
        from pyspark.sql._ficheros import Metadatos, NombreFichero
        def cambio(c):
            if c.ident is not None or c.partes[0].lower() != "_metadata" or not self._con_meta or X._coincide("_metadata", self.schema) is not None: return c
            return functools.reduce(X.Dentro, c.partes[1:], Metadatos())
        def una(e):
            r = e.cambiar(cambio) if any(c.partes[0].lower() == "_metadata" for c in e.cols()) else e
            if any(isinstance(x, NombreFichero) for x in r.arbol()):
                r = copy.deepcopy(r) if r is e else r
                for x in r.arbol():
                    if isinstance(x, NombreFichero): x.vale = not self._mez and not self._cacheado
            return X.Alias(r, e.titulo()) if isinstance(e, X.Col) and r is not e else r
        return [una(e) for e in exprs]
    @property
    def na(self): return _Na(self)
    @property
    def is_cached(self): return self._marcada          # solo dice si se ha llamado a cache() en este objeto
    @property
    def storageLevel(self): return g.nivel if (g := M.busca(self)) else StorageLevel.NONE

    def printSchema(self, level=None):
        print(self.schema.treeString(level))

    def __repr__(self): return "DataFrame[" + ", ".join(f"{a}: {b}" for a, b in self.dtypes) + "]"

    def __getattr__(self, n):
        if n.startswith("_"): raise AttributeError(n)
        if n in self.columns:
            c = X.Col(n, True)
            c.tipo(self.schema)          # tras un join, dos columnas con el mismo nombre: ambigua
            c.ident, c.pedida, c._largo = self.schema.ids[c.i], True, isinstance(self.schema[c.i].dataType, LongType)
            return Column(c)
        if n in _PENDIENTES_DF: raise NoSimulado(f"DataFrame.{n}()")
        raise PySparkAttributeError("ATTRIBUTE_NOT_SUPPORTED", f"Attribute `{n}` is not supported.")

    def __getitem__(self, k):
        if isinstance(k, str):
            c = X.Col(k)
            if k != "*":
                c.tipo(self.schema)
                if not c.camino: c.ident, c.pedida, c._largo = self.schema.ids[c.i], True, isinstance(self.schema[c.i].dataType, LongType)
            return Column(c)
        if isinstance(k, int):
            c = self._propias()[k]
            c.pedida = True
            return Column(c)
        return self.filter(k) if isinstance(k, Column) else self.select(*k)

    def _propias(self): return [X.Col(n, True, k) for n, k in zip(self.columns, self.schema.ids)]

    def _con_ocultas(self, exprs):
        """Spark deja filtrar y ordenar por columnas que un select anterior quito: las recupera, las usa y las vuelve a
        quitar. Devuelve esta tabla o una igual con las columnas que faltaban detras."""
        faltan, err = [], None
        for c in (c for e in exprs for c in e.cols()):
            try: c.tipo(self.schema)
            except AnalysisException as x:
                if not x.getCondition().startswith(("UNRESOLVED_COLUMN", "MISSING_ATTRIBUTES")): raise
                faltan.append(c); err = err or x
        if not faltan: return self
        if self._amp is None: raise err
        try: return self._amp(faltan)
        except AnalysisException: raise err from None

    def _con_enteras(self, ex, faltan, ids=()):
        """El select con las columnas que faltaban detras. De un campo (m.importe) se guarda la columna entera, m."""
        lig = [c.ligar(self.schema) for c in faltan]
        return self._proyectar(ex + [self._propias()[l.i] if l.camino else c for c, l in zip(faltan, lig)], len(ex), ids)

    def _recuperando(self, exprs, hacer):
        """hacer(tabla) sobre la tabla ampliada, si hace falta, y devuelve solo las columnas propias."""
        antes, amp = Registro.transformaciones, self._con_ocultas(exprs)
        r = hacer(amp)
        if amp is not self:
            n = len(self.columns)
            r = r._estrecho(self.schema, lambda p: [_sigue(f, f[:n]) for f in p], f"Project [{', '.join(self.columns)}]")
            r._pide = lambda ids, d=r._padre: d._podar(set(self.schema.ids) if ids is None else ids)
            r._baja = lambda cs, d=r._padre: {d: cs}
            r._es(lambda d=r._padre: T.P("proy", [T.logico(d)], lista=T.columnas(self.schema)))
        r._amp = lambda faltan: hacer(self._con_ocultas(faltan + exprs))
        Registro.transformaciones = antes + 1
        return r

    # --- transformaciones estrechas
    def select(self, *cols):
        cs = list(map(_c, _lista(cols)))
        r = self._proyectar(self._estrellas(cs))
        return r._escrito(lambda: T.escrito_select(r, cs), self)

    def _estrellas(self, exprs):
        """Cambia * y tabla.* por sus columnas, tambien dentro de struct(...)."""
        def abrir(e):
            if not any(isinstance(c, X.Col) and c.partes[-1] == "*" for c in e.cols()): return e
            c = copy.copy(e)
            c.hijos = tuple(x for h in e.hijos for x in (self._estrellas([h]) if isinstance(h, X.Col) else [abrir(h)]))
            return c
        ex, exprs = [], [e if isinstance(e, X.Col) else abrir(e) for e in exprs]
        for e in exprs:
            if not isinstance(e, X.Col) or e.partes[-1] != "*": ex.append(e)
            elif len(e.partes) == 1: ex += self._propias()
            elif len(e.partes) == 2 and self._de_tabla(e.partes[0]):          # m.*: las columnas de la tabla con alias m
                d = self._todas if self._usando else self          # tras un join con nombres, tambien su copia de la clave
                ex += [c for c, q in zip(d._propias(), d.schema.quals) if (q or "").lower() == e.partes[0].lower()]
            elif self._con_meta and e.partes[0].lower() == "_metadata" and "_metadata" not in self.columns:
                from pyspark.sql._ficheros import _META
                ex += [X.Alias(X.Col(f"_metadata.{n}"), n) for n in _META.names]
            else:
                try: t = X.Col(".".join(e.partes[:-1])).tipo(self.schema)
                except AnalysisException:
                    raise AnalysisException("CANNOT_RESOLVE_STAR_EXPAND", f"Cannot resolve {X._sql(e.partes[:-1])}.* given input columns {', '.join(f'`{c}`' for c in sorted(self.columns))}. "
                                            "Please check that the specified table or struct exists and is accessible in the input columns.", "42704") from None
                if not isinstance(t, StructType): raise AnalysisException("", f"Can only star expand struct data types. Attribute: `List({', '.join(e.partes[:-1])})`.")
                ex += [X.Alias(X.Col(".".join(f"`{p}`" for p in [*e.partes[:-1], n])), n) for n in t.names]
        # select(col.cast(...)) conserva el nombre de la columna, como en Spark
        def con_nombre(h):
            if not isinstance(h, X.Col): return isinstance(h, X.Alias)
            try: h.tipo(self.schema)
            except AnalysisException: return True
            return not h.camino          # un campo de dentro (r.a) si se llama CAST(r.a AS ...)
        return [X.Alias(e, e.hijos[0].titulo()) if getattr(e, "nom", "") in ("cast", "try_cast") and con_nombre(e.hijos[0]) else e for e in ex]

    def _de_tabla(self, q): return any((x or "").lower() == q.lower() for x in self.schema.quals or [])

    def alias(self, alias):
        """Pone nombre a la tabla: despues de un join, m.importe es la columna importe de esta tabla."""
        assert isinstance(alias, str), "alias should be a string"
        esq = StructType(self.schema.fields)
        esq.ids, esq.quals, esq.dobles = self.schema.ids, [alias] * len(esq.fields), self.schema.dobles
        r = DataFrame(self.sparkSession, esq, self._partes, self._stages, self._plan, self)          # en el plan fisico no se ve
        r._pide = self._podar
        r._pista = self._pista
        return r._igual_que(self)._es(self._sobre("alias", nombre=alias))

    def hint(self, name, *parameters):
        """Una pista para el optimizador: con que pieza hacer el join. Una que no conoce no cambia nada."""
        if not isinstance(name, str): raise PySparkTypeError("NOT_STR", f"Argument `name` should be a str, got {type(name).__name__}.")
        r = self._derivado(self.schema, self._partes, f"ResolvedHint {name}")
        que = PISTAS.get(name.lower())
        r._pista = que or self._pista
        if que and not parameters: r._es(self._sobre("pista", que=que))._escrito(lambda: f"'UnresolvedHint {name}", self)
        elif not que: r._es(lambda: T.logico(self))
        return r._igual_que(self)

    def _laterales(self, ex):
        """Cambia cada nombre que no esta en la tabla por la columna con ese alias creada antes en la misma lista."""
        vistos, sal = {}, []
        def cambio(c):
            n = c.partes[0].lower()
            if c.ident is not None or n not in vistos or X._coincide(n, self.schema) is not None: return c
            return functools.reduce(X.Dentro, c.partes[1:], Lateral(vistos[n], n))
        for e in ex:
            r = e.cambiar(cambio) if vistos else e
            for v in r.ventanas():
                if n := next((x.n for x in v.arbol() if isinstance(x, Lateral)), None):
                    raise AnalysisException("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW", f"The feature is not supported: Referencing a lateral column alias `{n}` in "
                                            f'window expression "{v.sin_marco()}".', "0A000")
            sal.append(X.Alias(r, e.titulo()) if isinstance(r, Lateral) else r)
            if isinstance(e, X.Alias): vistos.setdefault(e.n.lower(), r.hijos[0])
        return sal

    def _proyectar(self, ex, propios=None, ids=()):
        ex = self._meta(ex)
        if Ti.tramos(ex) and not any(e.agregada() for e in ex): d, ex = Ti.extrae(self, ex); return d._proyectar(ex, propios, ids)
        gens = [A.generador(e) for e in ex]
        for e, g in zip(ex, gens):
            for x in g.hijos if g else [e]: A.generador_suelto(x)
        if any(e.agregada() for e in ex): return GroupedData(self, []).agg(*[Column(e) for e in ex])
        if self._usando:
            amp = self._con_ocultas(ex)
            if amp is not self: return amp._proyectar(ex)
        if any(gens): return self._generar(ex, gens, propios)
        ex = self._laterales(ex)
        lig = [e.ligar(self.schema) for e in ex]
        base = self
        if any(l.ventanas() for l in lig):
            from pyspark.sql.window import con_ventanas
            base = con_ventanas(self, lig)
            if self._fl:
                e, v = next((e, l.ventanas()[0]) for e, l in zip(ex, lig) if l.ventanas())
                Fl.marca(base, Fl.No(f"Window function is not supported in {v.hijos[0].nombre().upper()} (as column `{e.titulo()}`) on streaming DataFrames/Datasets.\n"
                                     "Structured Streaming only supports time-window aggregation using the WINDOW function.", "NON_TIME_WINDOW_NOT_SUPPORTED_IN_STREAMING"))
        esq = StructType([StructField(l.titulo(), l.t, e.nulo(self.schema), _notas(l, self.schema)) for e, l in zip(ex, lig)])
        esq.ids = [self.schema.ids[l.i] if isinstance(l, X.Col) and not l.camino else X.Id() for l in lig]
        esq.ids[:len(ids)] = ids          # al recuperar una columna, las que ya habia siguen siendo las mismas
        if self.schema.quals: esq.quals = [self.schema.quals[l.i] if isinstance(l, X.Col) and not l.camino else None for l in lig]
        esq.propios = propios
        nombres = ", ".join(esq.names)
        propias, directo = U.hay(lig), []          # las funciones del alumno se calculan antes, para toda la particion
        avisan = [X.avisa(l) for l in lig]          # raise_error y assert_true: si nadie pide esa columna, no se calcula
        a_medida, ronda = propias or any(avisan), [0, 0, 0]
        def por_filas(p):
            if propias:
                p = p[:Poda.topes.get(id(r))]
                ids = Poda.pedidas.get(("udf", id(r)))
                if not directo: directo.append(base is self and U.de_columnas(self))
                p = U.proyecta(lig, p, r._conds, [ids is None or any(k is x for x in ids) for k in esq.ids], directo[0])
                pide = [ids is None or not (a or U.hay([l])) or any(k is x for x in ids) for k, l, a in zip(esq.ids, lig, avisan)]
                return [_sigue(f, [l.ev(f) if si else None for l, si in zip(lig, pide)]) for f in p]
            if a_medida:
                tope, ids = Poda.topes.get(id(r)), Poda.pedidas.get(("udf", id(r)))
                if tope is not None:          # limit y show miran una particion; si no basta, varias a la vez, y paran al tener bastantes
                    k = X.Parte.k
                    if k == 0: ronda[:] = 0, 0, 1          # filas ya vistas, las que habia al empezar la ronda y donde acaba
                    elif k >= ronda[2]: ronda[1:] = ronda[0], k + (4 * k if not ronda[0] else min(-int(-1.5 * max(0, tope - ronda[0]) * k // ronda[0]), 4 * k) or 1)
                    p = p[:tope] if ronda[1] < tope else []
                    ronda[0] += len(p)
                for c in D.por_debajo(r._conds, lig): p = [f for f in p if c.ev(f)]          # el filtro de encima va antes
                pide = [ids is None or not a or any(k is x for x in ids) for k, a in zip(esq.ids, avisan)]
                return [_sigue(f, [l.ev(f) if si else None for l, si in zip(lig, pide)]) for f in p]
            return [_sigue(f, [l.ev(f) for l in lig]) for f in p]
        r = base._estrecho(esq, por_filas, f"Project [{nombres}]")
        r._es(lambda: T.proyeccion(self, lig, esq))
        if self._fl and any(isinstance(x, D.NumeroFila) for l in lig for x in l.arbol()): Fl.sin_admitir(r, "Expression(s): monotonically_increasing_id() is not supported with streaming DataFrames/Datasets")
        r._de_select = base is self
        if base is self:          # solo hacen falta las columnas de las expresiones que alguien pide
            usa = [(k, {self.schema.ids[c.i] for c in l.cols()}) for k, l in zip(esq.ids, lig)]
            def pide(ids):
                if a_medida: k = "udf", id(r); antes = Poda.pedidas.get(k, set()); Poda.pedidas[k] = None if ids is None or antes is None else antes | set(ids)
                self._podar({x for k, u in usa if ids is None or k in ids for x in u})
            r._pide = pide
            r._baja = lambda cs: {self: D.por_debajo(cs, lig)}
        if base._reparto and all(any(x is y for y in esq.ids) for x in base._reparto[0]): r._reparto = base._reparto
        r._amp = lambda faltan: self._con_ocultas(faltan)._con_enteras(ex, faltan, esq.ids)
        return r

    def _generar(self, ex, gens, propios):
        """Un select con explode o alguno de su familia: cada fila sale tantas veces como elementos tiene la lista."""
        ns = {n.lower() for e, g in zip(ex, gens) if g for n in (e.ns if isinstance(e, X.AliasVarios) else [e.n] if isinstance(e, X.Alias) else [])}
        usa = any(c.ident is None and c.partes[0].lower() in ns and X._coincide(c.partes[0], self.schema) is None for e in ex for c in e.cols())
        if usa or any(e.ventanas() for e in ex):          # primero las filas nuevas; las demas columnas ya las ven
            d, nuevos, k = self, [], len(self.columns)
            for i, (e, g) in enumerate(zip(ex, gens)):
                if g:
                    salen = A.nombres_de_salida(e, g.ligar(d.schema))
                    d = d._proyectar([*d._propias(), X.AliasVarios(g, [f"_gen{i}_{j}" for j in range(len(salen))])])
                    nuevos += [X.Alias(X.Col(d.columns[k + j], True, d.schema.ids[k + j]), n) for j, n in enumerate(salen)]
                    k += len(salen)
                else: nuevos.append(e)
            return d._proyectar(nuevos)
        ex = self._laterales(ex)
        lig = [e.ligar(self.schema) for e in ex]
        campos, ids, quals = [], [], []
        for e, l, g in zip(ex, lig, gens):
            if g:
                salida = A.generador(l).columnas
                campos += [StructField(n, t, x) for n, (_, t, x) in zip(A.nombres_de_salida(e, A.generador(l)), salida)]
                ids += [X.Id() for _ in salida]; quals += [None] * len(salida)
                continue
            directa = isinstance(l, X.Col) and not l.camino
            campos.append(StructField(l.titulo(), l.t, e.nulo(self.schema), _notas(l, self.schema)))
            ids.append(self.schema.ids[l.i] if directa else X.Id())
            quals.append(self.schema.quals[l.i] if directa and self.schema.quals else None)
        esq = StructType(campos)
        esq.ids, esq.propios = ids, None if propios is None else len(campos) - len(ex) + propios
        if self.schema.quals: esq.quals = quals
        donde = {i for i, g in enumerate(gens) if g}
        def explotar(p): return [_sigue(f, x) for f in p for x in A.cruzar([A.generador(l).ev(f) if i in donde else (l.ev(f),) for i, l in enumerate(lig)], donde)]
        r = self._estrecho(esq, explotar, f"Generate {', '.join(g.nom.removesuffix('_outer') for g in gens if g)} [{', '.join(esq.names)}]")
        r._amp = lambda faltan: self._con_ocultas(faltan)._con_enteras(ex, faltan)
        return r

    def selectExpr(self, *e): return self.select(*[x if x == "*" else Column(X.analizar(x, True)) for x in _lista(e)])

    def filter(self, cond):
        if not isinstance(cond, (str, Column)):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", "Argument `condition` should be Column or str, got "
                                   f"{type(cond).__name__}.")
        e = X.analizar(cond) if isinstance(cond, str) else cond._e
        e0, (e,) = e, self._meta([self._ya_agregado(e)])
        return self._recuperando([e], lambda d: d._filtrar(e))._escrito(lambda: T._marca("Filter", T.crudo(e0, isinstance(cond, str))), self)

    def _ya_agregado(self, e):
        """filter("sum(x) > 100") tras un agg: sum(x) es la columna que ya se ha calculado, como un HAVING."""
        if isinstance(e, X.Agr) and e.nombre() in self.columns: return X.Col(e.nombre(), True)
        if not e.hijos or not e.agregada(): return e
        c = copy.copy(e)
        c.hijos = tuple(map(self._ya_agregado, e.hijos))
        return c

    def _filtrar(self, e):
        A.generador_suelto(e, f"'Filter {e.nombre()}")
        if e.agregada():
            from pyspark.sql._consulta import con_tabla
            raise AnalysisException("INVALID_WHERE_CONDITION", f'The WHERE condition "{e.nombre()}" contains invalid '
                                    f"expressions: {', '.join(con_tabla(a, self.schema) for a in e.agregadas())}.\nRewrite the query to avoid "
                                    "window functions, aggregate functions, and generator functions in the WHERE clause.", "42903")
        lig = e.ligar(self.schema)
        from pyspark.sql.window import no_vale_en
        no_vale_en(lig)
        if not isinstance(lig.t, BooleanType):
            raise AnalysisException("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", f'Cannot resolve "{e.nombre()}" due to data '
                                    f'type mismatch: Filter expression "{e.nombre()}" of type '
                                    f'"{lig.t.sql}" is not a boolean.', "42K09")
        propias, fuente = U.hay([lig]), None if self._cacheado else self._propia
        def deja(p):
            if propias: return U.filtra(lig, p, U.de_columnas(self))
            if fuente is None: return [f for f in p if lig.ev(f)]
            from pyspark.sql.datasource import aun_aqui          # lo que la fuente dice que ya ha filtrado, Spark no lo comprueba
            es = [x for x in D.partes_y(lig) if aun_aqui(fuente, x)]
            return [f for f in p if all(x.ev(f) for x in es)]
        r = self._estrecho(self.schema, deja, f"Filter {e.nombre()}")
        r._propia = fuente
        return r._pidiendo([lig])._con_filtro(lig)._empujando(lig)._es(self._sobre_x("filtro", lig))

    _propia = None          # la lectura de una fuente de datos propia, si no hay entre medias mas que filtros
    _bd = None          # si los filtros llegan a una base de datos: (su lectura, las columnas de los filtros, las de los que se quedan aqui)
    def _empujando(self, lig):
        """Un filtro que hace la base de datos ya no se dibuja, ni hace falta traer sus columnas para comprobarlo."""
        if self._padre._bd is None or self._padre._cacheado: return self
        d, (bd, suyas, quedan) = self._padre, self._padre._bd
        partes = D.partes_y(lig)
        aqui = [p for p in partes if not D._empujado(p)]
        def ids_de(es): return {d.schema.ids[c.i] for e in es for c in e.cols()}
        self._bd = bd, suyas | ids_de(partes), quedan | ids_de(aqui)
        self._pide = lambda ids: bd._apuntar(None if ids is None else ids | self._bd[1], None if ids is None else ids | self._bd[2])
        if not aqui: self._plan = lambda: self._bajando(d._plan)
        return self
    where = filter

    def _con_filtro(self, lig):
        d = self._padre
        self._baja, self._reparto = lambda cs: {d: D.partes_y(lig) + cs}, d._reparto
        return self

    def withColumn(self, n, c):
        if not isinstance(c, Column):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `col` should be Column, got {type(c).__name__}.")
        return self.withColumns({n: c})

    def withColumns(self, m):
        if not isinstance(m, dict):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `colsMap` should be dict, got {type(m).__name__}.")
        cs, nuevas = [], {k.lower(): X.Alias(self._estrellas([X.Alias(_c(v), k)])[0].hijos[0], k) for k, v in m.items()}
        for c in self._propias():
            k = c.n.lower()
            cs.append(nuevas[k] if k in nuevas else c)
        hay = set(map(str.lower, self.columns))
        r = self._proyectar(cs + [e for k, e in nuevas.items() if k not in hay])
        return r._escrito(lambda: f"'Project [unresolvedstarwithcolumns({', '.join([*m, *(T.crudo(_c(v)) for v in m.values()), 'None'])})]", self)

    def withMetadata(self, columnName, metadata):
        """Una etiqueta para la columna. Viaja con ella mientras no se transforme."""
        if not isinstance(metadata, dict): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `metadata` should be dict, got {type(metadata).__name__}.")
        self._proyectar([X.Col(columnName)])          # si no existe, el error de siempre
        return self._proyectar([X.Alias(c, columnName, metadata) if c.n.lower() == columnName.lower() else c for c in self._propias()])

    def _renombrado(self, nombres, todas=False):
        return self._proyectar([X.Alias(c, n) if todas or n != c.n else c for c, n in zip(self._propias(), nombres)])

    def withColumnRenamed(self, a, b):
        if not isinstance(b, str): raise PySparkTypeError("NOT_ITERABLE", "Column is not iterable.")
        return self._renombrado([b if n.lower() == a.lower() else n for n in self.columns])

    def withColumnsRenamed(self, m):
        if not isinstance(m, dict):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `colsMap` should be dict, got {type(m).__name__}.")
        ns = self.columns
        for a, b in m.items(): ns = [b if n.lower() == a.lower() else n for n in ns]
        return self._renombrado(ns)

    def toDF(self, *n):
        for x in n:
            if not isinstance(x, str):
                raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `cols` should be list[str], got {type(x).__name__}.")
        if len(n) != len(self.columns):
            raise AnalysisException("ASSIGNMENT_ARITY_MISMATCH", "The number of columns or variables assigned or aliased: "
                                    f"{len(self.columns)} does not match the number of source expressions: {len(n)}.", "42802")
        return self._renombrado(n, True)

    def drop(self, *cols):
        fuera = set()
        for c in cols:
            if isinstance(c, str): fuera |= {k for k, n in enumerate(self.columns) if n.lower() == c.lower()}
            else:
                e = _c(c)
                try: e.tipo(self.schema); fuera.add(e.i)
                except AnalysisException: pass            # quitar algo que no esta no es un error
        return self._proyectar([c for k, c in enumerate(self._propias()) if k not in fuera])

    def transform(self, func, *args, **kwargs):
        r = func(self, *args, **kwargs)
        assert isinstance(r, DataFrame), f"Func returned an instance of type [{type(r)}], should have been DataFrame."
        return r

    def observe(self, observation, *exprs):
        """Calcula unas metricas con las filas que pasan por aqui en la primera accion, sin leer los datos otra vez."""
        from pyspark.sql._observa import poner
        return poner(self, observation, exprs)

    def union(self, o):
        from pyspark.sql._unir import tipos_comunes
        ts = tipos_comunes(self, o, "UNION")
        esq = StructType([StructField(a.name, t, a.nullable or b.nullable, a.metadata) for a, b, t in zip(self.schema, o.schema, ts)])
        esq.ids, esq.quals = [i if f.dataType == t else X.Id() for i, f, t in zip(self.schema.ids, self.schema, ts)], self.schema.quals
        ts = [f.dataType for f in esq]
        def fn(): return [[tuple(X.convertir(v, t) for v, t in zip(f, ts)) for f in p]
                          for p in self._partes() + o._partes()]
        def plan():
            a, b = self._plan(), o._plan()
            return ["Union", ":- " + a[0]] + [":  " + x for x in a[1:]] + ["+- " + b[0]] + ["   " + x for x in b[1:]]
        r = DataFrame(self.sparkSession, esq, fn, self._stages + o._stages - 1, plan, self)
        def pide(ids): self._podar(r._del_padre(ids)); o._podar(r._del_padre(ids, o))
        r._pide, r._con_meta = pide, False
        if self is not o and all(a.dataType == b.dataType for a, b in zip(self.schema, o.schema)): r._baja = lambda cs: {self: cs, o: cs}
        r._tam = self._tam + o._tam
        r._es(lambda: T.junta(self, o, esq))._crudo = lambda: T.escrito_union(self, o)
        return Fl.junta(r, self, o, ("union",))
    unionAll = union

    def unionByName(self, o, allowMissingColumns=False):
        """Junta por nombre, no por posicion. Con allowMissingColumns, lo que falta en un lado queda en nulo."""
        def busca(n, d): return next((k for k, x in enumerate(d.columns) if x.lower() == n.lower()), None)
        dcha = []
        for n in self.columns:
            k = busca(n, o)
            if k is None and not allowMissingColumns:
                raise AnalysisException("UNRESOLVED_COLUMN_AMONG_FIELD_NAMES", f'Cannot resolve column name "{n}" among ({", ".join(o.columns)}).', "42703")
            dcha.append(X.Col(o.columns[k], True, o.schema.ids[k]) if k is not None else X.Alias(X.Cast(X.Lit(None), self.schema[busca(n, self)].dataType), n))
        izq = self
        if allowMissingColumns:
            sobran = [k for k, n in enumerate(o.columns) if busca(n, self) is None]
            izq = self._proyectar(self._propias() + [X.Alias(X.Cast(X.Lit(None), o.schema[k].dataType), o.columns[k]) for k in sobran])
            dcha += [X.Col(o.columns[k], True, o.schema.ids[k]) for k in sobran]
        elif len(o.columns) != len(self.columns): return self.union(o)
        r = izq.union(o._proyectar(dcha))
        r._crudo = None          # el plan que se ve es ya el resuelto
        return r

    def _hasta(self, n, f):
        """f(), sabiendo que bastan n filas. Un select no las cambia: el limite pasa a traves de el."""
        d, puestos = self, []
        while d._de_select and not d._cacheado: Poda.topes[id(d)] = n; puestos.append(id(d)); d = d._padre
        o, vistas = self, []          # las metricas de observe() que solo veran unas filas
        while o is not None and not o._cacheado:
            if o._observa: vistas.append(o._observa)
            o = o._padre if o._padre is not None and o._padre._stages == o._stages else None
        for c in vistas: c.corta = True
        try:
            r = f()
            if len(r if not r or isinstance(r[0], tuple) else [x for p in r for x in p]) < n: [c.calcula() for c in vistas]          # no han llegado a n: se ha leido todo
            return r
        finally:
            for c in vistas: c.corta = False
            for k in puestos: Poda.topes.pop(k, None)

    def limit(self, n):
        _no_negativo(n, "limit")
        r = self._derivado(self.schema, lambda: [[f for p in self._hasta(n, self._partes) for f in p][:n]], f"CollectLimit {n}")._pidiendo([])
        r._mez, r._reparto = True, ([], 1)          # una sola particion: ya esta todo junto
        if self._orden and not self._cacheado:          # ordenar y quedarse con unas pocas: cada tarea aparta las suyas, y no hay shuffle
            d, orden = self._orden
            r._stages, plan = d._stages, lambda: _bajo(f"TakeOrderedAndProject(limit={n}, orderBy=[{orden}], output=[{','.join(self.columns)}])", d._plan())
            r._plan = lambda: r._bajando(plan)
        r._amp = lambda faltan: self._con_ocultas(faltan).limit(n)
        Fl.marca(r, Fl.No("", vale=lambda modo, agregada: modo == "complete" and agregada, simula="limit() en un flujo que no está agregado en modo complete"))
        return r._es(lambda: T.P("gl", [T.P("ll", [T.logico(self)], n=n)], n=n))

    def offset(self, n):
        _no_negativo(n, "offset")
        r = self._derivado(self.schema, lambda: [[f for p in self._partes() for f in p][n:]], f"CollectLimit offset={n}")._pidiendo([])
        return Fl.sin_admitir(r, "Offset is not supported on streaming DataFrames/Datasets")

    # --- muestras. Con la misma semilla y el mismo reparto en particiones salen las mismas filas que en Spark real.
    def _muestrear(self, a, b, semilla, op):
        def fn():
            sal = []
            for k, p in enumerate(self._partes()):
                azar = Azar(semilla + k)
                sal.append([f for f in p if a <= azar.siguiente() < b])
            return sal
        return Fl.sin_admitir(self._derivado(self.schema, fn, op)._pidiendo([]), "Sampling is not supported on streaming DataFrames/Datasets")

    def sample(self, withReplacement=None, fraction=None, seed=None):
        tipos = ", ".join(type(x).__name__ for x in (withReplacement, fraction, seed))
        if isinstance(withReplacement, float):       # sample(0.1, 42). Como en Spark real, sample(0.1, seed=42) ignora la semilla
            withReplacement, fraction, seed = False, withReplacement, fraction
        elif not isinstance(withReplacement, (bool, type(None))) or not isinstance(fraction, float):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", "Argument `withReplacement (optional), fraction (required) and "
                                   f"seed (optional)` should be bool, float or int, got {tipos}.")
        if withReplacement: raise NoSimulado("sample(withReplacement=True)")
        if not 0 <= fraction <= 1:
            raise IllegalArgumentException("", f"requirement failed: Sampling fraction ({fraction}) must be on interval "
                                           "[0, 1] without replacement")
        return self._muestrear(0.0, fraction, semilla := _semilla(seed), f"Sample 0.0, {fraction}, false")._es(self._sobre("muestra", a=0.0, b=fraction, semilla=semilla))

    def randomSplit(self, weights, seed=None):
        for w in weights:
            if w < 0:
                raise PySparkValueError("VALUE_NOT_POSITIVE", f"Value for `weights` must be positive, got '{w}'.")
        semilla, total, corte, sal = _semilla(seed), sum(weights), 0.0, []
        cortes = [0.0]
        for w in weights: corte += w / total; cortes.append(corte)
        def orden(f): return tuple(_clave_orden(v, True, True) for v in f)
        quieta = self._estrecho(self.schema, lambda p: sorted(p, key=orden), "Sort (local)")
        for a, b in zip(cortes, cortes[1:]): sal.append(quieta._muestrear(a, b, semilla, f"Sample {a}, {b}, false"))
        return sal

    def sampleBy(self, col, fractions, seed=None):
        if not isinstance(fractions, dict):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `fractions` should be dict, got {type(fractions).__name__}.")
        if any(not 0 <= v <= 1 for v in fractions.values()):
            raise IllegalArgumentException("", "requirement failed: Fractions must be in [0, 1], but got Map("
                                           + ", ".join(f"{k} -> {float(v)}" for k, v in fractions.items()) + ").")
        c, semilla = _c(col).ligar(self.schema), _semilla(seed)
        def fn():
            sal = []
            for k, p in enumerate(self._partes()):
                azar = Azar(semilla + k)
                sal.append([f for f in p if azar.siguiente() < fractions.get(c.ev(f), 0.0)])
            return sal
        return self._derivado(self.schema, fn, "Filter (muestra por grupos)")

    def coalesce(self, n):
        def fn():
            p = self._partes()
            return p if n >= len(p) else [[f for q in g for f in q] for g in _trocear(p, n)]
        return self._derivado(self.schema, fn, f"Coalesce {n}")._pidiendo([])._es(self._sobre("rep", n=n, mezcla=False))

    # --- transformaciones anchas
    def _claves(self, cols):
        """Columnas por las que se agrupa. Un numero es una posicion: 1 es la primera."""
        def una(c):
            if not isinstance(c, int) or isinstance(c, bool): return _c(c)
            if c < 1: raise PySparkIndexError("INDEX_NOT_POSITIVE", f"Index must be positive, got '{c}'.")
            return self[c - 1]._e
        return [una(c) for c in _lista(cols)]

    def groupBy(self, *cols): return GroupedData(self, self._claves(cols))
    groupby = groupBy

    def rollup(self, *cols):
        k = self._claves(cols)
        return GroupedData(self, k, [range(n) for n in range(len(k), -1, -1)])

    def cube(self, *cols):
        k = self._claves(cols)
        return GroupedData(self, k, [[i for i in range(len(k)) if not g >> len(k) - 1 - i & 1] for g in range(2 ** len(k))])

    def groupingSets(self, groupingSets, *cols):
        k = self._claves(cols)
        nombres = [e.nombre().lower() for e in k]
        return GroupedData(self, k, [[nombres.index(e.nombre().lower()) for e in self._claves(g)] for g in groupingSets])

    # --- de columnas a filas
    def unpivot(self, ids, values, variableColumnName, valueColumnName):
        assert ids is not None, "ids must not be None"
        def lista(x): return [_c(c) for c in (x if isinstance(x, (list, tuple)) else [x])]
        fijas = lista(ids)
        lf = [e.ligar(self.schema) for e in fijas]
        if values is None: vals = [c for i, c in enumerate(self._propias()) if i not in [getattr(l, "i", None) for l in lf]]
        else: vals = lista(values)
        if not vals:
            raise AnalysisException("UNPIVOT_REQUIRES_VALUE_COLUMNS", "At least one value column needs to be specified for UNPIVOT, all columns specified as ids.", "42K0A")
        lv = [e.ligar(self.schema) for e in vals]
        t, por = lv[0].t, {}
        for e, l in zip(vals, lv):
            t = t and (None if StringType() in (t, l.t) and t != l.t and NullType() not in (t, l.t) else X.comun(t, l.t))
            por.setdefault(l.t.sql, []).append(f"`{e.titulo()}`")
        if t is None:
            raise AnalysisException("UNPIVOT_VALUE_DATA_TYPE_MISMATCH", "Unpivot value columns must share a least common type, some types do not: ["
                                    + ", ".join(f'"{k}" ({", ".join(v[:3])}{", ..." if len(v) > 3 else ""})' for k, v in sorted(por.items())) + "].", "42K09")
        esq = StructType([StructField(e.titulo(), l.t, e.nulo(self.schema)) for e, l in zip(fijas, lf)]
                         + [StructField(variableColumnName, StringType(), False), StructField(valueColumnName, t, any(e.nulo(self.schema) for e in vals))])
        nombres = [e.titulo() for e in vals]
        return self._estrecho(esq, lambda p: [(*[l.ev(f) for l in lf], n, X.convertir(l2.ev(f), t)) for f in p for n, l2 in zip(nombres, lv)],
                              f"Expand [{', '.join(esq.names)}]")

    def melt(self, ids, values, variableColumnName, valueColumnName): return self.unpivot(ids, values, variableColumnName, valueColumnName)

    # --- resumenes de toda la tabla
    def describe(self, *cols): return self._resumir(["count", "mean", "stddev", "min", "max"], _lista(cols))
    def summary(self, *statistics): return self._resumir(list(statistics) or ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"], [])

    def _resumir(self, que, cols):
        from pyspark.sql import functions as F
        nada = F.max(F.lit(None).cast("string"))

        def dato(q, c, t):
            num = isinstance(t, NumericType)
            if q in ("count", "min", "max", "count_distinct", "approx_count_distinct"): return getattr(F, q)(c)
            if q in ("mean", "stddev"): return getattr(F, "avg" if q == "mean" else q)(c) if num else nada
            try: p = float(q.removesuffix("%")) / 100 if q.endswith("%") else -1
            except ValueError: p = -1
            if not 0 <= p <= 1:
                raise IllegalArgumentException("UNRECOGNIZED_STATISTIC", f"The statistic '{q}' is not recognized. Valid statistics include `count`, `count_distinct`, `approx_count_distinct`, "
                                               "`mean`, `stddev`, `min`, `max`, and percentile values. Percentile must be a numeric value followed by '%', within the range 0% to 100%.")
            return F.percentile_approx(c.cast("double") if isinstance(t, X.DecimalType) else c, p) if num else nada
        nk = [c for c in cols if X.indice(c, self.schema) >= 0] or [f.name for f in self.schema if isinstance(f.dataType, (NumericType, StringType))]
        ts = [self.schema[X.indice(n, self.schema)].dataType for n in nk]
        ex = [dato(q, Column(X.Col(n, True)), t).cast("string") for q in que for n, t in zip(nk, ts)]
        fila = self.groupBy().agg(*[c.alias(f"_{i}") for i, c in enumerate(ex)]) if nk else None
        esq = StructType([StructField(n, StringType()) for n in ["summary", *nk]])

        def fn():
            f = fila._partes()[0][0] if fila else ()
            return [[(q, *f[i * len(nk):(i + 1) * len(nk)]) for i, q in enumerate(que)]]
        r = DataFrame(self.sparkSession, esq, fn, 2, lambda: ["LocalTableScan [" + ", ".join(esq.names) + "]"], self)
        if fila: r._fl = fila._fl
        return r

    def approxQuantile(self, col, probabilities, relativeError):
        from pyspark.sql import _resumen as S
        cs = [col] if isinstance(col, str) else list(col)
        idx, ps = [X.indice(c, self.schema) for c in cs], self._partes()
        self._accion("approxQuantile")
        r = [S.cuantiles([[float(f[i]) for f in p if f[i] is not None and not X.es_nan(f[i])] for p in ps], relativeError) for i in idx]
        sal = [q.varios(probabilities) or [] for q in r]
        return sal[0] if isinstance(col, str) else sal

    def _par(self, f, a, b):
        """df.corr y df.cov: a diferencia de F.corr, un nulo cuenta como 0."""
        from pyspark.sql import functions as F
        a, b = (F.coalesce(F.col(c).cast("double"), F.lit(0.0)) for c in (a, b))
        return self.agg(getattr(F, f)(a, b)).first()[0]

    def corr(self, col1, col2, method=None): return self._par("corr", col1, col2)
    def cov(self, col1, col2): return self._par("covar_samp", col1, col2)

    def crosstab(self, col1, col2):
        a, b = X.indice(col1, self.schema), X.indice(col2, self.schema)
        def t(v): return "null" if v is None else X.texto(v)
        n = {}
        for f in self._accion("crosstab"):
            k = t(f[a]), t(f[b])
            n[k] = n.get(k, 0) + 1
        cs = sorted({k[1] for k in n})
        esq = StructType([StructField(f"{col1}_{col2}", StringType())] + [StructField(c, LongType(), False) for c in cs])
        return self.sparkSession._base([(x, *[n.get((x, c), 0) for c in cs]) for x in dict.fromkeys(k[0] for k in n)], esq, 1, "LocalTableScan")

    @property
    def stat(self): return self          # df.stat.crosstab(...) es lo mismo que df.crosstab(...)
    def agg(self, *e): return self.groupBy().agg(*e)

    def orderBy(self, *cols, ascending=True, **_):
        if not cols: raise PySparkValueError("CANNOT_BE_EMPTY", "At least one cols must be specified.")
        cols, ords, crudos = _lista(cols), [], []
        if not isinstance(ascending, (int, list)):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", "Argument `ascending` should be Column, int or str, got "
                                   f"{type(ascending).__name__}.")
        for c, a in zip(cols, ascending if isinstance(ascending, list) else [ascending] * len(cols)):
            if isinstance(c, int) and not isinstance(c, bool):          # por posicion: 1 es la primera y -1, al reves
                if c == 0: raise PySparkIndexError("ZERO_INDEX", "Index must be non-zero.")
                c = self[abs(c) - 1] if c > 0 else self[abs(c) - 1].desc()
            if not isinstance(c, (str, Column)):
                raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `col` should be Column, int or str, got {type(c).__name__}.")
            o = c._o if isinstance(c, Column) and c._o else X.Orden(_c(c))
            crudos.append(o if a else X.Orden(o.e, False))
            ords.append(X.Orden(self._meta([o.e])[0], crudos[-1].asc, crudos[-1].np))
        if any(o.e.azarosa() for o in ords):         # los numeros se sortean antes de mover las filas
            n = len(self.columns)
            con = self._proyectar(self._propias() + [X.Alias(o.e, f"_azar{i}") for i, o in enumerate(ords)])
            r = con._ordenar([X.Orden(X.Col(f"_azar{i}"), o.asc, o.np) for i, o in enumerate(ords)])
            return r._estrecho(self.schema, lambda p: [f[:n] for f in p], f"Project [{', '.join(self.columns)}]")
        return self._recuperando([o.e for o in ords], lambda d: d._ordenar(ords))._escrito(lambda: T.escrito_orden(crudos), self)

    def _ordenar(self, ords):
        for o in ords: A.generador_suelto(o.e, f"Sort [{o.nombre()}], true")
        lig = [o.e.ligar(self.schema) for o in ords]
        for o, l in zip(ords, lig): X.sin_orden(o, "sortorder", l.t)
        if malas := [v.nombre() for l in lig for v in l.ventanas()]:
            raise AnalysisException("UNSUPPORTED_EXPR_FOR_OPERATOR", "The query operator Sort contains one or more unsupported expressions.\nConsider to rewrite it to "
                                    f"avoid window functions, aggregate functions, and generator functions in the WHERE clause.\nInvalid expressions: [{', '.join(malas)}]", "42K0E")
        def ordenar(filas):
            for _ in range(2): U.por_partes(lig, filas)          # una vez para mirar como repartir y otra para ordenar
            for o, l in reversed(list(zip(ords, lig))):
                filas = sorted(filas, key=lambda f: _clave_orden(l.ev(f), o.asc, o.np))
            return filas
        d = ", ".join(f"{o.e.nombre()} {'ASC' if o.asc else 'DESC'} NULLS {'FIRST' if o.np else 'LAST'}" for o in ords)
        r = self._ancho(self.schema, ordenar, f"Sort [{d}]", f"rangepartitioning({d}, {self._mezclas()})", separa=lambda fs, n: _tramos(fs, ords, lig, n))._pidiendo(lig)
        r._baja, r._orden = lambda cs: {self: cs}, (self, d)
        r._con_meta = self._con_meta
        Fl.sin_admitir(r, "Sorting is not supported on streaming DataFrames/Datasets, unless it is on aggregated DataFrame/Dataset in Complete output mode", vale=lambda modo, agregada: modo == "complete" and agregada)
        return r._es(lambda: T.P("sort", [T.logico(self)], ords=T.ordenes(ords, lig, T.columnas(self.schema)), todo=True))
    sort = orderBy

    def _mezclas(self): return int(self.sparkSession.conf.get("spark.sql.shuffle.partitions", 200))

    def sortWithinPartitions(self, *cols, ascending=True, **_):
        """Ordena dentro de cada particion, sin mover filas de una a otra."""
        cols = _lista(cols)
        ords = [c._o if isinstance(c, Column) and c._o else X.Orden(_c(c)) for c in cols]
        ords = [o if a else X.Orden(o.e, False) for o, a in zip(ords, ascending if isinstance(ascending, list) else [ascending] * len(ords))]
        lig = [o.e.ligar(self.schema) for o in ords]
        def ordena(p):
            U.prepara(lig, p)
            for o, l in reversed(list(zip(ords, lig))): p = sorted(p, key=lambda f: _clave_orden(l.ev(f), o.asc, o.np))
            return p
        d = ", ".join(f"{o.e.nombre()} {'ASC' if o.asc else 'DESC'} NULLS {'FIRST' if o.np else 'LAST'}" for o in ords)
        r = self._estrecho(self.schema, ordena, f"Sort [{d}], false")._pidiendo(lig)
        r._baja, r._reparto = lambda cs: {self: cs}, self._reparto
        r._es(lambda: T.P("sort", [T.logico(self)], ords=T.ordenes(ords, lig, T.columnas(self.schema)), todo=False))
        return r._escrito(lambda: T.escrito_orden(ords, False), self)

    def dropDuplicates(self, subset=None):
        if subset is not None and not isinstance(subset, (list, tuple)):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `subset` should be list or tuple, got {type(subset).__name__}.")
        for c in subset or []:
            if c.lower() not in map(str.lower, self.columns):
                raise AnalysisException("UNRESOLVED_COLUMN_AMONG_FIELD_NAMES", f'Cannot resolve column name "{c}" among '
                                        f"({', '.join(self.columns)}).", "42703")
        claves = {c.lower() for c in (self.columns if subset is None else subset)}
        idx = [k for k, n in enumerate(self.columns) if n.lower() in claves]
        _U.sin_mapas([self.schema[i] for i in idx])
        return self._sin_repetir(idx, subset)

    def withWatermark(self, eventTime, delayThreshold):
        """Cuanto se espera a los datos que llegan tarde en un flujo. En una tabla normal no cambia nada."""
        return Ti.con_marca(self, eventTime, delayThreshold)

    def dropDuplicatesWithinWatermark(self, subset=None):
        """Quita los repetidos que llegan cerca unos de otros: cada clave se recuerda solo mientras dura el margen de la marca de agua."""
        if subset is not None and not isinstance(subset, (list, tuple)):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `subset` should be list or tuple, got {type(subset).__name__}.")
        for c in subset or []: X.indice(c, self.schema)
        claves = {c.lower() for c in (self.columns if subset is None else subset)}
        if not self._fl: raise AnalysisException("_LEGACY_ERROR_TEMP_3102", "dropDuplicatesWithinWatermark is not supported with batch DataFrames/DataSets;")
        return self._sin_repetir([k for k, n in enumerate(self.columns) if n.lower() in claves], subset, True)

    def _sin_repetir(self, idx, subset, cerca=False):
        def fn(filas):
            vistos = {}
            for f in filas: vistos.setdefault(tuple(X.igualar(f[i]) for i in idx), f)
            return [tuple(X.igualar(v) if i in idx else v for i, v in enumerate(f)) for f in vistos.values()]
        if self._fl:
            estado = Fl.Estado([(self.columns[i], type(self.schema[i].dataType).__name__) for i in idx], [], "dedupeWithinWatermark" if cerca else "dedupe", self)
            horas = Ti.de_la_marca(self.schema)
            hora = next((i for i in horas if cerca or i in idx), horas[0] if horas else None)
            estado.evento = hora is not None and (cerca or hora in idx)
            fn = Fl.sin_repetir(fn, idx, estado, hora, self.schema[hora].metadata[Ti.RETRASO] if cerca and hora is not None else None)
        ks, op = ", ".join(subset or self.columns), f"HashAggregate(keys=[{', '.join(subset or self.columns)}], functions=[])"
        r = self._ancho(self.schema, fn, op, f"hashpartitioning({ks}, {self._mezclas()})", op, self._repartida([self.schema.ids[i] for i in idx]),
                        lambda fs, n: D.por_hash(fs, idx, [self.schema[i].dataType for i in idx], n))
        r._reparto = self._reparto if self._repartida([self.schema.ids[i] for i in idx]) else ([self.schema.ids[i] for i in idx], self._mezclas())
        r._pide = lambda ids: self._podar(None if ids is None else ids | {self.schema.ids[i] for i in idx})
        if self._fl:
            Fl.marca(r, estado)
            if cerca and hora is None: Fl.sin_admitir(r, "dropDuplicatesWithinWatermark is not supported on streaming DataFrames/DataSets without watermark")
        r._es(lambda: T.P("dedup", [T.logico(self)], claves=[T.columnas(self.schema)[i] for i in idx]))
        return r._escrito(lambda: "'UnresolvedDeduplicate " + ("DeduplicateAllColumnsAsKey" if subset is None else f"DeduplicateKeyColumns(List({', '.join(subset)}))") + ", false, true", self)
    drop_duplicates = dropDuplicates
    def distinct(self): return self.dropDuplicates()

    def repartition(self, n, *cols):
        suelto = not isinstance(n, int)
        if suelto: n, cols = self._mezclas(), (n, *cols)          # sin numero: Spark junta despues las particiones pequeñas en una
        lig = [_c(c).ligar(self.schema) for c in cols]
        def fn():
            ps = self._partes()
            s = D.reparto([f for p in ps for f in p], lig, n) if lig else D.por_turnos(ps, n, [f.dataType for f in self.schema])
            return [[f for p in s for f in p]] if suelto and self._adaptativa() else s
        op = f"Exchange hashpartitioning({', '.join(_c(c).nombre() for c in cols)}, {n})" if cols else \
            f"Exchange RoundRobinPartitioning({n})"
        r = self._derivado(self.schema, fn, op, 1)._pidiendo(lig)
        r._baja = lambda cs: {self: cs}
        if lig and all(isinstance(l, X.Col) and not l.camino for l in lig): r._reparto = ([self.schema.ids[l.i] for l in lig], n)
        r._mez = True
        if not cols: return r._es(self._sobre("rep", n=n, mezcla=True))
        r._es(lambda: T.P("repe", [T.logico(self)], exs=[T.de_x(l, T.columnas(self.schema)) for l in lig], n=None if suelto else n))
        return r._escrito(lambda: f"'RepartitionByExpression [{', '.join(T.crudo(_c(c)) for c in cols)}]" + ("" if suelto else f", {n}"), self)

    def repartitionByRange(self, n, *cols):
        """Reparte por tramos: en la primera particion, los valores mas bajos; en la ultima, los mas altos."""
        suelto = not isinstance(n, int)
        if suelto: n, cols = self._mezclas(), (n, *cols)
        if not cols: raise PySparkValueError("CANNOT_BE_EMPTY", "At least one partition-by expression must be specified.")
        ords = [c._o if isinstance(c, Column) and c._o else X.Orden(_c(c)) for c in cols]
        lig = [o.e.ligar(self.schema) for o in ords]
        def fn():
            s = _tramos([f for p in self._partes() for f in p], ords, lig, n)
            return [[f for p in s for f in p]] if suelto and self._adaptativa() else s
        d = ", ".join(f"{o.e.nombre()} {'ASC' if o.asc else 'DESC'} NULLS {'FIRST' if o.np else 'LAST'}" for o in ords)
        r = self._derivado(self.schema, fn, f"Exchange rangepartitioning({d}, {n})", 1)._pidiendo(lig)
        r._mez, r._baja = True, lambda cs: {self: cs}
        r._es(lambda: T.P("repe", [T.logico(self)], exs=T.ordenes(ords, lig, T.columnas(self.schema)), n=None if suelto else n))
        return r._escrito(lambda: f"'RepartitionByExpression [{', '.join(map(T.crudo_orden, ords))}]" + ("" if suelto else f", {n}"), self)

    # --- nulos. Aqui, y solo aqui, Spark trata NaN como si fuera NULL
    def _subconjunto(self, subset):
        if subset is not None and not isinstance(subset, (str, list, tuple)):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `subset` should be list, str or tuple, got {type(subset).__name__}.")
        return [subset] if isinstance(subset, str) else self.columns if subset is None else list(subset)

    def dropna(self, how="any", thresh=None, subset=None):
        if how not in ("any", "all"):
            raise PySparkValueError("VALUE_NOT_ALLOWED", "Value for `how` has to be amongst the following values: ['any', 'all'].")
        if thresh is not None and not isinstance(thresh, int): raise IllegalArgumentException("", f"how ({thresh}) must be 'any' or 'all'")
        idx = [X.indice(c, self.schema) for c in self._subconjunto(subset)]
        minimo = thresh if thresh is not None else len(idx) if how == "any" else 1
        r = self._estrecho(self.schema, lambda p: [f for f in p if sum(f[i] is not None and not X.es_nan(f[i]) for i in idx) >= minimo],
                              f"Filter atleastnnonnulls({minimo}, {', '.join(self.columns[i] for i in idx)})")
        r._pide = lambda ids: self._podar(None if ids is None else ids | {self.schema.ids[i] for i in idx})
        return r._es(lambda: T.P("filtro", [T.logico(self)], cond=T.no_nulos(minimo, [T.columnas(self.schema)[i] for i in idx])))

    def fillna(self, value, subset=None):
        if not isinstance(value, (bool, dict, float, int, str)):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `value` should be bool, dict, float, int or str, got {type(value).__name__}.")
        por_col = isinstance(value, dict)
        m = {k.lower(): v for k, v in value.items()} if por_col else {c.lower(): value for c in self._subconjunto(subset)}
        for c in m: X.indice(c, self.schema)
        if None in m.values(): raise IllegalArgumentException("", "fillna no admite None: rellenar con un nulo no cambia nada")

        def relleno(f):
            """Un valor suelto solo rellena las columnas de su tipo. Un diccionario convierte cada valor al tipo de su columna."""
            v, t = m.get(f.name.lower()), f.dataType
            if por_col or v is None: return v
            return v if isinstance(t, BooleanType if isinstance(v, bool) else StringType if isinstance(v, str) else NumericType) else None
        r = [relleno(f) for f in self.schema]
        ts = [f.dataType for f in self.schema]
        def cierto(v, t):          # ¿seguro que no queda ningun nulo? Spark no lo da por hecho si puede fallar la conversion
            if isinstance(t, StringType) or isinstance(v, str): return isinstance(t, StringType)
            return isinstance(t, BooleanType) or isinstance(t, (X.DoubleType, X.FloatType)) or por_col and isinstance(v, int)
        esq = StructType([StructField(f.name, f.dataType, f.nullable and (v is None or not cierto(v, f.dataType))) for f, v in zip(self.schema, r)])
        esq.ids = [k if v is None else X.Id() for k, v in zip(self.schema.ids, r)]
        esq.quals = self.schema.quals

        def rellenar(p):
            c = [X.convertir(v, t) for v, t in zip(r, ts)]
            return [_sigue(f, [c[i] if c[i] is not None and (v is None or X.es_nan(v)) else v for i, v in enumerate(f)]) for f in p]
        sal = self._estrecho(esq, rellenar, f"Project [{', '.join(self.columns)}]")
        sal._pide = lambda ids: self._podar(sal._del_padre(ids))
        puestos = [float(v) if not por_col and isinstance(v, int) and not isinstance(v, bool) else v for v in r]
        return sal._es(lambda: T.rellena(self, puestos, esq)[0])._escrito(lambda: T.rellena(self, puestos, esq)[1], self)

    def replace(self, to_replace, value=_FALTA, subset=None):
        simples = (bool, float, int, str)
        if value is _FALTA:
            if not isinstance(to_replace, dict):
                raise PySparkTypeError("ARGUMENT_REQUIRED", "Argument `value` is required when `to_replace` is dict.")
            value = None
        for n, v, vale in (("to_replace", to_replace, (*simples, list, tuple, dict)), ("value", value, (*simples, list, tuple, type(None)))):
            if not isinstance(v, vale) and (n == "to_replace" or not isinstance(to_replace, dict)):
                raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `{n}` should be bool, dict, float, int, str or tuple, got {type(v).__name__}.")
        if isinstance(to_replace, dict): m = to_replace
        else:
            de = [to_replace] if isinstance(to_replace, simples) else list(to_replace)
            a = list(value) if isinstance(value, (list, tuple)) else [value] * len(de)
            if len(de) != len(a):
                raise PySparkValueError("LENGTH_SHOULD_BE_THE_SAME", f"to_replace and value should be of the same length, got {len(de)} and {len(a)}.")
            m = dict(zip(de, a))
        def todos(t): return all(isinstance(k, t) for k in m) and all(v is None or isinstance(v, t) for v in m.values())
        if not any(map(todos, (bool, str, (float, int)))):
            raise PySparkValueError("MIXED_TYPE_REPLACEMENT", "Mixed type replacements are not supported.")
        toca = {X.indice(c, self.schema) for c in self._subconjunto(subset)}
        clase = BooleanType if todos(bool) else StringType if todos(str) else NumericType

        def columna(i, f):
            if i not in toca or not isinstance(f.dataType, clase) or not m: return X.Col(f.name, True, self.schema.ids[i])
            c, t = X.Col(f.name, True, self.schema.ids[i]), f.dataType
            def valor(x): return X.medida(float(x)) if clase is NumericType else x
            def cambia(x):
                if x is None: return None
                for k, v in m.items():
                    if valor(k) == valor(x): return X.convertir(v, t)
                return x
            return X.Alias(X.Fun("replace", [c], t, cambia, False, nulo=f.nullable or None in m.values()), f.name)
        sal = self._proyectar([columna(i, f) for i, f in enumerate(self.schema)])
        return sal._es(lambda: T.cambiados(self, m, toca, sal.schema))

    # --- vistas: un nombre para usar la tabla desde spark.sql
    def _vista(self, n, cambia, glob):
        from pyspark.sql._consulta import guardar_vista
        self.sparkSession._viva()
        guardar_vista(self.sparkSession, self, n, cambia, glob)
    def createOrReplaceTempView(self, name): self._vista(name, True, False)
    def createTempView(self, name): self._vista(name, False, False)
    def createOrReplaceGlobalTempView(self, name): self._vista(name, True, True)
    def createGlobalTempView(self, name): self._vista(name, False, True)

    # --- cache
    def cache(self): return self.persist()
    def persist(self, storageLevel=StorageLevel.MEMORY_AND_DISK_DESER):
        if not isinstance(storageLevel, StorageLevel): raise TypeError("storageLevel must be of type pyspark.StorageLevel")
        self.sparkSession._viva()
        if self._fl: Fl.no_se_puede(self)
        M.guarda(self, storageLevel)
        self._marcada = True
        return self

    def unpersist(self, blocking=False): M.suelta(self); self._marcada = False; return self

    def checkpoint(self, eager=True):
        """Como localCheckpoint, pero en una carpeta. Con un DataFrame, y al reves que con un RDD, los datos se calculan una sola vez."""
        sc = self.sparkSession.sparkContext
        if not sc._puntos: raise R._java("org.apache.spark.SparkException: Checkpoint directory has not been set in the SparkContext", "o99.checkpoint")
        sc._n_rdds += 1
        carpeta = f"{sc._puntos}/rdd-{sc._n_rdds}"
        def guarda(partes):
            os.makedirs(carpeta, exist_ok=True)
            for k, p in enumerate(partes):
                with open(f"{carpeta}/part-{k:05d}", "wb") as f: f.write(R.Paquete([tuple(x) for x in p]).b)
        return self._cortada("checkpoint", eager, guarda)

    def localCheckpoint(self, eager=True, storageLevel=None): return self._cortada("localCheckpoint", eager, lambda partes: None)

    def _cortada(self, nombre, eager, guarda):
        """Calcula las filas y se queda con ellas: lo que venga detras ya no sabe de donde salieron."""
        hecho = [self._ejecutar(nombre)] if eager else []
        if eager: guarda(hecho[0])
        def filas():
            if not hecho: hecho.append(self._partes()); guarda(hecho[0])
            return hecho[0]
        return DataFrame(self.sparkSession, self.schema, filas, 1, lambda: [f"Scan ExistingRDD[{','.join(self.columns)}]"])._es(lambda: T.P("rdd", cols=T.columnas(self.schema)))

    # --- acciones
    def pandas_api(self, index_col=None):
        from pyspark.pandas import _marco
        return _marco.pandas_api(self, index_col)
    def collect(self): return [_fila(self.columns, f) for f in self._accion("collect")]
    def count(self): return len(self._accion("count", set()))
    def take(self, n, ids=None):
        Poda.limite = self, n
        try: return [_fila(self.columns, f) for f in self._hasta(n, lambda: self._accion("take", ids))[:n]]
        finally: Poda.limite = None
    def head(self, n=None): return self.take(n) if n is not None else self.first()
    @_sin_medir
    def tail(self, n): return [_fila(self.columns, f) for f in self._accion("tail")[-n:]] if n else []
    @_sin_medir
    def isEmpty(self): return not self.take(1, set())
    @_sin_medir
    def toLocalIterator(self): return iter(self.collect())

    def first(self):
        r = self.take(1)
        return r[0] if r else None

    @_sin_medir
    def foreach(self, f): self.rdd.foreach(f)
    def foreachPartition(self, f): self.rdd.foreachPartition(f)

    def show(self, n=20, truncate=True, vertical=False):
        filas = self._hasta(n + 1, lambda: self._accion("show"))
        corte = 20 if truncate is True else 0 if truncate is False else truncate

        def celda(v):
            s = X.texto(v).translate(_VISIBLES)
            return s if not corte or len(s) <= corte else s[:corte] if corte < 4 else s[:corte - 3] + "..."
        tabla = [list(self.columns)] + [[celda(v) for v in f] for f in filas[:n]]
        final = f"only showing top {n} row{'s' if n != 1 else ''}" if len(filas) > n else ""
        if vertical:
            a, b = max([3, *map(len, tabla[0])]), max([3] + [len(v) for f in tabla[1:] for v in f])
            for i, f in enumerate(tabla[1:]):
                print(f"-RECORD {i}".ljust(a + b + 5, "-"))
                for k, v in zip(tabla[0], f): print(f" {k.ljust(a)} | {v.ljust(b)} ")
            return print(final if tabla[1:] else "(0 rows)")
        an = [max([3] + [len(f[i]) for f in tabla]) for i in range(len(self.columns))]
        raya = "+" + "+".join("-" * a for a in an) + "+"
        lin = ["|" + "|".join(v.rjust(a) if corte else v.ljust(a) for v, a in zip(f, an)) + "|" for f in tabla]
        print("\n".join([raya, lin[0], raya, *lin[1:], raya]))
        print(final)

    def explain(self, extended=None, mode=None):
        """El plan: con True, las cuatro fases; con mode, "simple", "extended", "cost" o "formatted"."""
        from pyspark.sql._fisico import explica
        if self._fl: raise NoSimulado("explain() de un flujo")
        if extended is not None and mode is not None: raise PySparkValueError("CANNOT_SET_TOGETHER", "extended and mode should not be set together.")
        q = extended if mode is None else mode
        if q is not None and not isinstance(q, (bool, str)) or mode is not None and not isinstance(mode, str):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `{'extended' if mode is None else 'mode'}` should be {'bool or ' if mode is None else ''}str, got {type(q).__name__}.")
        print(explica(self, {None: "simple", False: "simple", True: "extended"}.get(q, q)))

    def _dibujo_simple(self):
        """El plan fisico a grandes rasgos, para lo que explica() todavia no sabe escribir como Spark."""
        Poda.pedidas = {}
        try: self._podar(); return self._plan()
        finally: Poda.pedidas = {}


_PENDIENTES_DF = {"scalar", "exists", "writeTo", "mapInArrow", "toArrow",
                  "colRegex", "to", "sameSemantics",
                  "transpose", "freqItems"}


class _Na:
    def __init__(self, d): self.fill, self.drop, self.replace = d.fillna, d.dropna, d.replace


def _orden_java(m):
    """Un diccionario llega a Spark como un HashMap de Java, que lo desordena. Hasta 4 claves, Scala ya no lo cambia mas."""
    if len(m) > 4: return list(m.items())
    def cubo(k):
        h = functools.reduce(lambda h, c: (31 * h + ord(c)) & 0xFFFFFFFF, k, 0)
        return (h ^ h >> 16) & 15
    return sorted(m.items(), key=lambda kv: cubo(kv[0]))


class GroupedData:
    """Filas agrupadas por unas claves. `juegos` (rollup y cube) son las claves que se conservan en cada nivel de resumen,
    y `piv`, la columna de pivot con sus valores."""
    def __init__(self, df, claves, juegos=None, piv=None): self._df, self._k, self._juegos, self._piv = df, claves, juegos, piv

    def agg(self, *ex):
        d, rollup, crudos = self._df, self._juegos is not None, (ex, self._k)
        assert ex, "exprs should not be empty"
        if len(ex) == 1 and isinstance(ex[0], dict): ex = [Column(X._funcion(f, ["*" if c == "*" else d[c]._e])) for c, f in _orden_java(ex[0])]; crudos = ex, self._k
        assert all(isinstance(e, Column) for e in ex), "all exprs should be Column"
        ex = [Column(e) for e in d._estrellas([X.Alias(e, "") for e in d._meta([e._e for e in ex])])]
        self._k = d._meta(self._k)
        ex = [Column(e._e.hijos[0]) for e in ex]
        if Ti.tramos([*self._k, *(e._e for e in ex)]):          # la ventana de tiempo se calcula antes, como una columna mas
            con, todas = Ti.extrae(d, [*self._k, *(e._e for e in ex)])
            return GroupedData(con, todas[:len(self._k)], self._juegos, self._piv).agg(*map(Column, todas[len(self._k):]))
        if any(k.azarosa() for k in self._k):          # rand() o spark_partition_id(): se calculan antes de mover las filas
            con = d._proyectar(d._propias() + [X.Alias(k, f"_azar{i}") for i, k in enumerate(self._k) if k.azarosa()])
            return GroupedData(con, [X.Alias(X.Col(f"_azar{i}"), k.titulo()) if k.azarosa() else k for i, k in enumerate(self._k)], self._juegos, self._piv).agg(*ex)
        for k in self._k:
            if any(isinstance(x, A.Generador) for x in k.arbol()): self._sin_agregar(k.cols()[0])
            if X.con_tipo(t := k.tipo(d.schema), X.VariantType):
                raise AnalysisException("GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", f'The expression "{k.nombre()}" cannot be used as a grouping expression because its data type "{t.sql}" is not an orderable data type.', "42822")
        if any(A.generador(e._e) for e in ex): return self._y_generadores([e._e for e in ex])
        for e in ex: A.generador_suelto(e._e)
        if any(e._e.ventanas() for e in ex): return self._y_ventanas([e._e for e in ex])
        ex, kl = d._laterales([e._e for e in ex]), [k.ligar(d.schema) for k in self._k]
        nk, nk0 = [k.titulo() for k in kl], [k.titulo() for k in self._k]

        for k in self._k:
            if vs := k.ventanas(): self._sin_agregar(vs[-1].cols()[0])

        def preparar(e):
            """Liga el arbol; las columnas sueltas deben ser claves del grupo."""
            if isinstance(e, (X.Agr, X.Lit, X.Agrupado)): return e.ligar(d.schema)
            n = e.titulo()
            if not isinstance(e, X.Alias) and not e.agregada() and (n in nk or n in nk0):
                c = e.ligar(d.schema)
                c._clave = nk.index(n) if n in nk else nk0.index(n)
                return c
            if isinstance(e, X.Col):
                e.tipo(d.schema)
                if e.camino and len(e.partes) > 1 and X.Col(e.partes[0], True).titulo() in nk: return preparar(X.Alias(functools.reduce(X.Dentro, e.partes[1:], X.Col(e.partes[0], True)), n))          # window.start
                if self._piv: raise AnalysisException("", f"Aggregate expression required for pivot, but '{e.nombre()}' did not appear in any aggregate function.")
                if not nk:
                    raise AnalysisException("MISSING_GROUP_BY", "The query does not include a GROUP BY clause. Add GROUP BY or "
                                            "turn it into the window functions using OVER clauses.", "42803")
                self._sin_agregar(e)
            c = e.ligar(d.schema)
            c.hijos = tuple(preparar(h) for h in e.hijos)
            return c

        def poner(e, filas, clave, gid):
            """El arbol con cada agregacion y cada clave cambiadas por su valor en este grupo."""
            if isinstance(e, X.Agr): return X.Lit(e.ev_grupo(filas), t=e.t)
            if isinstance(e, X.Agrupado): return X.Lit(e.valor(gid), t=e.t)
            if hasattr(e, "_clave"): return X.Lit(clave[e._clave], t=e.t)
            if not e.hijos: return e
            c = copy.copy(e)
            c.hijos = tuple(poner(h, filas, clave, gid) for h in e.hijos)
            return c

        def ev(e, filas, clave, gid): return poner(e, filas, clave, gid).ev(())

        suyas = [a for e in ex for a in e.agregadas()]
        if (pan := [a for a in suyas if isinstance(a, U.PropiaAgr)]) and len(pan) < len(suyas):
            raise AnalysisException("INVALID_PANDAS_UDF_PLACEMENT", f"The group aggregate pandas UDF {', '.join(f'`{a.nom}`' for a in pan)} cannot be invoked together with as other, non-pandas aggregate functions.", "0A000")
        X.Agrupado.claves = [k.nombre().lower() for k in self._k] if rollup else None
        try:
            lig = [preparar(e) for e in ex]
            nulos = [e.nulo(d.schema) for e in ex]
        finally: X.Agrupado.claves = None
        campos, directo = [(l.titulo(), l.t, n) for l, n in zip(lig, nulos)], False
        if self._piv:
            if any(getattr(a, "estrella", False) for e in ex for a in e.agregadas()): raise AnalysisException("INVALID_USAGE_OF_STAR_OR_REGEX", "Invalid usage of '*' in Pivot.", "42000")
            columna = self._piv[0].ligar(d.schema)
            valores = [X.convertir(v, columna.t) for v in self._piv[1]]
            # Si todo son numeros o fechas, Spark agrupa antes por el valor, y lo que no existe queda en nulo. Con textos o listas, no.
            directo = all(isinstance(t, (NumericType, BooleanType)) or X.es_fecha(t) for _, t, _ in campos)
            nv = ["null" if v is None else X.texto(v) for v in valores]
            campos = [(v if len(campos) == 1 else f"{v}_{n}", t, directo or x) for v in nv for n, t, x in campos]
        esq = StructType([StructField(n, k.t, rollup or x.nulo(d.schema), _notas(k, d.schema)) for n, k, x in zip(nk, kl, self._k)] + [StructField(*c) for c in campos])
        esq.ids = [d.schema.ids[k.i] if isinstance(k, X.Col) and not k.camino and not rollup else X.Id() for k in kl] + [X.Id() for _ in campos]
        if d.schema.quals: esq.quals = [d.schema.quals[k.i] if isinstance(k, X.Col) and not k.camino else None for k in kl] + [None for _ in campos]

        def fila(clave, gid, fs):
            if not self._piv: return clave + tuple(ev(l, fs, clave, gid) for l in lig)
            sal = []
            for v in valores:
                sub = Juntas(); sub.parte = []
                for f, p in zip(fs, fs.parte):
                    if X.igualar(columna.ev(f)) == X.igualar(v): sub.append(f); sub.parte.append(p)
                sal += [None if directo and not sub else ev(l, sub, clave, gid) for l in lig]
            return clave + tuple(sal)

        dentro = [*kl, *(h for l in lig for a in l.agregadas() for h in a.hijos)]
        si = next((i for i, k in enumerate(kl) if getattr(d, "_sesion", None) is not None and any(d.schema.ids[c.i] is d._sesion for c in k.cols())), None)          # cual de las claves es una sesion
        def claves(filas, sueltas=False):
            ks = [tuple(X.igualar(x.ev(f)) for x in kl) for f in filas]
            return ks if si is None or sueltas else Ti.junta_sesiones(ks, si)
        def fn(filas):
            U.por_partes(dentro, filas)
            if not kl: return [fila((), 0, filas)]
            g, n = {}, len(kl)
            for f, p, k in zip(filas, filas.parte, claves(filas)):
                for juego in self._juegos or [range(n)]:
                    gid = sum(1 << n - 1 - i for i in range(n) if i not in juego)
                    grupo = g.setdefault((gid, tuple(v if i in juego else None for i, v in enumerate(k))), Juntas())
                    if grupo.parte is None: grupo.parte = []
                    grupo.append(f); grupo.parte.append(p)
            return [fila(k, gid, fs) for (gid, k), fs in g.items()]
        if d._fl:
            estado = Fl.Estado([(k.titulo(), type(k.t).__name__) for k in kl], [(getattr(a, "nom", "agg"), type(a.t).__name__) for l in lig for a in l.agregadas()], "stateStoreSave" if si is None else "sessionWindowStateStoreSaveExec", d)
            hora = next((i for i, f in enumerate(esq.fields[:len(kl)]) if Ti.RETRASO in (f.metadata or {})), None)
            fn = Fl.con_estado(fn, claves, len(kl), estado, hora, si)
        sueltas = [d.schema.ids[k.i] for k in kl if isinstance(k, X.Col) and not k.camino]
        op, quieta = f"HashAggregate(keys=[{', '.join(nk)}], functions=[{', '.join(e.nombre() for e in ex)}])", not rollup and not self._piv and not d._fl and d._repartida(sueltas)
        r = d._ancho(esq, fn, op, f"hashpartitioning({', '.join(nk)}, {d._mezclas()})" if nk else "SinglePartition", op.replace("functions=[", "functions=[partial_") if ex else op, quieta,
                     (lambda fs, n: D.por_hash(fs, range(len(kl)), [k.t for k in kl], n)) if kl and not rollup else None)
        if d._fl:
            Fl.marca(r, *[estado] * (2 if self._piv else 1))
            if any(getattr(a, "distinto", False) for l in lig for a in l.agregadas()): Fl.sin_admitir(r, "Distinct aggregations are not supported on streaming DataFrames/Datasets. Consider using approx_count_distinct() instead.")
        if kl and not rollup and not d._fl:
            r._baja = lambda cs: {d: D.por_debajo([c for c in cs if all(x.i < len(kl) for x in c.cols())], kl)}
            if not self._piv: r._reparto = d._reparto if quieta else (esq.ids[:len(kl)], d._mezclas())
        if not rollup and not self._piv: r._es(lambda: T.agrupacion(d, kl, lig, esq))._escrito(lambda: T.escrito_grupo(r, crudos[1], [e._e for e in crudos[0]]), d)
        return r._pidiendo(kl + lig + ([columna] if self._piv else []), False)

    def _y_generadores(self, ex):
        """agg(explode(collect_list(...))): primero la lista y despues sus filas."""
        nk, planos, sal = len(self._k), [], []
        for i, e in enumerate(ex):
            g = A.generador(e)
            if not g: planos.append(e); sal.append(None); continue
            c, propios = copy.copy(g), []
            for h in g.hijos:
                if isinstance(h, X.Lit): propios.append(h); continue
                propios.append(nk + len(planos)); planos.append(X.Alias(h, f"_gen{len(planos)}"))
            sal.append((e, c, propios))
        r = self.agg(*map(Column, planos))
        cs, k = r._propias(), nk
        fin = cs[:nk]
        for s in sal:
            if s is None:
                while r.columns[k].startswith("_gen"): k += 1
                fin.append(cs[k]); k += 1; continue
            e, g, hs = s
            g.hijos = tuple(cs[h] if isinstance(h, int) else h for h in hs)
            fin.append(X.Alias(g, e.n) if isinstance(e, X.Alias) else X.AliasVarios(g, e.ns) if isinstance(e, X.AliasVarios) else g)
        return r._proyectar(fin)

    def _sin_agregar(self, e):
        raise AnalysisException("MISSING_AGGREGATION", f'The non-aggregating expression "{e.nombre()}" is based '
                                "on columns which are not participating in the GROUP BY clause.\nAdd the columns "
                                "or the expression to the GROUP BY, aggregate the expression, or use "
                                f'"any_value({e.nombre()})" if you do not care which of the values within a '
                                "group is returned.", "42803")

    def _y_ventanas(self, ex):
        """agg con ventanas, como rank().over(orderBy(sum(x))): primero se agrupa y despues se calculan sobre el resultado."""
        ex = self._df._laterales(ex)
        piezas, claves = [], {k.nombre().lower(): i for i, k in enumerate(self._k)}

        def cambia(e):
            if isinstance(e, X.Agr):
                if e.hijos[0].ventanas(): raise AnalysisException("", "It is not allowed to use a window function inside an aggregate function. Please use the inner window function in a sub-query.")
                piezas.append(Column(X.Alias(e, f"_agr{len(piezas)}")))
                return X.Col(f"_agr{len(piezas) - 1}", True)
            if e.nombre().lower() in claves: return X.Col(f"_clave{claves[e.nombre().lower()]}", True)
            if isinstance(e, X.Col): self._sin_agregar(e)
            c = copy.copy(e)
            if e.ventanas() and e is e.ventanas()[-1]:          # la funcion de la ventana no se agrupa: solo lo que lleva dentro
                f = copy.copy(e.hijos[0])
                f.hijos = tuple(map(cambia, f.hijos))
                c.hijos = (f, *map(cambia, e.hijos[1:]))
            else: c.hijos = tuple(map(cambia, e.hijos))
            return c
        for e in ex: e.nombre()
        nuevas = [X.Alias(cambia(e), e.titulo()) for e in ex]
        d = self._df
        nk = [k.titulo() for k in self._k]
        r = GroupedData(d, [X.Alias(k, f"_clave{i}") for i, k in enumerate(self._k)]).agg(*(piezas or [Column(X.Alias(X.Lit(1), "_nada"))]))
        return r._proyectar([X.Alias(X.Col(f"_clave{i}", True), n) for i, n in enumerate(nk)] + nuevas)

    def count(self):
        from pyspark.sql import functions as F
        return self.agg(F.count(F.lit(1)).alias("count"))

    def pivot(self, pivot_col, values=None):
        """Un valor de la columna, una columna nueva. Sin `values`, Spark lanza antes un trabajo para averiguarlos."""
        if self._piv: raise UnsupportedOperationException("REPEATED_CLAUSE", "The PIVOT clause may be used at most once per SUBQUERY operation.", "42614")
        if self._juegos is not None:
            raise UnsupportedOperationException("UNSUPPORTED_FEATURE.PIVOT_AFTER_GROUP_BY", "The feature is not supported: PIVOT clause following a GROUP BY clause. "
                                                "Consider pushing the GROUP BY into a subquery.", "0A000")
        if isinstance(pivot_col, Column): raise PySparkTypeError("NOT_ITERABLE", "Column is not iterable.")
        d, e = self._df, _c(pivot_col)
        l = e.ligar(d.schema)
        if values is None:
            if d._fl: raise AnalysisException("_LEGACY_ERROR_TEMP_3063", "pivot is not supported on a streaming DataFrames/Datasets")
            values = sorted(dict.fromkeys(X.igualar(l.ev(f)) for f in d._accion("pivot")), key=lambda v: _clave_orden(v, True, True))
            if len(values) > 10000:
                raise AnalysisException("", f"The pivot column {e.nombre()} has more than 10000 distinct values, this could indicate an error. If this was intended, "
                                        "set spark.sql.pivotMaxValues to at least the number of distinct values of the pivot column.")
        elif not isinstance(values, (list, tuple)): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `values` should be list, got {type(values).__name__}.")
        return GroupedData(d, self._k, None, (e, list(values)))

    def _num(self, f, cols):
        from pyspark.sql import functions as F
        esq, cols = self._df.schema, _lista(cols)
        for c in cols:
            if not isinstance(esq[X.indice(c, esq)].dataType, NumericType):
                raise AnalysisException("", f'"{c}" is not a numeric column. Aggregation function can only be applied on a numeric column.')
        # sin nombres, todas las numericas: tambien las claves
        cols = cols or [c.name for c in esq if isinstance(c.dataType, NumericType)]
        r = self.agg(*[getattr(F, f)(c) for c in cols])
        if r._log: r._escrito(lambda: T.escrito_grupo(r, self._k, [getattr(F, f)(self._df[c])._e for c in cols]), self._df)
        return r

    def sum(self, *c): return self._num("sum", c)
    def avg(self, *c): return self._num("avg", c)
    def max(self, *c): return self._num("max", c)
    def min(self, *c): return self._num("min", c)
    mean = avg


# ---------------------------------------------------------------- Sesion
from pyspark.sql import _ajustes  # noqa: E402
_SIN_PONER = object()
PISTAS = {**dict.fromkeys(("broadcast", "broadcastjoin", "mapjoin"), "broadcast"), **dict.fromkeys(("merge", "shuffle_merge", "mergejoin"), "merge"), "shuffle_hash": "shuffle_hash", "shuffle_replicate_nl": "shuffle_replicate_nl"}


def en_bytes(v):
    """64MB, 64m o 67108864, en bytes. Nada, si no se entiende."""
    m = re.fullmatch(r"\s*(-?\d+)\s*([kmgtp]?)b?\s*", str(v).lower())
    return int(m[1]) << " kmgtp".index(m[2] or " ") * 10 if m else None


class SparkConf:
    """Los ajustes con los que se arranca. No mira si existen: solo los apunta."""
    def __init__(self, loadDefaults=True, _jvm=None, _jconf=None):
        self._d = {"spark.master": "local[4]", "spark.app.name": "pyspark-shell", "spark.submit.deployMode": "client"} if loadDefaults else {}
    def set(self, key, value): self._d[key] = str(value); return self
    def setIfMissing(self, key, value): return self if key in self._d else self.set(key, value)
    def setAppName(self, value): return self.set("spark.app.name", value)
    def setMaster(self, value): return self.set("spark.master", value)
    def setSparkHome(self, value): return self.set("spark.home", value)
    def setExecutorEnv(self, key=None, value=None, pairs=None):
        if (key is not None and pairs is not None) or (key is None and pairs is None): raise PySparkRuntimeError("KEY_VALUE_PAIR_REQUIRED", "Key-value pair or a list of pairs is required.")
        for k, v in pairs if pairs is not None else [(key, value)]: self.set("spark.executorEnv." + k, v)
        return self
    def setAll(self, pairs):
        for k, v in pairs: self.set(k, v)
        return self
    def get(self, key, defaultValue=None): return self._d.get(key, defaultValue)
    def getAll(self): return list(self._d.items())
    def contains(self, key): return key in self._d
    def toDebugString(self): return "\n".join(f"{k}={v}" for k, v in sorted(self._d.items()))


class RuntimeConfig:
    """`spark.conf`: los ajustes de la sesion. Solo deja tocar los que valen en marcha."""
    def __init__(self): self._d = {}

    def _apunta(self, k, v):
        """Lo guarda sin mirar si se puede: es lo que hace el constructor de la sesion."""
        if v is None: raise IllegalArgumentException("", f"requirement failed: value cannot be null for key: {k}")
        v = str(v).lower() if isinstance(v, bool) else str(v)
        _ajustes.valida(k, v)
        if k == "spark.sql.session.timeZone" and _fechas.zona(v) is None:
            raise IllegalArgumentException("INVALID_CONF_VALUE.TIME_ZONE", f"The value '{v}' in the config \"{k}\" is invalid. Cannot resolve the given timezone.", "22022")
        self._d[k] = v
        if k == "spark.sql.ansi.enabled": X.Modo.ansi = v.strip().lower() == "true"

    def _se_toca(self, k):
        if k in _ajustes.FIJAS: raise AnalysisException("CANNOT_MODIFY_STATIC_CONFIG", f'Cannot modify the value of the static Spark config: "{k}".', "46110")
        if k in _ajustes.ARRANQUE: raise AnalysisException("CANNOT_MODIFY_CONFIG", f'Cannot modify the value of the Spark config: "{k}".\nSee also \'https://spark.apache.org/docs/latest/sql-migration-guide.html#ddl-statements\'.', "46110")

    def set(self, key, value):
        if isinstance(value, float): raise Py4JError(f"An error occurred while calling o60.set. Trace:\npy4j.Py4JException: Method set([class java.lang.String, class java.lang.Double]) does not exist")
        self._se_toca(key); self._apunta(key, value)

    def unset(self, key): self._se_toca(key); self._quita(key)
    def _quita(self, k):
        self._d.pop(k, None)
        if k == "spark.sql.session.timeZone": self._apunta(k, _fechas.MAQUINA)
        if k == "spark.sql.ansi.enabled": self._apunta(k, True)

    def _repon(self, inicio, k=None):
        """RESET: vuelve a lo que habia al abrir la sesion."""
        if k: self._se_toca(k)
        for x in [k] if k else list(self._d): self._quita(x)
        for x, v in inicio.items():
            if k in (None, x): self._apunta(x, v)

    def get(self, key, default=_SIN_PONER):
        if key in self._d: return self._d[key]
        if key == "spark.sql.warehouse.dir": return "file:/" + os.path.abspath("spark-warehouse").replace("\\", "/").lstrip("/")
        if key == "spark.sql.catalogImplementation": return "in-memory"
        if default is not _SIN_PONER: return default
        if key in _ajustes.DE_FABRICA: return _ajustes.DE_FABRICA[key]
        raise SparkNoSuchElementException("SQL_CONF_NOT_FOUND", f'The SQL config "{key}" cannot be found. Please verify that the config exists.', "42K0I")
    @property
    def getAll(self): return dict(self._d)
    def isModifiable(self, key):
        if not isinstance(key, str): raise TypeError(f"expected key '{key}' to be a string, but was '{type(key).__name__}'")
        return key in _ajustes.TIPOS


class Py4JError(Exception): ...


class SparkContext:
    version = "4.3.0"
    def __init__(self, master=None, appName=None, sparkHome=None, pyFiles=None, environment=None, batchSize=0, serializer=None, conf=None, _sesion=None):
        if _sesion is None:          # SparkContext("local[2]", "prueba"), como en los programas antiguos
            if v := SparkSession._activa:
                raise ValueError(f"Cannot run multiple SparkContexts at once; existing SparkContext(app={v.sparkContext.appName}, master={v.sparkContext.master}) created by getOrCreate at {R._sitio()} ")
            b = SparkSession.builder
            if conf: b.config(conf=conf)
            if master: b.master(master)
            if appName: b.appName(appName)
            self.__dict__.update(b.getOrCreate().sparkContext.__dict__)
            self._sesion.sparkContext = self
            return
        self._sesion, self._puntos = _sesion, None
        self._n_rdds = self._n_tareas = self._n_etapas = self._n_acum = 0
        self._trabajos, self._grupo = [], None          # lo que cuenta statusTracker()
        self._fijar()

    def _fijar(self):
        """El nombre y el gestor quedan fijos al abrir la sesion; de local[N] sale el paralelismo, y de local[N,F], las veces que se intenta una tarea."""
        self.appName, self.master = (self._sesion.conf.get(k) for k in ("spark.app.name", "spark.master"))
        self._conf = dict(self._sesion.conf._d)
        m = re.fullmatch(r"local(?:\[(\d+|\*)(?:\s*,\s*(\d+))?\])?", self.master)
        if not m: raise NoSimulado(f'Conectar con el cluster "{self.master}"')
        self.defaultParallelism = int(m[1]) if m[1] and m[1] != "*" else PARTICIONES if m[1] else 1
        self._intentos = int(m[2] or 1)

    def __getattr__(self, n):
        if n in ("addArchive", "sequenceFile", "pickleFile", "binaryFiles", "binaryRecords", "hadoopFile", "newAPIHadoopFile", "hadoopRDD", "newAPIHadoopRDD", "show_profiles", "dump_profiles", "addJobTag"):
            raise NoSimulado(f"SparkContext.{n}()")
        if n == "uiWebUrl": raise NoSimulado("Spark UI, que aquí no existe porque no hay un Spark real detrás,")
        raise AttributeError(f"'SparkContext' object has no attribute '{n}'")

    @classmethod
    def getOrCreate(cls, conf=None): return SparkSession._activa.sparkContext if SparkSession._activa else cls(conf=conf)
    def __repr__(self): return f"<SparkContext master={self.master} appName={self.appName}>"
    def __enter__(self): return self
    def __exit__(self, *a): self.stop()
    @property
    def defaultMinPartitions(self): return min(self.defaultParallelism, 2)
    @property
    def applicationId(self): return "local-1735689600000"
    def __reduce_ex__(self, p): _solo_driver()
    def setLogLevel(self, n): ...
    def setLocalProperty(self, key, value):
        self._sesion._viva()
        if value is not None and not isinstance(value, str): raise Py4JError(f"An error occurred while calling setLocalProperty. Method setLocalProperty([class java.lang.String, class {type(value).__name__}]) does not exist")
        self.__dict__.setdefault("_propias", {})[key] = value
    def getLocalProperty(self, key): return self.__dict__.get("_propias", {}).get(key)
    def setJobDescription(self, value): self.setLocalProperty("spark.job.description", value)
    def setJobGroup(self, groupId, description, interruptOnCancel=False):
        self._grupo = groupId; self.setLocalProperty("spark.jobGroup.id", groupId); self.setLocalProperty("spark.job.description", description)
    def statusTracker(self): self._sesion._viva(); return StatusTracker(self)
    def getConf(self):
        """Una copia de la configuracion con la que se abrio: lo que cambie despues en la sesion no llega aqui."""
        c = SparkConf(False); c._d = dict(self._conf); return c
    def stop(self): self._sesion.stop()

    def addFile(self, path, recursive=False):
        from pyspark.files import guarda
        self._sesion._viva(); guarda(self, path, recursive)

    def addPyFile(self, path):
        from pyspark.files import guarda_py
        self._sesion._viva(); guarda_py(self, path)

    @property
    def listFiles(self): return ["file:" + r for r in self.__dict__.get("_ficheros", {}).values()]

    def broadcast(self, value): self._sesion._viva(); return _bc.Broadcast(self, value)

    def accumulator(self, value, accum_param=None):
        self._sesion._viva()
        if accum_param is None:
            t = next((t for t in (int, float, complex) if isinstance(value, t)), None)
            if t is None: raise TypeError(f"No default accumulator param for type {type(value)}")
            accum_param = accumulators.AddingAccumulatorParam(t(0))
        self._n_acum += 1
        return accumulators.Accumulator(self._n_acum - 1, value, accum_param)

    def _crea(self, f, *a):
        self._sesion._viva()
        Registro.transformaciones += 1 if f is R.unir_todos else 0
        return f(self, *a)
    def parallelize(self, c, numSlices=None): return self._crea(R.paralelizar, c, numSlices)
    def range(self, start, end=None, step=1, numSlices=None): return self.parallelize(range(start, end, step) if end is not None else range(0, start, step), numSlices)
    def emptyRDD(self): return RDD(R.Nodo(self, "EmptyRDD", [], 0, None, "emptyRDD at <unknown>:0"), self)
    def textFile(self, name, minPartitions=None, use_unicode=True): return self._crea(R.texto, name, minPartitions)
    def wholeTextFiles(self, path, minPartitions=None, use_unicode=True): return self._crea(R.textos_enteros, path, minPartitions)
    def union(self, rdds): return self._crea(R.unir_todos, rdds)

    def runJob(self, rdd, partitionFunc, partitions=None, allowLocal=False):
        return [x for p in R._correr(self, R.RDD.mapPartitions.__wrapped__(rdd, partitionFunc)._jrdd, partitions, "runJob at PythonRDD.scala:218") for x in p]

    def setCheckpointDir(self, dirName):
        from pyspark.sql._ficheros import _absoluta
        import uuid
        self._puntos = f"{_absoluta(dirName)}/{uuid.uuid4()}"
        os.makedirs(self._puntos, exist_ok=True)

    def getCheckpointDir(self): return self._puntos and "file:" + ("" if self._puntos.startswith("/") else "/") + self._puntos


class _Constructor:
    _url = None
    def __init__(self): self._o = {}
    def appName(self, n): return self.config("spark.app.name", n)
    def master(self, m): return self.config("spark.master", m)
    def enableHiveSupport(self): return self.config("spark.sql.catalogImplementation", "hive")

    def config(self, key=None, value=None, conf=None, map=None):
        self._o.update(map or (dict(conf.getAll()) if conf else {key: value}))
        return self

    def remote(self, url): self._url = url; return self

    def getOrCreate(self):
        if SparkSession._remota is not None:
            for k, v in self._o.items():
                if k not in _ajustes.FIJAS: SparkSession._remota._dentro.conf._apunta(k, v)
            return SparkSession._remota
        if self._url is not None:
            from pyspark.sql import _connect
            return _connect.abrir(self._url, self._o)
        nueva = SparkSession._activa is None
        s = SparkSession() if nueva else SparkSession._activa
        for k, v in self._o.items():
            if nueva or k not in _ajustes.FIJAS: s.conf._apunta(k, v)          # con la sesion ya abierta, lo que es fijo no cambia
        if nueva:
            X.Id.k = 0
            s.sparkContext._fijar()
            if s.conf.get("spark.sql.catalogImplementation") == "hive":
                from pyspark.sql._catalogo import abrir_metastore
                s._alm = abrir_metastore(s)
            SparkSession._activa = s
        return s


class _Builder:
    def __get__(self, o, t): return _Constructor()


class SparkSession:
    __module__ = "pyspark.sql.session"          # así lo escribe pytest cuando enseña los argumentos de una prueba
    _activa = None
    _remota = None          # la sesion de Spark Connect, si la hay: por dentro lleva una normal
    builder = _Builder()
    version = "4.3.0"

    def __init__(self):
        self._parada, self._vistas, self._globales, self._bd, self._usadas = False, {}, {}, "default", None
        self.conf = RuntimeConfig()
        for k, v in {"spark.app.name": "pyspark-shell", "spark.master": "local[4]", "spark.sql.ansi.enabled": True, "spark.sql.session.timeZone": _fechas.MAQUINA}.items(): self.conf._apunta(k, v)
        self.sparkContext = SparkContext(_sesion=self)
        from pyspark.sql._catalogo import Almacen
        self._alm, self._propias, self._de_tabla = Almacen(self), {}, {}          # y las funciones registradas con spark.udf y spark.udtf

    def newSession(self):
        """Otra sesion de la misma aplicacion: comparte las tablas, pero no las vistas temporales, la base en uso ni la configuracion."""
        self._viva()
        s = SparkSession()
        s._alm, s._globales = self._alm, self._globales
        for k, v in self.sparkContext._conf.items(): s.conf._apunta(k, v)
        s.sparkContext = self.sparkContext
        return s

    def __reduce_ex__(self, p): _solo_driver()
    def _viva(self):
        if self._parada: raise RuntimeError("Cannot call methods on a stopped SparkContext.")

    @classmethod
    def getActiveSession(cls): return cls._remota or cls._activa

    def stop(self):
        self._parada = True
        Fl.parar_todo()
        M.suelta_todo()
        if SparkSession._activa is self: SparkSession._activa = None

    def __enter__(self): return self
    def __exit__(self, *a): self.stop()
    def sql(self, sqlQuery, args=None, **kwargs):
        from pyspark.sql import _consulta
        return _consulta.sql(self, sqlQuery, args, **kwargs)

    def _vista(self, partes):
        """La vista temporal o la tabla con ese nombre, o el error de que no esta."""
        from pyspark.sql import _catalogo, _consulta
        glob = len(partes) == 2 and partes[0].lower() == "global_temp"
        if len(partes) == 2 and partes[0].lower() in ("csv", "json", "text", "parquet", "orc"): return self.read.format(partes[0]).load(partes[1])          # SELECT * FROM csv.`ruta`
        d = self._globales.get(partes[1].lower()) if glob else self._vistas.get(partes[0].lower()) if len(partes) == 1 else None
        if d is not None:
            if self._usadas is not None: self._usadas.append(partes[-1])
            return d
        if glob: return _consulta.no_esta(partes, self)
        from pyspark.sql import _delta
        if _delta.de_ruta(partes): return _delta.abrir(self, [partes[1]], {})          # SELECT * FROM delta.`/ruta`
        if len(partes) == 2 and partes[0].lower() == "delta" and "delta" not in self._alm.bases:
            raise AnalysisException("UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY", "Unsupported data source type for direct query on files: delta", "0A000")
        t = _catalogo.buscar(self, partes)
        return t.leer(self)

    def table(self, tableName):
        from pyspark.sql import _consulta
        self._viva()
        partes = _consulta.Lector(tableName).solo_tabla()
        return _consulta.Plan(self).con_origen(self._vista(partes), partes)

    @property
    def catalog(self):
        from pyspark.sql import _catalogo
        return _catalogo.Catalogo(self)
    @property
    def read(self):
        from pyspark.sql._ficheros import DataFrameReader
        return DataFrameReader(self)
    @property
    def dataSource(self):
        from pyspark.sql.datasource import DataSourceRegistration
        return DataSourceRegistration(self)
    @property
    def udf(self): return U.Registro(self)
    @property
    def udtf(self):
        from pyspark.sql._udtf import Registro as R_
        return R_(self)
    @property
    def readStream(self):
        from pyspark.sql.streaming import DataStreamReader
        return DataStreamReader(self)
    @property
    def streams(self): return Fl.StreamingQueryManager(self)

    def _base(self, filas, esq, n=None, op=None):
        copia, ts = StructType(esq.fields), [f.dataType for f in esq]

        def fn():
            for f in filas:
                if len(f) != len(ts):
                    raise IllegalArgumentException("STRUCT_ARRAY_LENGTH_MISMATCH", "Input row doesn't have expected number of "
                                                   f"values required by the schema. {len(ts)} fields are required while "
                                                   f"{len(f)} values are provided.", "2201E")
            gs, k = [tuple(map(guardar, f, ts)) for f in filas], n or self.sparkContext.defaultParallelism
            if n or op: return _trocear(gs, k)
            m = max(1, min(len(gs) // k, 1024))          # como en Spark: la lista viaja en lotes, y son los lotes lo que se reparte
            return [[f for l in ls for f in l] for ls in _trocear([gs[i:i + m] for i in range(0, len(gs), m)], k)]
        r = DataFrame(self, copia, fn, 1, lambda: [op or f"Scan ExistingRDD[{','.join(esq.names)}]"])
        return r if op else r._es(lambda: T.P("rdd", cols=T.columnas(copia)))

    def range(self, start, end=None, step=1, numPartitions=None):
        if end is None: start, end = 0, start
        r = self._base([(i,) for i in range(start, end, step)], StructType([StructField("id", LongType(), False)]),
                       numPartitions, f"Range ({start}, {end}, step={step}, splits={numPartitions or self.sparkContext.defaultParallelism})")
        r._tam = 8 * len(range(start, end, step))
        return r._es(lambda: T.P("rango", cols=T.columnas(r.schema), a=start, b=end, paso=step, n=numPartitions or self.sparkContext.defaultParallelism, sin_n=False))

    def createDataFrame(self, data, schema=None, samplingRatio=None, verifySchema=True):
        self._viva()
        if isinstance(data, DataFrame):
            raise PySparkTypeError("INVALID_TYPE", "Argument `data` should not be a DataFrame.")
        if type(data).__module__.startswith("pandas") and N.es_pandas(data): return N.desde_pandas(self, data, schema)
        if isinstance(data, RDD): return self._de_rdd(data, schema, samplingRatio, verifySchema)
        data = list(data)
        if isinstance(schema, str): schema = esquema_ddl(schema)
        if isinstance(schema, StructType):
            for f in data:
                if verifySchema and not isinstance(f, (tuple, list, dict)):
                    raise PySparkTypeError("FIELD_DATA_TYPE_UNACCEPTABLE",
                                           f"{schema!r} can not accept object {f!r} in type {type(f)}.")
            return self._base([tuple(verificar(f, schema, estricto=verifySchema)) for f in data], schema)
        if isinstance(schema, DataType):              # un tipo suelto: una sola columna llamada value
            return self._base([(verificar(v, schema, True, "field value", verifySchema),) for v in data],
                              StructType([StructField("value", schema)]))
        if schema is not None and not isinstance(schema, (list, tuple)):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", "Argument `schema` should be list, None or StructType, got "
                                   f"{type(schema).__name__}.")
        if not data: raise PySparkValueError("CANNOT_INFER_EMPTY_SCHEMA", "Can not infer schema from an empty dataset.")
        nombres = list(schema or [])

        def deducir(f):
            if isinstance(f, dict): return StructType([StructField(k, inferir(v)) for k, v in sorted(f.items())])
            if not isinstance(f, (tuple, list)):
                raise PySparkTypeError("CANNOT_INFER_SCHEMA_FOR_TYPE", f"Can not infer schema for type: `{type(f).__name__}`.")
            nombres.extend(f"_{i + 1}" for i in range(len(nombres), len(f)))
            return StructType([StructField(n, inferir(v)) for n, v in zip(nombres_de(f) or nombres, f)])
        esq = functools.reduce(fusionar, map(deducir, data))

        def vacio(t):
            return isinstance(t, NullType) or isinstance(t, ArrayType) and vacio(t.elementType) or isinstance(t, MapType) and (
                vacio(t.keyType) or vacio(t.valueType)) or isinstance(t, StructType) and any(vacio(f.dataType) for f in t)
        if vacio(esq): raise PySparkValueError("CANNOT_DETERMINE_TYPE", "Some of types cannot be determined after inferring.")
        filas = [tuple(f.get(n) for n in esq.names) if isinstance(f, dict) else tuple(f) for f in data]
        # Los nombres dados se ponen por posicion, tambien a los diccionarios (cuyas claves van por orden alfabetico)
        for i, n in enumerate(schema or []): esq.fields[i].name = n
        return self._base([tuple(verificar(v, c.dataType, estricto=False) for v, c in zip(f, esq)) if len(f) == len(esq) else f
                           for f in filas], esq)

    def _de_rdd(self, rdd, schema, ratio, verifica):
        """Como createDataFrame, pero sin traer los datos: cada particion del RDD es una de la tabla. Sin tipos, solo se mira la primera fila."""
        if isinstance(schema, str): schema = esquema_ddl(schema)
        if isinstance(schema, DataType) and not isinstance(schema, StructType):
            suelto, schema = schema, StructType([StructField("value", schema)])
            prepara = lambda v: (verificar(v, suelto, True, "field value", verifica),)
        elif isinstance(schema, StructType):
            esq = schema
            def prepara(f):
                if verifica and not isinstance(f, (tuple, list, dict)): raise PySparkTypeError("FIELD_DATA_TYPE_UNACCEPTABLE", f"{esq!r} can not accept object {f!r} in type {type(f)}.")
                return tuple(verificar(f, esq, estricto=verifica))
        else:
            primera = rdd.first()
            if isinstance(primera, (tuple, list, dict, str)) and not len(primera): raise PySparkValueError("CANNOT_INFER_EMPTY_SCHEMA", "Can not infer schema from an empty dataset.")
            filas = [primera] if ratio is None else rdd.sample(False, ratio).collect() if ratio < 0.99 else rdd.collect()
            try: schema = self.createDataFrame(filas, schema).schema
            except PySparkValueError as e:
                if e.getCondition() != "CANNOT_DETERMINE_TYPE" or ratio is not None: raise
                schema = self.createDataFrame(rdd.take(100), schema).schema
            esq, dicc = schema, isinstance(primera, dict)

            def cabe(v, t):          # con los tipos deducidos nadie comprueba nada: lo que no encaja se queda en nulo, sin avisar
                if v is None or isinstance(t, (ArrayType, MapType, StructType, StringType)): return v
                bien = {"LongType": int, "DoubleType": float, "BooleanType": bool}.get(type(t).__name__)
                return None if bien and (not isinstance(v, bien) or bien is int and isinstance(v, bool)) else v
            nombres = sorted(primera) if dicc else None

            def prepara(f):
                f = tuple(f.get(n) for n in nombres) if dicc else tuple(f)
                if len(f) != len(esq.fields): raise IllegalArgumentException("STRUCT_ARRAY_LENGTH_MISMATCH", f"Input row doesn't have expected number of values required by the schema. {len(esq.fields)} fields are required while {len(f)} values are provided.", "2201E")
                return tuple(verificar(cabe(v, c.dataType), c.dataType, estricto=False) for v, c in zip(f, esq))
        ts = [f.dataType for f in schema]

        def filas_de():
            def fila(f):
                try: return tuple(map(guardar, prepara(f), ts))
                except (PySparkTypeError, PySparkValueError) as e: raise R._ha_fallado(e) from None          # lo comprueba Python, dentro de una tarea
            return [[fila(f) for f in p] for p in R._partes_de(rdd)]
        r = DataFrame(self, StructType(schema.fields), filas_de, 1, lambda: [f"Scan ExistingRDD[{','.join(schema.names)}]"])
        return r._es(lambda: T.P("rdd", cols=T.columnas(r.schema)))

    def emptyDataFrame(self, schema): return self.createDataFrame([], schema)


from pyspark.sql import _pandas as N, _udtf as _Ut          # lo que se hace con pandas, y las funciones que devuelven tablas
DataFrame.mapInPandas, DataFrame.toPandas, DataFrame.lateralJoin, DataFrame.asTable = N.mapInPandas, N.toPandas, _Ut.lateralJoin, lambda self: _Ut.TablaArg(self)
GroupedData.applyInPandas, GroupedData.cogroup = N.aplicaEnPandas, N.cogroup
for _c_, _n in ((DataFrame, "mapInPandas"), (DataFrame, "toPandas"), (GroupedData, "applyInPandas")): getattr(_c_, _n).__qualname__ = f"{'PandasGroupedOpsMixin' if _c_ is GroupedData else 'DataFrame'}.{_n}"
from pyspark.sql import _flujos as Fl          # las tablas que no tienen fin
from pyspark.sql import _estado as _Es
def _con_pandas(self, *a, **k): raise NoSimulado("El estado propio con pandas (applyInPandasWithState y transformWithStateInPandas)")
GroupedData.transformWithState, GroupedData.applyInPandasWithState, GroupedData.transformWithStateInPandas = _Es.con_estado_propio, _con_pandas, _con_pandas
from pyspark.sql import _unir as _U          # joins y operaciones de conjuntos
DataFrame.join, DataFrame.crossJoin = _U.join, _U.crossJoin
DataFrame.intersect, DataFrame.intersectAll, DataFrame.subtract, DataFrame.exceptAll = _U.intersect, _U.intersectAll, _U.subtract, _U.exceptAll
for _n in ("join", "crossJoin", "intersect", "intersectAll", "subtract", "exceptAll"): getattr(DataFrame, _n).__qualname__ = f"DataFrame.{_n}"
