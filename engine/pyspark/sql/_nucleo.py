"""Sesion, DataFrame y RDD. Los planes son perezosos: solo una accion los ejecuta."""
import copy
import functools
import math
import re

from pyspark.errors import AnalysisException, NoSimulado, PySparkAttributeError, PySparkTypeError, PySparkValueError
from pyspark.sql import _expr as X
from pyspark.sql.types import (ArrayType, BooleanType, LongType, NullType, NumericType, StringType, StructField,
                               StructType, esquema_ddl, fusionar, inferir, verificar)

PARTICIONES = 4            # como master("local[4]")


class Registro:
    """Jobs lanzados por las acciones; la aplicacion los dibuja."""
    jobs = []
    transformaciones = 0

    @classmethod
    def reiniciar(cls): cls.jobs, cls.transformaciones = [], 0

    @classmethod
    def job(cls, accion, stages, tareas):
        cls.jobs.append({"id": len(cls.jobs), "accion": accion, "stages": stages, "tareas": tareas})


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

    def asDict(self, recursive=False): return dict(zip(self.__fields__, self))

    def __repr__(self):
        f = self.__dict__.get("__fields__")
        if f: return "Row(" + ", ".join(f"{k}={v!r}" for k, v in zip(f, self)) + ")"
        return f"<Row({', '.join(map(repr, self))})>"


def _e(v): return v._e if isinstance(v, Column) else X.Lit(v)
def _c(v): return v._e if isinstance(v, Column) else X.Col(v)


def _ar(op, inv=False):
    def f(self, o):
        a, b = self._e, _e(o)
        return Column(X.Arit(op, b, a) if inv else X.Arit(op, a, b))
    return f


def _cm(op): return lambda self, o: Column(X.Comp(op, self._e, _e(o)))


class Column:
    def __init__(self, e, orden=None): self._e, self._o = e, orden

    __add__, __sub__, __mul__, __truediv__, __mod__ = map(_ar, "+-*/%")
    __radd__, __rsub__, __rmul__ = _ar("+", True), _ar("-", True), _ar("*", True)
    __rtruediv__, __rmod__ = _ar("/", True), _ar("%", True)
    __eq__, __ne__, __lt__, __gt__, __le__, __ge__ = map(_cm, ("=", "!=", "<", ">", "<=", ">="))
    __hash__ = object.__hash__
    eqNullSafe = _cm("<=>")

    def __and__(self, o): return Column(X.Logica("AND", self._e, _e(o)))
    def __or__(self, o): return Column(X.Logica("OR", self._e, _e(o)))
    def __rand__(self, o): return Column(X.Logica("AND", _e(o), self._e))
    def __ror__(self, o): return Column(X.Logica("OR", _e(o), self._e))
    def __invert__(self): return Column(X.No(self._e))
    def __neg__(self): return Column(X.Neg(self._e))

    def __bool__(self):
        raise PySparkValueError("CANNOT_CONVERT_COLUMN_INTO_BOOL", "Cannot convert column into bool: please use '&' for "
                                "'and', '|' for 'or', '~' for 'not' when building DataFrame boolean expressions.")

    def __iter__(self): raise PySparkTypeError("NOT_ITERABLE", "Column is not iterable.")

    def alias(self, n): return Column(X.Alias(self._e, n))
    name = alias
    def cast(self, t): return Column(X.Cast(self._e, t))
    astype = cast
    def isNull(self): return Column(X.EsNulo(self._e))
    def isNotNull(self): return Column(X.NoNulo(self._e))

    def isin(self, *v):
        v = v[0] if len(v) == 1 and isinstance(v[0], (list, tuple, set)) else v
        return Column(X.En(self._e, [_e(x) for x in v]))

    def between(self, a, b): return (self >= a) & (self <= b)
    def like(self, p): return Column(X.Like(self._e, X.Lit(p)))
    def _s(self, n, o, fn): return Column(X.Fun(n, [self._e, _e(o)], X.BOOL, fn))
    def startswith(self, o): return self._s("startswith", o, lambda a, b: a.startswith(b))
    def endswith(self, o): return self._s("endswith", o, lambda a, b: a.endswith(b))
    def contains(self, o): return self._s("contains", o, lambda a, b: b in a)

    def substr(self, i, n):
        from pyspark.sql import functions as F
        return F.substring(self, i, n)

    def when(self, c, v):
        if not isinstance(self._e, X.Caso) or self._e.con_sino:
            raise PySparkTypeError("INVALID_WHEN_USAGE", "when() can only be applied on a Column previously generated by "
                                   "when() function, and cannot be applied once otherwise() is applied.")
        return Column(X.Caso(self._e.ramas() + [(c._e, _e(v))]))

    def otherwise(self, v):
        if not isinstance(self._e, X.Caso) or self._e.con_sino:
            raise PySparkTypeError("INVALID_WHEN_USAGE", "otherwise() can only be applied on a Column previously "
                                   "generated by when(), and cannot be applied once otherwise() is applied.")
        return Column(X.Caso(self._e.ramas(), _e(v)))

    def asc(self): return Column(self._e, X.Orden(self._e, True))
    def desc(self): return Column(self._e, X.Orden(self._e, False))
    def asc_nulls_last(self): return Column(self._e, X.Orden(self._e, True, False))
    def desc_nulls_first(self): return Column(self._e, X.Orden(self._e, False, True))
    asc_nulls_first, desc_nulls_last = asc, desc
    def over(self, w): raise NoSimulado("Column.over()")
    def __repr__(self): return f"Column<'{self._e.nombre()}'>"


# ---------------------------------------------------------------- Utilidades
def _trocear(filas, n):
    m = len(filas)
    return [filas[i * m // n:(i + 1) * m // n] for i in range(n)]


def _hash(v):
    """Reparto estable entre ejecuciones (hash() de str no lo es)."""
    if isinstance(v, bool) or v is None: return int(bool(v))
    if isinstance(v, int): return v
    return functools.reduce(lambda h, c: (h * 31 + ord(c)) & 0x7FFFFFFF, repr(v), 7)


@functools.total_ordering
class _Inv:
    def __init__(self, v): self.v = v
    def __eq__(self, o): return self.v == o.v
    def __lt__(self, o): return o.v < self.v


def _clave_orden(v, asc, np):
    if v is None: return (0 if np else 2, 0)
    if isinstance(v, float) and math.isnan(v): v = math.inf
    return (1, v if asc else _Inv(v))


def _lista(cs): return list(cs[0]) if len(cs) == 1 and isinstance(cs[0], (list, tuple)) else list(cs)


def _bajo(op, plan): return [op, "+- " + plan[0]] + ["   " + x for x in plan[1:]]


class Explota(X.Fun):
    def __init__(self, h): super().__init__("col", [h], lambda t: t.elementType, lambda x: x, rotulo="col")


# ---------------------------------------------------------------- DataFrame
class DataFrame:
    def __init__(self, sesion, esq, fn, stages, plan, padre=None):
        """fn() devuelve la lista de particiones; plan() las lineas del plan fisico."""
        self.sparkSession, self.schema, self._fn, self._stages, self._plan = sesion, esq, fn, stages, plan
        self._padre, self._cacheado, self._datos = padre, False, None
        if padre is not None: Registro.transformaciones += 1

    def _partes(self):
        if self._datos is not None: return self._datos
        p = self._fn()
        if self._cacheado: self._datos = p
        return p

    def _accion(self, nombre):
        self.sparkSession._viva()
        p = self._partes()
        Registro.job(nombre, self._stages, len(p) + PARTICIONES * (self._stages - 1))
        return [f for x in p for f in x]

    def _derivado(self, esq, fn, op, extra=0):
        return DataFrame(self.sparkSession, esq, fn, self._stages + extra, lambda: _bajo(op, self._plan()), self)

    def _estrecho(self, esq, porparte, op):
        return self._derivado(esq, lambda: [porparte(p) for p in self._partes()], op)

    def _ancho(self, esq, fn, op):
        """Transformacion ancha: junta filas de todas las particiones (shuffle)."""
        return DataFrame(self.sparkSession, esq, lambda: [fn([f for p in self._partes() for f in p])], self._stages + 1,
                         lambda: _bajo(op, _bajo("Exchange (shuffle)", self._plan())), self)

    # --- metadatos
    @property
    def columns(self): return self.schema.names
    @property
    def dtypes(self): return [(f.name, f.dataType.simple) for f in self.schema]

    @property
    def rdd(self):
        n = self.columns
        return RDD(self.sparkSession.sparkContext, lambda: [[Row._de(n, f) for f in p] for p in self._partes()],
                   self._stages)

    @property
    def write(self): raise NoSimulado("DataFrame.write")
    @property
    def na(self): return _Na(self)
    @property
    def is_cached(self): return self._cacheado

    def printSchema(self, level=None):
        print("root")
        for f in self.schema:
            print(f" |-- {f.name}: {f.dataType.nombre} (nullable = {str(f.nullable).lower()})")
            if isinstance(f.dataType, ArrayType):
                t = f.dataType
                print(f" |    |-- element: {t.elementType.nombre} (containsNull = {str(t.containsNull).lower()})")
        print()

    def __repr__(self): return "DataFrame[" + ", ".join(f"{a}: {b}" for a, b in self.dtypes) + "]"

    def __getattr__(self, n):
        if n.startswith("_"): raise AttributeError(n)
        if n in self.columns: return Column(X.Col(n))
        if n in _PENDIENTES_DF: raise NoSimulado(f"DataFrame.{n}()")
        raise PySparkAttributeError("ATTRIBUTE_NOT_SUPPORTED", f"Attribute `{n}` is not supported.")

    def __getitem__(self, k):
        if isinstance(k, str):
            X.indice(k, self.schema)
            return Column(X.Col(k))
        if isinstance(k, int): return Column(X.Col(self.columns[k]))
        return self.filter(k) if isinstance(k, Column) else self.select(*k)

    # --- transformaciones estrechas
    def select(self, *cols):
        ex = []
        for c in _lista(cols):
            ex += [X.Col(n) for n in self.columns] if isinstance(c, str) and c == "*" else [_c(c)]
        # select(col.cast(...)) conserva el nombre de la columna, como en Spark
        ex = [X.Alias(e, e.hijos[0].nombre()) if getattr(e, "nom", "") == "cast" and isinstance(e.hijos[0], X.Col)
              else e for e in ex]
        if any(e.agregada() for e in ex): return GroupedData(self, []).agg(*[Column(e) for e in ex])
        lig = [e.ligar(self.schema) for e in ex]
        esq = StructType([StructField(e.nombre(), l.t, e.nulo(self.schema)) for e, l in zip(ex, lig)])
        nombres = ", ".join(esq.names)
        for k, e in enumerate(ex):
            if isinstance(e, Explota) or (isinstance(e, X.Alias) and isinstance(e.hijos[0], Explota)):
                def explotar(p, k=k):
                    v = [[l.ev(f) for l in lig] for f in p]
                    return [tuple(f[:k] + [x] + f[k + 1:]) for f in v for x in (f[k] or [])]
                return self._estrecho(esq, explotar, f"Generate explode [{nombres}]")
        return self._estrecho(esq, lambda p: [tuple(l.ev(f) for l in lig) for f in p], f"Project [{nombres}]")

    def selectExpr(self, *e): return self.select(*[x if x == "*" else Column(X.analizar(x, True)) for x in _lista(e)])

    def filter(self, cond):
        if not isinstance(cond, (str, Column)):
            raise PySparkTypeError("NOT_COLUMN_OR_STR", "Argument `condition` should be a Column or str, got "
                                   f"{type(cond).__name__}.")
        e = X.analizar(cond) if isinstance(cond, str) else cond._e
        lig = e.ligar(self.schema)
        if not isinstance(lig.t, (BooleanType, NullType)):
            raise AnalysisException("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", f'Cannot resolve "{e.nombre()}" due to data '
                                    f'type mismatch: Filter expression "{e.nombre()}" of type '
                                    f'"{lig.t.simple.upper()}" is not a boolean.', "42K09")
        return self._estrecho(self.schema, lambda p: [f for f in p if lig.ev(f)], f"Filter {e.nombre()}")
    where = filter

    def withColumn(self, n, c):
        if not isinstance(c, Column):
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `col` should be Column, got {type(c).__name__}.")
        return self.withColumns({n: c})

    def withColumns(self, m):
        cs, faltan = [], {k.lower(): (k, v) for k, v in m.items()}
        for n in self.columns:
            k = faltan.pop(n.lower(), None)
            cs.append(k[1].alias(k[0]) if k else Column(X.Col(n)))
        return self.select(*cs, *[v.alias(k) for k, v in faltan.values()])

    def _renombrado(self, nombres):
        esq = StructType([StructField(n, f.dataType, f.nullable) for n, f in zip(nombres, self.schema)])
        return self._estrecho(esq, lambda p: p, f"Project [{', '.join(nombres)}]")

    def withColumnRenamed(self, a, b): return self._renombrado([b if n.lower() == a.lower() else n for n in self.columns])
    def withColumnsRenamed(self, m): return functools.reduce(lambda d, kv: d.withColumnRenamed(*kv), m.items(), self)

    def toDF(self, *n):
        if len(n) != len(self.columns):
            raise PySparkValueError("LENGTH_MISMATCH", f"The number of columns doesn't match: {len(self.columns)} "
                                    f"vs {len(n)}.")
        return self._renombrado(n)

    def drop(self, *cols):
        q = {(c if isinstance(c, str) else c._e.nombre()).lower() for c in cols}
        return self.select(*[Column(X.Col(n)) for n in self.columns if n.lower() not in q])

    def union(self, o):
        if len(o.columns) != len(self.columns):
            raise AnalysisException("NUM_COLUMNS_MISMATCH", "UNION can only be performed on inputs with the same number "
                                    f"of columns, but the first input has {len(self.columns)} columns and the second "
                                    f"input has {len(o.columns)} columns.", "42826")
        esq = StructType([StructField(a.name, X.comun(a.dataType, b.dataType) or StringType(), a.nullable or b.nullable)
                          for a, b in zip(self.schema, o.schema)])
        ts = [f.dataType for f in esq]
        def fn(): return [[tuple(X.convertir(v, t) for v, t in zip(f, ts)) for f in p]
                          for p in self._partes() + o._partes()]
        def plan():
            a, b = self._plan(), o._plan()
            return ["Union", ":- " + a[0]] + [":  " + x for x in a[1:]] + ["+- " + b[0]] + ["   " + x for x in b[1:]]
        return DataFrame(self.sparkSession, esq, fn, self._stages + o._stages - 1, plan, self)
    unionAll = union

    def unionByName(self, o, allowMissingColumns=False):
        if allowMissingColumns: raise NoSimulado("unionByName(allowMissingColumns=True)")
        return self.union(o.select(*self.columns))

    def limit(self, n):
        return self._derivado(self.schema, lambda: [[f for p in self._partes() for f in p][:n]], f"CollectLimit {n}")

    def coalesce(self, n):
        def fn():
            p = self._partes()
            return p if n >= len(p) else [[f for q in g for f in q] for g in _trocear(p, n)]
        return self._derivado(self.schema, fn, f"Coalesce {n}")

    # --- transformaciones anchas
    def groupBy(self, *cols): return GroupedData(self, [_c(c) for c in _lista(cols)])
    groupby = groupBy
    def agg(self, *e): return self.groupBy().agg(*e)

    def orderBy(self, *cols, ascending=None):
        cols = _lista(cols)
        asc = ascending if isinstance(ascending, (list, tuple)) else [ascending] * len(cols)
        ords = []
        for c, a in zip(cols, asc):
            o = c._o if isinstance(c, Column) and c._o else X.Orden(_c(c))
            ords.append(o if a is None else X.Orden(o.e, bool(a)))
        try: lig = [o.e.ligar(self.schema) for o in ords]
        except AnalysisException:
            # Spark real permite ordenar por una columna que el select anterior descarto
            if self._padre is not None and self._plan()[0].startswith("Project"):
                try: [o.e.ligar(self._padre.schema) for o in ords]
                except AnalysisException: pass
                else: raise NoSimulado("Ordenar por una columna ya quitada con select() (ordena antes del select)") from None
            raise
        def ordenar(filas):
            for o, l in reversed(list(zip(ords, lig))):
                filas = sorted(filas, key=lambda f: _clave_orden(l.ev(f), o.asc, o.np))
            return filas
        d = ", ".join(f"{o.e.nombre()} {'ASC' if o.asc else 'DESC'} NULLS {'FIRST' if o.np else 'LAST'}" for o in ords)
        return self._ancho(self.schema, ordenar, f"Sort [{d}]")
    sort = orderBy

    def dropDuplicates(self, subset=None):
        idx = [X.indice(c, self.schema) for c in (subset or self.columns)]
        def fn(filas):
            vistos = {}
            for f in filas: vistos.setdefault(tuple(f[i] for i in idx), f)
            return list(vistos.values())
        return self._ancho(self.schema, fn, f"HashAggregate(keys=[{', '.join(subset or self.columns)}], functions=[])")
    drop_duplicates = dropDuplicates
    def distinct(self): return self.dropDuplicates()

    def repartition(self, n, *cols):
        if not isinstance(n, int): n, cols = 200, (n, *cols)
        lig = [_c(c).ligar(self.schema) for c in cols]
        def fn():
            s, filas = [[] for _ in range(n)], [f for p in self._partes() for f in p]
            for k, f in enumerate(filas):
                s[functools.reduce(lambda h, l: h * 31 + _hash(l.ev(f)), lig, 7) % n if lig else k % n].append(f)
            return s
        op = f"Exchange hashpartitioning({', '.join(_c(c).nombre() for c in cols)}, {n})" if cols else \
            f"Exchange RoundRobinPartitioning({n})"
        return self._derivado(self.schema, fn, op, 1)

    # --- nulos
    def dropna(self, how="any", thresh=None, subset=None):
        subset = [subset] if isinstance(subset, str) else subset
        idx = [X.indice(c, self.schema) for c in (subset or self.columns)]
        minimo = thresh if thresh is not None else len(idx) if how == "any" else 1
        return self._estrecho(self.schema, lambda p: [f for f in p if sum(f[i] is not None for i in idx) >= minimo],
                              f"Filter atleastnnonnulls({minimo}, {', '.join(self.columns[i] for i in idx)})")

    def fillna(self, value, subset=None):
        subset = [subset] if isinstance(subset, str) else subset
        if isinstance(value, dict): m = {k.lower(): v for k, v in value.items()}
        else: m = {c.lower(): value for c in (subset or self.columns)}

        def relleno(f):
            v = m.get(f.name.lower())
            if v is None: return None
            if isinstance(v, bool): return v if isinstance(f.dataType, BooleanType) else None
            ok = isinstance(f.dataType, StringType) if isinstance(v, str) else isinstance(f.dataType, NumericType)
            return X.convertir(v, f.dataType) if ok else None
        r = [relleno(f) for f in self.schema]
        esq = StructType([StructField(f.name, f.dataType, f.nullable and (v is None or isinstance(v, int))) for f, v in zip(self.schema, r)])
        return self._estrecho(esq, lambda p: [tuple(r[i] if v is None else v for i, v in enumerate(f)) for f in p],
                              f"Project [{', '.join(self.columns)}]")

    # --- cache
    def cache(self): self._cacheado = True; return self
    def persist(self, nivel=None): return self.cache()
    def unpersist(self, blocking=False): self._cacheado, self._datos = False, None; return self

    # --- acciones
    def collect(self): return [Row._de(self.columns, f) for f in self._accion("collect")]
    def count(self): return len(self._accion("count"))
    def take(self, n): return [Row._de(self.columns, f) for f in self._accion("take")[:n]]
    def head(self, n=None): return self.take(n) if n is not None else self.first()
    def tail(self, n): return [Row._de(self.columns, f) for f in self._accion("tail")[-n:]] if n else []
    def isEmpty(self): return not self.take(1)
    def toLocalIterator(self): return iter(self.collect())

    def first(self):
        r = self.take(1)
        return r[0] if r else None

    def foreach(self, f):
        for r in self.collect(): f(r)

    def show(self, n=20, truncate=True, vertical=False):
        if vertical: raise NoSimulado("show(vertical=True)")
        filas = self._accion("show")
        corte = 20 if truncate is True else 0 if truncate is False else truncate

        def celda(v):
            s = X.texto(v)
            return s if not corte or len(s) <= corte else s[:corte] if corte < 4 else s[:corte - 3] + "..."
        tabla = [list(self.columns)] + [[celda(v) for v in f] for f in filas[:n]]
        an = [max([3] + [len(f[i]) for f in tabla]) for i in range(len(self.columns))]
        raya = "+" + "+".join("-" * a for a in an) + "+"
        lin = ["|" + "|".join(v.rjust(a) if corte else v.ljust(a) for v, a in zip(f, an)) + "|" for f in tabla]
        print("\n".join([raya, lin[0], raya, *lin[1:], raya]))
        print(f"only showing top {n} row{'s' if n != 1 else ''}" if len(filas) > n else "")

    def explain(self, extended=None, mode=None):
        print("== Physical Plan ==\n" + "\n".join(self._plan()) + "\n")


_PENDIENTES_DF = {"join", "crossJoin", "createOrReplaceTempView", "createTempView", "describe", "summary", "toPandas",
                  "sample", "randomSplit", "exceptAll", "subtract", "intersect", "writeStream", "writeTo", "hint",
                  "checkpoint", "transform", "rollup", "cube", "pandas_api", "mapInPandas", "observe", "stat",
                  "unpivot", "melt", "repartitionByRange", "sortWithinPartitions", "foreachPartition"}


class _Na:
    def __init__(self, d): self.fill, self.drop = d.fillna, d.dropna


class GroupedData:
    def __init__(self, df, claves): self._df, self._k = df, claves

    def agg(self, *ex):
        d = self._df
        if len(ex) == 1 and isinstance(ex[0], dict):
            from pyspark.sql import functions as F
            ex = [getattr(F, f)(c) for c, f in ex[0].items()]
        for e in ex:
            if not isinstance(e, Column):
                raise PySparkTypeError("NOT_COLUMN", f"Argument `exprs` should be a Column, got {type(e).__name__}.")
        ex, kl = [e._e for e in ex], [k.ligar(d.schema) for k in self._k]
        nk = [k.nombre() for k in self._k]

        def preparar(e):
            """Liga el arbol; las columnas sueltas deben ser claves del grupo."""
            if isinstance(e, (X.Agr, X.Lit)) or e.nombre() in nk: return e.ligar(d.schema)
            if isinstance(e, X.Col):
                X.indice(e.n, d.schema)
                raise AnalysisException("MISSING_AGGREGATION", f'The non-aggregating expression "{e.nombre()}" is based '
                                        "on columns which are not participating in the GROUP BY clause.\nAdd the columns "
                                        "or the expression to the GROUP BY, aggregate the expression, or use "
                                        f'"any_value({e.nombre()})" if you do not care which of the values within a '
                                        "group is returned.", "42803")
            c = e.ligar(d.schema)
            c.hijos = tuple(preparar(h) for h in e.hijos)
            return c

        def ev(e, filas):
            if isinstance(e, X.Agr): return e.ev_grupo(filas)
            if isinstance(e, X.Lit): return e.v
            if not e.agregada(): return e.ev(filas[0]) if filas else None
            c = copy.copy(e)
            c.hijos = tuple(X.Lit(ev(h, filas)) for h in e.hijos)
            return c.ev(())

        lig = [preparar(e) for e in ex]
        esq = StructType([StructField(n, k.t, x.nulo(d.schema)) for n, k, x in zip(nk, kl, self._k)]
                         + [StructField(e.nombre(), l.t, e.nulo(d.schema)) for e, l in zip(ex, lig)])

        def fn(filas):
            g = {} if kl else {(): filas}
            if kl:
                for f in filas: g.setdefault(tuple(k.ev(f) for k in kl), []).append(f)
            return [k + tuple(ev(l, fs) for l in lig) for k, fs in g.items()]
        return d._ancho(esq, fn, f"HashAggregate(keys=[{', '.join(nk)}], "
                                 f"functions=[{', '.join(e.nombre() for e in ex)}])")

    def count(self):
        from pyspark.sql import functions as F
        return self.agg(F.count("*").alias("count"))

    def _num(self, f, cols):
        from pyspark.sql import functions as F
        nk = {k.nombre() for k in self._k}
        cols = _lista(cols) or [c.name for c in self._df.schema
                                if isinstance(c.dataType, NumericType) and c.name not in nk]
        return self.agg(*[getattr(F, f)(c) for c in cols])

    def sum(self, *c): return self._num("sum", c)
    def avg(self, *c): return self._num("avg", c)
    def max(self, *c): return self._num("max", c)
    def min(self, *c): return self._num("min", c)
    mean = avg
    def pivot(self, *a): raise NoSimulado("GroupedData.pivot()")
    def applyInPandas(self, *a): raise NoSimulado("GroupedData.applyInPandas()")


# ---------------------------------------------------------------- RDD
class RDD:
    def __init__(self, sc, fn, stages=1, deriva=False):
        self.context, self._fn, self._stages, self._cacheado, self._datos = sc, fn, stages, False, None
        if deriva: Registro.transformaciones += 1

    def _partes(self):
        if self._datos is not None: return self._datos
        p = [list(x) for x in self._fn()]
        if self._cacheado: self._datos = p
        return p

    def _acc(self, nombre):
        self.context._sesion._viva()
        p = self._partes()
        Registro.job(nombre, self._stages, len(p) + PARTICIONES * (self._stages - 1))
        return [x for q in p for x in q]

    def _todo(self): return [x for p in self._partes() for x in p]
    def _est(self, f): return RDD(self.context, lambda: [f(p) for p in self._partes()], self._stages, True)
    def _mez(self, fn): return RDD(self.context, fn, self._stages + 1, True)

    def _porclave(self, junta, n):
        def fn():
            m = n or len(self._partes())
            s = [[] for _ in range(m)]
            for k, v in junta(self._todo()).items(): s[_hash(k) % m].append((k, v))
            return s
        return self._mez(fn)

    def map(self, f): return self._est(lambda p: [f(x) for x in p])
    def flatMap(self, f): return self._est(lambda p: [y for x in p for y in f(x)])
    def filter(self, f): return self._est(lambda p: [x for x in p if f(x)])
    def mapPartitions(self, f): return self._est(lambda p: list(f(iter(p))))
    def mapValues(self, f): return self._est(lambda p: [(k, f(v)) for k, v in p])
    def keyBy(self, f): return self.map(lambda x: (f(x), x))
    def keys(self): return self.map(lambda x: x[0])
    def values(self): return self.map(lambda x: x[1])
    def glom(self): return self._est(lambda p: [p])

    def groupByKey(self, numPartitions=None):
        def junta(xs):
            g = {}
            for k, v in xs: g.setdefault(k, []).append(v)
            return g
        return self._porclave(junta, numPartitions)

    def reduceByKey(self, f, numPartitions=None):
        def junta(xs):
            r = {}
            for k, v in xs: r[k] = f(r[k], v) if k in r else v
            return r
        return self._porclave(junta, numPartitions)

    def distinct(self): return self.map(lambda x: (x, None)).reduceByKey(lambda a, b: a).keys()

    def sortBy(self, f, ascending=True, numPartitions=None):
        return self._mez(lambda: _trocear(sorted(self._todo(), key=f, reverse=not ascending),
                                          numPartitions or len(self._partes())))

    def sortByKey(self, ascending=True): return self.sortBy(lambda x: x[0], ascending)
    def repartition(self, n): return self._mez(lambda: [self._todo()[i::n] for i in range(n)])

    def coalesce(self, n):
        def fn():
            p = self._partes()
            return [[x for q in g for x in q] for g in _trocear(p, min(n, len(p)))]
        return RDD(self.context, fn, self._stages, True)

    def union(self, o):
        return RDD(self.context, lambda: self._partes() + o._partes(), self._stages + o._stages - 1, True)

    def getNumPartitions(self): return len(self._partes())
    def cache(self): self._cacheado = True; return self
    def collect(self): return self._acc("collect")
    def count(self): return len(self._acc("count"))
    def take(self, n): return self._acc("take")[:n]
    def takeOrdered(self, n, key=None): return sorted(self._acc("takeOrdered"), key=key)[:n]
    def top(self, n, key=None): return sorted(self._acc("top"), key=key, reverse=True)[:n]

    def first(self):
        r = self.take(1)
        if not r: raise ValueError("RDD is empty")
        return r[0]

    def reduce(self, f): return functools.reduce(f, self._acc("reduce"))
    def fold(self, z, f): return functools.reduce(f, self._acc("fold"), z)
    def sum(self): return sum(self._acc("sum"))
    def max(self): return max(self._acc("max"))
    def min(self): return min(self._acc("min"))

    def mean(self):
        r = self._acc("mean")
        return sum(r) / len(r)

    def countByKey(self):
        r = {}
        for k, _ in self._acc("countByKey"): r[k] = r.get(k, 0) + 1
        return r

    def foreach(self, f):
        for x in self._acc("foreach"): f(x)

    def toDF(self, schema=None): return self.context._sesion.createDataFrame(self, schema)


# ---------------------------------------------------------------- Sesion
class SparkConf:
    def __init__(self): self._d = {}
    def set(self, k, v): self._d[k] = str(v).lower() if isinstance(v, bool) else str(v); return self
    def get(self, k, d=None): return self._d.get(k, d)
    def setAppName(self, n): return self.set("spark.app.name", n)
    def setMaster(self, m): return self.set("spark.master", m)
    def getAll(self): return list(self._d.items())


class SparkContext:
    version = "4.3.0"
    def __init__(self, sesion):
        self._sesion = sesion
        self._fijar()

    def _fijar(self):
        """El nombre y el gestor quedan fijos al abrir la sesion; de local[N] sale el paralelismo."""
        self.appName, self.master = (self._sesion.conf.get(k) for k in ("spark.app.name", "spark.master"))
        m = re.fullmatch(r"local(?:\[(\d+|\*)\])?", self.master)
        if not m: raise NoSimulado(f'Conectar con el cluster "{self.master}"')
        self.defaultParallelism = int(m[1]) if m[1] and m[1] != "*" else PARTICIONES if m[1] else 1

    def setLogLevel(self, n): ...
    def getConf(self): return self._sesion.conf
    def stop(self): self._sesion.stop()
    def broadcast(self, v): raise NoSimulado("sparkContext.broadcast()")

    def parallelize(self, c, numSlices=None):
        self._sesion._viva()
        c = list(c)
        return RDD(self, lambda: _trocear(c, numSlices or self.defaultParallelism))


class _Constructor:
    def __init__(self): self._o = {}
    def appName(self, n): return self.config("spark.app.name", n)
    def master(self, m): return self.config("spark.master", m)
    def enableHiveSupport(self): return self

    def config(self, key=None, value=None, conf=None, map=None):
        self._o.update(map or (dict(conf.getAll()) if conf else {key: value}))
        return self

    def getOrCreate(self):
        nueva = SparkSession._activa is None
        s = SparkSession() if nueva else SparkSession._activa
        for k, v in self._o.items(): s.conf.set(k, v)
        if nueva:
            s.sparkContext._fijar()
            SparkSession._activa = s
        return s


class _Builder:
    def __get__(self, o, t): return _Constructor()


class SparkSession:
    _activa = None
    builder = _Builder()
    version = "4.3.0"

    def __init__(self):
        self._parada = False
        self.conf = SparkConf().setAppName("pyspark-shell").setMaster("local[4]").set("spark.sql.shuffle.partitions", 200)
        self.sparkContext = SparkContext(self)

    def _viva(self):
        if self._parada: raise RuntimeError("Cannot call methods on a stopped SparkContext.")

    @classmethod
    def getActiveSession(cls): return cls._activa

    def stop(self):
        self._parada = True
        if SparkSession._activa is self: SparkSession._activa = None

    def __enter__(self): return self
    def __exit__(self, *a): self.stop()
    def sql(self, *a, **k): raise NoSimulado("spark.sql()")
    def table(self, n): raise NoSimulado("spark.table()")
    @property
    def read(self): raise NoSimulado("spark.read")
    @property
    def readStream(self): raise NoSimulado("spark.readStream")

    def _base(self, filas, esq, n=None, op=None):
        return DataFrame(self, esq, lambda: _trocear(filas, n or self.sparkContext.defaultParallelism), 1,
                         lambda: [op or f"Scan ExistingRDD[{','.join(esq.names)}]"])

    def range(self, start, end=None, step=1, numPartitions=None):
        if end is None: start, end = 0, start
        return self._base([(i,) for i in range(start, end, step)], StructType([StructField("id", LongType(), False)]),
                          numPartitions, f"Range ({start}, {end}, step={step}, splits={numPartitions or self.sparkContext.defaultParallelism})")

    def createDataFrame(self, data, schema=None, samplingRatio=None, verifySchema=True):
        self._viva()
        data = data._todo() if isinstance(data, RDD) else list(data)
        if isinstance(schema, str): schema = esquema_ddl(schema)
        nombres = schema.names if isinstance(schema, StructType) else list(schema) if schema else None
        if not data and not isinstance(schema, StructType):
            raise PySparkValueError("CANNOT_INFER_EMPTY_SCHEMA", "Can not infer schema from an empty dataset.")
        claves = None
        if data and isinstance(data[0], dict):
            claves = list(dict.fromkeys(k for d in data for k in d))
            filas = [tuple(d.get(k) for k in (nombres or claves)) for d in data]
        elif data and not isinstance(data[0], (tuple, list)):
            raise PySparkTypeError("CANNOT_INFER_SCHEMA_FOR_TYPE",
                                   f"Can not infer schema for type: `{type(data[0]).__name__}`.")
        else:
            claves = getattr(data[0], "__fields__", None) if data else None
            filas = [tuple(f) for f in data]
        if isinstance(schema, StructType):
            for f in filas:
                if len(f) != len(schema):
                    raise PySparkValueError("LENGTH_SHOULD_BE_THE_SAME", "obj and fields should be of the same length, "
                                            f"got {len(f)} and {len(schema)}.")
            esq = schema
        else:
            nombres = list(nombres or claves or [])
            nombres += [f"_{i + 1}" for i in range(len(nombres), max(map(len, filas)))]
            filas = [f + (None,) * (len(nombres) - len(f)) for f in filas]
            ts = [functools.reduce(fusionar, (inferir(f[i]) for f in filas), NullType()) for i in range(len(nombres))]
            if any(isinstance(t, NullType) for t in ts):
                raise PySparkValueError("CANNOT_DETERMINE_TYPE", "Some of types cannot be determined after inferring.")
            esq = StructType([StructField(n, t) for n, t in zip(nombres, ts)])
        return self._base([tuple(verificar(v, c) for v, c in zip(f, esq)) for f in filas], esq)
