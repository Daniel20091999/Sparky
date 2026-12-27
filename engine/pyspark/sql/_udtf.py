"""Funciones que devuelven tablas (UDTF): una clase con `eval`, que por cada llamada puede ceder ninguna, una o muchas filas.

`__init__` se ejecuta una vez por particion (o por grupo, con PARTITION BY) y `terminate`, al acabarla. Contrastado con Spark 4.3.
"""
import copy
import inspect

from pyspark._viaje import Paquete
from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, PySparkAttributeError, PySparkRuntimeError, PySparkTypeError
from pyspark.sql import _arbol as T, _expr as X, _udf as U
from pyspark.sql.types import ENTEROS, DoubleType, FloatType, StructField, StructType, esquema_ddl


class UserDefinedTableFunction:
    def __init__(self, func, returnType=None, name=None, useArrow=None, deterministic=False):
        if not isinstance(func, type):
            raise PySparkTypeError("INVALID_UDTF_HANDLER_TYPE", f"The UDTF is invalid. The function handler must be a class, but got '{type(func).__name__}'. Please provide a class as the function handler.")
        n = name or func.__name__
        if hasattr(func, "analyze"): raise NoSimulado("Una UDTF con el método analyze")
        if returnType is None:
            raise PySparkAttributeError("INVALID_UDTF_RETURN_TYPE", f"The UDTF '{n}' is invalid. It does not specify its return type or implement the required 'analyze' static method. "
                                        f"Please specify the return type or implement the 'analyze' static method in '{n}' and try again.")
        if not hasattr(func, "eval"):
            raise PySparkAttributeError("INVALID_UDTF_NO_EVAL", f"The UDTF '{n}' is invalid. It does not implement the required 'eval' method. Please implement the 'eval' method in '{n}' and try again.")
        self.func, self._nombre, self._tipo, self.deterministic, self._maleta = func, n, returnType, deterministic, None
        self.evalType = 301 if (useArrow if useArrow is not None else U._conf("execution.pythonUDTF.arrow.enabled", "true") == "true") else 300

    @property
    def returnType(self):
        t = esquema_ddl(self._tipo) if isinstance(self._tipo, str) else self._tipo
        if not isinstance(t, StructType):
            raise PySparkTypeError("UDTF_RETURN_TYPE_MISMATCH", f"Mismatch in return type for the UDTF '{self._nombre}'. Expected a 'StructType', but got '{t}'. Please ensure the return type is a correctly formatted StructType.")
        return t

    def asDeterministic(self): c = copy.copy(self); c.deterministic = True; return c

    def _nueva_maleta(self):
        if self._maleta is None: self._maleta = Paquete({k: v for k, v in vars(self.func).items() if k == "__init__" or k[:2] != "__"}, funciones=True)

    def _nueva(self):
        """Un objeto de una copia de la clase, con las variables como estaban al usarla por primera vez."""
        self._nueva_maleta()
        return type(self.func.__name__, self.func.__bases__, self._maleta.abrir())()

    def __call__(self, *args, **kw):
        from pyspark.sql.functions import _c
        return tabla_de(X._sesion(), self, [a if isinstance(a, TablaArg) else _c(a) for a in args], {k: v if isinstance(v, TablaArg) else _c(v) for k, v in kw.items()})

    # ------------------------------------------------------------ Ejecutar
    def _filas(self, metodo, r, t):
        """Lo que cede un metodo, comprobado y convertido."""
        n = getattr(metodo, "__name__", "eval")
        if r is None: return []
        if not hasattr(r, "__iter__"):
            raise PySparkRuntimeError("UDTF_RETURN_NOT_ITERABLE", f"The return value of the '{n}' method of the UDTF is invalid. It should be an iterable (e.g., generator or list), but got '{type(r).__name__}'. Please make sure that the UDTF returns one of these types.")
        sal = []
        for f in r:
            if f is None: f = (None,) * len(t)
            elif not isinstance(f, (tuple, list, dict)) or isinstance(f, dict) and len(t) == 1: f = (f,)
            if isinstance(f, dict): f = tuple(f.get(k) for k in t.names)
            if len(f) != len(t):
                raise PySparkRuntimeError("UDTF_RETURN_SCHEMA_MISMATCH", f"The number of columns in the result does not match the specified schema. Expected column count: {len(t)}, Actual column count: {len(f)}. "
                                          f"Please make sure the values returned by the '{n}' method have the same number of columns as specified in the output schema.")
            sal.append(tuple(f))
        try: return [tuple((_estricto if self.evalType == 301 else U.sin_arrow)(v, c.dataType) for v, c in zip(f, t)) for f in sal]
        except (U.ArrowInvalid, U.ArrowTypeError, U.ArrowNotImplementedError, AssertionError):
            raise PySparkRuntimeError("UDTF_ARROW_DATA_CONVERSION_ERROR", f"Cannot convert UDTF output to Arrow. Data: {sal}. Schema: {t.simple}. Arrow Schema: {U.en_arrow(t)}.") from None

    def _llama(self, metodo, t, *a, **k):
        try: return self._filas(metodo, metodo(*a, **k), t)
        except (PySparkRuntimeError, NoSimulado): raise
        except Exception as e:
            raise PySparkRuntimeError("UDTF_EXEC_ERROR", f"User defined table function encountered an error in the '{getattr(metodo, '__name__', 'eval')}' method: {e}") from None

    def _comprueba(self, o, n, claves):
        try: inspect.signature(o.eval).bind(*[None] * n, **dict.fromkeys(claves))
        except TypeError as e:
            raise PySparkRuntimeError("UDTF_EVAL_METHOD_ARGUMENTS_DO_NOT_MATCH_SIGNATURE", f"Failed to evaluate the user-defined table function '{self._nombre}' because the function arguments did not match the expected signature of the 'eval' method ({e}). "
                                      "Please update the query so that this table function call provides arguments matching the expected signature, or else update the table function so that its 'eval' method accepts the provided arguments, and then try the query again.") from None

    def correr(self, llamadas, claves=()):
        """Una particion: `llamadas` son los argumentos de cada eval. Da las filas de cada una; las de terminate van con la ultima."""
        t = self.returnType

        def tarea():
            o, sal = self._nueva(), []
            for a in llamadas:
                if not sal: self._comprueba(o, len(a) - len(claves), claves)
                k = len(a) - len(claves)
                sal.append(self._llama(o.eval, t, *a[:k], **dict(zip(claves, a[k:]))))
            if hasattr(o, "terminate"):
                fin = self._llama(o.terminate, t)
                if sal: sal[-1] += fin
                elif fin: sal.append(fin)
            return sal
        return U.en_tarea(tarea)


def _estricto(v, t):
    """Como en una UDF con Arrow, salvo que aqui un texto no se convierte en numero."""
    if isinstance(v, str) and isinstance(t, (*ENTEROS, DoubleType, FloatType)): raise U.ArrowInvalid(v)
    return U.con_arrow(v, t)


def udtf(cls=None, *, returnType=None, useArrow=None):
    if cls is None: return lambda c: UserDefinedTableFunction(c, returnType, useArrow=useArrow)
    return UserDefinedTableFunction(cls, returnType, useArrow=useArrow)


# ---------------------------------------------------------------- Una tabla entera como argumento
class TablaArg:
    """df.asTable() o TABLE(...) en SQL: la funcion recibe sus filas, una a una, con las de cada grupo juntas y en orden."""
    def __init__(self, df): self.df, self.claves, self.orden, self.una = df, [], [], False

    def _con(self, **d):
        c = copy.copy(self)
        c.__dict__.update(d)
        return c

    def partitionBy(self, *cols):
        from pyspark.sql._nucleo import _c, _lista
        if self.claves or self.una: raise IllegalArgumentException("", "Cannot call partitionBy() after partitionBy() or withSinglePartition() has been called.")
        return self._con(claves=[_c(c) for c in _lista(cols)])

    def orderBy(self, *cols):
        from pyspark.sql._nucleo import Column, _c, _lista
        if not (self.claves or self.una): raise IllegalArgumentException("", "Please call partitionBy() or withSinglePartition() before orderBy().")
        return self._con(orden=[c._o if isinstance(c, Column) and c._o else X.Orden(_c(c)) for c in _lista(cols)])

    def withSinglePartition(self):
        if self.claves or self.una: raise IllegalArgumentException("", "Cannot call withSinglePartition() after partitionBy() or withSinglePartition() has been called.")
        return self._con(una=True)

    def tramos(self):
        """Las filas de cada grupo."""
        d = self.df
        ps = d._partes()
        if not self.claves and not self.una: return ps
        filas, ks, os = [f for p in ps for f in p], [k.ligar(d.schema) for k in self.claves], [o.e.ligar(d.schema) for o in self.orden]
        for o, l in reversed(list(zip(self.orden, os))): filas = sorted(filas, key=lambda f: X.clave_orden(l.ev(f), o.asc, o.np))
        g = {}
        for f in filas: g.setdefault(tuple(X.igualar(k.ev(f)) for k in ks), []).append(f)
        return [g[k] for k in sorted(g, key=lambda k: tuple(X.clave_orden(v, True, True) for v in k))]


class Exterior(X.Expr):
    """col("x").outer(): la columna es de la tabla que esta a la izquierda del lateralJoin."""
    def __init__(self, h): self.hijos = (h,)
    def nombre(self): return f"outer({self.hijos[0].nombre()})"
    def tipo(self, esq): return self.hijos[0].tipo(esq)
    def ev(self, f): return self.hijos[0].ev(f)


def _esq(u): return StructType([StructField(f.name, f.dataType) for f in u.returnType])


def _sin_columna(e):
    for c in e.cols():
        raise AnalysisException("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", f"A column, variable, or function parameter with name {X._sql(c.partes)} cannot be resolved.", "42703")


def tabla_de(sesion, u, args, kw=None):
    """La tabla que sale de llamar a la funcion."""
    from pyspark.sql._nucleo import DataFrame, _fila
    kw, esq = kw or {}, _esq(u)
    todos = [*args, *kw.values()]
    tablas = [a for a in todos if isinstance(a, TablaArg)]
    if len(tablas) > 1: raise NoSimulado("Una UDTF con varias tablas como argumento")
    u._nueva_maleta()
    exterior = any(isinstance(x, Exterior) for a in todos if isinstance(a, X.Expr) for x in a.arbol())
    texto = f"BatchEvalPythonUDTF {u._nombre}, [{', '.join(esq.names)}]".replace("Batch", "Arrow" if u.evalType == 301 else "Batch")
    if exterior:
        def fn(): raise AnalysisException("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", "Una columna con outer() solo vale dentro de lateralJoin.", "42703")
        r = DataFrame(sesion, esq, fn, 1, lambda: [texto])
        r._lateral = u, args, kw
        return r
    fijos = []
    for a in todos:
        if isinstance(a, TablaArg): fijos.append(a); continue
        _sin_columna(a)
        fijos.append(a.ligar(StructType([])))
    t = tablas[0] if tablas else None

    def fn():
        if t is None: return [[f for x in u.correr([[U.fuera(a.ev(())) for a in fijos]], tuple(kw)) for f in x]]
        d, trozos = t.df, []
        for k, p in enumerate(t.tramos()):
            X.Parte.k = k
            trozos.append([f for x in u.correr([[_fila(d.columns, f) if a is t else U.fuera(a.ev(())) for a in fijos] for f in p], tuple(kw)) for f in x])
        return trozos if not t.claves and not t.una else [[f for p in trozos for f in p]]
    def plan():
        if t is None: return [texto, "+- Scan OneRowRelation"]
        p = t.df._plan()
        for op in ([f"Exchange hashpartitioning({', '.join(k.nombre() for k in t.claves)}, {t.df._mezclas()})" if t.claves else "Exchange SinglePartition", "Sort"] if t.claves or t.una else []): p = [op, "+- " + p[0], *("   " + x for x in p[1:])]
        return [texto, "+- " + p[0], *("   " + x for x in p[1:])]
    r = DataFrame(sesion, esq, fn, 1 + bool(t and (t.claves or t.una)) + (t.df._stages - 1 if t else 0), plan, None)
    if t: r._pide = lambda ids: t.df._podar()
    return r


def lateral(d, u, args, kw, tipo="inner", cond=None, quals=None):
    """Una llamada por cada fila de `d`. Con left, la fila sin resultados tambien sale, con nulos."""
    if any(isinstance(a, TablaArg) for a in [*args, *kw.values()]): raise NoSimulado("TABLE(...) dentro de LATERAL")
    n, suyo = len(d.columns), _esq(u)
    lig = [a.ligar(d.schema) for a in [*args, *kw.values()]]
    esq = StructType([*d.schema.fields[:n], *(StructField(f.name, f.dataType) for f in suyo)])
    esq.ids = [*d.schema.ids[:n], *(X.Id() for _ in suyo)]
    if quals or d.schema.quals: esq.quals = [*(d.schema.quals or [None] * n)[:n], *[quals] * len(suyo)]
    c = cond(esq).ligar(esq) if cond else None

    def filas(p):
        if not p: return []
        sal, nada = [], (None,) * len(suyo)
        for f, gs in zip(p, u.correr([[U.fuera(a.ev(f)) for a in lig] for f in p], tuple(kw))):
            f = tuple(f[:n])
            si = [f + g for g in gs]
            if c: si = [x for x in si if c.ev(x)]
            sal += si or ([f + nada] if tipo == "left" else [])
        return sal
    r = d._estrecho(esq, filas, f"ArrowEvalPythonUDTF {u._nombre}({', '.join(a.nombre() for a in lig)}), [{', '.join(suyo.names)}]")
    r._pide = lambda ids: d._podar()
    return r


def lateralJoin(self, other, on=None, how=None):
    from pyspark.sql._unir import _tipo
    tipo = _tipo("inner" if how is None else how)
    if tipo not in ("inner", "left", "cross"): raise AnalysisException("UNSUPPORTED_JOIN_TYPE", f"Unsupported join type '{how}'. Supported join types include: 'inner', 'leftouter', 'left', 'left_outer', 'cross'.", "0A000")
    if not hasattr(other, "_lateral"): raise NoSimulado("lateralJoin con algo que no sea una función que devuelve tablas")
    u, args, kw = other._lateral
    def dentro(e): return e.hijos[0] if isinstance(e, Exterior) else _otra(e, dentro)
    return lateral(self, u, [dentro(a) for a in args], {k: dentro(a) for k, a in kw.items()}, "left" if tipo == "left" else "inner", (lambda esq: on._e) if on is not None else None)


def _otra(e, f):
    if not e.hijos: return e
    c = copy.copy(e)
    c.hijos = tuple(map(f, e.hijos))
    return c


# ---------------------------------------------------------------- spark.udtf y SQL
class Registro:
    def __init__(self, sesion): self._s = sesion

    def register(self, name, f):
        if not isinstance(f, UserDefinedTableFunction):
            raise PySparkTypeError("CANNOT_REGISTER_UDTF", f"Cannot register the UDTF '{name}': expected a 'UserDefinedTableFunction'. Please make sure the UDTF is correctly defined as a class, and then either wrap it in the `udtf()` function or annotate it with `@udtf(...)`.")
        r = UserDefinedTableFunction(f.func, f._tipo, name, f.evalType == 301, f.deterministic)
        r.returnType; r._nueva_maleta()
        self._s._de_tabla[name.lower()] = r
        return r


class Llamada(X.Expr):
    """palabras('uno dos') en el FROM de una consulta."""
    def __init__(self, u, args, kw): self.u, self.args, self.kw, self.hijos = u, args, kw, tuple(a for a in [*args, *kw.values()] if isinstance(a, X.Expr))
    def nombre(self): return self.u._nombre
    def tipo(self, esq): raise AnalysisException("UNRESOLVED_ROUTINE", f"Cannot resolve routine `{self.u._nombre}` on search path [`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`].", "42883")


class TablaSql:
    """TABLE(movimientos) PARTITION BY cuenta ORDER BY fecha, sin buscar todavia la tabla."""
    hijos = ()
    def __init__(self, nodo, claves, orden, una): self.nodo, self.claves, self.orden, self.una = nodo, claves, orden, una


def registrada(n, args):
    s = X._sesion()
    u = s and s._de_tabla.get(n)
    if not u: return None
    return Llamada(u, [a for a in args if not isinstance(a, U.ConNombre)], {a.n: a.hijos[0] for a in args if isinstance(a, U.ConNombre)})
