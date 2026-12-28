"""Funciones propias (UDF): las de Python fila a fila, las de pandas por lotes y las que devuelven tablas estan aqui y en _pandas.py y _udtf.py.

Como en Spark, la funcion viaja en una maleta: cada particion recibe su propia copia, y lo que cambie dentro no vuelve al driver.
El resultado se calcula para todas las filas de la particion antes de mirar el resto de la expresion. Por eso un when no evita llamarla.
"""
import datetime as dt
import functools
from decimal import Decimal

from pyspark import rdd as R
from pyspark._viaje import Paquete
from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, ParseException, PySparkRuntimeError, PySparkTypeError, PySparkValueError, PythonException
from pyspark.sql import _expr as X, _fechas
from pyspark.sql.types import (ArrayType, BinaryType, BooleanType, DataType, DateType, DecimalType, DoubleType, ENTEROS, FloatType, Flotante, IntegerType, LongType, MapType, ShortType,
                               StringType, StructType, TimestampNTZType, TimestampType, a_escala, cabe, desde_ddl, esquema_ddl)

SIN_ARROW, CON_ARROW, PANDAS, PANDAS_AGR, PANDAS_ITER = 100, 101, 200, 202, 204


def _conf(k, d): return str(X._sesion().conf.get("spark.sql." + k, d)).lower() if X._sesion() else str(d).lower()


# ---------------------------------------------------------------- Los errores de Arrow
class ArrowInvalid(ValueError): __module__ = "pyarrow.lib"
class ArrowTypeError(TypeError): __module__ = "pyarrow.lib"
class ArrowNotImplementedError(NotImplementedError): __module__ = "pyarrow.lib"


_EN_ARROW = {"ByteType": "int8", "ShortType": "int16", "IntegerType": "int32", "LongType": "int64", "FloatType": "float", "DoubleType": "double", "BooleanType": "bool", "StringType": "string",
             "DateType": "date32[day]", "BinaryType": "binary"}


def en_arrow(t):
    """Como llama Arrow a cada tipo de Spark."""
    if isinstance(t, DecimalType): return f"decimal128({t.precision}, {t.scale})"
    if isinstance(t, TimestampType): return f"timestamp[us, tz={X._sesion().conf.get('spark.sql.session.timeZone')}]"
    if isinstance(t, TimestampNTZType): return "timestamp[us]"
    if isinstance(t, StructType): return "struct<" + ", ".join(f"{f.name}: {en_arrow(f.dataType)}" for f in t) + ">"
    if isinstance(t, ArrayType): return f"list<element: {en_arrow(t.elementType)}>"
    return _EN_ARROW.get(type(t).__name__, t.simple)


def _de_que(v):
    """El tipo que ve Arrow en un valor de Python."""
    if isinstance(v, bool): return "bool"
    if isinstance(v, int): return "int64"
    if isinstance(v, float): return "double"
    if isinstance(v, str): return "string"
    if isinstance(v, dt.datetime): return "timestamp[us]"
    if isinstance(v, dt.date): return "date32[day]"
    if isinstance(v, Decimal): d = v.as_tuple(); return f"decimal128({max(len(d.digits), -d.exponent)}, {-d.exponent})"
    if isinstance(v, dict): return "struct<" + ", ".join(f"{k}: {_de_que(x)}" for k, x in v.items()) + ">"
    if isinstance(v, (list, tuple)): return f"list<item: {_de_que(v[0]) if v else 'null'}>"
    return "null"


def _no_pasa(v, t):
    a = en_arrow(t)
    raise ArrowNotImplementedError(f"Unsupported cast from {_de_que(v)} to {a} using function cast_{'boolean' if a == 'bool' else a.split('<')[0]}")


def con_arrow(v, t):
    """Lo que devuelve la funcion, llevado al tipo anunciado como lo hace Arrow: convierte lo que puede y, si no, falla."""
    if v is None: return None
    if isinstance(t, StringType): return str(v).lower() if isinstance(v, bool) else v if isinstance(v, str) else str(v)
    if isinstance(t, ENTEROS):
        if isinstance(v, bool): raise ArrowTypeError("Expected integer, got bool")
        if isinstance(v, float):
            if v != v or v in (float("inf"), float("-inf")): raise ArrowInvalid(f"Float value {v} was truncated converting to {en_arrow(t)}")
            v = int(v)
        elif isinstance(v, (str, bytes)):
            s = v if isinstance(v, str) else v.decode("latin-1")
            try: v = int(s) if s.strip() == s and "_" not in s else int("x")
            except ValueError: raise ArrowInvalid(f"Failed to parse string: '{s}' as a scalar of type {en_arrow(t)}") from None
        elif isinstance(v, Decimal): v = int(v)
        elif type(v) is dt.date and isinstance(t, IntegerType): v = (v - dt.date(1970, 1, 1)).days
        elif not isinstance(v, int): _no_pasa(v, t)
        if not X.en_rango(v, t): raise ArrowInvalid(f"Value {v} too large to fit in C integer type")
        return v
    if isinstance(t, (DoubleType, FloatType)):
        if isinstance(v, str):
            try: v = float(v)
            except ValueError: raise ArrowInvalid(f"Failed to parse string: '{v}' as a scalar of type {en_arrow(t)}") from None
        if not isinstance(v, (int, float, Decimal)): _no_pasa(v, t)
        return Flotante(float(v)) if isinstance(t, FloatType) else float(v)
    if isinstance(t, BooleanType):
        if isinstance(v, str):
            if v.lower() not in ("true", "false", "1", "0"): raise ArrowInvalid(f"Failed to parse value: {v}")
            return v.lower() in ("true", "1")
        if not isinstance(v, (int, float)): _no_pasa(v, t)
        return bool(v)
    if isinstance(t, DateType):
        if isinstance(v, dt.datetime): return v.date()
        if isinstance(v, dt.date): return v
        if isinstance(v, bool): raise ArrowTypeError("Expected integer, got bool")
        if not isinstance(v, (int, float, Decimal)): raise ArrowTypeError(f"object of type {type(v)} cannot be converted to int")
        return dt.date(1970, 1, 1) + dt.timedelta(int(v))
    if isinstance(t, (TimestampType, TimestampNTZType)):
        assert isinstance(v, dt.datetime)
        return _fechas.entrar(v) if isinstance(t, TimestampType) else v
    if isinstance(t, DecimalType):
        assert isinstance(v, Decimal)
        return _decimal(v, t)
    if isinstance(t, ArrayType):
        if isinstance(v, str): raise ArrowNotImplementedError("Unsupported cast from string to list using function cast_list")
        if not isinstance(v, (list, tuple, bytes)) and type(v).__name__ != "ndarray":
            raise ArrowTypeError(f"Could not convert {v!r} with type {_largo(type(v))}: was not a sequence or recognized null for conversion to list type")
        return X.Lista(con_arrow(_suelto(x), t.elementType) for x in v)
    if isinstance(t, MapType):
        assert isinstance(v, dict)
        return X.Mapa((con_arrow(k, t.keyType), con_arrow(x, t.valueType)) for k, x in v.items())
    if isinstance(t, StructType):
        assert isinstance(v, (tuple, dict)), f"{type(v)} {v}"
        vs = [v.get(n) for n in t.names] if isinstance(v, dict) else list(v)
        if len(vs) != len(t): raise PySparkValueError("AXIS_LENGTH_MISMATCH", f"Length mismatch: Expected axis has {len(t)} elements, new values have {len(vs)} elements.")
        return _fila(t, [con_arrow(x, f.dataType) for x, f in zip(vs, t)])
    if isinstance(t, BinaryType):
        assert isinstance(v, (bytes, bytearray))
        return bytes(v)
    raise NoSimulado(f"Una función que devuelve {t.simple}")


def _suelto(x): return x.item() if hasattr(x, "item") and not isinstance(x, (list, tuple, dict)) else x          # de numpy a Python
def _largo(t): return t.__name__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__name__}"


def _fila(t, vs):
    from pyspark.sql._nucleo import Row
    return Row._de(t.names, vs)


def _decimal(v, t):
    r = a_escala(v, t.scale)
    return r if cabe(r, t) else None


def sin_arrow(v, t):
    """Lo mismo sin Arrow: lo que no sea exactamente del tipo anunciado acaba en nulo, sin avisar."""
    if v is None: return None
    if isinstance(t, StringType):
        if isinstance(v, bool): return str(v).lower()
        if isinstance(v, float): return X.txt_double(v)
        if isinstance(v, (str, int, Decimal)): return str(v)
        if isinstance(v, (list, dict)): return _java(v)
        raise NoSimulado(f"Sin Arrow, devolver un valor de tipo {type(v).__name__} donde se anuncia un texto")
    if isinstance(t, ENTEROS): return X.vuelta(v, t) if type(v) is int else None
    if isinstance(t, (DoubleType, FloatType)): return None if not isinstance(v, float) else Flotante(v) if isinstance(t, FloatType) else float(v)
    if isinstance(t, BooleanType): return v if isinstance(v, bool) else None
    if isinstance(t, DateType): return dt.date.fromordinal(v.toordinal())
    if isinstance(t, (TimestampType, TimestampNTZType)): v.tzinfo; return _fechas.entrar(v) if isinstance(t, TimestampType) else v
    if isinstance(t, DecimalType): return _decimal(v, t) if isinstance(v, Decimal) else None
    if isinstance(t, ArrayType): return X.Lista(sin_arrow(x, t.elementType) for x in v) if isinstance(v, (list, tuple, bytes)) else None
    if isinstance(t, MapType): return X.Mapa((sin_arrow(k, t.keyType), sin_arrow(x, t.valueType)) for k, x in v.items()) if isinstance(v, dict) else None
    if isinstance(t, StructType):
        if not isinstance(v, (tuple, list, dict)): raise PySparkValueError("UNEXPECTED_TUPLE_WITH_STRUCT", f"Unexpected tuple {v} with StructType.")
        vs = [v.get(n) for n in t.names] if isinstance(v, dict) else list(v)
        if len(vs) != len(t):
            raise _DeSpark(IllegalArgumentException("STRUCT_ARRAY_LENGTH_MISMATCH", f"Input row doesn't have expected number of values required by the schema. {len(t)} fields are required while {len(vs)} values are provided.", "2201E"))
        return _fila(t, [sin_arrow(x, f.dataType) for x, f in zip(vs, t)])
    if isinstance(t, BinaryType): return bytes(v) if isinstance(v, (bytes, bytearray)) else v.encode() if isinstance(v, str) else None
    raise NoSimulado(f"Una función que devuelve {t.simple}")


class _DeSpark(Exception):
    """Un fallo que no es de Python: salta despues, al guardar lo que ha devuelto."""
    def __init__(self, e): self.e = e


def _java(v):
    """Una lista o un diccionario, como los escribe Java."""
    if isinstance(v, list): return "[" + ", ".join(map(_java, v)) + "]"
    if isinstance(v, dict): return "{" + ", ".join(f"{_java(k)}={_java(x)}" for k, x in _fechas.como_java(v).items()) + "}"
    return "null" if v is None else str(v).lower() if isinstance(v, bool) else X.txt_double(v) if isinstance(v, float) else str(v)


def fuera(v):
    """Un valor de una fila, como le llega a la funcion."""
    return _fechas.salir(v) if not isinstance(v, (str, int, float)) else float(v) if type(v) is Flotante else v


# ---------------------------------------------------------------- Ejecutar
def en_tarea(f):
    """f() dentro de una tarea: con sus acumuladores, sin que se vea lo que imprime y con sus errores contados por Python."""
    sc, antes = X._sesion().sparkContext, X._sesion().sparkContext._n_tareas
    Dentro.si += 1
    def g():
        try: return f()
        except _DeSpark as e: return e
    try:
        r = R._tarea(sc, R._etapa(0, "udf", 1), X.Parte.k or 0, g)
        if isinstance(r, _DeSpark): raise r.e
        return r
    except R.PySparkException as e:
        if isinstance(e, PythonException): e._clase = "PYTHON_EXCEPTION"
        raise
    finally: Dentro.si -= 1; sc._n_tareas = antes


class Dentro: si = 0          # ¿se esta ejecutando codigo del alumno en una tarea? Alli no hay sesion ni columnas


def tipo_escrito(t):
    """"a int, b string", "int" o "array<int>"."""
    try: return esquema_ddl(t)
    except ParseException:
        if "<" not in t and "(" not in t: raise
        return desde_ddl(t)


def nombre_de(f): return getattr(f, "__name__", type(f).__name__)


class UserDefinedFunction:
    def __init__(self, func, returnType=None, name=None, evalType=CON_ARROW, deterministic=True):
        if not callable(func): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `func` should be callable, got {type(func).__name__}.")
        if not isinstance(returnType, (DataType, str)): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `returnType` should be DataType or str, got {type(returnType).__name__}.")
        self.func, self.evalType, self.deterministic, self._nombre, self._maleta = func, evalType, deterministic, name or nombre_de(func), None
        if isinstance(returnType, str) and X._sesion() is None: raise PySparkRuntimeError("SESSION_OR_CONTEXT_NOT_EXISTS", "SparkContext or SparkSession should be created first.")          # el texto del tipo lo lee Java
        self.returnType = tipo_escrito(returnType) if isinstance(returnType, str) else returnType

    def copia(self):
        """La funcion viaja una vez: lo que valgan entonces las variables que usa es lo que veran las tareas."""
        if self._maleta is None: self._maleta = Paquete(self.func, funciones=True)
        return self._maleta.abrir()

    def __call__(self, *args, **kw):
        from pyspark.sql._nucleo import Column
        from pyspark.sql.functions import _c
        self.copia()
        return Column((Propia if self.evalType != PANDAS_AGR else PropiaAgr)(self, [*map(_c, args), *map(_c, kw.values())], tuple(kw)))

    def asNondeterministic(self): return envuelta(UserDefinedFunction(self.func, self.returnType, self._nombre, self.evalType, False))


def envuelta(u):
    """Lo que recibe el alumno: una funcion que se llama igual que la suya."""
    f = u.func
    asigna = tuple(a for a in functools.WRAPPER_ASSIGNMENTS if hasattr(f, a))
    @functools.wraps(f, assigned=asigna, updated=())
    def llama(*args, **kw): return u(*args, **kw)
    llama.func, llama.returnType, llama.evalType, llama.deterministic, llama._udf = f, u.returnType, u.evalType, u.deterministic, u
    llama.asNondeterministic = u.asNondeterministic
    return llama


def crear(f, returnType, evalType): return envuelta(UserDefinedFunction(f, returnType, None, evalType))


def tipo_de_udf(useArrow): return CON_ARROW if (useArrow if useArrow is not None else _conf("execution.pythonUDF.arrow.enabled", "true") == "true") else SIN_ARROW


# ---------------------------------------------------------------- La llamada, dentro de una expresion
def _como(h): return f"struct({', '.join(n for x in h.hijos for n in (x.titulo(), x.nombre()))})" if type(h).__name__ == "Estructura" else h.nombre()


class Propia(X.Expr):
    """Una llamada a la funcion. `caja` guarda lo ya calculado para cada fila de la particion en marcha."""
    def __init__(self, u, hijos, claves=()): self.u, self.hijos, self.claves, self.caja, self._id = u, tuple(hijos), claves, {}, X.Id()

    def nombre(self):
        k = len(self.hijos) - len(self.claves)
        return f"{self.u._nombre}({', '.join([*map(_como, self.hijos[:k]), *(f'{n} => {_como(h)}' for n, h in zip(self.claves, self.hijos[k:]))])})"
    def tipo(self, esq): return self.u.returnType
    def azarosa(self): return not self.u.deterministic or super().azarosa()

    def ligar(self, esq):
        c = super().ligar(esq)
        c.caja = {}
        return c

    def clave(self): return id(self.u), self.nombre(), tuple((c.i, tuple(c.camino)) for c in self.cols())

    def ev(self, f):
        g = self.caja.get(id(f))
        return g[1] if g and g[0] is f and len(f) else self.lote([f])[0]

    def lote(self, filas, entero=False):
        """Lo que da la funcion para cada una de estas filas."""
        args = [[h.ev(f) for f in filas] for h in self.hijos]
        if self.u.evalType in (PANDAS, PANDAS_ITER):
            from pyspark.sql import _pandas
            return _pandas.por_lotes(self.u, args, [h.t if hasattr(h, "t") else h.tipo(None) for h in self.hijos], self.claves, len(filas), entero)
        n, lleva, t = len(self.hijos) - len(self.claves), con_arrow if self.u.evalType == CON_ARROW else sin_arrow, self.u.returnType

        def tarea():
            g = self.u.copia()
            sal = [g(*map(fuera, a[:n]), **dict(zip(self.claves, map(fuera, a[n:])))) for a in (zip(*args) if args else [()] * len(filas))]
            return [lleva(v, t) for v in sal]
        return en_tarea(tarea)


class PropiaAgr(X.Agr):
    """Una pandas UDF que resume cada grupo en un solo valor."""
    con_nulos, distinto, partes, filtro, orden, rotulo, reps, vacio = True, False, False, False, (), None, None, False
    def __init__(self, u, hijos, claves=()): self.u, self.hijos, self.claves, self.nom, self._id = u, tuple(hijos), claves, u._nombre, X.Id()
    nombre = Propia.nombre
    def rep(self): return self.nombre()
    def ligar(self, esq): return X.Expr.ligar(self, esq)

    def tipo(self, esq):
        for h in self.hijos: h.tipo(esq)
        return self.u.returnType

    def ev_grupo(self, filas):
        from pyspark.sql import _pandas
        prepara(self.hijos, filas)
        return _pandas.resumen(self.u, [[h.ev(f) for f in filas] for h in self.hijos], [h.t for h in self.hijos], self.claves)


def de(es):
    """Las llamadas que hay en estas expresiones, las de dentro primero, sin repetir."""
    return [x for e in es for x in reversed(e.arbol()) if isinstance(x, Propia)]


def hay(es): return any(isinstance(x, (Propia, PropiaAgr)) for e in es for x in e.arbol())


def prepara(es, filas, entero=False):
    """Calcula las funciones propias de estas expresiones para todas las filas de una particion. La misma llamada, una sola vez."""
    if not filas: return
    hechas = {}
    for u in de(es):
        k = u.clave()
        if k not in hechas or not u.u.deterministic: hechas[k] = {id(f): (f, v) for f, v in zip(filas, u.lote(filas, entero))}
        u.caja = hechas[k]


def por_partes(es, filas):
    """Lo mismo con filas de varias particiones ya reunidas: `filas.parte` dice de cual viene cada una."""
    us = de(es)
    if not us or not filas: return
    trozos = {}
    for f, k in zip(filas, getattr(filas, "parte", None) or [0] * len(filas)): trozos.setdefault(k, []).append(f)
    cajas = [{} for _ in us]
    for k in sorted(trozos):
        X.Parte.k = k
        prepara(es, trozos[k])
        for c, u in zip(cajas, us): c.update(u.caja)
    for c, u in zip(cajas, us): u.caja = c


def _de_ellas(conds, lig):
    """Las condiciones de encima que miran una columna calculada con una funcion propia, dichas con lo de debajo."""
    from pyspark.sql import _disco as D
    def suelta(l): return suelta(l.hijos[0]) if isinstance(l, X.Alias) else l
    sal = []
    for e in conds:
        if not D._simple(e): continue
        usa = [suelta(lig[c.i]) if c.i < len(lig) else None for c in e.cols()]
        if usa and None not in usa and hay(usa) and not any(u.azarosa() or u.ventanas() for u in usa): sal.append(e.cambiar(lambda c: suelta(lig[c.i])))
    return sal


def proyecta(lig, filas, conds, pedidas, entero):
    """Antes de un select: lo que se filtre despues por otras columnas ya no pasa por la funcion, y lo que se filtre por ella pasa dos veces."""
    from pyspark.sql import _disco as D
    hacen = [l for l, si in zip(lig, pedidas) if si]
    if not any(l.azarosa() for l in hacen):          # con asNondeterministic, Spark no adelanta nada
        for c in D.por_debajo(conds, lig): filas = [f for f in filas if c.ev(f)]
    suyas = _de_ellas(conds, lig)
    if suyas:
        prepara(suyas, filas, entero)
        filas = [f for f in filas if all(c.ev(f) for c in suyas)]
        entero = False
    prepara(hacen, filas, entero)
    return filas


def filtra(lig, filas, entero):
    """Un filtro: primero, las condiciones normales; la funcion solo ve las filas que quedan."""
    from pyspark.sql import _disco as D
    ps = D.partes_y(lig)
    suyas = [c for c in ps if hay([c])]
    if any(c.azarosa() for c in suyas): suyas = ps          # con asNondeterministic, todo a la vez
    else:
        for c in [c for c in ps if not hay([c])]: filas = [f for f in filas if c.ev(f)]; entero = False
    prepara(suyas, filas, entero)
    return [f for f in filas if all(c.ev(f) for c in suyas)]


def de_columnas(df):
    """¿Lee la funcion directamente de un Parquet? Entonces sus lotes son los del fichero, y no los del ajuste."""
    from pyspark.sql import _arbol as T
    if df._cacheado: return False
    try: p = T.logico(df)
    except T.Raro: return False
    while p.op in ("alias", "vista"): p = p.h[0]
    return p.op == "rel" and p.fmt in ("parquet", "orc")


# ---------------------------------------------------------------- spark.udf
class Registro:
    def __init__(self, sesion): self._s = sesion

    def register(self, name, f, returnType=None):
        u = getattr(f, "_udf", f if isinstance(f, UserDefinedFunction) else None)
        if u is not None:
            if returnType is not None:
                raise PySparkTypeError("CANNOT_SPECIFY_RETURN_TYPE_FOR_UDF", f"returnType can not be specified when `f` is a user-defined function, but got {returnType}.")
            n = r = UserDefinedFunction(u.func, u.returnType, name, u.evalType, u.deterministic)
        else:
            n = UserDefinedFunction(f, StringType() if returnType is None else returnType, name, SIN_ARROW)
            r = envuelta(n)
        n.copia()
        self._s._propias[name.lower()] = n
        return r

    def registerJavaFunction(self, *a, **k): raise NoSimulado("spark.udf.registerJavaFunction()")
    registerJavaUDAF = registerJavaFunction


def registrada(n, args):
    """La llamada desde SQL a una funcion registrada, o None si no hay ninguna con ese nombre."""
    s = X._sesion()
    u = s and s._propias.get(n)
    if not u: return None
    sueltos, con = [a for a in args if not isinstance(a, ConNombre)], [a for a in args if isinstance(a, ConNombre)]
    return u(*map(X._columna, sueltos), **{a.n: X._columna(a.hijos[0]) for a in con})._e


class ConNombre(X.Alias):
    """f(x, tasa => 4): un argumento por su nombre."""



def _sin_filas(d):
    """¿Sabe Spark antes de empezar que la tabla esta vacia? Entonces ni llama a la funcion."""
    from pyspark.sql import _arbol as T
    try: p = T.logico(d)
    except T.Raro: return False
    return p.op == "rango" and not len(range(p.a, p.b, p.paso)) or p.op == "vacia"
