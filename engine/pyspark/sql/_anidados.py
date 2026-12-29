"""Datos dentro de datos: generadores (explode y su familia), funciones con lambdas, mapas, campos de una estructura, JSON y VARIANT."""
import base64
import datetime as dt
import functools
import inspect
import itertools
import re
from decimal import Decimal, InvalidOperation

from pyspark.errors import (AnalysisException, ArithmeticException, DateTimeException, IllegalArgumentException, NoSimulado, NumberFormatException, ParseException, PySparkTypeError,
                            PySparkValueError, SparkRuntimeException)
from pyspark.sql import _expr as X, _fechas, _json as J
from pyspark.sql._json import VariantVal
from pyspark.sql.types import (ENTEROS, ArrayType, BooleanType, DateType, DecimalType, DoubleType, FloatType, Flotante, IntegerType, LongType, MapType, NullType, StringType, StructField,
                               StructType, TimestampNTZType, TimestampType, VariantType, a_escala, cabe, desde_ddl, desde_json, esquema_ddl)

INT, STR, BOOL = IntegerType(), StringType(), BooleanType()
AYUDA = " Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix."


def cuantos(nom, piden, hay): raise AnalysisException("WRONG_NUM_ARGS.WITHOUT_SUGGESTION", f"The `{nom}` requires {piden} parameters but the actual number is {hay}.{AYUDA}", "42605")
def mal_tipo(e, clase, texto): raise AnalysisException(f"DATATYPE_MISMATCH.{clase}", f'Cannot resolve "{e.nombre()}" due to data type mismatch: {texto}', "42K09")


# ---------------------------------------------------------------- Generadores: de una fila, varias
class Generador(X.Expr):
    """explode, posexplode, inline... `columnas` son las que salen: nombre, tipo y si admiten nulos."""
    columnas = ()
    def __init__(self, nom, hijos): self.nom, self.hijos = nom, tuple(hijos)
    def nombre(self): return f"{self.nom}({', '.join(h.nombre() for h in self.hijos)})"
    def rep(self): return f"{self.nom}({', '.join(h.rep() for h in self.hijos)})"
    @property
    def fuera(self): return self.nom.endswith("_outer")          # conserva las filas sin elementos

    def tipo(self, esq):
        self.columnas = self.salida([h.tipo(esq) for h in self.hijos])
        if self.fuera: self.columnas = [(n, t, True) for n, t, _ in self.columnas]
        return self.columnas[0][1]

    def salida(self, ts):
        t, que = ts[0], self.nom.removesuffix("_outer")
        if que == "inline":
            if not isinstance(t, ArrayType) or not isinstance(t.elementType, StructType): X._pide(self, 0, '"ARRAY<STRUCT>"', self.hijos[0], t)
            return [(f.name, f.dataType, f.nullable or t.containsNull) for f in t.elementType]
        if isinstance(t, ArrayType): c = [("col", t.elementType, t.containsNull)]
        elif isinstance(t, MapType): c = [("key", t.keyType, False), ("value", t.valueType, t.valueContainsNull)]
        else: X._pide(self, 0, '("ARRAY" or "MAP")', self.hijos[0], t)
        return [("pos", INT, False)] * (que == "posexplode") + c

    def ev(self, f): return self.filas(*[h.ev(f) for h in self.hijos])

    def filas(self, v):
        n = len(self.columnas)
        if not v: return [(None,) * n] if self.fuera else []
        if self.nom.startswith("inline"): return [(None,) * n if x is None else tuple(x) for x in v]
        r = list(v.items()) if isinstance(v, dict) else [(x,) for x in v]
        return [(i, *x) for i, x in enumerate(r)] if self.nom.startswith("pos") else r


class TuplaJson(Generador):
    """json_tuple(texto, campo, ...): varios campos de una vez."""
    def salida(self, ts): return [(f"c{i}", STR, True) for i in range(len(ts) - 1)]

    def filas(self, s, *ns):
        try: v = J.leer(s) if s else None
        except J.Malo: v = None
        return [tuple(J.buscar(v, [("k", n)]) if isinstance(v, J.Objeto) else None for n in ns)]


class Apila(Generador):
    """stack(2, a, b, c, d): los datos, repartidos en 2 filas."""
    def salida(self, ts):
        n = getattr(self.hijos[0], "v", None)
        if not isinstance(n, int) or n < 1: mal_tipo(self, "VALUE_OUT_OF_RANGE", f"The number of rows must be between (0, 2147483647] (current value = {n}).")
        self.ancho, self.n = -(-(len(ts) - 1) // n), n
        cs = [functools.reduce(X.comun, ts[1 + i::self.ancho]) for i in range(self.ancho)]
        self.ts = cs
        return [(f"col{i}", t, True) for i, t in enumerate(cs)]

    def filas(self, _, *v):
        v = [*v, *[None] * (self.ancho * self.n - len(v))]
        return [tuple(X.convertir(x, t) for x, t in zip(v[i:i + self.ancho], self.ts)) for i in range(0, len(v), self.ancho)]


class AbreVariante(Generador):
    """variant_explode, que solo se puede usar como tabla."""
    def salida(self, ts): return [("pos", INT, False), ("key", STR, True), ("value", VariantType(), False)]

    def filas(self, v):
        v = v.v if v is not None else None
        r = [(k, VariantVal(x)) for k, x in v.items()] if isinstance(v, dict) else [(None, VariantVal(x)) for x in v] if isinstance(v, list) else []
        return [(i, *x) for i, x in enumerate(r)] or ([(None,) * 3] if self.fuera else [])


def generador(e):
    """El generador que hay en un elemento del select, o None."""
    e = e.hijos[0] if isinstance(e, (X.Alias, X.AliasVarios)) else e
    return e if isinstance(e, Generador) else None


def nombres_de_salida(e, g):
    """Los nombres de las columnas que saca el generador `g`, ya ligado, segun el alias que lleve."""
    ns = e.ns if isinstance(e, X.AliasVarios) else [e.n] if isinstance(e, X.Alias) else [c[0] for c in g.columnas]
    if len(ns) != len(g.columnas):
        raise AnalysisException("UDTF_ALIAS_NUMBER_MISMATCH", "The number of aliases supplied in the AS clause does not match the number of columns output by the UDTF.\n"
                                f"Expected {len(g.columnas)} aliases, but got {','.join(ns)}.\nPlease ensure that the number of aliases provided matches the number of columns output by the UDTF.", "42802")
    return ns


def generador_suelto(e, donde=None):
    """Un generador solo vale como columna de un select, no dentro de una cuenta ni en un filtro."""
    if not any(isinstance(x, Generador) for x in e.arbol()): return
    if donde: raise AnalysisException("UNSUPPORTED_GENERATOR.OUTSIDE_SELECT", f"The generator is not supported: outside the SELECT clause, found: {donde}.", "42K0E")
    raise AnalysisException("UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS", f'The generator is not supported: nested in expressions "{e.nombre()}".', "42K0E")


def cruzar(partes, gens):
    """Las filas que salen de una: cada generador repite las de los anteriores. `partes` son los trozos de fila; en el sitio de un
    generador (gens) estan sus filas."""
    if not gens: return [tuple(x for p in partes for x in p)]
    return [tuple(x for p in c for x in p) for c in itertools.product(*[p if i in gens else [p] for i, p in enumerate(partes)])]


# ---------------------------------------------------------------- Funciones de orden superior: reciben una lambda
_cuenta = iter(range(10**9))
NUMS = '("INT" or "SMALLINT" or "TINYINT")'


def hacer_lambda(f, *caben):
    """La lambda del alumno, como expresion. `caben` son los numeros de parametros que admite la funcion."""
    from pyspark.sql._nucleo import Column
    if isinstance(f, X.Lambda): r, vs = Column(f.hijos[0]), f.vs          # escrita en SQL
    else:
        ps = list(inspect.signature(f).parameters)
        if not 1 <= len(ps) <= 3:
            raise PySparkValueError("WRONG_NUM_ARGS_FOR_HIGHER_ORDER_FUNCTION", f"Function `{f.__name__}` should take between 1 and 3 arguments, but the provided function takes {len(ps)}.")
        vs = [X.Variable(f"{n}_{next(_cuenta)}") for n in ("x", "y", "z")[:len(ps)]]
        r = f(*map(Column, vs))
    if not isinstance(r, Column):
        raise PySparkValueError("HIGHER_ORDER_FUNCTION_SHOULD_RETURN_COLUMN", f"Function `{f.__name__}` should return Column, got {type(r).__name__}.")
    if len(vs) not in caben:
        raise AnalysisException("INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH", f"Invalid lambda function call. A higher order function expects {len(vs)} arguments, but got {caben[0]}.", "42K0D")
    return X.Lambda(r._e, vs)


class Superior(X.Expr):
    """Datos y lambdas. Cada clase dice de que tipo son los parametros (`cajas`), que sale (`sale`) y como se calcula (`calcula`)."""
    pide = '"ARRAY"'
    def __init__(self, nom, datos, lams): self.nom, self.n, self.hijos = nom, len(datos), (*datos, *lams)
    def nombre(self): return f"{self.nom}({', '.join(h.nombre() for h in self.hijos)})"
    def rep(self): return f"{self.nom}({', '.join(h.rep() for h in self.hijos)})"

    def _preparar(self, esq):
        datos, lams = self.hijos[:self.n], self.hijos[self.n:]
        self.ts = [h.tipo(esq) for h in datos]
        clase = MapType if self.pide == '"MAP"' else ArrayType
        for k in self.compuestos():
            if not isinstance(self.ts[k], (clase, NullType)):
                for l in lams:
                    for v in l.vs: v.caja.update(t=NullType(), nulo=True, crudo=True)
                try: X._pide(self, k, self.pide, datos[k], self.ts[k])
                finally:
                    for l in lams:
                        for v in l.vs: v.caja.pop("crudo")
        for l, cs in zip(lams, self.cajas(*self.ts)):
            for v, (t, n) in zip(l.vs, cs): v.caja.update(t=t, nulo=n)

    def compuestos(self): return range(self.n)

    def ligar(self, esq):
        self._preparar(esq)
        return super().ligar(esq)

    def tipo(self, esq):
        self._preparar(esq)
        return self.sale(esq, *self.ts)

    def nulo(self, esq): return any(h.nulo(esq) for h in self.hijos[:self.n])

    def ev(self, f):
        d = [h.ev(f) for h in self.hijos[:self.n]]
        if any(d[k] is None for k in self.compuestos()): return None
        return self.calcula(*d, *[functools.partial(l.con, f) for l in self.hijos[self.n:]])

    def lam(self, esq, k=0): return self.hijos[self.n + k].tipo(esq), self.hijos[self.n + k].nulo(esq)


class Acumula(Superior):
    """aggregate y reduce: recorre la lista llevando la cuenta en un acumulador."""
    sin_fin = False          # no se ha dado la segunda lambda
    def rep(self): return f"{self.nom}({', '.join(h.rep() for h in (self.hijos[:-1] if self.sin_fin else self.hijos))})"
    def compuestos(self): return [0]
    def cajas(self, t, cero): return [[(cero, True), (t.elementType, t.containsNull)], [(cero, True)]]

    def sale(self, esq, t, cero):
        m = self.lam(esq)[0]
        if not X.misma_forma(m, cero) and not isinstance(m, NullType): X._pide(self, 2, f'"{cero.sql}"', self.hijos[2], m)
        return self.lam(esq, 1)[0]

    def nulo(self, esq): self._preparar(esq); return self.hijos[0].nulo(esq) or self.lam(esq, 1)[1]

    def calcula(self, l, cero, junta, fin):
        for x in l: cero = junta(cero, x)
        return fin(cero)


class Empareja(Superior):
    """zip_with: dos listas, elemento a elemento. La corta se completa con nulos."""
    def cajas(self, a, b): return [[(a.elementType, True), (b.elementType, True)]]
    def sale(self, esq, a, b): return ArrayType(*self.lam(esq))
    def calcula(self, a, b, f): return [f(x, y) for x, y in itertools.zip_longest(a, b)]


class Ordena(Superior):
    """array_sort con una lambda que compara dos elementos."""
    def cajas(self, t): return [[(t.elementType, t.containsNull)] * 2]

    def sale(self, esq, t):
        m = self.lam(esq)[0]
        if not isinstance(m, (IntegerType, NullType)): mal_tipo(self, "UNEXPECTED_RETURN_TYPE", f'The `lambdafunction` requires return "INT" type, but the actual is "{m.sql}" type.')
        return t

    def calcula(self, l, f):
        def compara(a, b):
            r = f(a, b)
            if r is None:
                raise SparkRuntimeException("COMPARATOR_RETURNS_NULL", f"The comparator has returned a NULL for a comparison between {X.texto(a)} and {X.texto(b)}.\nIt should return a positive integer for "
                                            '"greater than", 0 for "equal" and a negative integer for "less than".', "22004")
            return r
        return sorted(l, key=functools.cmp_to_key(compara))


class DeMapa(Superior):
    """map_filter, transform_keys y transform_values."""
    pide = '"MAP"'
    def cajas(self, t): return [[(t.keyType, False), (t.valueType, t.valueContainsNull)]]

    def sale(self, esq, t):
        m, n = self.lam(esq)
        if self.nom == "transform_values": return MapType(t.keyType, m, n)
        if self.nom == "transform_keys": return MapType(m, t.valueType, t.valueContainsNull)
        if not isinstance(m, (BooleanType, NullType)): X._pide(self, 1, '"BOOLEAN"', self.hijos[1], m)
        return t

    def calcula(self, m, f):
        if self.nom == "map_filter": return {k: v for k, v in m.items() if f(k, v)}
        if self.nom == "transform_values": return {k: f(k, v) for k, v in m.items()}
        return hacer_mapa((f(k, v), v) for k, v in m.items())


class DosMapas(Superior):
    """map_zip_with: clave a clave. La que falta en uno de los dos llega como nulo."""
    pide = '"MAP"'
    def cajas(self, a, b): return [[(a.keyType, False), (a.valueType, True), (b.valueType, True)]]
    def sale(self, esq, a, b): return MapType(a.keyType, *self.lam(esq))
    def calcula(self, a, b, f): return {k: f(k, a.get(k), b.get(k)) for k in dict.fromkeys([*a, *b])}


# ---------------------------------------------------------------- Mapas
def hacer_mapa(pares):
    """Un mapa a partir de sus parejas. Ni claves nulas ni repetidas, salvo que se pida quedarse con la ultima."""
    ses, sal = X._sesion(), {}
    ultima = ses is not None and str(ses.conf.get("spark.sql.mapKeyDedupPolicy", "")).upper() == "LAST_WIN"
    for k, v in pares:
        if k is None: raise SparkRuntimeException("NULL_MAP_KEY", "Cannot use null as map key.", "2200E")
        k = X.igualar(k)
        if k in sal and not ultima:
            raise SparkRuntimeException("DUPLICATED_MAP_KEY", f"Duplicate map key {X.texto(k)} was found, please check the input data.\nIf you want to remove the duplicated keys, you can set "
                                        '"spark.sql.mapKeyDedupPolicy" to "LAST_WIN" so that the key inserted at last takes precedence.', "23505")
        sal[k] = v
    return sal


class CreaMapa(X.Fun):
    """create_map(clave, valor, clave, valor...)"""
    def __init__(self, hijos): super().__init__("map", hijos, None, None, False, nulo=False)

    def tipo(self, esq):
        if len(self.hijos) % 2: cuantos("map", "2n (n > 0)", len(self.hijos))
        ts, cs = [h.tipo(esq) for h in self.hijos], []
        for que, l in (("KEY", ts[::2]), ("VALUE", ts[1::2])):
            c = functools.reduce(lambda a, b: a and (None if BooleanType() in (a, b) and (X.es_num(a) or X.es_num(b)) else X.comun(a, b)), l) if l else NullType()
            if c is None:
                mal_tipo(self, f"CREATE_MAP_{que}_DIFF_TYPES", f"The given {que.lower()}s of function `map` should all be the same type, but they are [" + ", ".join(f'"{t.sql}"' for t in dict.fromkeys(l)) + "].")
            cs.append(c)
        self.k, self.v = cs
        return MapType(*cs, any(h.nulo(esq) for h in self.hijos[1::2]))

    def ev(self, f):
        v = [h.ev(f) for h in self.hijos]
        return hacer_mapa((X.convertir(k, self.k), X.convertir(x, self.v)) for k, x in zip(v[::2], v[1::2]))


# ---------------------------------------------------------------- Cambiar los campos de una estructura
class Actualiza(X.Expr):
    """withField y dropFields. `ops` dice que se hace con cada campo; los valores nuevos son hijos."""
    def __init__(self, base, ops, valores):
        if isinstance(base, Actualiza): ops, valores, base = [*base.ops, *ops], [*base.hijos[1:], *valores], base.hijos[0]
        self.ops, self.hijos = ops, (base, *valores)

    @staticmethod
    def pon(base, ruta, valor):
        n, *resto = ruta
        return Actualiza(base, [("pon", n)], [Actualiza.pon(X.Dentro(base, n), resto, valor) if resto else valor])

    @staticmethod
    def quita(base, ruta):
        n, *resto = ruta
        return Actualiza(base, [("pon", n)], [Actualiza.quita(X.Dentro(base, n), resto)]) if resto else Actualiza(base, [("quita", n)], [])

    def _con(self, dato, pon, quita):
        it = iter(self.hijos[1:])
        return [pon(n, dato(next(it))) if q == "pon" else quita(n) for q, n in self.ops]

    def nombre(self): return f"update_fields({', '.join([self.hijos[0].nombre(), *self._con(lambda h: h.nombre(), lambda n, v: f'WithField({v})', lambda n: 'dropfield()')])})"

    def rep(self):
        s, it = self.hijos[0].rep(), iter(self.hijos[1:])
        for q, n in self.ops: s = f"update_field({s}, {n}, {next(it).rep()})" if q == "pon" else f"drop_field({s}, {n})"
        return s

    def nulo(self, esq): return self.hijos[0].nulo(esq)

    def tipo(self, esq):
        t, *ts = (h.tipo(esq) for h in self.hijos)
        if not isinstance(t, StructType): X._pide(self, 0, '"STRUCT"', self.hijos[0], t)
        campos, k = [(f, ("viejo", i)) for i, f in enumerate(t)], 0
        for q, n in self.ops:
            i = [j for j, (f, _) in enumerate(campos) if f.name.lower() == n.lower()]
            if q == "quita": campos = [c for j, c in enumerate(campos) if j not in i]; continue
            nuevo = StructField(n, ts[k], self.hijos[k + 1].nulo(esq)), ("nuevo", k)
            k += 1
            if i: campos[i[0]] = nuevo
            else: campos.append(nuevo)
        if not campos: mal_tipo(self, "CANNOT_DROP_ALL_FIELDS", "Cannot drop all fields in struct.")
        self.plan = [p for _, p in campos]
        return StructType([f for f, _ in campos])

    def ev(self, f):
        v = self.hijos[0].ev(f)
        if v is None: return None
        from pyspark.sql._nucleo import Row
        nuevos = [h.ev(f) for h in self.hijos[1:]]
        return Row._de(self.t.names, [v[i] if q == "viejo" else nuevos[i] for q, i in self.plan])


# ---------------------------------------------------------------- JSON
def opciones(o):
    """Las opciones, escritas como diccionario o, en SQL, como map('mode', 'FAILFAST')."""
    e = getattr(o, "_e", None)
    if isinstance(e, CreaMapa): o = {k.v: v.v for k, v in zip(e.hijos[::2], e.hijos[1::2])}
    elif e is not None: raise AnalysisException("INVALID_OPTIONS.NON_MAP_FUNCTION", "Invalid options: Must use the `map()` function for options.", "42K06")
    return {k.lower(): str(v).lower() if isinstance(v, bool) else str(v) for k, v in (o or {}).items()}


class Falla(Exception): ...


class LeeJson(X.Fun):
    """from_json: el texto, leido segun un esquema. Lo que no encaja queda en nulo."""
    def __init__(self, h, esquema, ops, rep):
        super().__init__("from_json", [h], None, None, reps=f"from_json({h.rep()}, {rep})")
        self.e, self.o = esquema, ops
        self.modo, self.corrupto = ops.get("mode", "PERMISSIVE").upper(), ops.get("columnnameofcorruptrecord", "_corrupt_record")

    def nulo(self, esq): return True

    def tipo(self, esq):
        t = self.hijos[0].tipo(esq)
        if not isinstance(t, (StringType, NullType)): X._pide(self, 0, '"STRING"', self.hijos[0], t)
        if not isinstance(self.e, (StructType, ArrayType, MapType, VariantType)): mal_tipo(self, "INVALID_JSON_SCHEMA", f'Input schema "{self.e.sql}" must be a struct, an array, a map or a variant.')
        return self.e

    def ev(self, f):
        s, t = self.hijos[0].ev(f), self.e
        if self.modo not in ("PERMISSIVE", "FAILFAST"):
            raise AnalysisException("PARSE_MODE_UNSUPPORTED", f"The function `from_json` doesn't support the {self.modo} mode. Acceptable modes are PERMISSIVE and FAILFAST.", "42K03")
        if s is None or not s.strip(): return None
        self.mal, r = False, None
        try:
            v = J.leer(s, self.o.get("allowsinglequotes", "true") == "true")
            if isinstance(t, ArrayType) and isinstance(t.elementType, StructType) and isinstance(v, J.Objeto): v = [v]
            if v is None and isinstance(t, StructType): raise Falla
            r = self.dato(v, t)
        except (J.Malo, Falla): self.mal = True
        if self.mal and self.modo == "FAILFAST":
            raise SparkRuntimeException("MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION", f"Malformed records are detected in record parsing: {s}.\nParse Mode: FAILFAST. To process malformed "
                                        "records as null result, try setting the option 'mode' as 'PERMISSIVE'.", "22023")
        if isinstance(t, StructType):
            from pyspark.sql._nucleo import Row
            r = r if r is not None else Row._de(t.names, [None] * len(t))
            if self.corrupto in t.names: r = Row._de(t.names, [(s if self.mal else None) if n == self.corrupto else x for n, x in zip(t.names, r)])
        return r

    def dato(self, v, t):
        if v is None: return None
        if isinstance(t, VariantType): return VariantVal(J.a_variante(v))
        num, txt = isinstance(v, J.Num), type(v) is str
        if isinstance(t, StringType): return v if txt else J.escribir(v)
        if isinstance(t, StructType):
            if not isinstance(v, J.Objeto): raise Falla
            from pyspark.sql._nucleo import Row
            r = [None] * len(t)
            for k, x in v:
                if k not in t.names: continue
                i = t.names.index(k)
                try: r[i] = self.dato(x, t[i].dataType)
                except Falla: self.mal, r[i] = True, None
            return Row._de(t.names, r)
        if isinstance(t, MapType):
            if not isinstance(v, J.Objeto): raise Falla
            return {k: self.dato(x, t.valueType) for k, x in v}
        if isinstance(t, ArrayType):
            if not isinstance(v, list) or isinstance(v, J.Objeto): raise Falla
            return [self.dato(x, t.elementType) for x in v]
        if isinstance(t, BooleanType) and isinstance(v, bool): return v
        if isinstance(t, ENTEROS) and num and re.fullmatch(r"-?\d+", v) and X.en_rango(int(v), t): return int(v)
        if isinstance(t, (DoubleType, FloatType)) and (num or txt and v in ("NaN", "Infinity", "-Infinity", "INF", "-INF", "+INF")):
            return (Flotante if isinstance(t, FloatType) else float)(float(v))
        if isinstance(t, DecimalType) and (num or txt):
            try: d = a_escala(Decimal(v.replace(",", "") if v == v.strip() else "x"), t.scale)
            except InvalidOperation: raise Falla from None
            if cabe(d, t): return d
        if txt and X.es_fecha(t):
            p = self.o.get("dateformat" if isinstance(t, DateType) else "timestampformat")
            ntz = isinstance(t, TimestampNTZType)
            try:
                if p: r = _fechas.leer(v, p, "", ntz or isinstance(t, DateType)); return r.date() if isinstance(t, DateType) else r
                return _fechas.leer_fecha(v) if isinstance(t, DateType) else _fechas.leer_instante(v, ntz)
            except (ValueError, DateTimeException): pass
        raise Falla


def a_json(v, ops):
    """to_json. Los campos nulos de una estructura no se escriben; los nulos de una lista o de un mapa, si."""
    if v is None: return "null"
    if isinstance(v, VariantVal): return J.texto_variante(v.v)
    if isinstance(v, str): return J.cita(v)
    if isinstance(v, tuple):
        todos = ops.get("ignorenullfields", "true") == "false"
        return "{" + ",".join(f"{J.cita(n)}:{a_json(x, ops)}" for n, x in zip(v.__fields__, v) if x is not None or todos) + "}"
    if isinstance(v, dict): return "{" + ",".join(f"{J.cita(X.texto(k))}:{a_json(x, ops)}" for k, x in v.items()) + "}"
    if isinstance(v, list): return "[" + ",".join(a_json(x, ops) for x in v) + "]"
    if isinstance(v, bytes): return J.cita(base64.b64encode(v).decode())
    if isinstance(v, dt.datetime):
        if "timestampformat" in ops: return J.cita(_fechas.dar_formato(v, ops["timestampformat"]))
        return J.cita(_fechas.dar_formato(v, "yyyy-MM-dd'T'HH:mm:ss.SSS" + ("XXX" if v.tzinfo else "")))
    if isinstance(v, dt.date): return J.cita(_fechas.dar_formato(v, ops["dateformat"]) if "dateformat" in ops else v.isoformat())
    s = X.texto(v)
    return J.cita(s) if s in ("NaN", "Infinity", "-Infinity") else s


def esquema_de(v):
    """El tipo con el que Spark leeria un JSON que no conoce."""
    if v is None: return NullType()
    if isinstance(v, bool): return BOOL
    if isinstance(v, J.Num):
        if not re.fullmatch(r"-?\d+", v): return DoubleType()
        n = len(v.lstrip("-"))
        return LongType() if X.en_rango(int(v), LongType()) else DecimalType(n, 0) if n <= 38 else DoubleType()
    if isinstance(v, str): return STR
    if isinstance(v, J.Objeto): return StructType([StructField(k, esquema_de(x)) for k, x in sorted(dict(v).items())])
    return ArrayType(functools.reduce(_juntar, map(esquema_de, v), NullType()))


def _juntar(a, b):
    if isinstance(a, NullType) or a == b: return b
    if isinstance(b, NullType): return a
    if isinstance(a, StructType) and isinstance(b, StructType):
        m = {f.name: f.dataType for f in a}
        for f in b: m[f.name] = _juntar(m[f.name], f.dataType) if f.name in m else f.dataType
        return StructType([StructField(k, m[k]) for k in sorted(m)])
    if isinstance(a, ArrayType) and isinstance(b, ArrayType): return ArrayType(_juntar(a.elementType, b.elementType))
    return X.comun(a, b) if X.es_num(a) and X.es_num(b) else STR


def sin_vacios(t):
    """Lo que no se sabe que es, texto."""
    if isinstance(t, NullType): return STR
    if isinstance(t, ArrayType): return ArrayType(sin_vacios(t.elementType))
    return StructType([StructField(f.name, sin_vacios(f.dataType)) for f in t]) if isinstance(t, StructType) else t


def leer_esquema(s):
    """El esquema de from_json: un tipo, una lista de columnas o el JSON de schema.json()."""
    if s.lstrip().startswith("{"):
        import json
        return desde_json(json.loads(s))
    try: return desde_ddl(s)
    except ParseException: return esquema_ddl(s)


# ---------------------------------------------------------------- VARIANT
class DeVariante(X.Fun):
    """variant_get(v, ruta, tipo) y try_variant_get. Sin tipo, sale otro VARIANT."""
    def __init__(self, nom, v, ruta, t=None, reps=None):
        super().__init__(nom, [v, ruta], t or VariantType(), None, reps=reps)
        self.prueba = nom.startswith("try_")

    def nulo(self, esq): return True

    def tipo(self, esq):
        a = self.hijos[0].tipo(esq)
        if not isinstance(a, (VariantType, NullType)): X._pide(self, 0, '"VARIANT"', self.hijos[0], a)
        return super().tipo(esq)

    def ev(self, f):
        v, p = (h.ev(f) for h in self.hijos)
        if v is None or p is None: return None
        pasos = J.ruta(p)
        if pasos is None or any(q == "*" for q, _ in pasos):
            raise SparkRuntimeException("INVALID_VARIANT_GET_PATH", f"The path `{p}` is not a valid variant extraction path in ``{self.nom}``.\nA valid path should start with `$` and is followed by "
                                        "zero or more segments like `[123]`, `.name`, `['name']`, or `[\"name\"]`.", "22023")
        v = v.v
        for q, k in pasos:
            if q == "k" and isinstance(v, dict) and k in v or q == "i" and isinstance(v, list) and k < len(v): v = v[k]
            else: return None
        return sacar_variante(v, self._t, self.prueba)


def sacar_variante(v, t, prueba=False):
    """Un dato de un VARIANT llevado a un tipo normal. Si no se puede, error; o nulo, si se esta probando."""
    if isinstance(t, VariantType): return VariantVal(v)
    if v is None: return None

    def mal():
        if prueba: return None
        raise SparkRuntimeException("INVALID_VARIANT_CAST", f'The variant value `{J.texto_variante(v)}` cannot be cast into `"{t.sql}"`. Please use `try_variant_get` instead.', "22023")
    if isinstance(t, StringType): return v if isinstance(v, str) else J.texto_variante(v)
    if isinstance(t, ArrayType): return [sacar_variante(x, t.elementType, prueba) for x in v] if isinstance(v, list) else mal()
    if isinstance(t, MapType): return {k: sacar_variante(x, t.valueType, prueba) for k, x in v.items()} if isinstance(v, dict) else mal()
    if isinstance(t, StructType):
        if not isinstance(v, dict): return mal()
        from pyspark.sql._nucleo import Row
        return Row._de(t.names, [sacar_variante(v.get(f.name), f.dataType, prueba) for f in t])
    if isinstance(v, (list, dict)) or X.es_fecha(t) and not isinstance(v, (str, dt.date)): return mal()
    antes, X.Modo.ansi = X.Modo.ansi, True
    try: return X.convertir(v, t)
    except (ArithmeticException, DateTimeException, NumberFormatException, SparkRuntimeException): return mal()
    finally: X.Modo.ansi = antes


def forma(v):
    """schema_of_variant, como datos: un nombre, ("A", elemento), ("O", campos) o ("D", cifras, decimales)."""
    if v is None: return "VOID"
    if isinstance(v, bool): return "BOOLEAN"
    if isinstance(v, int): return "BIGINT"
    if isinstance(v, float): return "DOUBLE"
    if isinstance(v, str): return "STRING"
    if isinstance(v, Decimal):
        _, d, e = v.normalize().as_tuple()
        return ("D", max(len(d) + max(e, 0), -e), max(-e, 0))
    if isinstance(v, dict): return ("O", {k: forma(x) for k, x in v.items()})
    if isinstance(v, list): return ("A", functools.reduce(juntar_formas, map(forma, v), "VOID"))
    return "TIMESTAMP" if isinstance(v, dt.datetime) else "DATE"


def juntar_formas(a, b):
    if a == b or a == "VOID": return b
    if b == "VOID": return a
    if a[0] == b[0] == "O": return ("O", {k: juntar_formas(a[1].get(k, "VOID"), b[1].get(k, "VOID")) for k in sorted({**a[1], **b[1]})})
    if a[0] == b[0] == "A": return ("A", juntar_formas(a[1], b[1]))
    n = [("D", 20, 0) if x == "BIGINT" else x for x in (a, b)]
    if all(x == "DOUBLE" or x[0] == "D" and x != "DATE" for x in n):
        if "DOUBLE" in n: return "DOUBLE"
        s = max(n[0][2], n[1][2])
        return ("D", min(38, max(x[1] - x[2] for x in n) + s), s)
    return "VARIANT"


def escribir_forma(f):
    if isinstance(f, str): return f
    if f[0] == "D": return f"DECIMAL({f[1]},{f[2]})"
    if f[0] == "A": return f"ARRAY<{escribir_forma(f[1])}>"
    return "OBJECT<" + ", ".join((k if re.fullmatch(r"\w+", k) else f"`{k}`") + f": {escribir_forma(x)}" for k, x in f[1].items()) + ">"
