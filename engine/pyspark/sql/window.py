"""Funciones de ventana: Window, over() y las funciones que solo existen dentro de una ventana.

Una ventana calcula un valor para cada fila mirando otras filas de su grupo, sin juntarlas en una. Se evalua en dos pasos:
primero se calcula cada ventana y su valor se añade detras de la fila, y despues se evaluan las columnas del select.
"""
import bisect
import copy

from pyspark.errors import AnalysisException, PySparkTypeError
from pyspark.sql import _disco as D, _expr as X, _fechas, _udf as U
from pyspark.sql.types import (ByteType, DateType, DoubleType, IntegerType, NullType, ShortType, StringType, TimestampNTZType, TimestampType)

MIN, MAX = -2**63, 2**63 - 1


class Borde:
    """Un extremo del marco. `v` es None (sin limite), 0 (la fila actual) o la distancia, negativa hacia atras."""
    def __init__(self, v, nom, rep, interno): self.v, self.nom, self.rep, self.interno = v, nom, rep, interno


def _sin_limite(antes): return Borde(None, *["UNBOUNDED " + ("PRECEDING" if antes else "FOLLOWING")] * 2, f"unbounded{'preceding' if antes else 'following'}$()")
ACTUAL = Borde(0, "CURRENT ROW", "CURRENT ROW", "currentrow$()")


def _borde(n, largo):
    """Limite dado con un numero. Spark escribe las filas de antes como FOLLOWING con signo menos."""
    if n == 0: return ACTUAL
    if n in (MIN, MAX): return _sin_limite(n == MIN)
    return Borde(n, f"{n} FOLLOWING", f"{n}{'L' if largo else ''}", str(n))


class Marco:
    def __init__(self, tipo, ini, fin): self.tipo, self.ini, self.fin = tipo, ini, fin
    def nombre(self): return f"{self.tipo} BETWEEN {self.ini.nom} AND {self.fin.nom}"
    def rep(self): return f"{self.tipo} BETWEEN {self.ini.rep} AND {self.fin.rep}"
    def interno(self): return f"specifiedwindowframe({'RowFrame' if self.tipo == 'ROWS' else 'RangeFrame'}, {self.ini.interno}, {self.fin.interno})"


HASTA_AQUI, PARES = Marco("ROWS", _sin_limite(True), ACTUAL), Marco("RANGE", _sin_limite(True), ACTUAL)
TODO = Marco("ROWS", _sin_limite(True), _sin_limite(False))


def _cols(cols):
    from pyspark.sql._nucleo import _c
    return [(_c(c), getattr(c, "_o", None)) for c in (cols[0] if len(cols) == 1 and isinstance(cols[0], list) else cols)]


class WindowSpec:
    """Como se reparten, se ordenan y se recortan las filas. Cada metodo devuelve otra: la original no cambia."""
    def __init__(self, partes=(), orden=(), marco=None): self._partes, self._orden, self._marco = list(partes), list(orden), marco

    def partitionBy(self, *cols): return WindowSpec([e for e, _ in _cols(cols)], self._orden, self._marco)
    def orderBy(self, *cols): return WindowSpec(self._partes, [o or X.Orden(e) for e, o in _cols(cols)], self._marco)

    def _con(self, tipo, a, b):
        for n, x in (("start", a), ("end", b)):
            if isinstance(x, float): raise PySparkTypeError("NOT_INT", f"Argument `{n}` should be an int, got float.")
        a, b = MIN if a <= MIN + 1 else a, MAX if b >= MAX else b
        return WindowSpec(self._partes, self._orden, Marco(tipo, _borde(a, tipo == "RANGE"), _borde(b, tipo == "RANGE")))
    def rowsBetween(self, start, end): return self._con("ROWS", start, end)
    def rangeBetween(self, start, end): return self._con("RANGE", start, end)


class Window:
    unboundedPreceding, unboundedFollowing, currentRow = MIN, MAX, 0
    @staticmethod
    def partitionBy(*cols): return WindowSpec().partitionBy(*cols)
    @staticmethod
    def orderBy(*cols): return WindowSpec().orderBy(*cols)
    @staticmethod
    def rowsBetween(start, end): return WindowSpec().rowsBetween(start, end)
    @staticmethod
    def rangeBetween(start, end): return WindowSpec().rangeBetween(start, end)


class FunVentana(X.Expr):
    """row_number, rank, lag... No significan nada sin over(). calc(filas, claves, self) da un valor por fila, ya en orden."""
    def __init__(self, nom, calc, tipo=None, hijos=(), rotulo=None, reps=None, marco=HASTA_AQUI):
        self.nom, self._t, self.hijos, self.marco = nom, tipo or X.IntegerType(), tuple(hijos), marco
        if calc: self.calc = calc
        self.rotulo, self.reps = rotulo, reps
    def nombre(self): return self.rotulo or f"{self.nom}()"
    def rep(self): return self.reps or self.nombre()
    def nulo(self, esq): return False

    def tipo(self, esq):
        raise AnalysisException("WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE", f'Window function "{self.nombre()}" requires an OVER clause.', "42601")
    def ligar(self, esq): return self.tipo(esq)

    def dentro(self, esq):
        """Lo mismo que ligar, pero ya dentro de una ventana."""
        c = copy.copy(self)
        c.hijos = tuple(h.ligar(esq) for h in self.hijos)
        c.t = self._t
        return c


class Vecina(FunVentana):
    """lag y lead: el valor de otra fila, `n` puestos mas alla. hijos = la columna y el valor por defecto."""
    ignora = False
    def __init__(self, nom, h, n, d):
        super().__init__(nom, None, hijos=(h, d))
        self.n, self.salto = n, -n if nom == "lag" else n
        self.marco = Marco("ROWS", *[_borde(self.salto, False)] * 2)

    def nombre(self): return f"{self.nom}({self.hijos[0].nombre()}, {self.n}, {self.hijos[1].nombre()})"
    def rep(self): return f"{self.nom}({self.hijos[0].rep()}, {self.n}, {X.texto(getattr(self.hijos[1], 'v', None))}, {str(self.ignora).lower()})"
    def nulo(self, esq): return any(h.nulo(esq) for h in self.hijos)

    def dentro(self, esq):
        c = super().dentro(esq)
        c.t = c.hijos[0].t
        return c

    def calc(self, fs, claves, _):
        v, d = [self.hijos[0].ev(f) for f in fs], self.hijos[1]
        def otra(i):
            if not self.ignora or not self.salto: return i + self.salto
            paso, faltan = (1 if self.salto > 0 else -1), abs(self.salto)
            while faltan:
                i += paso
                if not 0 <= i < len(v): return -1
                faltan -= v[i] is not None
            return i
        return [v[j] if 0 <= (j := otra(i)) < len(v) else X.convertir(d.ev(f), self.t) for i, f in enumerate(fs)]


def rangos(claves, densa=False):
    """Puesto de cada fila. Las empatadas comparten puesto, y despues se salta (rank) o no (dense_rank)."""
    sal = []
    for i, k in enumerate(claves):
        sal.append(sal[-1] if i and k == claves[i - 1] else (sal[-1] + 1 if i else 1) if densa else i + 1)
    return sal


def repartir(n, k):
    """ntile: n filas en k grupos seguidos. Si no salen iguales, los primeros llevan una mas."""
    base, extra = divmod(n, k)
    return [g + 1 for g in range(min(k, n)) for _ in range(base + (g < extra))]


class Ventana(X.Expr):
    """funcion OVER (...). hijos = la funcion, las columnas de PARTITION BY y las de ORDER BY."""
    def __init__(self, f, w):
        self.np, self.ords, self.marco = len(w._partes), [(o.asc, o.np) for o in w._orden], w._marco
        self.hijos = (f, *w._partes, *(o.e for o in w._orden))

    def partes(self): return self.hijos[1:1 + self.np]
    def orden(self): return [X.Orden(e, a, n) for e, (a, n) in zip(self.hijos[1 + self.np:], self.ords)]
    def vale(self): return isinstance(self.hijos[0], (X.Agr, FunVentana))
    def _marco(self): return self.marco or getattr(self.hijos[0], "marco", None) or (PARES if self.ords else TODO)

    def _escribir(self, n, marco):
        t = [f"PARTITION BY {', '.join(n(p) for p in self.partes())}"] if self.np else []
        if self.ords: t.append(f"ORDER BY {', '.join(n(o) for o in self.orden())}")
        return "(" + " ".join(t + ([marco] if marco else [])) + ")"
    def nombre(self): return f"{self.hijos[0].nombre()} OVER {self._escribir(lambda e: e.nombre(), self._marco().nombre())}"
    def sin_marco(self): return f"{self.hijos[0].nombre()} OVER {self._escribir(lambda e: e.nombre(), self.marco.nombre() if self.marco else 'unspecifiedframe$()')}"
    def rep(self): return f"{self.hijos[0].rep()} OVER {self._escribir(lambda e: e.rep(), self.marco and self.marco.rep())}"

    # la funcion de fuera no es una agregacion del select, pero lo de dentro si puede serlo: sum(sum(x)) OVER ()
    def _de_dentro(self): return (*self.hijos[0].hijos, *self.hijos[1:]) if self.vale() else ()
    def agregada(self): return any(h.agregada() for h in self._de_dentro())
    def agregadas(self): return [x for h in self._de_dentro() for x in h.agregadas()]
    def ventanas(self): return super().ventanas() + [self]          # las de dentro se calculan antes
    def nulo(self, esq): return self.hijos[0].nulo(esq)
    def tipo(self, esq): return self.ligar(esq).t

    def ligar(self, esq):
        f = self.hijos[0]
        if f.agregada() and not self.vale():          # round(sum(x)).over(w): la que lleva over() tiene que ser sum
            raise AnalysisException("MISSING_GROUP_BY", "The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses.", "42803")
        if not self.vale(): raise AnalysisException("UNSUPPORTED_EXPR_FOR_WINDOW", f'Expression "{f.nombre()}" not supported within a window function.', "42P20")
        c = copy.copy(self)
        c.hijos = (f.dentro(esq) if isinstance(f, FunVentana) else f.ligar(esq), *(h.ligar(esq) for h in self.hijos[1:]))
        c.t = c.hijos[0].t
        c._revisar(c.hijos[0])
        return c

    def _revisar(self, f):
        m, propio = self.marco, getattr(f, "marco", None)
        if m: self._revisar_marco(m)
        if propio:
            if isinstance(f, Vecina) and m: raise AnalysisException("", f"Cannot specify window frame for {f.nom} function.")
            if m and m.interno() != propio.interno(): raise AnalysisException("", f"Window Frame {m.interno()} must match the required frame {propio.interno()}.")
            if not self.ords:
                raise AnalysisException("WINDOW_FUNCTION_FRAME_NOT_ORDERED", f"Window function {f.nom.lower()} requires the window to be ordered. You need to add an ORDER BY "
                                        f"clause. For example: SELECT {f.nombre()} OVER (PARTITION BY window_partition ORDER BY window_ordering) FROM table.", "42601")
        if (self.ords or m) and getattr(f, "nom", "") in ("median", "percentile_cont", "percentile_disc"):
            raise AnalysisException("INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC", f'Cannot specify ORDER BY or a window frame for "{f.nombre()}".', "42601")
        if isinstance(f, X.Agr) and f.distinto:
            raise AnalysisException("DISTINCT_WINDOW_FUNCTION_UNSUPPORTED", f'Distinct window functions are not supported: "{self.nombre()}".', "0A000")

    def _revisar_marco(self, m):
        def mal(clase, que, texto): raise AnalysisException(f"DATATYPE_MISMATCH.{clase}", f'Cannot resolve "{que}" due to data type mismatch: {texto}', "42K09")
        a, b = m.ini.v, m.fin.v
        valores = [v for v in (a, b) if v is not None and not (type(v) is int and v == 0)]
        if m.tipo == "RANGE" and valores:
            aqui = self._escribir(lambda e: e.nombre(), m.nombre())
            if not self.ords: mal("RANGE_FRAME_WITHOUT_ORDER", aqui, "A range window frame cannot be used in an unordered window specification.")
            if len(self.ords) > 1:
                mal("RANGE_FRAME_MULTI_ORDER", aqui, "A range window frame with value boundaries cannot be used in a window specification with multiple order by "
                    f"expressions: {','.join(o.nombre() for o in self.orden())}.")
            t = self.hijos[-1].t
            if isinstance(t, StringType):
                mal("SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE", m.nombre(), f'The data type of the {"lower" if valores[0] is a else "upper"} bound "STRING" does not match the '
                    'expected data type ("NUMERIC" or "INTERVAL DAY TO SECOND" or "INTERVAL YEAR TO MONTH" or "INTERVAL").')
            pequeno = getattr(m, "sql", False)          # en SQL, `4 PRECEDING` es un INT, que con fechas son dias
            if type(valores[0]) is int and X.es_fecha(t) and not (pequeno and isinstance(t, DateType)):
                mal("RANGE_FRAME_INVALID_TYPE", aqui, f'The data type "{t.sql}" used in the order specification does not support the data type '
                    f'"{"INT" if pequeno else "BIGINT"}" which is used in the range frame.')
        if a is not None and b is not None and type(a) is type(b) and a > b:
            mal("SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON", m.nombre(), "The lower bound of a window frame must be less than or equal to the upper bound.")

    def _limites(self, claves, ks, fs):
        """Trozo de filas [a, b) que ve cada fila."""
        m, n = self._marco(), len(fs)
        a, b = m.ini.v, m.fin.v
        if m.tipo == "ROWS":
            for i in range(n): yield (0 if a is None else min(max(i + a, 0), n)), (n if b is None else min(max(i + b + 1, 0), n))
            return
        def busca(i, d, donde):
            if type(d) is int and d == 0: return donde(claves, claves[i])
            asc, np = self.ords[0]
            v = ks[i][0]
            if v is not None:
                d = d if asc else -d
                v = v + _fechas.DIA * d if type(d) is int and isinstance(self.hijos[-1].t, DateType) else _fechas.sumar(v, d) if X.es_fecha(self.hijos[-1].t) else v + d
            return donde(claves, (X.clave_orden(v, asc, np),))
        for i in range(n): yield 0 if a is None else busca(i, a, bisect.bisect_left), n if b is None else busca(i, b, bisect.bisect_right)

    def calcular(self, filas):
        """Un valor por fila. Devuelve tambien el orden en que quedan: por particion y, dentro, por ORDER BY."""
        f, partes, orden = self.hijos[0], self.partes(), self.hijos[1 + self.np:]
        grupos, sal, puesto = {}, [None] * len(filas), []
        for i, x in enumerate(filas): grupos.setdefault(tuple(X.igualar(p.ev(x)) for p in partes), []).append(i)
        for g in sorted(grupos, key=lambda g: tuple(X.clave_orden(v, True, True) for v in g)):
            datos = []
            for i in grupos[g]:
                k = [e.ev(filas[i]) for e in orden]
                datos.append((tuple(X.clave_orden(v, a, n) for v, (a, n) in zip(k, self.ords)), i, k))
            datos.sort(key=lambda d: d[0])
            claves, idx, ks = ([d[j] for d in datos] for j in range(3))
            fs = [filas[i] for i in idx]
            if isinstance(f, FunVentana): vals = f.calc(fs, claves, f)
            else:
                vals, antes = [], None
                for a, b in self._limites(claves, ks, fs):
                    if (a, b) != antes: v, antes = f.ev_grupo(fs[a:max(a, b)]), (a, b)
                    vals.append(v)
            for i, v in zip(idx, vals): sal[i] = v
            puesto += idx
        return sal, puesto

    def ev(self, f): return f[self.pos]


def con_ventanas(df, lig):
    """La tabla con el valor de cada ventana detras de sus columnas. Cada nodo recuerda en `pos` donde esta el suyo."""
    from pyspark.sql._nucleo import DataFrame, _bajo, con_modo
    vs = [v for e in lig for v in e.ventanas()]
    for k, v in enumerate(vs): v.pos = len(df.schema) + k
    repartos = list(dict.fromkeys(tuple(p.nombre() for p in v.partes()) for v in vs))

    est, mueven = df._reparto, []          # que ventanas obligan a mover filas: si ya estan juntas las de cada grupo, ninguna
    for r in repartos:
        ps = next(v.partes() for v in vs if tuple(p.nombre() for p in v.partes()) == r)
        ids = [df.schema.ids[p.i] for p in ps if isinstance(p, X.Col) and not p.camino]
        if r and est and all(any(x is y for y in ids) for x in est[0]): continue
        mueven.append(r); est = (ids, df._mezclas()) if r and len(ids) == len(ps) else None
        ultimas = ps

    def calcula(filas):
        for v in vs:
            U.por_partes([h for h in (*v.hijos[1:], *v.hijos[0].hijos)], filas)
            vals, puesto = v.calcular(filas)
            filas = [(*filas[i], vals[i]) for i in puesto]
        return filas

    def fn():
        if not mueven: return [calcula(p) for p in df._partes()]
        filas = calcula([f for p in df._partes() for f in p])
        return [filas] if not mueven[-1] or df._adaptativa() else D.reparto(filas, ultimas, df._mezclas())

    def plan():
        p = df._plan()
        for r in repartos:
            suyas = [v for v in vs if tuple(q.nombre() for q in v.partes()) == r]
            orden = ", ".join(o.nombre() for o in suyas[-1].orden())
            if r in mueven: p = _bajo(f"Exchange hashpartitioning({', '.join(r)}, {df._mezclas()})" if r else "Exchange SinglePartition", p)
            if r or orden: p = _bajo(f"Sort [{', '.join([f'{x} ASC NULLS FIRST' for x in r] + ([orden] if orden else []))}]", p)
            p = _bajo(f"Window [{', '.join(v.hijos[0].nombre() for v in suyas)}], [{', '.join(r)}]" + (f", [{orden}]" if orden else ""), p)
        return p
    ansi = X.Modo.ansi
    r = DataFrame(df.sparkSession, df.schema, lambda: con_modo(ansi, fn), df._stages + len(mueven), plan)
    r._reparto, r._fl = est, df._fl
    r._pide, r._mez = lambda ids: df._podar(), True
    return r


def no_vale_en(e, donde="WHERE"):
    if e.ventanas(): raise AnalysisException("WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE", f"It is not allowed to use window functions inside {donde} clause.", "42601")


def over(col, w):
    from pyspark.sql._nucleo import Column
    if not isinstance(w, WindowSpec): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `window` should be WindowSpec, got {type(w).__name__}.")
    return Column(Ventana(col._e, w))
