"""Ventanas de tiempo y marcas de agua: window, session_window, window_time y withWatermark.

Una ventana de tiempo no se calcula fila a fila: antes de agrupar, cada fila sale una vez por cada ventana en la que cae, con una columna más.
"""
import datetime as dt
import re

from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, PySparkTypeError
from pyspark.sql import _expr as X, _fechas
from pyspark.sql.types import DateType, StringType, StructField, StructType, TimestampNTZType, TimestampType

RETRASO, VENTANA = "spark.watermarkDelayMs", "spark.timeWindow"
_UNIDADES = {"microsecond": 1, "millisecond": 1000, "second": 10**6, "minute": 6 * 10**7, "hour": 36 * 10**8, "day": 864 * 10**8, "week": 7 * 864 * 10**8, "month": -1, "year": -12}
_MICRO, _CERO = dt.timedelta(microseconds=1), dt.datetime(1970, 1, 1)


def partes(t):
    """«1 hour 30 minutes» en (microsegundos, meses), o nada si no se entiende."""
    cs, us, meses = t.strip().lower().removeprefix("interval ").split(), 0, 0
    if not cs or len(cs) % 2: return None
    for n, u in zip(cs[::2], cs[1::2]):
        k = _UNIDADES.get(u) or _UNIDADES.get(u.removesuffix("s"))
        if not k or not re.fullmatch(r"[+-]?\d+(\.\d*)?", n) or "." in n and u.removesuffix("s") != "second": return None
        if k < 0: meses -= k * int(n)
        else: us += round(float(n) * k) if "." in n else int(n) * k
    return us, meses


def _no_se_entiende(t):
    raise AnalysisException("CANNOT_PARSE_INTERVAL", f"Unable to parse '{t}'. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. "
                            "If the issue persists, please double check that the input value is not null or empty and try again.", "22006")


def micros(t):
    p = partes(t)
    if p is None: _no_se_entiende(t)
    if p[1]: raise IllegalArgumentException("_LEGACY_ERROR_TEMP_3231", f"Intervals greater than a month is not supported ({t}).")
    return p[0]


def numero(v): return (v - (_fechas.EPOCA if v.tzinfo else _CERO)) // _MICRO          # microsegundos desde 1970
def instante(n, ntz): return (_CERO if ntz else _fechas.EPOCA) + n * _MICRO
def ms(v): return numero(v) // 1000
def fin_de(v): return v[1] if isinstance(v, tuple) else v          # de una ventana, su final


class Tramo(X.Expr):
    """window(hora, "10 minutes", "5 minutes", "1 minute")"""
    sesion = False

    def __init__(self, h, dura, paso=None, inicio=None):
        self.hijos, self.escrito = (h,), (dura, paso or dura, inicio or "0 second")
        self.dura, self.paso, self.inicio = map(micros, self.escrito)
        self.dado = [f"'{x}'" for x in (dura, paso, inicio) if x is not None]

    def titulo(self): return "window"
    def nombre(self): return f"window({self.hijos[0].nombre()}, {self.dura}, {self.paso}, {self.inicio})"
    def rep(self): return f"window({', '.join([self.hijos[0].rep(), *self.dado])})"
    def firma(self): return self.nombre()
    def nulo(self, esq): return False

    def tipo(self, esq):
        t = self.hijos[0].tipo(esq)
        self.de_ventana = isinstance(t, StructType) and t.names == ["start", "end"]          # una ventana de ventanas
        if self.de_ventana: t = t[1].dataType
        if not isinstance(t, (TimestampType, TimestampNTZType, StringType, DateType)):
            raise AnalysisException("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{self.nombre()}" due to data type mismatch: The first parameter requires the ("(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)" or "STRUCT<start: TIMESTAMP, end: TIMESTAMP>" or "STRUCT<start: TIMESTAMP_NTZ, end: TIMESTAMP_NTZ>") type, however '
                                    f'"{self.hijos[0].nombre()}" has the type "{t.sql}".', "42K09")
        self._valida()
        self.ntz = isinstance(t, TimestampNTZType)
        t = t if self.ntz else TimestampType()
        return StructType([StructField("start", t), StructField("end", t)])

    def _valida(self):
        def mal(sub, texto): raise AnalysisException("DATATYPE_MISMATCH." + sub, f'Cannot resolve "{self.nombre()}" due to data type mismatch: {texto}', "42K09")
        for n, v in (("window", self.dura), ("slide", self.paso)):
            if v <= 0: mal("VALUE_OUT_OF_RANGE", f"The `{n}_duration` must be between (0, 9223372036854775807] (current value = {v}L).")
        if self.paso > self.dura: mal("PARAMETER_CONSTRAINT_VIOLATION", f"The `slide_duration`({self.paso}L) must be <= the `window_duration`({self.dura}L).")
        if abs(self.inicio) >= self.paso: mal("PARAMETER_CONSTRAINT_VIOLATION", f"The `abs(start_time)`({abs(self.inicio)}L) must be < the `slide_duration`({self.paso}L).")

    def ligar(self, esq): raise NoSimulado(f"{self.titulo()}() fuera de select, withColumn y groupBy")

    def ligado(self, esq):
        c = super().ligar(esq)
        c.hijos = (c.hijos[0],)
        return c

    def momento(self, f):
        v = self.hijos[0].ev(f)
        if v is None: return None
        if self.de_ventana: return numero(v[1]) - 1
        if isinstance(v, str): v = X.convertir(v, TimestampType())
        elif not isinstance(v, dt.datetime): v = _fechas.instante(v)
        return numero(v)

    def pareja(self, a, b):
        from pyspark.sql._nucleo import Row
        return Row._de(["start", "end"], [instante(a, self.ntz), instante(b, self.ntz)])

    def de(self, f):
        """Las ventanas en las que cae la fila: ninguna, si no tiene hora."""
        t = self.momento(f)
        if t is None: return []
        ultima = t - (t - self.inicio) % self.paso
        return [self.pareja(a, a + self.dura) for a in range(ultima, t - self.dura, -self.paso)]


class Sesion(Tramo):
    """session_window(hora, "5 minutes"): la fila abre una sesión de ese tamaño, y las que se tocan se juntan al agrupar."""
    sesion = True

    def __init__(self, h, hueco):
        self.fijo = None if isinstance(hueco, X.Expr) else hueco
        self.hijos = (h,) if self.fijo is not None else (h, hueco)
        if self.fijo is not None: self.dura = micros(self.fijo)

    def titulo(self): return "session_window"
    def nombre(self): return f"session_window({self.hijos[0].nombre()}, {self.dura if self.fijo is not None else self.hijos[1].nombre()})"
    def rep(self): return f"session_window({self.hijos[0].rep()}, {self.fijo if self.fijo is not None else self.hijos[1].rep()})"
    def _valida(self): ...

    def ligado(self, esq): return X.Expr.ligar(self, esq)

    def de(self, f):
        t = self.momento(f)
        if t is None: return []
        d = self.dura if self.fijo is not None else self.hijos[1].ev(f)
        if isinstance(d, str): d = micros(d)
        elif isinstance(d, dt.timedelta): d = d // _MICRO
        return [self.pareja(t, t + d)] if d is not None and d > 0 else []


class Hora(X.Fun):
    """window_time(ventana): el último instante que cae dentro. Sirve para volver a agrupar por ventanas más grandes."""
    copia_notas = True

    def __init__(self, h): super().__init__("window_time", [h], None, None)

    def tipo(self, esq):
        t = self.hijos[0].tipo(esq)
        if not isinstance(t, StructType) or t.names != ["start", "end"]:
            raise AnalysisException("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", f'Cannot resolve "{self.nombre()}" due to data type mismatch: The first parameter requires the "STRUCT<start: TIMESTAMP, end: TIMESTAMP>" type, however '
                                    f'"{self.hijos[0].nombre()}" has the type "{t.sql}".', "42K09")
        return t[1].dataType

    def ev(self, f):
        v = self.hijos[0].ev(f)
        return None if v is None or v[1] is None else v[1] - _MICRO


def tramos(es): return [x for e in es for x in e.arbol() if isinstance(x, Tramo)]


def extrae(d, es):
    """La tabla con la columna de la ventana puesta, y las expresiones usando esa columna."""
    todos = tramos(es)
    if not todos: return d, es
    if len({t.firma() for t in todos}) > 1:
        raise AnalysisException("_LEGACY_ERROR_TEMP_1039", "Multiple time/session window expressions would result in a cartesian product of rows, therefore they are currently not supported.")
    import copy
    v = todos[0].ligado(d.schema)
    n, c0 = v.titulo(), v.hijos[0]
    from pyspark.sql._nucleo import _notas, _sigue
    notas = {VENTANA: True, **{k: x for k, x in (_notas(c0, d.schema) or {}).items() if k == RETRASO}}
    esq = StructType([*d.schema.fields, StructField(n, v.t, bool(d._fl), notas)])
    esq.ids, esq.dobles = d.schema.ids + [X.Id()], d.schema.dobles
    if d.schema.quals: esq.quals = d.schema.quals + [None]
    r = d._estrecho(esq, lambda p: [_sigue(f, (*f, w)) for f in p for w in v.de(f)], f"Expand [{', '.join(esq.names)}]")
    suyas, nc = {d.schema.ids[c.i] for c in v.cols()}, len(d.columns)
    r._pide = lambda ids: d._podar(None if ids is None else {i for i in ids if i is not esq.ids[-1]} | suyas)
    r._baja = lambda cs: {d: [c for c in cs if all(x.i < nc for x in c.cols())]}
    r._sesion = esq.ids[-1] if v.sesion else None
    def no():
        from pyspark.sql._arbol import SinPlan
        raise SinPlan("ventanas de tiempo")
    r._es(no)
    nueva = X.Col(n, True, esq.ids[-1])

    def cambia(e):
        if isinstance(e, Tramo): return nueva
        if not e.hijos: return e
        c = copy.copy(e)
        c.hijos = tuple(map(cambia, e.hijos))
        return c
    return r, [cambia(e) for e in es]


def junta_sesiones(ks, si):
    """Las claves de cada fila, con las sesiones que se tocan ya unidas en una. `si`: cuál de las claves es la sesión."""
    grupos = {}
    for j, k in enumerate(ks): grupos.setdefault(k[:si] + k[si + 1:], []).append(j)
    sal = list(ks)
    for js in grupos.values():
        js.sort(key=lambda j: ks[j][si][0])
        def cierra(tanda, a, b):
            for j in tanda: sal[j] = ks[j][:si] + (ks[j][si]._de(["start", "end"], [a, b]),) + ks[j][si + 1:]
        tanda, a, b = [], None, None
        for j in js:
            x, y = ks[j][si]
            if tanda and x > b: cierra(tanda, a, b); tanda = []
            if not tanda: a, b = x, y
            tanda.append(j); b = max(b, y)
        cierra(tanda, a, b)
    return sal


# ---------------------------------------------------------------- La marca de agua
def con_marca(d, columna, retraso):
    """withWatermark: cuánto se espera a los datos que llegan tarde. En una tabla normal no cambia nada."""
    from pyspark.sql import _flujos as Fl
    for n, v in (("eventTime", columna), ("delayThreshold", retraso)):
        if not v or type(v) is not str: raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `{n}` should be str, got {type(v).__name__}.")
    p = partes(retraso)
    if p is None: _no_se_entiende(retraso)
    espera = (p[0] + p[1] * 31 * _UNIDADES["day"]) // 1000
    if espera < 0: raise IllegalArgumentException("", f"requirement failed: delay threshold ({retraso}) should not be negative.")
    c = X.Col(columna).ligar(d.schema)
    if c.camino: raise AnalysisException("EVENT_TIME_MUST_BE_TOP_LEVEL_COLUMN", f"The event time in withWatermark must be a top-level column, but '{columna}' is a nested field. To use it, alias it to a top-level column in a select before withWatermark.", "42K09")
    t = d.schema[c.i].dataType
    ventana = isinstance(t, StructType) and t.names == ["start", "end"]
    if not ventana and not isinstance(t, (TimestampType, TimestampNTZType)):
        raise AnalysisException("EVENT_TIME_IS_NOT_ON_TIMESTAMP_TYPE", f'The event time `{c.titulo()}` has the invalid type "{t.sql}", but expected "TIMESTAMP".', "42K09")
    if not d._fl:
        from pyspark.sql import _arbol as A
        r = d._derivado(d.schema, d._partes, "Project")._igual_que(d)
        r._pide = d._podar
        return r._es(lambda: A.logico(d))
    esq = StructType([StructField(f.name, f.dataType, f.nullable, {**{k: x for k, x in (f.metadata or {}).items() if k != RETRASO}, **({RETRASO: espera} if i == c.i else {})}) for i, f in enumerate(d.schema)])
    esq.ids, esq.quals, esq.dobles, esq.propios = d.schema.ids, d.schema.quals, d.schema.dobles, d.schema.propios
    marca, i = Fl.Marca(espera, columna), c.i
    marca.encima = any(isinstance(m, Fl.Marca) for m in d._fl)

    def fn():
        ps = d._partes()
        if Fl.Lote.actual is not None:
            si = [e for e in r._conds if all(x.i != i for x in e.cols())]          # los filtros que no miran la hora van antes: esas filas no mueven la marca
            Fl.Lote.actual.anota(marca, [0 if f[i] is None else ms(fin_de(f[i])) for p in ps for f in p if all(e.ev(f) for e in si)])
        return ps
    r = d._derivado(esq, fn, f"EventTimeWatermark {columna}, {retraso}")
    r._reparto, r._tam = d._reparto, d._tam
    r._baja = lambda cs: {d: [e for e in cs if all(x.i != i for x in e.cols())]}
    r._pide = lambda ids: d._podar(None if ids is None else ids | {d.schema.ids[i]})
    return Fl.marca(r, marca)


def de_la_marca(esq):
    """En qué columnas de la tabla está la hora con marca de agua."""
    return [i for i, f in enumerate(esq.fields) if (f.metadata or {}).get(RETRASO) is not None]
