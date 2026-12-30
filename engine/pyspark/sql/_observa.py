"""observe() y Observation: metricas que se calculan al pasar las filas, sin una accion mas."""
from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, PySparkAssertionError, PySparkTypeError, PySparkValueError
from pyspark.sql import _expr as X
from pyspark.sql._nucleo import Column, DataFrame, Poda, Registro


class Observation:
    def __init__(self, name=None):
        if name is not None and not isinstance(name, str): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `name` should be str, got {type(name).__name__}.")
        if name == "": raise PySparkValueError("VALUE_NOT_NON_EMPTY_STR", "Value for `name` must be a non-empty string, got ''.")
        self._name, self._caja = name, None

    @property
    def get(self):
        """Lo medido en la primera accion. Lo que venga despues no lo cambia."""
        if self._caja is None: raise PySparkAssertionError("NO_OBSERVE_BEFORE_GET", "Should observe by calling `DataFrame.observe` before `get`.")
        c = self._caja
        if c.valor is not None: return dict(c.valor)
        if c.a_medias: raise NoSimulado("Una métrica a medias, porque show(), first(), take() y limit() solo leen unas filas,")
        raise NoSimulado("Quedarse esperando en Observation.get, que es lo que pasa si aún no ha habido ninguna acción,")


class Caja:
    """Las filas que pasan y el resumen que se hace con ellas."""
    def __init__(self, df, exprs):
        self.filas, self.valor, self.corta, self.a_medias = None, None, False, False
        n = Registro.transformaciones
        self.resumen = DataFrame(df.sparkSession, df.schema, lambda: self.filas, 1, lambda: ["CollectMetrics"]).agg(*exprs)
        Registro.transformaciones = n

    def calcula(self):
        if self.valor is None and self.filas is not None:
            from pyspark.sql._nucleo import _fila
            self.valor = _fila(self.resumen.columns, self.resumen._partes()[0][0]).asDict()
        self.filas, self.a_medias = None, False

    def mide(self, partes):
        """En un flujo se mide cada lote: el resultado sale en su progreso."""
        from pyspark.sql import _flujos as Fl
        from pyspark.sql._nucleo import _fila
        self.filas = partes
        Fl.Lote.actual.medido[self.nombre] = _fila(self.resumen.columns, self.resumen._partes()[0][0])
        return partes

    def pasa(self, partes):
        if Poda.mide and self.valor is None and not self.a_medias:
            self.filas = partes
            if self.corta: self.a_medias = True          # _hasta dira si se han leido todas
            else: self.calcula()
        return partes


def _revisa(df, exprs):
    def mala(sub, texto): raise AnalysisException("INVALID_OBSERVED_METRICS." + sub, "Invalid observed metrics. " + texto, "42K0E")
    def sueltas(e, entera):
        if isinstance(e, X.Agr): return
        if isinstance(e, X.Col): e.tipo(df.schema); mala("NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE", f'Attribute "{e.titulo() if e is entera else f"{entera.titulo()} AS `{entera.titulo()}`"}" can only be used as an argument to an aggregate function.')
        for h in e.hijos: sueltas(h, entera)
    for e in exprs:
        if e._e.ventanas(): mala("WINDOW_EXPRESSIONS_UNSUPPORTED", f'Window expressions are not allowed in observed metrics, but found: "{e._e.titulo()}".')
        for a in e._e.agregadas():
            if "DISTINCT" in a.titulo(): mala("AGGREGATE_EXPRESSION_WITH_DISTINCT_UNSUPPORTED", f'Aggregate expressions with DISTINCT are not allowed in observed metrics, but found: "{a.titulo()} AS `{e._e.titulo()}`".')
        sueltas(e._e, e._e)


def poner(df, obs, exprs):
    if not exprs: raise PySparkValueError("CANNOT_BE_EMPTY", "At least one exprs must be specified.")
    if not all(isinstance(e, Column) for e in exprs): raise PySparkTypeError("NOT_EXPECTED_TYPE", "Argument `exprs` should be list[Column], got tuple.")
    if not isinstance(obs, (Observation, str)): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `observation` should be Observation or str, got {type(obs).__name__}.")
    if isinstance(obs, Observation) and obs._caja is not None: raise PySparkAssertionError("REUSE_OBSERVATION", "An Observation can be used with a DataFrame only once.")
    if df._fl and isinstance(obs, Observation):
        raise IllegalArgumentException("", "Observation does not support streaming Datasets.This is because there will be multiple observed metrics as microbatches are constructed. Please register a StreamingQueryListener and get the metric for each microbatch in "
                                       "QueryProgressEvent.progress, or use query.lastProgress or query.recentProgress.")
    _revisa(df, exprs)
    caja, nombre = Caja(df, exprs), obs if isinstance(obs, str) else obs._name or f"metricas-{id(obs)}"
    d = df
    while d is not None:
        if d._observa and d._observa.nombre == nombre: raise AnalysisException("DUPLICATED_METRICS_NAME", f"The metric name is not unique: {nombre}. The same name cannot be used for metrics with different results.", "42710")
        d = d._padre
    caja.nombre = nombre
    r = df._derivado(df.schema, lambda: (caja.mide if df._fl else caja.pasa)(df._partes()), f"CollectMetrics {nombre}, [{', '.join(e._e.titulo() if not isinstance(e._e, X.Alias) else e._e.hijos[0].titulo() + ' AS ' + e._e.titulo() for e in exprs)}]")
    r._observa, r._reparto, r._mez = caja, df._reparto, df._mez          # los filtros de encima no bajan: cambiarian lo que se mide
    if isinstance(obs, Observation): obs._caja = caja
    return r
