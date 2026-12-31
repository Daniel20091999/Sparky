"""Spark Connect: SparkSession.builder.remote(...). El programa solo apunta lo que se le pide, y el «servidor» lo hace entero en cada acción.

Aquí el servidor es una sesión normal del simulador. Cada DataFrame remoto guarda cómo se hace, no el resultado: por eso los errores de nombres llegan
tarde, una vista cambiada cambia lo que ya se había pedido y una UDF lleva el valor que tengan sus variables al ejecutarse. Contrastado con Spark 4.3.
"""
import re
import uuid

from pyspark import errors
from pyspark.errors import AnalysisException, NoSimulado, PySparkAttributeError, PySparkException, PySparkRuntimeError, PySparkValueError
from pyspark.sql import _expr as X, _udf as U
from pyspark.sql._nucleo import Column, DataFrame, SparkSession

_DE_JAVA = ("sparkContext", "_jvm", "_jsparkSession", "_jdf", "_jcols", "_jmap", "_jseq", "_jsc")


def _sin_jvm(n):
    return PySparkAttributeError("JVM_ATTRIBUTE_NOT_SUPPORTED", f"Attribute `{n}` is not supported in Spark Connect as it depends on the JVM. If you need to use this attribute, do not use Spark Connect when creating your session. "
                                 "Visit https://spark.apache.org/docs/latest/sql-getting-started.html#starting-point-sparksession for creating regular Spark Session in detail.")


def _sin_hacer(n):
    from pyspark.sql import _pandas  # noqa: F401  (crea errors.PySparkNotImplementedError)
    return errors.PySparkNotImplementedError("NOT_IMPLEMENTED", f"{n} is not implemented.")


class SparkConnectException(PySparkException): ...
class SparkConnectGrpcException(SparkConnectException): ...


for _c in (SparkConnectException, SparkConnectGrpcException): _c.__module__ = "pyspark.errors.exceptions.connect"


class _Vuelta:
    """Las tablas ya montadas en la acción en marcha: dentro de una misma acción, cada DataFrame es uno."""
    hechas = None


class _ColRemota(X.Col):
    """df.x: hasta que no se ejecuta, nadie comprueba que exista."""
    def __init__(self, df, n): super().__init__(n, True); self._df = df


def _columna(e):
    if not isinstance(e, X.Expr): return e
    for x in e.arbol():
        if isinstance(x, (U.Propia, U.PropiaAgr)): x.u._maleta = None          # la función viaja en cada acción, con lo que valgan ahora sus variables
    def cambia(c):
        if not isinstance(c, _ColRemota): return c
        r = _real(c._df)
        try: return r[c.n]._e
        except AnalysisException: raise _otra(c.n) from None
    return e.cambiar(cambia)


def _otra(n): return AnalysisException("CANNOT_RESOLVE_DATAFRAME_COLUMN", f'Cannot resolve dataframe column "{n}". It\'s probably because of illegal references like `df1.select(df2.col("a"))`.', "42704")


def _abre(x):
    """Los argumentos, con las tablas y las columnas del servidor en lugar de las remotas."""
    if isinstance(x, DataFrameRemoto): return _real(x)
    if isinstance(x, Column): return Column(_columna(x._e), _columna(x._o), x._txt)
    if type(x) in (list, tuple): return type(x)(map(_abre, x))
    if type(x) is dict: return {k: _abre(v) for k, v in x.items()}
    return x


def _real(d):
    if id(d) not in _Vuelta.hechas: _Vuelta.hechas[id(d)] = d._hacer(), d
    return _Vuelta.hechas[id(d)][0]


def _ejecuta(sesion, f):
    """Una petición al servidor."""
    sesion._viva()
    antes = _Vuelta.hechas
    if antes is None: _Vuelta.hechas = {}
    try: return f()
    except AnalysisException as e:
        if str(e.getCondition()).startswith("MISSING_ATTRIBUTES"):
            n = re.search(r'"([^"]+)"', str(e)); raise _otra(n[1] if n else "?") from None
        raise
    finally: _Vuelta.hechas = antes


# Lo que solo apunta el paso siguiente. El resto de métodos y propiedades son una petición.
PASOS = set("""select selectExpr where filter withColumn withColumns withColumnRenamed withColumnsRenamed drop dropDuplicates drop_duplicates dropDuplicatesWithinWatermark distinct join crossJoin union unionAll unionByName intersect
    intersectAll subtract exceptAll orderBy sort sortWithinPartitions limit offset repartition repartitionByRange coalesce alias toDF fillna dropna replace sample hint withWatermark mapInPandas mapInArrow agg describe summary
    transpose unpivot melt colRegex lateralJoin to sampleBy withMetadata""".split())
GRUPOS = {"groupBy", "groupby", "rollup", "cube", "groupingSets"}


class DataFrameRemoto(DataFrame):
    def __init__(self, sesion, hacer): self._remota, self._hacer = sesion, hacer

    def __getattribute__(self, n):
        if n in _DE_JAVA: raise _sin_jvm(n)
        if n in _SUYOS or n.startswith("__"): return object.__getattribute__(self, n)
        s = object.__getattribute__(self, "_remota")
        if n == "rdd": raise _sin_hacer("rdd")
        if n in ("toJSON", "semanticHash", "sameSemantics", "writeTo", "mergeInto", "toArrow", "plot"): raise NoSimulado(f"DataFrame.{n}")
        if n in ("sparkSession",): return s
        if n in PASOS and hasattr(DataFrame, n): return lambda *a, **k: _paso(self, s, n, a, k)
        if n in GRUPOS and hasattr(DataFrame, n): return lambda *a, **k: GrupoRemoto(s, lambda: getattr(_real(self), n)(*_abre(a), **_abre(k)))
        if n in ("na", "stat"): return _Rama(self, s, n)
        if n == "write": return _Escribe(s, lambda: _real(self).write)
        if n == "transform": return lambda f, *a, **k: f(self, *a, **k)
        if n in ("cache", "persist", "unpersist"): return lambda *a, **k: (_ejecuta(s, lambda: getattr(_real(self), n)(*a, **k)), self)[1]
        if n in ("is_cached", "columns", "schema", "dtypes", "isStreaming", "storageLevel", "writeStream"): return _ejecuta(s, lambda: getattr(_real(self), n))
        if not hasattr(DataFrame, n):
            return Column(_ColRemota(self, n))
        def pide(*a, **k): return s._cierra(_ejecuta(s, lambda: getattr(_real(self), n)(*_abre(a), **_abre(k))))
        pide.__name__ = n
        return pide

    def __getattr__(self, n): raise _sin_jvm(n) if n in _DE_JAVA else _sin_hacer(n) if n == "rdd" else AttributeError(n)
    def __getitem__(self, k):
        if isinstance(k, str): return self.select("*") if k == "*" else Column(_ColRemota(self, k))
        if isinstance(k, int): return Column(_ColRemota(self, self.columns[k]))
        return self.where(k) if isinstance(k, Column) else self.select(*k)
    def __repr__(self): return f"DataFrame[{', '.join(f'{a}: {b}' for a, b in self.dtypes)}]"
    def __dir__(self): return dir(DataFrame)
    def __reduce_ex__(self, p): raise PySparkRuntimeError("CONTEXT_ONLY_VALID_ON_DRIVER", "A remote DataFrame cannot be used inside a function that runs on the server.")


_SUYOS = {"_remota", "_hacer"}
DataFrameRemoto.__name__ = DataFrameRemoto.__qualname__ = "DataFrame"
DataFrameRemoto.__module__ = "pyspark.sql.connect.dataframe"


def _paso(d, s, n, a, k):
    r = DataFrameRemoto(s, lambda: getattr(_real(d), n)(*_abre(a), **_abre(k)))
    _de_tipos(s, r)
    return r


def _de_tipos(s, r):
    """Lo que comprueba Python sin preguntar al servidor, como pasar un número donde va una columna. Lo demás ya saldrá al ejecutar."""
    if s._parada: return
    try: _ejecuta(s, lambda: _real(r))
    except (AnalysisException, SparkConnectException): pass
    except (TypeError, ValueError, AssertionError, AttributeError, NotImplementedError): raise
    except PySparkException: pass


class GrupoRemoto:
    def __init__(self, s, hacer): self._s, self._hacer = s, hacer
    def __getattr__(self, n):
        from pyspark.sql._nucleo import GroupedData
        if n.startswith("_") or not hasattr(GroupedData, n): raise AttributeError(f"'GroupedData' object has no attribute '{n}'")
        def paso(*a, **k):
            def hacer(): return getattr(self._hacer(), n)(*_abre(a), **_abre(k))
            return GrupoRemoto(self._s, hacer) if n == "pivot" else DataFrameRemoto(self._s, hacer)
        return paso


GrupoRemoto.__name__ = GrupoRemoto.__qualname__ = "GroupedData"
GrupoRemoto.__module__ = "pyspark.sql.connect.group"


class _Rama:
    """df.na y df.stat"""
    def __init__(self, d, s, n): self._d, self._s, self._n = d, s, n
    def __getattr__(self, n):
        def paso(*a, **k):
            def hacer(): return getattr(getattr(_real(self._d), self._n), n)(*_abre(a), **_abre(k))
            if n in ("corr", "cov", "approxQuantile"): return _ejecuta(self._s, hacer)
            return DataFrameRemoto(self._s, hacer)
        return paso


class _Escribe:
    """df.write: apunta el formato y las opciones, y no pide nada hasta guardar."""
    def __init__(self, s, hacer): self._s, self._hacer = s, hacer
    def __getattr__(self, n):
        from pyspark.sql._ficheros import DataFrameWriter
        if n.startswith("_") or not hasattr(DataFrameWriter, n): raise AttributeError(f"'DataFrameWriter' object has no attribute '{n}'")
        def paso(*a, **k):
            def hacer(): return getattr(self._hacer(), n)(*a, **k)
            if n in ("format", "mode", "option", "options", "partitionBy", "bucketBy", "sortBy", "clusterBy"): return _Escribe(self._s, hacer)
            _ejecuta(self._s, hacer)
        return paso


class _Lee:
    """spark.read y spark.readStream"""
    def __init__(self, s, hacer, cual): self._s, self._hacer, self._cual = s, hacer, cual
    def __getattr__(self, n):
        if n.startswith("_") or not hasattr(self._hacer(), n): raise AttributeError(f"'{self._cual}' object has no attribute '{n}'")
        def paso(*a, **k):
            def hacer(): return getattr(self._hacer(), n)(*_abre(a), **_abre(k))
            return _Lee(self._s, hacer, self._cual) if n in ("format", "schema", "option", "options") else DataFrameRemoto(self._s, hacer)
        return paso


_CONSULTA = re.compile(r"\s*(?:--[^\n]*\n\s*|/\*.*?\*/\s*)*\(?\s*(SELECT|WITH|FROM|VALUES|TABLE)\b", re.I | re.S)


class SesionRemota(SparkSession):
    def __init__(self, url, dentro):
        self._url, self._dentro, self._parada, self._etiquetas, self.session_id = url, dentro, False, set(), str(uuid.uuid4())
        self._sirve = url.startswith("local") or bool(re.match(r"sc://(localhost|127\.0\.0\.1)(:15002)?/?(;|$)", url))

    def __getattr__(self, n):
        if n in _DE_JAVA: raise _sin_jvm(n)
        raise AttributeError(f"'SparkSession' object has no attribute '{n}'")
    def __getattribute__(self, n):
        if n in _DE_JAVA: raise _sin_jvm(n)
        return object.__getattribute__(self, n)
    def __repr__(self): return f"<pyspark.sql.connect.session.SparkSession object at {id(self):#x}>"

    def _viva(self):
        if self._parada: raise SparkConnectException("NO_ACTIVE_SESSION", "No active Spark session found. Please create a new Spark session before running the code.")
        if not self._sirve:
            raise SparkConnectGrpcException("", f"No responde ningún servidor de Spark en {self._url}. En el curso, vale \"local[2]\" o \"sc://localhost:15002\".")

    def _cierra(self, r):
        """Un DataFrame que ya ha hecho el servidor."""
        if type(r).__name__ == "_Marco" or not isinstance(r, DataFrame) or isinstance(r, DataFrameRemoto): return r
        return DataFrameRemoto(self, lambda: r)

    def createDataFrame(self, data, schema=None, samplingRatio=None, verifySchema=True):
        return self._cierra(_ejecuta(self, lambda: self._dentro.createDataFrame(_abre(data) if isinstance(data, DataFrameRemoto) else data, schema, samplingRatio, verifySchema)))
    def range(self, *a, **k): return DataFrameRemoto(self, lambda: self._dentro.range(*a, **k))
    def table(self, tableName): return DataFrameRemoto(self, lambda: self._dentro.table(tableName))

    def sql(self, sqlQuery, args=None, **kwargs):
        def hacer(): return self._dentro.sql(sqlQuery, _abre(args), **_abre(kwargs))
        if not _CONSULTA.match(sqlQuery): return self._cierra(_ejecuta(self, hacer))          # una orden se ejecuta al momento
        r = DataFrameRemoto(self, hacer)
        _ejecuta(self, lambda: _real(r))          # el servidor analiza la consulta al momento, pero lo que devuelve es la consulta, no su resultado
        return r

    @property
    def read(self): return _Lee(self, lambda: self._dentro.read, "DataFrameReader")
    @property
    def readStream(self): return _Lee(self, lambda: self._dentro.readStream, "DataStreamReader")
    @property
    def catalog(self): self._viva(); return self._dentro.catalog
    @property
    def conf(self): self._viva(); return self._dentro.conf
    @property
    def udf(self): return self._dentro.udf
    @property
    def udtf(self): return self._dentro.udtf
    @property
    def dataSource(self): return self._dentro.dataSource
    @property
    def streams(self): return self._dentro.streams
    @property
    def client(self): raise NoSimulado("spark.client")
    @property
    def is_stopped(self): return self._parada

    def newSession(self): return SesionRemota(self._url, self._dentro.newSession())
    def addTag(self, tag): self._etiquetas.add(tag)
    def removeTag(self, tag): self._etiquetas.discard(tag)
    def getTags(self): return set(self._etiquetas)
    def clearTags(self): self._etiquetas.clear()
    def interruptAll(self): return []
    def interruptTag(self, tag): return []
    def interruptOperation(self, op_id): return []
    def addArtifacts(self, *path, pyfile=False, archive=False, file=False):
        if archive or not (pyfile or file): raise NoSimulado("addArtifacts con algo que no sea pyfile=True o file=True")
        for p in path: (self._dentro.sparkContext.addPyFile if pyfile else self._dentro.sparkContext.addFile)(p)
    addArtifact = addArtifacts

    def stop(self):
        self._parada = True
        if SparkSession._remota is self: SparkSession._remota = None; self._dentro.stop()


SesionRemota.__name__ = SesionRemota.__qualname__ = "SparkSession"
SesionRemota.__module__ = "pyspark.sql.connect.session"


def abrir(url, opciones):
    """SparkSession.builder.remote(url).getOrCreate()"""
    if not re.match(r"local(\[|$|-cluster)|sc://", url):
        raise PySparkValueError("INVALID_CONNECT_URL", "Invalid URL for Spark Connect: The URL must start with 'sc://'. Please update the URL to follow the correct format, e.g., 'sc://hostname:port'.")
    if "spark.master" in opciones:
        raise PySparkRuntimeError("CANNOT_CONFIGURE_SPARK_CONNECT_MASTER", f"Spark Connect server and Spark master cannot be configured together: Spark master [{opciones['spark.master']}], Spark Connect [{url}].")
    if SparkSession._activa is not None:
        raise PySparkRuntimeError("SESSION_ALREADY_EXIST", "Cannot start a remote Spark session because there is a regular Spark session already running.")
    c = SparkSession.builder
    for k, v in {**opciones, "spark.master": url if url.startswith("local") else "local[2]"}.items(): c = c.config(k, v)
    SparkSession._remota = SesionRemota(url, c.getOrCreate())
    return SparkSession._remota
