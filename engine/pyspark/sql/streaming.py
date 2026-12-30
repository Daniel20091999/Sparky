"""Lo que se importa de pyspark.sql.streaming: spark.readStream, df.writeStream y las consultas en marcha."""
import abc

from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, Py4JJavaError, PySparkTypeError, PySparkValueError, StreamingQueryException  # noqa: F401
from pyspark.sql import _destinos as De, _flujos as Fl, _fuentes as Fu
from pyspark.sql._ficheros import NOMBRES, OTROS, DataFrameReader, _Opciones
from pyspark.sql._estado import ExpiredTimerInfo, ListState, MapState, StatefulProcessor, StatefulProcessorHandle, TimerValues, TwsTester, ValueState  # noqa: F401
from pyspark.sql._flujos import StreamingQuery, StreamingQueryManager  # noqa: F401


class StreamingQueryListener(abc.ABC):
    """Para vigilar los flujos de una sesión: se pasa a spark.streams.addListener()."""
    @abc.abstractmethod
    def onQueryStarted(self, event): ...
    @abc.abstractmethod
    def onQueryProgress(self, event): ...
    def onQueryIdle(self, event): ...
    @abc.abstractmethod
    def onQueryTerminated(self, event): ...


def _texto(k, v):
    if not isinstance(v, str) or not v.strip(): raise PySparkValueError("VALUE_NOT_NON_EMPTY_STR", f"Value for `{k}` must be a non-empty string, got '{v}'.")
    return v.strip()


class DataStreamReader(DataFrameReader):
    """Como spark.read, pero la tabla que devuelve no tiene fin."""
    def load(self, path=None, format=None, schema=None, **options):
        if format is not None: self.format(format)
        if schema is not None: self.schema(schema)
        self.options(**options)
        if path is not None: _texto("path", path)
        return self._abrir([path] if path is not None else [])

    def _con(self, fmt, path, schema, **o):
        if not isinstance(path, str): raise PySparkTypeError("NOT_STR", f"Argument `path` should be a str, got {type(path).__name__}.")
        return super()._con(fmt, path, schema, **o)

    def parquet(self, path, mergeSchema=None, pathGlobFilter=None, recursiveFileLookup=None, datetimeRebaseMode=None, int96RebaseMode=None):
        return self._con("parquet", path, None, mergeSchema=mergeSchema, pathGlobFilter=pathGlobFilter, recursiveFileLookup=recursiveFileLookup)
    def orc(self, path, mergeSchema=None, pathGlobFilter=None, recursiveFileLookup=None):
        return self._con("orc", path, None, mergeSchema=mergeSchema, pathGlobFilter=pathGlobFilter, recursiveFileLookup=recursiveFileLookup)

    def table(self, tableName):
        from pyspark.sql import _catalogo as K, _expr as X
        t = K.buscar(self._s, X._partir(tableName))
        if t.fmt == "delta": return Fl.tabla_de(Fu.Delta(self._s, t.ruta, dict(self._o)))
        if t.fmt in NOMBRES: return Fl.tabla_de(Fu.Ficheros(self._s, t.fmt, t.ruta, {**dict(self._o), **{k.lower(): str(v) for k, v in t.o.items()}}, t.esq))
        raise NoSimulado(f"Leer como un flujo una tabla {t.fmt}")

    def _abrir(self, rutas, textos=None, cubo=None, tabla=None):
        s, fmt, o = self._s, self._f.lower(), dict(self._o)
        s._viva()
        ruta = rutas[0] if rutas else o.get("path")
        def con_esquema(q):
            if self._esq is not None: raise AnalysisException("", f"{q} source does not support user-specified schema.")
        if fmt == "kafka": con_esquema("kafka"); return Fl.tabla_de(Fu.Kafka(s, o))
        if fmt == "rate": con_esquema("rate"); return Fl.tabla_de(Fu.Rate(s, o))
        if fmt == "delta":
            from pyspark.errors import UnsupportedOperationException
            if self._esq is not None: raise UnsupportedOperationException("_LEGACY_ERROR_TEMP_2242", "DeltaDataSource source does not support user-specified schema.")
            if ruta is None: raise IllegalArgumentException("", "'path' is not specified")
            return Fl.tabla_de(Fu.Delta(s, ruta, o))
        if fmt in OTROS or fmt in ("socket", "rate-micro-batch", "statestore", "jdbc"): raise NoSimulado(f"Leer un flujo con el formato {OTROS.get(fmt, fmt)}")
        if fmt not in NOMBRES:
            raise Py4JJavaError("", f"An error occurred while calling o99.load.\n: org.apache.spark.SparkClassNotFoundException: [DATA_SOURCE_NOT_FOUND] Failed to find the data source: {self._f}. Make sure the provider name is correct and the package is properly registered and compatible with your Spark version. SQLSTATE: 42K02")
        if ruta is None: raise IllegalArgumentException("_LEGACY_ERROR_TEMP_2047", "'path' is not specified.")
        esq = self._esq
        if esq is None:
            if fmt == "text": esq = Fu.texto_solo()
            elif str(s.conf.get("spark.sql.streaming.schemaInference", "false")).lower() == "true":
                r = DataFrameReader(s).format(fmt); r._o = {k: v for k, v in o.items() if k not in Fu.SOLO_FLUJO}
                esq = r._abrir([ruta]).schema
            else:
                raise IllegalArgumentException("_LEGACY_ERROR_TEMP_2048", "Schema must be specified when creating a streaming source DataFrame. If some files already exist in the directory, then depending on the file format you may be able to create "
                                               "a static DataFrame on that directory with 'spark.read.load(directory)' and infer schema from it.")
        return Fl.tabla_de(Fu.Ficheros(s, fmt, ruta, o, esq))

    def __getattr__(self, n):
        if n in ("xml", "changes", "name"): raise NoSimulado(f"spark.readStream.{n}()")
        raise AttributeError(f"'DataStreamReader' object has no attribute '{n}'")


for _n in ("jdbc", "_de_golpe"): setattr(DataStreamReader, _n, property(lambda self, n=_n: DataStreamReader.__getattr__(self, n)))
DataStreamReader.__module__ = "pyspark.sql.streaming.readwriter"


class DataStreamWriter(_Opciones):
    """A dónde va el resultado, qué parte de él se escribe y cada cuánto. No pasa nada hasta start() o toTable()."""
    def __init__(self, df): self._d, self._o, self._f, self._m, self._por, self._n, self._cuando, self._funcion = df, {}, None, "append", [], None, {"tipo": "seguido"}, None

    def outputMode(self, outputMode):
        m = _texto("outputMode", outputMode)
        if m.lower() not in ("append", "complete", "update"): raise IllegalArgumentException("STREAMING_OUTPUT_MODE.INVALID", f"Invalid streaming output mode: {m}. Accepted output modes are 'Append', 'Complete', 'Update'.", "42KDE")
        self._m = m.lower()
        return self

    def format(self, source): self._f = source; return self

    def partitionBy(self, *cols):
        self._por = list(cols[0]) if len(cols) == 1 and isinstance(cols[0], (list, tuple)) else list(cols)
        return self

    def queryName(self, queryName): self._n = _texto("queryName", queryName); return self

    def trigger(self, *, processingTime=None, once=None, continuous=None, availableNow=None, realTime=None):
        dadas = {k: v for k, v in (("processingTime", processingTime), ("once", once), ("continuous", continuous), ("availableNow", availableNow), ("realTime", realTime)) if v is not None}
        if len(dadas) != 1: raise PySparkValueError("ONLY_ALLOW_SINGLE_TRIGGER", "Only a single trigger is allowed.")
        (k, v), = dadas.items()
        if k in ("once", "availableNow"):
            if v is not True: raise PySparkValueError("VALUE_NOT_ALLOWED", f"Value for `{k}` has to be amongst the following values: [True].")
            self._cuando = {"tipo": k}
            return self
        t = Fu.segundos(_texto(k, v))
        self._cuando = {"tipo": "cada" if k == "processingTime" else k, "cada": t}
        return self

    def foreachBatch(self, func): self._funcion = De.PorLotes(func); return self

    def foreach(self, f):
        from pyspark.errors import PySparkAttributeError
        for n in (() if callable(f) else ("process", "open", "close")):
            if n == "process" and not hasattr(f, n) or hasattr(f, n) and not callable(getattr(f, n)):
                raise PySparkAttributeError("ATTRIBUTE_NOT_CALLABLE", f"Provided object for attribute `{n}` in class `f` is not a callable.")
        self._funcion = De.PorFilas(f)
        return self

    def start(self, path=None, format=None, outputMode=None, partitionBy=None, queryName=None, **options):
        self.options(**options)
        if outputMode is not None: self.outputMode(outputMode)
        if partitionBy is not None: self.partitionBy(partitionBy)
        if format is not None: self.format(format)
        if queryName is not None: self.queryName(queryName)
        return self._arranca(De.elige(self, path))

    def toTable(self, tableName, format=None, outputMode=None, partitionBy=None, queryName=None, **options):
        self.options(**options)
        if outputMode is not None: self.outputMode(outputMode)
        if partitionBy is not None: self.partitionBy(partitionBy)
        if format is not None: self.format(format)
        if queryName is not None: self.queryName(queryName)
        return self._arranca(De.en_tabla(self, tableName))

    def _arranca(self, destino):
        self._n = self._n or self._o.get("queryname")
        if self._cuando["tipo"] == "continuous": raise AnalysisException("_LEGACY_ERROR_TEMP_3102", "Continuous processing does not support StreamingRelation operations.;\n" + self._d._fl[0].texto)
        if self._cuando["tipo"] == "realTime": raise NoSimulado("El disparador realTime")
        return Fl.arranca(self._d, destino, self._m, self._o, self._cuando, self._n)

    def __getattr__(self, n):
        if n == "clusterBy": raise NoSimulado("df.writeStream.clusterBy()")
        raise AttributeError(f"'DataStreamWriter' object has no attribute '{n}'")


DataStreamWriter.__module__ = "pyspark.sql.streaming.readwriter"
