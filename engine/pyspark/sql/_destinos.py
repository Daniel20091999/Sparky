"""A dónde escribe un flujo: ficheros, Delta, Kafka, la consola, la memoria o una función tuya. `anade(lote)` guarda un lote."""
import json
import os
import traceback

from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, Py4JJavaError
from pyspark.sql import _expr as X
from pyspark.sql._flujos import Registros
from pyspark.sql._nucleo import DataFrame, SparkSession, _fila


class Destino:
    """`exige`: no arranca sin una carpeta de checkpoint. `filas`: las del último lote, si Spark las cuenta."""
    exige, filas, descripcion = False, None, ""
    def abre(self, q): self.q = q
    def sigue(self, modo): return True          # ¿puede continuar con un checkpoint que ya existe?


class Nada(Destino):
    descripcion = "NoopTable"
    def anade(self, lote): self.filas = len(lote.tabla()._accion(f"lote {lote.n}"))


class Consola(Destino):
    def __init__(self, o): self.n, self.corta = int(o.get("numrows", 20)), o.get("truncate", "true").lower() == "true"
    @property
    def descripcion(self): return f"ConsoleTable[numRows={self.n}, truncate={str(self.corta).lower()}]"

    def anade(self, lote):
        d = lote.tabla()
        fs = d._accion(f"lote {lote.n}")
        self.filas = len(fs)
        print(f"-------------------------------------------\nBatch: {lote.n}\n-------------------------------------------")
        DataFrame(d.sparkSession, d.schema, lambda: [fs], 1, d._plan).show(self.n, self.corta)
        if self.filas > self.n: print()


class Memoria(Destino):
    """Una vista temporal con el nombre de la consulta. Es para probar: todo se queda en el driver."""
    descripcion = "MemorySink"
    def __init__(self, df, nombre): self.d, self.nombre, self.todas = df, nombre, []

    def sigue(self, modo): return modo == "complete"

    def abre(self, q):
        super().abre(q)
        esq = X.copy.copy(self.d.schema); esq.ids = None
        DataFrame(self.d.sparkSession, esq, lambda: [list(self.todas)], 1, lambda: ["LocalTableScan [" + ", ".join(esq.names) + "]"]).createOrReplaceTempView(self.nombre)

    def anade(self, lote):
        fs = lote.tabla()._accion(f"lote {lote.n}")
        self.filas, self.todas = len(fs), (fs if self.q.modo == "complete" else self.todas + fs)


class Ficheros(Destino):
    """Cada lote son ficheros nuevos. `_spark_metadata` apunta cuáles: solo esos cuentan al leer la carpeta."""
    exige = True

    def __init__(self, fmt, ruta, o, por, tabla=None):
        from pyspark.sql._ficheros import _absoluta, _con_file
        self.fmt, self.ruta, self.o, self.por, self.tabla = fmt, _absoluta(ruta), o, por, tabla
        self.descripcion = f"FileSink[{_con_file(self.ruta)}]"

    def anade(self, lote):
        from pyspark.sql._ficheros import DataFrameWriter, _uri
        r = Registros(self.ruta + "/_spark_metadata")
        ns = r.numeros()
        if ns and lote.n <= ns[-1]: return          # ese lote ya se guardó: no se vuelve a escribir
        w = DataFrameWriter(lote.tabla()).format(self.fmt).mode("append").partitionBy(*self.por)
        w._o = {k: v for k, v in self.o.items() if k not in ("path", "checkpointlocation")}
        nuevos = w._guardar(self.ruta, flujo=True)
        antes = [l for _, ls in r.todo() for l in ls]
        suyos = [json.dumps({"path": _uri(f"{self.ruta}/{n}"), "size": os.path.getsize(f"{self.ruta}/{n}"), "isDir": False, "modificationTime": int(os.path.getmtime(f"{self.ruta}/{n}") * 1000), "blockReplication": 1,
                             "blockSize": 33554432, "action": "add"}, separators=(",", ":")) for n in nuevos]
        r.apunta(lote.n, suyos, lambda: antes + suyos)
        if self.tabla:
            if self.tabla.por: self.tabla.partes |= {n.rpartition("/")[0] for n in nuevos}
            self.tabla.tocada()


class Delta(Destino):
    exige = True

    def __init__(self, ruta, o, por, visto=None):
        from pyspark.sql._ficheros import _absoluta
        self.ruta, self.o, self.por = _absoluta(ruta), o, por
        self.descripcion = f"DeltaSink[{visto or ruta}]"

    def anade(self, lote):
        from pyspark.sql import _delta as De
        o = {k: v for k, v in self.o.items() if k not in ("path", "checkpointlocation")} | {"txnappid": self.q.id, "txnversion": str(lote.n)}
        d, todo = De.Diario(self.ruta), self.q.modo == "complete"
        De.volcar(lote.tabla(), d, "overwrite" if todo and d.existe() else "append", o, self.por, "STREAMING UPDATE", {"outputMode": self.q.modo.title(), "queryId": self.q.id, "epochId": str(lote.n)}, flujo=not todo)


class Kafka(Destino):
    exige, descripcion = True, "org.apache.spark.sql.kafka010.KafkaSourceProvider$KafkaTable@5f1c0e4b"
    def __init__(self, o): self.o = o

    def anade(self, lote):
        from pyspark.sql import _kafka
        fs = lote.tabla()._ejecutar(f"lote {lote.n}")
        d = lote.tabla()
        self.filas = sum(map(len, fs))
        _kafka.escribir(DataFrame(d.sparkSession, d.schema, lambda: fs, 1, d._plan), self.o)


class TuFuncion(Exception):
    """Un error dentro de la función de foreachBatch, contado como lo cuenta Spark."""
    def __init__(self, e):
        suyos = [f for f in traceback.extract_tb(e.__traceback__) if "/pyspark/" not in f.filename.replace("\\", "/")]          # solo lo que ha escrito el alumno
        t = "".join(["Traceback (most recent call last):\n", *traceback.format_list(suyos), *traceback.format_exception_only(e)])
        self.corta = f"An exception was raised by the Python Proxy. Return Message: {t}"
        self.causa = f"[FOREACH_BATCH_USER_FUNCTION_ERROR] An error occurred in the user provided function in foreach batch sink. Reason: {self.corta} SQLSTATE: 39000"
        super().__init__(self.causa)


class PorLotes(Destino):
    """foreachBatch: tu función recibe cada lote como una tabla normal, y su número. Trabaja en una copia de la sesión."""
    descripcion = "ForeachBatchSink"
    def __init__(self, f): self.f, self.sesion = f, None

    def abre(self, q):
        super().abre(q)
        s = q.df.sparkSession
        c = self.sesion = SparkSession()
        c._alm, c._globales, c._vistas, c._bd, c.sparkContext = s._alm, s._globales, dict(s._vistas), s._bd, s.sparkContext
        c._propias, c._de_tabla, c.conf._d = dict(s._propias), dict(s._de_tabla), dict(s.conf._d)

    def anade(self, lote):
        try: self.f(lote.tabla(self.sesion), lote.n)
        except NoSimulado: raise
        except Exception as e: raise TuFuncion(e) from e


class PorFilas(Destino):
    """foreach: una función para cada fila, o un objeto con open, process y close."""
    descripcion = "org.apache.spark.sql.execution.streaming.sources.ForeachWriterTable@3a1d5a6f"
    def __init__(self, f): self.f = f

    def anade(self, lote):
        d = lote.tabla()
        ps, f, ns = d._ejecutar(f"lote {lote.n}"), self.f, d.columns
        self.filas = sum(map(len, ps))
        for k, p in enumerate(ps):
            if not hasattr(f, "process"): [f(_fila(ns, x)) for x in p]; continue
            error = None
            try:
                if not hasattr(f, "open") or f.open(k, lote.n): [f.process(_fila(ns, x)) for x in p]
            except Exception as e: error = e; raise
            finally:
                if hasattr(f, "close"): f.close(error)


def elige(w, ruta):
    """El destino que piden format(), foreachBatch() y compañía."""
    from pyspark.sql._ficheros import MARCA, NOMBRES, OTROS
    o, fmt = w._o, w._f.lower() if w._f else "parquet"
    if w._funcion: return w._funcion
    ruta = ruta if ruta is not None else o.get("path")
    if fmt == "memory":
        w._n = w._n or o.get("queryname")
        if not w._n: raise AnalysisException("_LEGACY_ERROR_TEMP_1194", "queryName must be specified for memory sink.")
        return Memoria(w._d, w._n)
    if fmt == "noop": return Nada()
    if fmt == "console": return Consola(o)
    if fmt == "kafka": return Kafka(o)
    if fmt in OTROS or fmt in ("jdbc", "statestore"): raise NoSimulado(f"Escribir un flujo con el formato {OTROS.get(fmt, fmt)}")
    if fmt != "delta" and fmt not in NOMBRES:
        raise Py4JJavaError("", f"An error occurred while calling o99.start.\n: org.apache.spark.SparkClassNotFoundException: [DATA_SOURCE_NOT_FOUND] Failed to find the data source: {w._f}. Make sure the provider name is correct and the package is properly registered and compatible with your Spark version. SQLSTATE: 42K02")
    if ruta is None: raise IllegalArgumentException("_LEGACY_ERROR_TEMP_2047", "'path' is not specified.")
    if fmt == "delta":
        if w._m == "update": raise AnalysisException("DELTA_UNSUPPORTED_OUTPUT_MODE", "Data source org.apache.spark.sql.delta.sources.DeltaDataSource does not support Update output mode")
        return Delta(ruta, o, w._por)
    if w._m != "append": raise AnalysisException("STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE", f"Invalid streaming output mode: {w._m}. This output mode is not supported in Data Source {w._f or 'parquet'}.", "42KDE")
    return Ficheros(fmt, ruta, o, w._por)


def en_tabla(w, nombre):
    """toTable: si la tabla no existe, la crea."""
    from pyspark.sql import _catalogo as K
    from pyspark.sql._ficheros import _con_file, _uri
    s = w._d.sparkSession
    partes, fmt = X._partir(nombre), (w._f or "parquet").lower()
    clave = K.nombre_de(s, partes)
    if clave not in s._alm.tablas:
        if fmt in ("memory", "console", "noop", "kafka"): raise AnalysisException("", f"Table {nombre} does not support streaming write.")
        cs = ", ".join(f"`{f.name}` {f.dataType.sql}" for f in w._d.schema)
        s.sql(f"CREATE TABLE {nombre} ({cs}) USING {fmt}" + (f" PARTITIONED BY ({', '.join(f'`{c}`' for c in w._por)})" if w._por else ""))
    t = s._alm.tablas[clave]
    visto = _uri(t.ruta).replace("file:///", "file:/")
    if t.fmt == "delta": d = Delta(t.ruta, w._o, w._por, visto)
    else: d = Ficheros(t.fmt, t.ruta, w._o, list(t.por), t); d.descripcion = f"FileSink[{visto}]"
    return d
