"""Delta Lake: una carpeta de ficheros Parquet y un diario, `_delta_log`, que dice cuales valen.

Los dos son de verdad: Spark real, con el conector de Delta, abre las tablas que se crean aqui. Cada cambio anade al diario
un fichero JSON numerado, la version, con lo que entra (`add`) y lo que sale (`remove`). Los datos nunca se tocan: cambiar una
fila es escribir otro fichero y apuntarlo. `Foto` es la tabla tal como era en una version.

Lo que no se imita, y avisa: vectores de borrado, renombrar y borrar columnas, columnas calculadas, CLUSTER BY, clones y el
registro de cambios. Tampoco se escriben los resumenes del diario (checkpoints): solo sirven para leerlo mas deprisa.
"""
import datetime as dt
import json
import os
import re
import time
import uuid
from types import SimpleNamespace as Nodo
from urllib.parse import quote, unquote

from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, ParseException, Py4JJavaError, SparkRuntimeException, UnsupportedOperationException
from pyspark.sql import _catalogo as K, _disco as D, _expr as X, _fechas, _memoria as M, _nucleo, _parquet as P
from pyspark.sql._ficheros import Fichero, Lectura, _absoluta, _con_file, _crc
from pyspark.sql._nucleo import Leida, Poda, Registro, Row
from pyspark.sql.types import (ArrayType, BooleanType, DateType, DecimalType, DoubleType, ByteType, IntegerType, LongType, MapType, NullType, NumericType, ShortType, StringType,
                               StructField, StructType, TimestampType, desde_json)

STR, INT, LONG, DOUBLE, BOOL, TS = StringType(), IntegerType(), LongType(), DoubleType(), BooleanType(), TimestampType()
MOTOR = "Apache-Spark/4.3.0 Delta-Lake/4.5.0"
SEMANA = 168


def mal(cond, texto, clase=AnalysisException): raise clase(cond, texto)
def _json(v): return re.sub(r'"@(-?[\d.]+)@"', r"\1", json.dumps(v, separators=(",", ":"), ensure_ascii=False))          # "@7.00@": un decimal, con sus ceros
def _rota(texto):
    """Una fila que rompe una regla de la tabla: PySpark no traduce el error de Java."""
    raise Py4JJavaError("", "An error occurred while calling o99.sql.\n: org.apache.spark.sql.delta.schema.DeltaInvariantViolationException: " + texto)


# ---------------------------------------------------------------- El diario
class FicheroDelta(Fichero):
    """Un fichero de datos tal como esta apuntado: puede que ya no exista."""
    def __init__(self, raiz, a):
        self.ruta, self.tam, self.fecha, self.raiz, self.a = f"{raiz}/{unquote(a['path'])}", a["size"], a["modificationTime"] / 1000, raiz, a
        self.claves = dict(a["partitionValues"])
        self.stats = json.loads(a["stats"]) if a.get("stats") else {}

    @property
    def filas(self): return self.stats.get("numRecords", 0)


class Foto:
    """La tabla en una version."""
    def __init__(self, ruta, v): self.ruta, self.v, self.meta, self.proto, self.adds, self.tumbas, self.cargas = ruta, v, None, None, {}, {}, {}

    def aplicar(self, acciones):
        for k, a in acciones:
            if k == "add": self.adds[a["path"]] = a; self.tumbas.pop(a["path"], None)
            if k == "remove": self.adds.pop(a["path"], None); self.tumbas[a["path"]] = a["deletionTimestamp"]
            if k == "metaData": self.meta = a
            if k == "protocol": self.proto = a
            if k == "txn": self.cargas[a["appId"]] = a["version"]

    def cerrar(self):
        self.campos = json.loads(self.meta["schemaString"])["fields"]
        self.esq = StructType([StructField(f["name"], desde_json(f["type"]), f["nullable"], f["metadata"]) for f in self.campos])
        self.por, self.conf = self.meta["partitionColumns"], self.meta["configuration"]
        self.notas = {f["name"].lower(): f["metadata"]["comment"] for f in self.campos if "comment" in f["metadata"]}
        self.fs = [FicheroDelta(self.ruta, a) for a in self.adds.values()]
        return self

    def reglas(self): return {k[18:]: v for k, v in self.conf.items() if k.startswith("delta.constraints.")}
    def indice(self, n): return next((i for i, f in enumerate(self.esq) if f.name.lower() == n.lower()), None)
    def cabeza(self): return [i for i, f in enumerate(self.esq) if f.name not in self.por]


class Diario:
    def __init__(self, ruta): self.ruta, self.dir = ruta, ruta + "/_delta_log"
    def versiones(self): return sorted(int(n[:20]) for n in os.listdir(self.dir) if re.fullmatch(r"\d{20}\.json", n)) if os.path.isdir(self.dir) else []
    def existe(self): return bool(self.versiones())

    def leer(self, v):
        with open(f"{self.dir}/{v:020d}.json", encoding="utf-8") as f: return [next(iter(json.loads(l).items())) for l in f if l.strip()]

    def info(self, v): return dict(self.leer(v))["commitInfo"]
    def hora(self, v): return self.info(v)["timestamp"]

    def foto(self, v=None):
        vs = self.versiones()
        f = Foto(self.ruta, vs[-1] if v is None else v)
        for x in vs:
            if x <= f.v: f.aplicar(self.leer(x))
        return f.cerrar()

    def apuntar(self, foto, op, params, metricas, acciones=(), meta=None, proto=None, ciego=False, cambia=True, nivel="Serializable", nota=None, antes=(), despues=()):
        """Una version nueva: o esta entera en el diario, o no existe."""
        v = foto.v + 1 if foto else 0
        ahora = max(int(time.time() * 1000), self.hora(foto.v) + 1 if foto else 0)
        info = {"timestamp": ahora, "operation": op, "operationParameters": params, **({"readVersion": foto.v} if foto else {}), "isolationLevel": nivel, "isBlindAppend": ciego, "dataChange": cambia,
                "operationMetrics": {k: str(x) for k, x in metricas.items()}, **({"userMetadata": nota} if nota else {}), "engineInfo": MOTOR, "txnId": str(uuid.uuid4())}
        ls = [("commitInfo", info), *([("metaData", meta)] if meta else []), *([("protocol", proto)] if proto else []), *acciones]
        os.makedirs(self.dir, exist_ok=True)
        with open(f"{self.dir}/{v:020d}.json", "w", encoding="utf-8", newline="\n") as f: f.write("".join(_json({k: a}) + "\n" for k, a in ls))
        M.cambia_delta(self.ruta)          # lo guardado con cache() sale de la version anterior: se calcula otra vez
        return v


def _con_nulos(t):
    """El tipo en JSON. Dentro de listas, mapas y estructuras, Delta admite nulos siempre."""
    if isinstance(t, list): return [_con_nulos(x) for x in t]
    return {k: True if k in ("containsNull", "valueContainsNull", "nullable") else _con_nulos(v) for k, v in t.items()} if isinstance(t, dict) else t


def campo_json(f, nota=None): return {"name": f.name, "type": _con_nulos(f.dataType.jsonValue()), "nullable": f.nullable, "metadata": {**f.metadata, "comment": nota} if nota else f.metadata}


def ficha(campos, por, conf=None, antes=None, descripcion=None):
    """metaData: las columnas, el reparto y los ajustes. La identidad de la tabla no cambia."""
    m = {"id": antes["id"] if antes else str(uuid.uuid4())}
    if d := descripcion or antes and antes.get("description"): m["description"] = d
    return m | {"format": {"provider": "parquet", "options": {}}, "schemaString": _json({"type": "struct", "fields": campos}), "partitionColumns": list(por),
                "configuration": conf if conf is not None else antes["configuration"] if antes else {}, "createdTime": antes["createdTime"] if antes else int(time.time() * 1000)}


PROTO = {"minReaderVersion": 1, "minWriterVersion": 2}


# ---------------------------------------------------------------- Escribir y quitar ficheros
def _dato(v, t):
    """Un minimo o un maximo, como se apunta en el diario."""
    if isinstance(v, dt.datetime): return (v.astimezone(_fechas.zona(_fechas.MAQUINA)) if v.tzinfo else v).isoformat(timespec="milliseconds")
    if isinstance(v, dt.date): return v.isoformat()
    if isinstance(t, DecimalType): return f"@{v:.{t.scale}f}@"
    return v


def _cuentas(esq, idx, filas, solo=None):
    """numRecords, y de las 32 primeras columnas, o de las que diga delta.dataSkippingStatsColumns, el minimo, el maximo y cuantos nulos hay."""
    lo, hi, nulos = {}, {}, {}
    for i in idx[:32] if solo is None else [i for i in idx if esq[i].name.lower() in solo]:
        n, t, vs = esq[i].name, esq[i].dataType, [f[i] for f in filas if f[i] is not None]
        nulos[n] = len(filas) - len(vs)
        if not vs or isinstance(t, (BooleanType, ArrayType, MapType, StructType)) or not isinstance(t, (NumericType, StringType, DateType, TimestampType)): continue
        if isinstance(t, StringType):
            a, b = min(vs), max(vs)
            lo[n], hi[n] = a[:32], b if len(b) <= 32 else b[:32] + "\x7f"
        elif not any(X.es_nan(v) for v in vs): lo[n], hi[n] = _dato(min(vs), t), _dato(max(vs), t)
    return {"numRecords": len(filas), "minValues": lo, "maxValues": hi, "nullCount": nulos}


def escribir(ruta, conf, esq, por, partes, cambia=True, tope=0):
    """Los ficheros nuevos de estas particiones y sus lineas para el diario. Una particion vacia no deja fichero, salvo que no haya ninguna fila."""
    solo = conf.get("delta.dataSkippingStatsColumns")
    solo = solo if solo is None else {c.strip(" `").lower() for c in solo.split(",")}
    idx = [i for i, f in enumerate(esq) if f.name not in por]
    ip = [next(i for i, f in enumerate(esq) if f.name == p) for p in por]
    dentro, sal = StructType([StructField(esq[i].name, esq[i].dataType) for i in idx]), []
    for k, filas in enumerate(partes):
        grupos = {}
        for f in filas: grupos.setdefault(tuple(f[i] for i in ip), []).append(f)
        for v, fs in grupos.items():
            carpeta = "".join(f"{p}={D.escapar(x)}/" for p, x in zip(por, v))
            for j in range(0, len(fs), tope or len(fs)): sal.append(_uno(ruta, carpeta, k, j // (tope or len(fs)), esq, idx, dentro, fs[j:j + (tope or len(fs))], {p: None if x is None else X.texto(x) for p, x in zip(por, v)}, cambia, solo))
    if not sal and not por: sal.append(_uno(ruta, "", 0, 0, esq, idx, dentro, [], {}, cambia, solo))
    return sal


def _uno(ruta, carpeta, k, j, esq, idx, dentro, filas, claves, cambia, solo=None):
    n = f"{carpeta}part-{k:05d}-{uuid.uuid4()}{'.' if carpeta else '-'}c{j:03d}.snappy.parquet"
    b, p = P.escribir(dentro, [tuple(f[i] for i in idx) for f in filas], "snappy", b"PAR1"), f"{ruta}/{n}"
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "wb") as h: h.write(b)
    with open(f"{os.path.dirname(p)}/.{os.path.basename(p)}.crc", "wb") as h: h.write(_crc(b))
    return {"path": quote(n, safe="/=:-_.~"), "partitionValues": claves, "size": len(b), "modificationTime": int(time.time() * 1000), "dataChange": cambia, "stats": _json(_cuentas(esq, idx, filas, solo))}


def quitar(fs, cambia=True, cuentas=None):
    """Las lineas que dan de baja unos ficheros. `cuentas`: None, sin ellas; "filas", solo cuantas; "todo", enteras."""
    ahora, sal = int(time.time() * 1000), []
    for f in fs:
        r = {"path": f.a["path"], "deletionTimestamp": ahora, "dataChange": cambia, "extendedFileMetadata": True, "partitionValues": f.a["partitionValues"], "size": f.a["size"]}
        if cuentas and f.stats: r["stats"] = f.a["stats"] if cuentas == "todo" else _json({"numRecords": f.filas})
        sal.append(r)
    return sal


def _altas(xs): return [("add", a) for a in xs]
def _bajas(xs): return [("remove", a) for a in xs]
def _bytes(xs): return sum(a["size"] for a in xs)


def solo_anadir(foto):
    if str(foto.conf.get("delta.appendOnly", "false")).lower() == "true":
        mal("DELTA_CANNOT_MODIFY_APPEND_ONLY", "This table is configured to only allow appends. If you would like to permit updates or deletes, use 'ALTER TABLE null SET TBLPROPERTIES (delta.appendOnly=false)'.",
            UnsupportedOperationException)


def _regla(t):
    """Una regla como la dibuja Spark: ((a <= 4) AND (NOT (b = 'x')))"""
    def ver(e):
        if isinstance(e, X.Logica): return f"({f' {e.op} '.join(map(ver, e.hijos))})"
        return e.nombre()
    from pyspark.sql._consulta import cambiar as recorrer
    s = ver(recorrer(X.analizar(t), lambda e: X.Col(f"'{e.v}'", True) if isinstance(e, X.Lit) and isinstance(e.v, str) else None))
    return s if s.startswith("(") else f"({s})"


def vigilar(foto, partes):
    """Las reglas de la tabla: NOT NULL y CHECK. Si una fila las rompe, no se escribe nada."""
    fijas = [(i, f.name) for i, f in enumerate(foto.esq) if not f.nullable]
    reglas = [(n, t, X.analizar(t).ligar(foto.esq)) for n, t in foto.reglas().items()]
    if fijas or reglas:
        for f in (f for p in partes for f in p):
            for i, n in fijas:
                if f[i] is None: _rota(f"[DELTA_NOT_NULL_CONSTRAINT_VIOLATED] NOT NULL constraint violated for column: {n}.\n")
            for n, t, e in reglas:
                if e.ev(f) is not True:
                    vs = "\n".join(f" - {foto.esq[i].name} : {X.texto(f[i], 'null')}" for i in dict.fromkeys(c.i for c in e.cols()))
                    _rota(f"[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {n} {_regla(t)} violated by row with values:\n{vs}")
    return partes


# ---------------------------------------------------------------- Leer
class LecturaDelta(Lectura):
    """Una tabla Delta. Sin `v`, cada accion mira la ultima version; con `v`, siempre la misma."""
    def __init__(self, sesion, diario, v=None, foto=None):
        foto = foto or diario.foto(v)
        self._diario, self._v, self._quieta = diario, v, None
        claves = [f for p in foto.por for f in foto.esq if f.name == p]
        super().__init__(sesion, "parquet", {}, StructType([foto.esq[i] for i in foto.cabeza()]), claves, foto.fs)
        for f in self.schema: f.nullable = foto.esq[foto.indice(f.name)].nullable

    @property
    def _fs(self): return self._quieta if self._quieta is not None else self._diario.foto(self._v).fs
    @_fs.setter
    def _fs(self, _): ...

    def solo(self, fs): self._quieta = fs; return self          # leer solo estos ficheros

    def _elegidos(self):
        """El diario ya dice el minimo y el maximo de cada fichero: los que no pueden servir ni se abren."""
        q = self._filtros()
        def cabe(f):
            def limites(i):
                n, t, s = self.schema[i].name, self.schema[i].dataType, f.stats
                if n not in s.get("minValues", {}) or isinstance(t, TimestampType): return None
                return tuple(X.convertir(s[k][n], t) if isinstance(t, (DateType, DecimalType)) else s[k][n] for k in ("minValues", "maxValues"))
            return not q.datos or not q.descarta(limites)
        return [f for f in super()._elegidos() if cabe(f)]

    def _leer(self):
        if not self._hacen_falta() and not self._filtros().datos: return [[Leida((None,) * len(self.schema)) for f in g if not getattr(f, "ini", 0) for _ in range(f.filas)] for g in self._grupos()]          # para contar basta el diario
        try: return super()._leer()
        except SparkRuntimeException as e:          # VACUUM ya borro el fichero
            if e.getCondition() != "FAILED_READ_FILE.FILE_NOT_EXIST": raise
            raise Py4JJavaError("", f"An error occurred while calling o99.collectToPython.\n: org.apache.spark.SparkException: {str(e).replace('file:///', 'file:/')}") from None

    def _dibujo(self): return [re.sub(r"InMemoryFileIndex\(\d+ paths\)", "PreparedDeltaFileIndex(1 paths)", l) for l in super()._dibujo()]


def abierta(sesion, diario, v=None, fs=None):
    """La tabla con sus columnas en el orden en que se crearon: Spark lee las de las carpetas al final."""
    foto = diario.foto(v)
    d = LecturaDelta(sesion, diario, v, foto)
    if fs is not None: d.solo(fs)
    if foto.esq.names == d.columns: return d
    de = dict(zip(d.columns, d._propias()))
    return d._proyectar([de[n] for n in foto.esq.names])


def filas_de(sesion, diario, foto, fs):
    """Las filas de unos ficheros, por particiones, con todas sus columnas y en orden."""
    if not fs: return []
    Poda.pedidas = {}
    return abierta(sesion, diario, foto.v, fs)._partes()


def _cual(diario, o):
    """La version que piden versionAsOf o timestampAsOf."""
    v, t, vs = o.get("versionasof"), o.get("timestampasof"), diario.versiones()
    if v is not None and t is not None: mal("DELTA_ONEOF_IN_TIMETRAVEL", "Please either provide 'timestampAsOf' or 'versionAsOf' for time travel.", IllegalArgumentException)
    if v is not None:
        if not re.fullmatch(r"\s*-?\d+\s*", str(v)): mal("DELTA_TIME_TRAVEL_INVALID_BEGIN_VALUE", "versionAsOf needs to be a valid begin value.", IllegalArgumentException)
        if int(v) not in vs: mal("DELTA_VERSION_NOT_FOUND", f"Cannot time travel Delta table to version {int(v)}. Available versions: [{vs[0]}, {vs[-1]}].")
        return int(v)
    if t is None: return None
    try: i = t if isinstance(t, dt.datetime) else _fechas.leer_instante(str(t))
    except Exception: mal("DELTA_TIMESTAMP_INVALID", f"The provided timestamp ('{t}') cannot be converted to a valid timestamp.")
    return _en_la_hora(diario, i, mal)


def _ms(i): return (i - _fechas.EPOCA) // dt.timedelta(milliseconds=1)
def _instante(ms): return _fechas.EPOCA + dt.timedelta(milliseconds=ms)
def _escrito(i): s = _fechas.escribir(i); return s if "." in s else s + ".0"


def _en_la_hora(diario, i, falla, volver=False):
    vs = diario.versiones()
    hs = [diario.hora(v) for v in vs]
    if _ms(i) < hs[0]:
        if volver: mal("DELTA_CANNOT_RESTORE_TIMESTAMP_EARLIER", f"Cannot restore table to timestamp ({_escrito(i)}) as it is before the earliest version available. Please use a timestamp after ({_escrito(_instante(hs[0]))}).")
        mal("DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION", f"The provided timestamp ({_escrito(i)}) is before the earliest version available to\nthis table ({_escrito(_instante(hs[0]))}). Please use a timestamp after {_fechas.escribir(_instante(hs[0] // 1000 * 1000))}.")
    if _ms(i) > hs[-1]:
        if volver: mal("DELTA_CANNOT_RESTORE_TIMESTAMP_GREATER", f"Cannot restore table to timestamp ({_escrito(i)}) as it is after the latest version available. Please use a timestamp before ({_escrito(_instante(hs[-1]))})")
        mal("DELTA_TIMESTAMP_GREATER_THAN_COMMIT", f"Timestamp {_escrito(i)} is after the table's latest version ({_escrito(_instante(hs[-1]))}). Use a timestamp at or before {_fechas.escribir(_instante(hs[-1] // 1000 * 1000))}.")
    return max(v for v, h in zip(vs, hs) if h <= _ms(i))


def abrir(sesion, rutas, o, esq=None):
    """spark.read.format("delta").load(ruta)"""
    if not rutas: mal("", "'path' is not specified", IllegalArgumentException)
    if len(rutas) > 1: raise NoSimulado("Leer varias tablas Delta a la vez")
    if esq is not None: raise UnsupportedOperationException("", "DeltaDataSource source does not support user-specified schema.")
    if any(k in o for k in ("readchangefeed", "readchangedata")): raise NoSimulado("El registro de cambios de Delta (readChangeFeed)")
    ruta = _absoluta(rutas[0]); d = Diario(ruta)
    if not d.existe():
        if not os.path.exists(ruta): raise AnalysisException("PATH_NOT_FOUND", f"Path does not exist: {rutas[0]}.", "42K03")
        mal("DELTA_TABLE_NOT_FOUND", f"Delta table `{rutas[0]}` doesn't exist.")
    return abierta(sesion, d, _cual(d, o))


# ---------------------------------------------------------------- Escribir un DataFrame
def _arbol(esq): return "root\n" + "".join(f" |-- {f.name}: {f.dataType.nombre} (nullable = true)\n" for f in esq)


def _no_cuadra(foto, partes, consejo=""):
    mal("DELTA_METADATA_MISMATCH", "A metadata mismatch was detected when writing to the Delta table.\n" + "\n".join(partes) + consejo)


def _columnas_validas(ns):
    vistas = set()
    for n in ns:
        if n.lower() in vistas: mal("DELTA_DUPLICATE_COLUMNS_FOUND.DATA", f"Found duplicate column(s): {n.lower()}. The duplicate was found in the data being saved.")
        vistas.add(n.lower())
    if any(c in n for n in ns for c in " ,;{}()\n\t="):
        mal("DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES", "Found invalid character(s) among ' ,;{}()\\n\\t=' in the column names of your schema.\nPlease use other characters and try again.\n"
            "Alternatively, enable Column Mapping to keep using these characters.")


def _mismo_tipo(a, b): return a.jsonValue() == b.jsonValue() if not isinstance(a, (ArrayType, MapType, StructType)) else a.simple == b.simple


def _cabe(a, b):
    """Un entero pequeno entra en una columna INT o SMALLINT. Al reves, no."""
    e = [ByteType, ShortType, IntegerType]
    if type(a) not in e or type(b) not in e: return False
    if e.index(type(a)) > e.index(type(b)): _no_cuadra(None, [f"- A schema mismatch detected when writing to the Delta table.\nCannot store {a.nombre} in a column of type {b.nombre}."])
    return True


def encajar(d, foto, fundir=False, laxo=False):
    """Las filas de d con las columnas de la tabla, emparejadas por nombre. Devuelve (particiones por calcular, campos nuevos). `laxo`: convierte los tipos."""
    de, sobran = dict(zip(map(str.lower, d.columns), d._propias())), []
    for f in d.schema:
        i = foto.indice(f.name)
        if i is None: sobran.append(StructField(f.name, f.dataType))
        elif not laxo and not isinstance(f.dataType, NullType) and not _mismo_tipo(f.dataType, foto.esq[i].dataType) and not _cabe(f.dataType, foto.esq[i].dataType): mal("DELTA_FAILED_TO_MERGE_FIELDS", f"Failed to merge fields '{foto.esq[i].name}' and '{f.name}'")
    if sobran and not fundir:
        _no_cuadra(foto, [f"- A schema mismatch detected when writing to the Delta table (Table ID: {foto.meta['id']}).\nTo enable schema migration using DataFrameWriter or DataStreamWriter, please set: '.option(\"mergeSchema\", \"true\")'.\n"
                          "For other operations, set the session configuration spark.databricks.delta.schema.autoMerge.enabled to \"true\". See the documentation specific to the operation for details.\n",
                          f"Table schema:\n{_arbol(foto.esq)}\n", f"Data schema:\n{_arbol(d.schema)}\n"])
    todas = [*foto.esq, *sobran]
    return d._proyectar([X.Alias(X.Cast(de.get(f.name.lower(), X.Lit(None)), f.dataType), f.name) for f in todas]), sobran


def _vacias(esq):
    if any(isinstance(f.dataType, NullType) for f in esq) and all(isinstance(f.dataType, NullType) for f in esq):
        mal("DELTA_CANNOT_WRITE_EMPTY_SCHEMA.TABLE_ALL_VOID_COLUMNS", "The Delta table is not writable because parts of the schema are not supported.")


def _metricas_alta(xs): return {"numFiles": len(xs), "numOutputRows": sum(json.loads(a["stats"])["numRecords"] for a in xs), "numOutputBytes": _bytes(xs)}


def volcar(d, diario, modo, o, por=(), op=None, params=None, conf=None, descripcion=None, tabla=None, rehacer=False, notas=None, laxo=False, flujo=None):
    """Escribe d en la tabla, que puede no existir todavia. Todo lo que cambia va en una sola version."""
    s = d.sparkSession
    foto, hay = None, diario.existe()
    if ("txnappid" in o) != ("txnversion" in o): mal("DELTA_INVALID_IDEMPOTENT_WRITES_OPTIONS.MISSING_DATAFRAME_WRITE_OPTIONS", "Invalid options for idempotent DataFrame writes: Both txnVersion and txnAppId must be specified for idempotent DataFrame writes.", IllegalArgumentException)
    firma = {"appId": o["txnappid"], "version": int(o["txnversion"]), "lastUpdated": int(time.time() * 1000)} if "txnappid" in o else None
    esq, por = StructType([StructField(f.name, f.dataType) for f in d.schema]), list(por)
    _columnas_validas(esq.names); _vacias(esq)
    texto_modo = {"error": "ErrorIfExists", "append": "Append", "overwrite": "Overwrite", "ignore": "Ignore"}[modo]
    nuevas = [next((f.name for f in esq if f.name.lower() == p.lower()), p) for p in por]
    if faltan := [p for p in nuevas if p not in esq.names]: mal("DELTA_PARTITION_COLUMN_NOT_FOUND", f"Partition column `{faltan[0]}` not found in schema [{', '.join(esq.names)}]")
    if nuevas and len(nuevas) == len(esq): raise AnalysisException("ALL_PARTITION_COLUMNS_NOT_ALLOWED", "Cannot use all columns for partition columns.", "KD005")
    si = lambda k: str(o.get(k, "false")).lower() == "true"
    donde, tope, meta = o.get("replacewhere"), int(o.get("maxrecordsperfile", 0)), None
    dinamico = o.get("partitionoverwritemode", s.conf.get("spark.sql.sources.partitionOverwriteMode", "static")).lower() == "dynamic" and not donde
    extra = {}
    if hay:
        foto = diario.foto()
        if firma and foto.cargas.get(firma["appId"], -1) >= firma["version"]: return          # esa carga ya se hizo
        if por and nuevas != foto.por and not (modo == "overwrite" and (si("overwriteschema") or rehacer)):
            _no_cuadra(foto, [f"- Partition columns do not match the partition columns of the table.\nGiven: {_entre(nuevas)}\nTable: {_entre(foto.por)}\n"],
                       "\n- To overwrite your schema or change partitioning, please set: '.option(\"overwriteSchema\", \"true\")'.\nNote that the schema can't be overwritten when using 'replaceWhere'." if modo == "overwrite" else "")
        if modo == "overwrite" and (si("overwriteschema") or rehacer):
            meta = ficha([campo_json(f, (notas or {}).get(f.name.lower())) for f in esq], nuevas if por or rehacer else [], conf if rehacer else None, foto.meta, descripcion)
            if meta["schemaString"] == foto.meta["schemaString"] and meta["partitionColumns"] == foto.por and not rehacer: meta = None
            destino, r = Nodo(ruta=diario.ruta, esq=esq, por=meta["partitionColumns"] if meta else foto.por), d
            if si("overwriteschema"): extra["canOverwriteSchema"] = True
        else:
            fundir = si("mergeschema") or s.conf.get("spark.databricks.delta.schema.autoMerge.enabled", "false") == "true"
            r, sobran = encajar(d, foto, fundir, laxo)
            if sobran: meta = ficha(foto.campos + [campo_json(f) for f in sobran], foto.por, None, foto.meta)
            destino = Nodo(ruta=diario.ruta, esq=StructType([*foto.esq, *sobran]), por=foto.por)
            if si("mergeschema"): extra["canMergeSchema"] = True
        viejas = foto.fs if modo == "overwrite" else []
        if viejas: solo_anadir(foto)
    else:
        meta = ficha([campo_json(f, (notas or {}).get(f.name.lower())) for f in esq], nuevas, conf, None, descripcion)
        destino, r, viejas = Nodo(ruta=diario.ruta, esq=esq, por=nuevas), d, []
        if donde: donde = None
    partes = r._ejecutar("write")
    if hay and not (rehacer and modo == "overwrite"): vigilar(Nodo(esq=destino.esq, reglas=foto.reglas), partes)
    copiadas, metr = [], {}
    if donde:
        e = X.analizar(donde).ligar(destino.esq)
        for f in (f for p in partes for f in p):
            if e.ev(f) is not True:
                vs = "\n".join(f" - {destino.esq[i].name} : {X.texto(f[i], 'null')}" for i in dict.fromkeys(c.i for c in e.cols()))
                mal("DELTA_REPLACE_WHERE_MISMATCH.INVARIANT_VIOLATION", f"Written data does not conform to partial table overwrite condition or constraint '{donde}'. [DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint EXPRESSION({_predicado(e, True)}) ({donde}) "
                    f"violated by row with values:\n{vs}\n")
        viejas, copiadas, borradas = _tocadas(s, diario, foto, e)
        metr = {"numRemovedFiles": len(viejas), "numRemovedBytes": sum(f.tam for f in viejas), "numCopiedRows": sum(map(len, copiadas)), "numAddedChangeFiles": 0, "numDeletedRows": borradas}
        extra["predicate"] = donde
    suya = (meta or foto.meta)["configuration"]
    altas = escribir(diario.ruta, suya, destino.esq, destino.por, partes, True, tope)
    if dinamico and modo == "overwrite" and hay and foto.por:
        claves = [a["partitionValues"] for a in altas]
        viejas = [f for f in viejas if f.a["partitionValues"] in claves]; extra["isDynamicPartitionOverwrite"] = True
    if modo == "overwrite" and not donde: metr = {"numRemovedFiles": len(viejas), "numRemovedBytes": sum(f.tam for f in viejas)}
    m = _metricas_alta(altas)
    if any(copiadas): altas = altas + escribir(diario.ruta, suya, destino.esq, destino.por, copiadas)
    m = {"numFiles": len(altas), **metr, "numOutputRows": m["numOutputRows"], "numOutputBytes": _bytes(altas)}
    if flujo is not None: m = {"numRemovedFiles": len(viejas), "numAddedFiles": len(altas), "numOutputRows": m["numOutputRows"], "numOutputBytes": m["numOutputBytes"]}
    if op is None: op, params = "WRITE", {"mode": texto_modo, "partitionBy": _json(nuevas), **extra}
    diario.apuntar(foto, op, params, m, ([("txn", firma)] if firma else []) + _altas(altas) + _bajas(quitar(viejas, True, "filas" if donde else None)), meta, None if hay else PROTO, ciego=modo != "overwrite" if flujo is None else flujo, nota=o.get("usermetadata"))


def _entre(ns): return "[" + ", ".join(f"`{n}`" for n in ns) + "]"


def guardar(w, path):
    """df.write.format("delta").save(ruta)"""
    if path is None: mal("", "'path' is not specified", IllegalArgumentException)
    if w._cubo: raise AnalysisException("", "'save' does not support bucketBy right now.")
    ruta, m = _absoluta(path), w._m
    diario = Diario(ruta)
    hay = diario.existe()
    if hay and m == "error": mal("DELTA_PATH_EXISTS", f"Cannot write to already existent path {_con_file(ruta)} without setting OVERWRITE = 'true'.")
    if hay and m == "ignore": return
    volcar(w._d, diario, m, w._o, w._por)


# ---------------------------------------------------------------- Las tablas con nombre
class TablaDelta(K.Tabla):
    """La ficha del catalogo apenas dice nada: columnas, reparto y ajustes estan en el diario."""
    def __init__(self, base, nombre, ruta, tipo):
        self.diario = Diario(ruta)
        super().__init__(base, nombre, "delta", {}, StructType([]), ruta, tipo)

    def _del_diario(que):
        return property(lambda s: que(s.diario.foto()) if s.diario.existe() else StructType([]), lambda s, v: None)
    esq, por, notas = _del_diario(lambda f: f.esq), property(lambda s: [], lambda s, v: None), _del_diario(lambda f: f.notas)
    nota = _del_diario(lambda f: f.meta.get("description"))
    props = _del_diario(lambda f: dict(sorted({**f.conf, "delta.minReaderVersion": str(f.proto["minReaderVersion"]), "delta.minWriterVersion": str(f.proto["minWriterVersion"])}.items())))
    del _del_diario

    def leer(self, sesion, o=None):
        self.diario.ruta, self.diario.dir = self.ruta, self.ruta + "/_delta_log"
        d = abierta(sesion, self.diario, _cual(self.diario, o or {}))
        d._nombre = self.clave
        return d


def _nueva(por, desc, gestionada, props): return {"partitionBy": _json(list(por)), "clusterBy": "[]", "description": desc, "isManaged": str(gestionada).lower(), "properties": _json(props)}


def _sitio(s, base, n, hay, ruta):
    if hay and not ruta: return hay.ruta, hay.tipo
    raiz = s._alm.ruta_de(base)
    return (K.en_almacen(ruta, raiz), "EXTERNAL") if ruta else (f"{raiz}/{n}", "MANAGED")


def guardar_tabla(w, base, n, hay):
    """df.write.format("delta").saveAsTable(nombre), cuando no es append."""
    s, o = w._d.sparkSession, {k: v for k, v in w._o.items() if k != "path"}
    suya = hay if hay and hay.fmt == "delta" else None
    ruta, tipo = _sitio(s, base, n, suya, w._o.get("path"))
    if hay and not suya: s._alm.quitar(hay)
    diario = Diario(ruta)
    if not suya and tipo == "MANAGED" and os.path.isdir(ruta) and os.listdir(ruta): K._ocupada(K.cita(["spark_catalog", base, n]), ruta)
    if suya and w._m == "overwrite":
        volcar(w._d, diario, "overwrite", o, w._por, "CREATE OR REPLACE TABLE AS SELECT", _nueva(w._por, None, tipo == "MANAGED", {}) | {"isV1SaveAsTableOverwrite": True}
               | ({"canOverwriteSchema": True} if str(o.get("overwriteschema", "")).lower() == "true" else {}))
    else: volcar(w._d, diario, w._m if diario.existe() else "error", o, w._por, "CREATE TABLE AS SELECT", _nueva(w._por, None, tipo == "MANAGED", {}))
    t = suya or TablaDelta(base, n, ruta, tipo)
    s._alm.poner(t)
    return t


def crear(s, n, base, nom, hay):
    """CREATE [OR REPLACE] TABLE ... USING DELTA"""
    from pyspark.sql import _consulta
    largo = K.cita(["spark_catalog", base, nom])
    if n.cubo or n.defectos: raise NoSimulado("CLUSTERED BY y DEFAULT en una tabla Delta")
    if hay and n.calla: return
    if hay and not n.cambia: K.malo("TABLE_OR_VIEW_ALREADY_EXISTS", K.cita([base, nom]))
    suya = hay if hay and hay.fmt == "delta" else None
    ruta, tipo = _sitio(s, base, nom, suya, n.ruta or next((v for k, v in n.opc.items() if k.lower() == "path"), None))
    if hay and not suya: s._alm.quitar(hay)
    diario, props = Diario(ruta), {k: v for k, v in n.props.items()}
    _ajustes(props)
    if not suya and tipo == "MANAGED" and os.path.isdir(ruta) and os.listdir(ruta): K._ocupada(largo, ruta)
    gest, orden = tipo == "MANAGED", "CREATE OR REPLACE TABLE" if n.cambia else "CREATE TABLE"
    if n.q:
        d = _consulta.Plan(s).consulta(n.q)
        volcar(d, diario, "overwrite" if diario.existe() else "error", {}, n.por, orden + " AS SELECT", _nueva(n.por, n.nota, gest, props), props, n.nota, rehacer=diario.existe())
    elif n.esq is None:
        if not diario.existe(): mal("DELTA_SCHEMA_NOT_SET", "Table schema is not set.  Write data into it or use CREATE TABLE to set the schema.")
    elif not diario.existe() or n.cambia:
        _columnas_validas(n.esq.names)
        for p in n.por:
            if p.lower() not in map(str.lower, n.esq.names): mal("DELTA_PARTITION_COLUMN_NOT_FOUND", f"Partition column `{p}` not found in schema [{', '.join(n.esq.names)}]")
        foto = diario.foto() if diario.existe() else None
        m = ficha([campo_json(f, n.notas.get(f.name.lower())) for f in n.esq], n.por, props, foto and foto.meta, n.nota)
        bajas = quitar(foto.fs) if foto else []
        diario.apuntar(foto, orden, _nueva(n.por, n.nota, gest, props), {}, _bajas(bajas), m, None if foto else PROTO, ciego=not foto, cambia=False)
    s._alm.poner(suya or TablaDelta(base, nom, ruta, tipo))


def grabar(t, d, pisa, por_partes=False):
    """INSERT INTO, INSERT OVERWRITE e insertInto(): d ya trae las columnas de la tabla."""
    volcar(d, t.diario, "overwrite" if pisa else "append", {"partitionoverwritemode": "dynamic" if por_partes else "static"}, laxo=True)
    t.tocada()


def vaciar(t, n):
    """TRUNCATE TABLE"""
    if n.spec: mal("DELTA_TRUNCATE_TABLE_PARTITION_NOT_SUPPORTED", "Operation not allowed: TRUNCATE TABLE on Delta tables does not support partition predicates; use DELETE to delete specific partitions or rows.")
    foto = t.diario.foto()
    solo_anadir(foto)
    t.diario.apuntar(foto, "TRUNCATE", {}, {"numRemovedFiles": len(foto.fs), "numRemovedBytes": sum(f.tam for f in foto.fs)}, _bajas(quitar(foto.fs)))
    t.tocada()


def anadir(w, t):
    """saveAsTable en modo append."""
    volcar(w._d, t.diario, "append", w._o, w._por)
    t.tocada()


# ---------------------------------------------------------------- ALTER TABLE
_SIN = {"delta.columnMapping.mode": "Renombrar y borrar columnas en Delta (delta.columnMapping.mode)", "delta.enableChangeDataFeed": "El registro de cambios de Delta (delta.enableChangeDataFeed)",
        "delta.enableDeletionVectors": "Los vectores de borrado de Delta (delta.enableDeletionVectors)"}


def _ajustes(props):
    for k, v in props.items():
        if k in _SIN and str(v).lower() not in ("false", "none"): raise NoSimulado(_SIN[k])


def alterar(s, t, n):
    diario = t.diario; foto = diario.foto()
    campos, conf = [dict(f, metadata=dict(f["metadata"])) for f in foto.campos], dict(foto.conf)
    def apunta(op, params, ciego=True, proto=None): diario.apuntar(foto, op, params, {}, (), ficha(campos, foto.por, conf, foto.meta), proto, ciego=ciego, cambia=False); t.tocada()
    def busca(c):
        i = foto.indice(c)
        return campos[i] if i is not None else X.no_resuelta([c], foto.esq)
    if n.hace == "no":
        que = "DROP COLUMN" if n.op == "DROP COLUMN" else "Column rename"
        mal(f"DELTA_UNSUPPORTED_{'DROP' if n.op == 'DROP COLUMN' else 'RENAME'}_COLUMN.ENABLE_COLUMN_MAPPING", f"{que} is not supported for your Delta table. Enable Column Mapping on your Delta table with mapping mode 'name' by running:\n"
            "ALTER TABLE table_name SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name').\nIf your table is not on the required protocol version it will be upgraded. Column mapping requires at least protocol (2, 5).")
    if n.hace == "columnas":
        nuevas = []
        for f in n.esq:
            if foto.indice(f.name) is not None:
                dibujo = ", ".join(f"{c.name}: {c.dataType.sql}" + (f" COMMENT '{foto.notas[c.name.lower()]}'" if c.name.lower() in foto.notas else "") for c in foto.esq)
                raise AnalysisException("FIELD_ALREADY_EXISTS", f'Cannot add column, because `{f.name}` already exists in "STRUCT<{dibujo}>".', "42710")
            nuevas.append(campo_json(f, n.notas.get(f.name.lower())))
        campos += nuevas
        return apunta("ADD COLUMNS", {"columns": _json([{"column": c} for c in nuevas])})
    if n.hace == "nota": c = busca(n.col); c["metadata"]["comment"] = n.nota; return apunta("CHANGE COLUMN", {"column": _json(c)})
    if n.hace == "nulos":
        c = busca(n.col)
        if not n.admite and c["nullable"]: raise AnalysisException("", f"Cannot change nullable column to non-nullable: {c['name']}.; line 1 pos 0;")
        c["nullable"] = n.admite; return apunta("CHANGE COLUMN", {"column": _json(c)})
    if n.hace == "props": _ajustes(n.props); conf.update({k: X.texto(v) for k, v in n.props.items()}); return apunta("SET TBLPROPERTIES", {"properties": _json(n.props)})
    if n.hace == "sin_props":
        for k in n.props: conf.pop(k, None)
        return apunta("UNSET TBLPROPERTIES", {"properties": _json(list(n.props)), "ifExists": n.calla})
    if n.hace == "regla":
        k = f"delta.constraints.{n.nombre.lower()}"
        if k in conf: mal("DELTA_CONSTRAINT_ALREADY_EXISTS", f"Constraint '{n.nombre}' already exists. Please delete the old constraint first.\nOld constraint:\n{conf[k]}")
        e = X.analizar(n.expr).ligar(foto.esq)
        if not isinstance(e.t, BooleanType): mal("DELTA_NON_BOOLEAN_CHECK_CONSTRAINT", f"CHECK constraint '{n.nombre}' ({n.expr}) should be a boolean expression.")
        if rotas := sum(e.ev(f) is not True for p in filas_de(s, diario, foto, foto.fs) for f in p): mal("DELTA_NEW_CHECK_CONSTRAINT_VIOLATION", f"{rotas} rows in {t.punto} violate the new CHECK constraint ({n.expr})")
        conf[k] = n.expr
        return apunta("ADD CONSTRAINT", {"name": n.nombre, "expr": n.expr}, False, {"minReaderVersion": 1, "minWriterVersion": 3} if foto.proto["minWriterVersion"] < 3 else None)
    if n.hace == "sin_regla":
        k = f"delta.constraints.{n.nombre.lower()}"; antes = conf.pop(k, None)
        if antes is None and not n.calla:
            mal("DELTA_CONSTRAINT_DOES_NOT_EXIST", f"Cannot drop nonexistent constraint {n.nombre} from table {K.cita([t.base, t.nombre])}. To avoid throwing an error, provide the parameter IF EXISTS or set the SQL session configuration "
                "spark.databricks.delta.constraints.assumesDropIfExists.enabled to true.")
        return apunta("DROP CONSTRAINT", {"name": n.nombre, **({"expr": antes} if antes else {}), "existed": antes is not None})
    if n.hace == "renombrar": return False
    raise NoSimulado("Ese ALTER TABLE en una tabla Delta")


# ---------------------------------------------------------------- UPDATE y DELETE
def _predicado(e, suelta=False):
    """La condicion como la apunta el diario: (cuenta#12 = ES01). Con `suelta`, sin buscar aun la columna: ('cuenta = ES01)"""
    return D._de_carpeta(e.cambiar(lambda c: _numerada(c, f"'{c.titulo()}" if suelta else f"{c.titulo()}#{c.i + 1}")))


def _numerada(c, nombre):
    n = X.Col(nombre, True); n.t, n.i, n.camino = c.t, c.i, c.camino
    return n


def _condicion(e, d, que, largo):
    """Prepara y liga una condicion sobre la tabla."""
    from pyspark.sql import _consulta as Q
    if any(isinstance(x, Q.Subconsulta) for x in e.arbol()):
        l = e.ligar(d.schema)
        mal("DELTA_UNSUPPORTED_SUBQUERY", f"Subqueries are not supported in the {que} (condition = {Q.con_tabla(e, d.schema).replace('`', '')}).")
    l = e.ligar(d.schema)
    if not isinstance(l.t, BooleanType):
        raise AnalysisException("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", f'Cannot resolve "{e.nombre()}" due to data type mismatch: Filter expression "{e.nombre()}" of type "{l.t.sql}" is not a boolean.', "42K09")
    return l


def _tocadas(s, diario, foto, e):
    """(ficheros con alguna fila que cumple e, las filas que se quedan, cuantas la cumplen)"""
    tocan, quedan, n = [], [], 0
    for f in _candidatos(s, diario, foto, e):
        filas = [x for p in filas_de(s, diario, foto, [f]) for x in p]
        si = [e.ev(x) is True for x in filas]
        if any(si): tocan.append(f); n += sum(si); quedan.append([x for x, y in zip(filas, si) if not y])
    return tocan, [[x for p in quedan for x in p]] if any(quedan) else [], n


def _candidatos(s, diario, foto, e):
    """Los ficheros que pueden tener filas que cumplan e, segun el diario."""
    d = LecturaDelta(s, diario, foto.v, foto).solo(foto.fs)
    pos = {n: i for i, n in enumerate(d.columns)}
    def mueve(c): n = X.Col(foto.esq[c.i].name, True); n.t, n.i, n.camino = c.t, pos[foto.esq[c.i].name], c.camino; return n
    d._conds = [x.cambiar(mueve) for x in D.partes_y(e)]
    return d._elegidos()


def _metricas_cambio(bajas, altas, copiadas, t0, **mas):
    ms = int((time.time() - t0) * 1000)
    return {"numRemovedFiles": len(bajas), "numRemovedBytes": sum(f.tam for f in bajas), "numCopiedRows": copiadas, "numDeletionVectorsAdded": 0, "executionTimeMs": ms, "numDeletionVectorsUpdated": 0,
            "numAddedFiles": len(altas), "numDeletionVectorsRemoved": 0, "numAddedChangeFiles": 0, **mas, "scanTimeMs": ms, "numAddedBytes": _bytes(altas), "rewriteTimeMs": 0}


def borrar(s, diario, cond, alias=None, largo=""):
    """DELETE: vuelve a escribir los ficheros afectados sin las filas que sobran."""
    foto, t0 = diario.foto(), time.time()
    d = con_alias(abierta(s, diario, foto.v), alias)
    e = cond is not None and _condicion(cond, d, "DELETE", largo)
    solo_anadir(foto)
    if not e:
        n, bajas, altas, quedan, solas = sum(f.filas for f in foto.fs), foto.fs, [], [], True
    else:
        solas = bool(e.cols()) and all(foto.esq[c.i].name in foto.por for c in e.cols())          # solo mira la carpeta: no hace falta abrir nada
        bajas, quedan, n = _tocadas(s, diario, foto, e)
        altas = []
        if bajas and not solas:
            r = [[x for x in p if e.ev(x) is not True] for p in filas_de(s, diario, foto, bajas)]
            altas = escribir(diario.ruta, foto.conf, foto.esq, foto.por, r) if any(r) else []
    Registro.job("delete", 1, max(1, len(bajas)))
    if bajas:
        m = _metricas_cambio(bajas, altas, sum(map(len, quedan)), t0, numDeletedRows=n)
        diario.apuntar(foto, "DELETE", {"predicate": _json([_predicado(e)] if e else ["true"])}, m, _bajas(quitar(bajas, True, "filas" if solas else None)) + _altas(altas))
    return n


def _asignaciones(cambios, d, foto, que, resolver):
    """{posicion en la tabla: expresion ligada}, a partir de {columna: Expr}."""
    sal, vistas = {}, []
    for c, e in cambios:
        partes = X._partir(c)
        i = foto.indice(partes[-1]) if len(partes) <= 4 else None
        if i is None: resolver(partes, None)
        if i in sal: vistas.append(i)
        else: sal[i] = None
        try: l = X.Cast(e, foto.esq[i].dataType).ligar(d)
        except AnalysisException as x:
            if not x.getCondition().startswith("UNRESOLVED_COLUMN"): raise
            resolver(None, x, e); raise
        sal[i] = l
    if vistas: mal("DELTA_CONFLICT_SET_COLUMN", f"There is a conflict from these SET columns: {_entre([foto.esq[i].name for i in vistas for _ in (0, 1)])}.")
    return sal


def cambiar(s, diario, cond, cambios, alias=None, largo=""):
    """UPDATE: vuelve a escribir los ficheros que tienen alguna fila afectada."""
    foto, t0 = diario.foto(), time.time()
    d = con_alias(abierta(s, diario, foto.v), alias)
    def resolver(partes, x, e=None):
        if partes: X.no_resuelta(partes, StructType(d.schema.fields))
    ps = _asignaciones(cambios, d.schema, foto, "UPDATE", resolver)
    e = _condicion(cond, d, "UPDATE", largo) if cond is not None else None
    solo_anadir(foto)
    if e is None: bajas, n = foto.fs, sum(f.filas for f in foto.fs)
    else: bajas, _, n = _tocadas(s, diario, foto, e)
    Registro.job("update", 1, max(1, len(bajas)))
    if bajas:
        r = [[tuple(ps[i].ev(x) if i in ps else v for i, v in enumerate(x)) if e is None or e.ev(x) is True else x for x in p] for p in filas_de(s, diario, foto, bajas)]
        vigilar(foto, r)
        altas = escribir(diario.ruta, foto.conf, foto.esq, foto.por, r)
        m = _metricas_cambio(bajas, altas, sum(map(len, r)) - n, t0, numUpdatedRows=n)
        diario.apuntar(foto, "UPDATE", {"predicate": _json([_predicado(e)] if e else [])}, m, _altas(altas) + _bajas(quitar(bajas)))
    return n


def con_alias(d, alias): return d.alias(alias) if alias else d


# ---------------------------------------------------------------- MERGE
ACCION = {"update": "UPDATE", "insert": "INSERT", "delete": "DELETE"}
_FILAS = ("matched", "not_matched", "not_matched_by_source")


def _clausulas(cs, sesion_sql=False):
    if not cs: mal("DELTA_MERGE_MISSING_WHEN", "There must be at least one WHEN clause in a MERGE statement.")
    for tipo, nombre, cond in (("matched", "MATCHED", "MATCHED"), ("not_matched", "NOT MATCHED", "NOT_MATCHED"), ("not_matched_by_source", "NOT MATCHED BY SOURCE", "NOT_MATCHED_BY_SOURCE")):
        suyas = [c for c in cs if c.tipo == tipo]
        if any(c.cond is None for c in suyas[:-1]):
            if sesion_sql: raise ParseException(f"NON_LAST_{cond}_CLAUSE_OMIT_CONDITION", f"When there are more than one {nombre} clauses in a MERGE statement, only the last {nombre} clause can omit the condition.", "42613")
            mal(f"DELTA_NON_LAST_{cond}_CLAUSE_OMIT_CONDITION", f"When there are more than one {nombre} clauses in a MERGE statement, only the last {nombre} clause can omit the condition{"" if tipo == "not_matched" else "."}")


def mezclar(s, diario, alias, origen, cond, clausulas, evoluciona=False, sesion_sql=False):
    """MERGE. Cada fila de la tabla busca su pareja en `origen`; la primera clausula que cumple decide que se hace con ella."""
    from pyspark.sql._unir import _juntas
    _clausulas(clausulas, sesion_sql)
    foto, t0 = diario.foto(), time.time()
    d = con_alias(abierta(s, diario, foto.v), alias)
    nt, no = len(foto.esq), len(origen.columns)
    campos = list(foto.esq)
    if evoluciona:
        hacen = [c.que for c in clausulas if c.cambios == "*"]
        campos += [StructField(f.name, f.dataType) for f in origen.schema if hacen and foto.indice(f.name) is None]
    destino = Nodo(esq=StructType(campos), indice=lambda n: next((i for i, f in enumerate(campos) if f.name.lower() == n.lower()), None))
    junta = _juntas(d, origen, "inner")
    def nombres(esq): return ", ".join(".".join(X._calif(esq, k)).replace("`", "") for k in range(len(esq)))
    def solo(d_): e = StructType(d_.schema.fields); e.quals, e.ids = d_.schema.quals, d_.schema.ids; return e
    vista = {"matched": junta, "not_matched": solo(origen), "not_matched_by_source": solo(d)}
    def ligar(e, esq, donde):
        try: return e.ligar(esq)
        except AnalysisException as x:
            if not x.getCondition().startswith("UNRESOLVED_COLUMN"): raise
            c = next(c for c in e.cols() if _falta(c, esq))
            mal("DELTA_MERGE_UNRESOLVED_EXPRESSION", f"Cannot resolve {'.'.join(c.partes)} in {donde} given columns {nombres(esq)}.")
    on = ligar(cond, junta, "search condition")
    listas = []
    for c in clausulas:
        esq, donde, mueve = vista[c.tipo], f"{ACCION[c.que]} clause", nt if c.tipo == "not_matched" else 0
        def corre(l): return D.desplazar(l, -mueve) if mueve else l
        r = Nodo(tipo=c.tipo, que=c.que, cond=c.cond is not None and corre(ligar(c.cond, esq, f"{ACCION[c.que]} condition")), ps={}, orig=c)
        if c.que != "delete":
            cambios = c.cambios
            if cambios == "*":
                de = {f.name.lower(): k for k, f in enumerate(origen.schema)}
                for i, f in enumerate(campos):
                    if f.name.lower() not in de:
                        if evoluciona: continue
                        mal("DELTA_MERGE_UNRESOLVED_EXPRESSION", f"Cannot resolve {f.name} in {donde} given columns {nombres(origen.schema)}.")
                    x = X.Col(origen.columns[de[f.name.lower()]], True); x.i, x.camino, x.t = nt + de[f.name.lower()], [], origen.schema[de[f.name.lower()]].dataType
                    r.ps[i] = _ligada(x, f.dataType)
            else:
                vistas = set()
                for n, e in cambios:
                    i = destino.indice(X._partir(n)[-1])
                    if i is None: mal("DELTA_MERGE_UNRESOLVED_EXPRESSION", f"Cannot resolve {n} in {donde} given columns {nombres(d.schema)}.")
                    if i in vistas: mal("DELTA_DUPLICATE_COLUMNS_ON_INSERT" if c.que == "insert" else "DELTA_CONFLICT_SET_COLUMN", f"There is a conflict from these SET columns: {_entre([campos[i].name] * 2)}.")
                    vistas.add(i); r.ps[i] = corre(ligar(X.Cast(e, campos[i].dataType), esq, donde))
        listas.append(r)
    if any(c.que != "insert" for c in clausulas): solo_anadir(foto)

    otras = [f for p in origen._ejecutar("merge") for f in p]
    parejas = _parejas(on, nt, otras)
    def elige(tipo, f): return next((c for c in listas if c.tipo == tipo and (not c.cond or c.cond.ev(f) is True)), None)
    con_pareja = [c for c in listas if c.tipo == "matched"]
    sola = len(con_pareja) == 1 and con_pareja[0].que == "delete" and not con_pareja[0].cond          # borrar dos veces la misma fila no es ambiguo
    tipos = {c.tipo for c in listas}; siempre = tipos == {"matched", "not_matched"}          # con las dos clases, Delta reescribe todo fichero con alguna pareja, aunque nadie cambie
    usadas, bajas, salen, cuenta = set(), [], [], dict.fromkeys(("act", "bor", "act_src", "bor_src", "cop"), 0)
    vacio, relleno = (None,) * no, (None,) * (len(campos) - nt)
    def aplicada(c, f, base): return tuple(c.ps[i].ev(f) if i in c.ps else v for i, v in enumerate(base))
    for fich in foto.fs:
        toca, suyas, cop = False, [], 0
        for x in (tuple(x) for p in filas_de(s, diario, foto, [fich]) for x in p):
            js = parejas(x); usadas.update(js)
            valen = [(k, elige("matched", x + tuple(otras[k]))) for k in js]
            valen = [(k, c) for k, c in valen if c]
            if len(js) > 1 and con_pareja and not sola:
                mal("DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE", "Cannot perform Merge as multiple source rows matched and attempted to modify the same\ntarget row in the Delta table in possibly conflicting ways. By SQL semantics of Merge,\n"
                    "when multiple source rows match on the same target row, the result may be ambiguous\nas it is unclear which source row should be used to update or delete the matching\ntarget row. You can preprocess the source table to eliminate the "
                    "possibility of\nmultiple matches. Please refer to\nhttps://docs.delta.io/latest/delta-update.html#upsert-into-a-table-using-merge", UnsupportedOperationException)
            c, f, sufijo = (valen[0][1], x + tuple(otras[valen[0][0]]), "") if valen else (elige("not_matched_by_source", x + vacio) if not js else None, x + vacio, "_src")
            if js and siempre: toca = True
            if c is None: suyas.append(x + relleno); cop += 1; continue
            toca = True; cuenta[("bor" if c.que == "delete" else "act") + sufijo] += 1
            if c.que == "update": suyas.append(aplicada(c, f, x + relleno))
        if toca: bajas.append(fich); salen += suyas; cuenta["cop"] += cop
    nuevas, nada = [], (None,) * nt
    for k, o in enumerate(otras):
        if k not in usadas and (c := elige("not_matched", nada + tuple(o))): nuevas.append(aplicada(c, nada + tuple(o), (None,) * len(campos)))
    Registro.job("merge", 3, 9)
    act, bor = cuenta["act"] + cuenta["act_src"], cuenta["bor"] + cuenta["bor_src"]
    final = [salen + nuevas]
    vigilar(Nodo(esq=destino.esq, reglas=foto.reglas), final)
    altas = escribir(diario.ruta, foto.conf, destino.esq, foto.por, final) if final[0] else []
    ms = int((time.time() - t0) * 1000)
    m = {"numTargetRowsCopied": cuenta["cop"], "numTargetRowsDeleted": bor, "numTargetBytesRemoved": sum(f.tam for f in bajas), "numTargetDeletionVectorsAdded": 0, "numTargetRowsMatchedUpdated": cuenta["act"], "numTargetRowsMatchedDeleted": cuenta["bor"],
         "numTargetRowsUpdated": act, "numTargetChangeFilesAdded": 0, "numTargetRowsNotMatchedBySourceDeleted": cuenta["bor_src"], "rewriteTimeMs": 0, "numTargetFilesAdded": len(altas), "numTargetBytesAdded": _bytes(altas), "executionTimeMs": ms,
         "materializeSourceTimeMs": 0, "numTargetRowsInserted": len(nuevas), "numTargetDeletionVectorsUpdated": 0, "scanTimeMs": ms, "numOutputRows": len(final[0]), "numTargetDeletionVectorsRemoved": 0,
         "numTargetRowsNotMatchedBySourceUpdated": cuenta["act_src"], "numSourceRows": len(otras), "numTargetFilesRemoved": len(bajas)}
    def cuentan(tipo): return _json([{**({"predicate": _predicado(c.cond)} if c.cond else {}), "actionType": c.que} for c in listas if c.tipo == tipo])
    pred = {"predicate": _json([_predicado(on)]), "matchedPredicates": cuentan("matched"), "notMatchedPredicates": cuentan("not_matched"), "notMatchedBySourcePredicates": cuentan("not_matched_by_source")}
    meta = ficha(foto.campos + [campo_json(f) for f in campos[nt:]], foto.por, None, foto.meta) if len(campos) > nt else None
    if altas or bajas or meta: diario.apuntar(foto, "MERGE", pred, m, _altas(altas) + _bajas(quitar(bajas, True, "filas")), meta)
    return act + bor + len(nuevas), act, bor, len(nuevas)


def _falta(c, esq):
    from pyspark.sql._consulta import hay
    return not hay(c, esq)


def _ligada(x, t):
    """Un cast a t sobre una columna que ya sabe su sitio."""
    c = X.Cast(x, t); c.de, c.t = x.t, t
    return c


def _parejas(on, nt, otras):
    """Para cada fila de la tabla, las posiciones de sus parejas. Con igualdades se busca por la clave; si no, se miran todas."""
    a, b, resto = [], [], []
    for e in D.partes_y(on):
        lados = [{c.i >= nt for c in h.cols()} for h in e.hijos] if isinstance(e, X.Comp) and e.op == "=" else []
        if len(lados) == 2 and lados[0] | lados[1] == {True, False} and all(len(l) == 1 for l in lados):
            t, o = (e.hijos[0], e.hijos[1]) if lados[0] == {False} else (e.hijos[1], e.hijos[0])
            c = X.comun(t.t, o.t); a.append((t, c)); b.append((o, c))
        else: resto.append(e)
    def clave(es, f):
        vs = [None if (v := e.ev(f)) is None else X.igualar(X.convertir(v, c, e.t)) for e, c in es]
        return None if None in vs else tuple(vs)
    indice, vacio = {}, (None,) * nt
    if a:
        for k, o in enumerate(otras):
            if (q := clave(b, vacio + tuple(o))) is not None: indice.setdefault(q, []).append(k)
    def busca(x):
        ks = indice.get(clave(a, x), []) if a else range(len(otras))
        return [k for k in ks if all(e.ev(x + tuple(otras[k])) is True for e in resto)]
    return busca


# ---------------------------------------------------------------- Historial, detalle y volver atras
_JOB = StructType([StructField(n, STR) for n in ("jobId", "jobName", "jobRunId", "runId", "jobOwnerId", "triggerType")])
HISTORIAL = [("version", LONG), ("timestamp", TS), ("userId", STR), ("userName", STR), ("operation", STR), ("operationParameters", MapType(STR, STR)), ("job", _JOB), ("notebook", StructType([StructField("notebookId", STR)])),
             ("clusterId", STR), ("readVersion", LONG), ("isolationLevel", STR), ("isBlindAppend", BOOL), ("operationMetrics", MapType(STR, STR)), ("userMetadata", STR), ("engineInfo", STR)]


def _tabla(s, filas, cols): return s._base(filas, StructType([StructField(c[0], c[1], c[2] if len(c) > 2 else True) for c in cols]), 1, "LocalTableScan")


def historial(s, diario, n=None):
    filas = []
    for v in reversed(diario.versiones()):
        i = diario.info(v)
        params = {k: None if x is None else X.texto(x) for k, x in i["operationParameters"].items()}
        filas.append((v, _instante(i["timestamp"]), None, None, i["operation"], params, None, None, None, i.get("readVersion"), i["isolationLevel"], i["isBlindAppend"], dict(i["operationMetrics"]), i.get("userMetadata"), i["engineInfo"]))
        if n is not None and len(filas) >= n: break
    return _tabla(s, filas, HISTORIAL)


def detalle(s, diario, nombre=None):
    f = diario.foto()
    ultima = diario.hora(f.v)
    fila = ("delta", f.meta["id"], nombre, f.meta.get("description"), _con_file(diario.ruta), _instante(f.meta["createdTime"]), _instante(ultima), list(f.por), [], len(f.fs), sum(x.tam for x in f.fs), dict(f.conf),
            f.proto["minReaderVersion"], f.proto["minWriterVersion"], ["appendOnly", "invariants"] if f.proto["minWriterVersion"] == 2 else ["appendOnly", "checkConstraints", "invariants"])
    return _tabla(s, [fila], [("format", STR), ("id", STR), ("name", STR), ("description", STR), ("location", STR), ("createdAt", TS), ("lastModified", TS), ("partitionColumns", ArrayType(STR)), ("clusteringColumns", ArrayType(STR)),
                              ("numFiles", LONG), ("sizeInBytes", LONG), ("properties", MapType(STR, STR)), ("minReaderVersion", INT), ("minWriterVersion", INT), ("tableFeatures", ArrayType(STR))])


_VUELTA = [(n, LONG) for n in ("table_size_after_restore", "num_of_files_after_restore", "num_removed_files", "num_restored_files", "removed_files_size", "restored_files_size")]


def volver(s, diario, v=None, hora=None):
    """RESTORE: una version nueva que deja la tabla como estaba en otra."""
    vs = diario.versiones()
    if hora is not None:
        try: i = hora if isinstance(hora, dt.datetime) else _fechas.leer_instante(str(hora))
        except Exception: mal("DELTA_TIMESTAMP_INVALID", f"The provided timestamp ('{hora}') cannot be converted to a valid timestamp.")
        a = _en_la_hora(diario, i, mal, True)
    else:
        a = v
        if v not in vs: mal("DELTA_CANNOT_RESTORE_TABLE_VERSION", f"Cannot restore table to version {v}. Available versions: [{vs[0]}, {vs[-1]}].")
    hoy, antes = diario.foto(), diario.foto(a)
    fuera, dentro = [f for f in hoy.fs if f.a["path"] not in antes.adds], [f for f in antes.fs if f.a["path"] not in hoy.adds]
    if any(not os.path.exists(f.ruta) for f in dentro): mal("", f"Not all files from version {a} are available in file system.", IllegalArgumentException)
    tam = sum(f.tam for f in antes.fs)
    m = {"numRestoredFiles": len(dentro), "removedFilesSize": sum(f.tam for f in fuera), "numRemovedFiles": len(fuera), "restoredFilesSize": sum(f.tam for f in dentro), "numOfFilesAfterRestore": len(antes.fs), "tableSizeAfterRestore": tam}
    altas = [dict(f.a, modificationTime=int(time.time() * 1000), dataChange=True) for f in dentro]
    diario.apuntar(hoy, "RESTORE", {"version": v if hora is None else None, "timestamp": None if hora is None else str(hora)}, m, _bajas(quitar(fuera, True, "todo")) + _altas(altas) + [("protocol", hoy.proto)], antes.meta)
    return _tabla(s, [(tam, len(antes.fs), len(fuera), len(dentro), sum(f.tam for f in fuera), sum(f.tam for f in dentro))], _VUELTA)


# ---------------------------------------------------------------- OPTIMIZE y VACUUM
def _st(*cs): return StructType([StructField(n, t, nulo) for n, t, nulo in cs])
def _tam(): return _st(("min", LONG, True), ("max", LONG, True), ("avg", DOUBLE, False), ("totalFiles", LONG, False), ("totalSize", LONG, False))
def _par(a="num"): return _st((a, LONG, False), ("size", LONG, False))
METRICAS = _st(("numFilesAdded", LONG, False), ("numFilesRemoved", LONG, False), ("filesAdded", _tam(), True), ("filesRemoved", _tam(), True), ("partitionsOptimized", LONG, False),
               ("zOrderStats", _st(("strategyName", STR, True), ("inputCubeFiles", _par(), True), ("inputOtherFiles", _par(), True), ("inputNumCubes", LONG, False), ("mergedFiles", _par(), True), ("numOutputCubes", LONG, False), ("mergedNumCubes", LONG, True)), True),
               ("clusteringStats", _st(("inputZCubeFiles", _par("numFiles"), True), ("inputOtherFiles", _par("numFiles"), True), ("inputNumZCubes", LONG, False), ("mergedFiles", _par("numFiles"), True), ("numOutputZCubes", LONG, False)), True),
               ("numBins", LONG, False), ("numBatches", LONG, False), ("totalConsideredFiles", LONG, False), ("totalFilesSkipped", LONG, False), ("preserveInsertionOrder", BOOL, False), ("numFilesSkippedToReduceWriteAmplification", LONG, False),
               ("numBytesSkippedToReduceWriteAmplification", LONG, False), ("startTimeMs", LONG, False), ("endTimeMs", LONG, False), ("totalClusterParallelism", LONG, False), ("totalScheduledTasks", LONG, False),
               ("autoCompactParallelismStats", _st(*[(n, LONG, True) for n in ("maxClusterActiveParallelism", "minClusterActiveParallelism", "maxSessionActiveParallelism", "minSessionActiveParallelism")]), True),
               ("deletionVectorStats", _st(("numDeletionVectorsRemoved", LONG, False), ("numDeletionVectorRowsRemoved", LONG, False)), True), ("numTableColumns", LONG, False), ("numTableColumnsWithStats", LONG, False))


def compactar(s, diario, donde=None, orden=()):
    """OPTIMIZE: junta los ficheros pequenos de cada carpeta en uno. Con ZORDER, ademas, pone cerca los valores parecidos."""
    foto, t0 = diario.foto(), int(time.time() * 1000)
    orden = [c for c in orden]
    for c in orden:
        if foto.indice(c) is None: mal("DELTA_ZORDERING_COLUMN_DOES_NOT_EXIST", f"Z-Ordering column {c} does not exist in data schema.", IllegalArgumentException)
        if foto.esq[foto.indice(c)].name in foto.por:
            mal("DELTA_ZORDERING_ON_PARTITION_COLUMN", f"{c} is a partition column. Z-Ordering can only be performed on data columns", IllegalArgumentException)
    fs = foto.fs
    if donde is not None:
        e = X.analizar(donde).ligar(foto.esq)
        if malas := [foto.esq[c.i].name for c in e.cols() if foto.esq[c.i].name not in foto.por]:
            mal("DELTA_NON_PARTITION_COLUMN_REFERENCE", f"Predicate references non-partition column '{malas[0]}'. Only the partition columns may be referenced: [{', '.join(foto.por)}]")
        def clave(f): return tuple(None if (v := f.a["partitionValues"].get(c.name)) is None else X.convertir(v, c.dataType) if c.name in foto.por else None for c in foto.esq)
        fs = [f for f in fs if e.ev(clave(f)) is True]
    grupos = {}
    for f in fs: grupos.setdefault(tuple(f.a["partitionValues"].values()), []).append(f)
    juntar = [g for g in grupos.values() if len(g) > 1 or orden]
    altas, bajas = [], [f for g in juntar for f in g]
    ii = [foto.indice(c) for c in orden]
    for g in juntar:
        filas = [x for p in filas_de(s, diario, foto, g) for x in p]
        if ii: filas = _en_z(filas, ii)
        altas += escribir(diario.ruta, foto.conf, foto.esq, foto.por, [filas], False)
    Registro.job("optimize", 1, max(1, len(juntar)))
    if juntar:
        ts = sorted(a["size"] for a in altas)
        def q(p): return ts[min(len(ts) - 1, int(p * len(ts)))]
        m = {"numRemovedFiles": len(bajas), "numRemovedBytes": sum(f.tam for f in bajas), "p25FileSize": q(.25), "numDeletionVectorsRemoved": 0, "minFileSize": ts[0], "p75FileSize": q(.75), "p50FileSize": q(.5), "numAddedBytes": sum(ts),
             "numAddedFiles": len(altas), "maxFileSize": ts[-1]}
        pred = _json([_predicado(X.analizar(donde).ligar(foto.esq), True)] if donde else [])
        diario.apuntar(foto, "OPTIMIZE", {"predicate": pred, "zOrderBy": _json(orden), "clusterBy": "[]", "auto": False}, m, _altas(altas) + _bajas(quitar(bajas, False, "filas")), cambia=False, nivel="SnapshotIsolation")
    def tam(xs): return Row._de(["min", "max", "avg", "totalFiles", "totalSize"], [min(xs, default=None), max(xs, default=None), sum(xs) / len(xs) if xs else 0.0, len(xs), sum(xs)])
    def par(xs): return Row._de(["num", "size"], [len(xs), sum(f.tam for f in xs)])
    z = Row._de(METRICAS[5].dataType.names, ["all", par([]), par(bajas), 0, par(bajas), len(juntar), None]) if orden else None
    vals = [len(altas), len(bajas), tam([a["size"] for a in altas]), tam([f.tam for f in bajas]), len(juntar), z, None, len(juntar), 1, len(fs), len(fs) - len(bajas), False, 0, 0, t0, 0, s.sparkContext.defaultParallelism, 0, None,
            None, len(foto.esq), len(foto.esq)]
    return _tabla(s, [(_con_file(diario.ruta), Row._de(METRICAS.names, vals))], [("path", STR), ("metrics", METRICAS)])


def _en_z(filas, ii):
    """El orden en Z: se mezclan los bits del puesto que ocupa cada fila en cada columna."""
    puestos = []
    for i in ii:
        vs = sorted({X.medida(f[i]) for f in filas if f[i] is not None}); de = {v: k + 1 for k, v in enumerate(vs)}
        puestos.append([0 if f[i] is None else de[X.medida(f[i])] for f in filas])
    def z(k): return sum((p[k] >> b & 1) << (b * len(puestos) + len(puestos) - 1 - j) for j, p in enumerate(puestos) for b in range(16))
    return [filas[k] for k in sorted(range(len(filas)), key=z)]


def _plazo(conf):
    """Las horas que se guardan los ficheros dados de baja: una semana, si la tabla no dice otra cosa."""
    v = conf.get("delta.deletedFileRetentionDuration")
    if v is None: return SEMANA
    if not (m := re.fullmatch(r"(?:interval\s+)?(\d+)\s+(hour|day|week)s?", v.strip(), re.I)): raise NoSimulado(f"El plazo '{v}' en delta.deletedFileRetentionDuration")
    return int(m[1]) * {"hour": 1, "day": 24, "week": SEMANA}[m[2].lower()]


def limpiar(s, diario, horas=None, prueba=False, de_sql=False):
    """VACUUM: borra del disco los ficheros que ninguna version reciente necesita."""
    foto = diario.foto()
    if horas: horas = None          # Delta 4.5 solo hace caso a RETAIN 0 HOURS: con otro numero usa el plazo de la tabla
    vigila = str(s.conf.get("spark.databricks.delta.retentionDurationCheck.enabled", "true")).lower() != "false"
    if horas is not None and horas < SEMANA and vigila:
        mal("DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT", "The specified VACUUM retention period is too low and may corrupt this Delta table if any writes are in progress.\n\nIf no operations (insert, upsert, delete, optimize) are running, you can "
            "disable this safety check by setting:\ndelta.retentionDurationCheck.enabled = false\n\nOtherwise, use a retention period of at least 168 hours.\n", IllegalArgumentException)
    plazo = _plazo(foto.conf) if horas is None else 0
    tope = time.time() - plazo * 3600
    vivos = {unquote(p) for p in foto.adds} | {unquote(p) for p, t in foto.tumbas.items() if t / 1000 > tope}
    sobran, carpetas = [], 1
    for raiz, ds, ns in os.walk(diario.ruta):
        ds[:] = [x for x in ds if not x.startswith("_") and not x.startswith(".")]; carpetas += len(ds)
        for n in sorted(ns):
            p = os.path.join(raiz, n).replace("\\", "/"); r = os.path.relpath(p, diario.ruta).replace("\\", "/")
            if not n.startswith((".", "_")) and r not in vivos and (os.path.getmtime(p) <= tope + (0 if plazo else 1)): sobran.append(p)
    if prueba: return _tabla(s, [(_con_file(p),) for p in sobran], [("path", STR)])
    ini = {"retentionCheckEnabled": vigila, **({"specifiedRetentionMillis": int(horas * 3600000)} if horas is not None else {}), "defaultRetentionMillis": int(_plazo(foto.conf) * 3600000)}
    diario.apuntar(foto, "VACUUM START", ini, {"numFilesToDelete": len(sobran), "sizeOfDataToDelete": sum(map(os.path.getsize, sobran))}, ciego=True, cambia=False, nivel="SnapshotIsolation")
    for p in sobran:
        os.remove(p)
        c = f"{os.path.dirname(p)}/.{os.path.basename(p)}.crc"
        if os.path.exists(c): os.remove(c)
    diario.apuntar(diario.foto(), "VACUUM END", {"status": "COMPLETED"}, {"numDeletedFiles": len(sobran), "numVacuumedDirectories": carpetas}, ciego=True, cambia=False, nivel="SnapshotIsolation")
    Registro.job("vacuum", 1, 1)
    return _tabla(s, [(_con_file(diario.ruta),)], [("path", STR)]) if de_sql else _tabla(s, [], [])


# ---------------------------------------------------------------- Las ordenes SQL
def leer_orden(l):
    """UPDATE, DELETE, MERGE, OPTIMIZE, VACUUM, RESTORE, DESCRIBE HISTORY y DESCRIBE DETAIL. None si no es ninguna."""
    def alias(*fin):
        if l.toma("as"): return l.nombre()
        return l.nombre() if l.i < len(l.t) and l.es("id") and not l.mira(*fin) else None
    def asignar():
        n = ".".join(f"`{p}`" for p in l.nombre_tabla()); l.exige("=")
        return n, l.o()
    if l.mira("update"):
        l.i += 1; n = Nodo(que="delta", hace="actualizar", partes=K._partes(l), alias=alias("set")); l.exige("set")
        n.cambios = l.lista(asignar); n.cond = l.o() if l.toma("where") else None
        return n
    if l.mira("delete"):
        l.i += 1
        if not l.toma("from"): _falta_palabra(l, "FROM")
        n = Nodo(que="delta", hace="eliminar", partes=K._partes(l), alias=alias("where")); n.cond = l.o() if l.toma("where") else None
        return n
    if l.mira("merge"): return _leer_merge(l, alias, asignar)
    if l.mira("with"):          # WITH nuevas AS (...) MERGE INTO ...
        i, ctes = l.i, l.con()
        if l.mira("merge"): return _leer_merge(l, alias, asignar, ctes)
        l.i = i; return None
    if l.mira("optimize"):
        l.i += 1; n = Nodo(que="delta", hace="compactar", partes=K._partes(l), donde=None, orden=[])
        if l.toma("where"): i = l.i; l.o(); n.donde = K._trozo(l, i)
        if l.toma("zorder"): l.exige("by"); n.orden = l.nombres() if l.mira("(") else l.lista(l.nombre)
        return n
    if l.mira("vacuum"):
        l.i += 1; n = Nodo(que="delta", hace="limpiar", partes=K._partes(l), horas=None, prueba=False)
        if l.toma("retain"): n.horas = float(l.o().ev(())); l.exige("hours")
        if l.toma("dry"): l.exige("run"); n.prueba = True
        return n
    if l.mira("restore"):
        l.i += 1; l.toma("table"); n = Nodo(que="delta", hace="volver", partes=K._partes(l)); l.toma("to"); n.cuando = cuando(l)
        return n if n.cuando else l.error()
    if l.mira("describe", "desc") and l.sigue("history", "detail") and l.i + 2 < len(l.t):
        l.i += 1; n = Nodo(que="delta", hace="historia" if l.toma("history", "detail") == "history" else "detallar", partes=K._partes(l), tope=None)
        if l.toma("limit"): n.tope = l.o().ev(())
        return n


def cuando(l):
    """[FOR] VERSION AS OF 3, TIMESTAMP AS OF '2025-01-05'. None si no lo dice."""
    i = l.i
    l.toma("for", "system")
    que = l.toma("version", "timestamp", "system_version", "system_time")
    if not que or not l.mira("as") or not l.sigue("of"): l.i = i; return None
    l.i += 2
    return ("versionasof" if "version" in que else "timestampasof"), l.suma()


def _valor(par):
    k, e = par
    return {k: e.ligar(StructType([])).ev(())}


def _falta_palabra(l, p): l.error(f"'{l.t[l.i][1]}'" + f": missing '{p}'" if l.i < len(l.t) else None)


def _leer_merge(l, alias, asignar, ctes=()):
    ini, evoluciona = l.pos[l.i], False
    l.i += 1
    if l.toma("with"): l.exige("schema"); l.exige("evolution"); evoluciona = True
    l.exige("into"); n = Nodo(que="delta", hace="mezclar", partes=K._partes(l), alias=alias("using"), evoluciona=evoluciona, clausulas=[], ctes=ctes)
    l.exige("using"); n.origen = l.relacion()
    if not l.toma("on"): _falta_palabra(l, "ON")
    n.cond = l.o()
    while l.toma("when"):
        no = bool(l.toma("not")); l.exige("matched"); tipo = "not_matched" if no else "matched"
        if l.toma("by") and l.toma("source", "target") == "source": tipo = "not_matched_by_source"
        c = Nodo(tipo=tipo, cond=l.o() if l.toma("and") else None, cambios=None); l.exige("then")
        c.que = l.toma("update", "delete") if tipo != "not_matched" else l.toma("insert")
        if c.que is None: l.error()
        if c.que == "update":
            l.exige("set"); c.cambios = "*" if l.toma("*") else l.lista(asignar)
        if c.que == "insert":
            if l.toma("*"): c.cambios = "*"
            else:
                l.exige("("); ns = l.lista(lambda: ".".join(f"`{p}`" for p in l.nombre_tabla())); l.exige(")"); l.exige("values"); l.exige("("); vs = l.lista(l.o); l.exige(")")
                c.cambios = list(zip(ns, vs))
        n.clausulas.append(c)
    if not n.clausulas: raise ParseException("MERGE_WITHOUT_WHEN", "There must be at least one WHEN clause in a MERGE statement.", "42601")
    _clausulas(n.clausulas, True)
    return n


OPERACION = {"actualizar": "UPDATE TABLE", "eliminar": "DELETE", "mezclar": "MERGE INTO TABLE"}
_SOLO = {"compactar": "OPTIMIZE", "limpiar": "VACUUM", "historia": "DESCRIBE HISTORY", "detallar": "DESCRIBE DETAIL"}


def de_ruta(partes): return len(partes) == 2 and partes[0].lower() == "delta" and bool(re.match(r"/|[A-Za-z]:[/\\]|file:", partes[1]))


def _objetivo(s, n):
    """(diario, nombre completo) de la tabla de la orden, o el error de que no se puede."""
    if de_ruta(n.partes):
        d = Diario(_absoluta(n.partes[1]))
        if not d.existe(): mal("DELTA_MISSING_DELTA_TABLE", f"`{n.partes[1]}` is not a Delta table.")
        return d, None
    if len(n.partes) == 1 and n.partes[0].lower() in s._vistas:
        if n.hace in OPERACION: _sin_soporte("`unknown`", n.hace)
        K.malo("EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE", _SOLO.get(n.hace, "RESTORE"), K.cita(n.partes))
    t = K.buscar(s, n.partes)
    if isinstance(t, TablaDelta): return t.diario, t.punto
    if n.hace in OPERACION: _sin_soporte(t.largo, n.hace)
    if n.hace == "volver":
        from pyspark.sql._consulta import no_esta
        no_esta(n.partes, s)
    mal("DELTA_ONLY_OPERATION", f"{_SOLO[n.hace]} is only supported for Delta tables.")


def _sin_soporte(nombre, hace):
    raise (AnalysisException if hace == "eliminar" else UnsupportedOperationException)("UNSUPPORTED_FEATURE.TABLE_OPERATION", f"The feature is not supported: Table {nombre} does not support {OPERACION[hace]}. Please check the current catalog and namespace "
                                    'to make sure the qualified table name is expected, and also check the catalog implementation which is configured by "spark.sql.catalog".', "0A000")


class Hacer:
    """Una orden de SQL, un metodo. Devuelve un DataFrame."""
    def __init__(self, s): self.s = s

    def _exp(self, e, d):
        from pyspark.sql._consulta import Plan
        return None if e is None else Plan(self.s).ext(e, d)

    def _ver(self, diario, n, nombre): return con_alias(abierta(self.s, diario), n.alias or n.partes[-1]) if not nombre else con_alias(abierta(self.s, diario), n.alias or nombre.split(".", 1)[0] and nombre)

    def actualizar(self, n):
        d, nombre = _objetivo(self.s, n); v = abierta(self.s, d)
        k = cambiar(self.s, d, self._exp(n.cond, v), [(c, self._exp(e, v)) for c, e in n.cambios], n.alias or nombre and nombre.split(".")[-1], nombre)
        return _tabla(self.s, [(k,)], [("num_affected_rows", LONG)])

    def eliminar(self, n):
        d, nombre = _objetivo(self.s, n)
        return _tabla(self.s, [(borrar(self.s, d, self._exp(n.cond, abierta(self.s, d)), n.alias or nombre and nombre.split(".")[-1], nombre),)], [("num_affected_rows", LONG)])

    def mezclar(self, n):
        from pyspark.sql._consulta import Plan
        d, nombre = _objetivo(self.s, n)
        p = Plan(self.s)
        for c in n.ctes: p.ctes[c.nombre.lower()] = p.renombrar(p.consulta(c.q), c.cols)
        origen = p.nodo(n.origen)
        r = mezclar(self.s, d, n.alias or nombre and nombre.split(".")[-1], origen, self._exp(n.cond, origen), n.clausulas, n.evoluciona, True)
        return _mezcladas(self.s, r)

    def compactar(self, n): return compactar(self.s, _objetivo(self.s, n)[0], n.donde, n.orden)
    def limpiar(self, n): return limpiar(self.s, _objetivo(self.s, n)[0], n.horas, n.prueba, True)
    def historia(self, n): return historial(self.s, _objetivo(self.s, n)[0], n.tope)
    def detallar(self, n): return detalle(self.s, *_objetivo(self.s, n))

    def volver(self, n):
        d, _ = _objetivo(self.s, n); (k, v), = _valor(n.cuando).items()
        return volver(self.s, d, v if k == "versionasof" else None, v if k == "timestampasof" else None)


def _mezcladas(s, r): return _tabla(s, [r], [(n, LONG) for n in ("num_affected_rows", "num_updated_rows", "num_deleted_rows", "num_inserted_rows")])


def en_su_dia(s, partes, par):
    """FROM saldos VERSION AS OF 3"""
    if de_ruta(partes): return abrir(s, [partes[1]], {k: str(v) if not isinstance(v, dt.datetime) else v for k, v in _valor(par).items()})
    def no(que): raise AnalysisException("UNSUPPORTED_FEATURE.TIME_TRAVEL", f"The feature is not supported: Time travel on the relation: {que}.", "0A000")
    if len(partes) == 1 and partes[0].lower() in s._vistas: no(K.cita(partes))
    t = K.buscar(s, partes)
    if not isinstance(t, TablaDelta): no(t.largo)
    return t.leer(s, _valor(par))
