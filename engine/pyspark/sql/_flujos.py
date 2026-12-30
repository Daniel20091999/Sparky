"""Structured Streaming: una consulta que se repite por lotes pequeños con lo que va llegando.

En una página web no hay un segundo programa que trabaje de fondo. Aquí `start()` deja la consulta lista, y los lotes se ejecutan cuando el
programa espera: en `awaitTermination()`, en `processAllAvailable()` o en `time.sleep()`. Lo que sale es lo mismo que en Spark.

Lo que se guarda en el checkpoint tiene las mismas carpetas y el mismo formato que en Spark, salvo el estado, que es la historia de las filas.
"""
import json
import os
import pickle
import re
import shutil
import tempfile
import time
import uuid

from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, PySparkException, PySparkValueError, StreamingQueryException
from pyspark.sql import _expr as X
from pyspark.sql._nucleo import DataFrame, Juntas, Poda
from pyspark.sql.types import StructField, StructType

ACTIVAS = []          # las consultas en marcha
_TODAS_FALLIDAS = []          # las que han acabado con un error, para awaitAnyTermination()
SOLO_CON_ARRANQUE = "Queries with streaming sources must be executed with writeStream.start(), or from a streaming table or flow definition within a Spark Declarative Pipeline.;\n"

# ---------------------------------------------------------------- El reloj
_dormir, _desfase = time.sleep, [0.0]
def ahora(): return time.time() + _desfase[0]

def _duerme(s):
    """time.sleep(): mientras el programa espera, los flujos trabajan. Con alguno en marcha, el tiempo pasa sin hacerte esperar."""
    if not ACTIVAS or not isinstance(s, (int, float)) or s < 0 or Lote.actual or _dentro[0]: return _dormir(s)
    pasa(s)

time.sleep, _dentro = _duerme, [0]

def pasa(s, hasta=None):
    """Deja correr `s` segundos para todos los flujos. Se para antes si `hasta()` se cumple."""
    fin = ahora() + s
    for q in ACTIVAS[:]: q._despierta()
    while True:
        while any([q._trabaja() for q in ACTIVAS[:] if q._toca <= ahora()]):
            if hasta and hasta(): return
        if hasta and hasta(): return
        t = min((q._toca for q in ACTIVAS if q._cada), default=fin)
        if t > fin: break
        _desfase[0] += max(0, t - ahora()); _dormir(0)
        for q in ACTIVAS[:]: q._despierta()
        if t == fin: break
    _desfase[0] += max(0, fin - ahora())
    for q in ACTIVAS[:]:
        if s and not q._cada: q._despierta(); q._trabaja()          # lo que ha llegado mientras tanto

def parar_todo():
    for q in ACTIVAS[:]: q.stop()
    _TODAS_FALLIDAS.clear(); _desfase[0] = 0.0

def sin_tiempo():
    """Los flujos que nadie ha esperado: no han llegado a hacer nada. Lo avisa quien ejecuta el programa."""
    return [q for q in ACTIVAS if not q._vueltas]

# ---------------------------------------------------------------- Las tablas que son un flujo
def no_se_puede(df): raise AnalysisException("_LEGACY_ERROR_TEMP_3102", SOLO_CON_ARRANQUE + next(f.texto for f in df._fl if hasattr(f, "texto")))

class No:
    """Algo que un flujo no admite. Se sabe al arrancar: `vale(modo)` dice cuándo sí."""
    def __init__(self, texto, cond="_LEGACY_ERROR_TEMP_3102", vale=lambda modo, agregada: False, simula=None): self.t, self.cond, self.vale, self.simula = texto, cond, vale, simula

def marca(df, *que): df._fl = df._fl + que if df._fl else (); return df
def sin_admitir(df, texto, **k): return marca(df, No(texto + ";", **k))

def tabla_de(fuente):
    """La tabla que sale de spark.readStream...load(): tiene columnas, y las filas solo existen dentro de un lote."""
    esq = StructType([StructField(f.name, f.dataType, f.nullable, f.metadata) for f in fuente.esq])

    def fn():
        if Lote.actual is None: no_se_puede(r)
        return Lote.actual.filas_de(fuente, pedidas[0])
    pedidas = [None]
    r = DataFrame(fuente.sesion, esq, fn, 1, lambda: [f"StreamingRelation {fuente.texto}, [{', '.join(esq.names)}]"])
    def pide(ids): pedidas[0] = None if ids is None else [k for k, x in enumerate(esq.ids) if x in ids]
    r._pide, r._con_meta, r._fl = pide, fuente.meta, (fuente,)
    return r

class Estado:
    """Una agregación de un flujo, o un quitar duplicados. Lo que se guarda entre lotes son las filas que han pasado, y con ellas se vuelve a calcular."""
    def __init__(self, claves, valores, nombre="stateStoreSave"): self.claves, self.valores, self.nombre = claves, valores, nombre          # [(nombre, tipo)], para saber si la consulta ha cambiado

def sin_repetir(fn, idx, estado):
    """Quitar duplicados: de cada lote salen solo las filas cuya clave no se había visto antes."""
    def nueva(filas):
        lote = Lote.actual
        if lote is None: return fn(filas)
        def clave(f): return tuple(X.igualar(f[i]) for i in idx)
        vistas = {clave(f) for f, _ in lote.historia(estado)}
        r = [f for f in fn(filas) if clave(f) not in vistas]
        lote.guarda(estado, [(f, 0) for f in r])
        lote.cuentas = len(vistas) + len(r), len(r)
        return r
    return nueva


def con_estado(fn, nk, estado):
    """`fn` agrupa unas filas. En un flujo agrupa también las de los lotes anteriores."""
    def nueva(filas):
        lote = Lote.actual
        if lote is None: return fn(filas)
        todas = Juntas([f for f, _ in lote.historia(estado)] + list(filas))
        todas.parte = [p for _, p in lote.historia(estado)] + list(filas.parte)
        lote.guarda(estado, list(zip(filas, filas.parte)))
        r = fn(todas)
        def clave(f): return tuple(map(X.igualar, f[:nk]))
        tocadas = {clave(f) for f in fn(filas)}
        lote.cuentas = len(r), len(tocadas)
        return [f for f in r if clave(f) in tocadas] if lote.q.modo == "update" else r
    return nueva

def junta(r, a, b, que):
    """Un join, una unión o una operación de conjuntos con algún flujo dentro."""
    if not a._fl and not b._fl: return r
    if a._fl and b._fl:
        if que[0] == "join": raise NoSimulado("Unir dos flujos con un join")
        r._fl = a._fl + b._fl
        return sin_admitir(r, f"{que[1]} of streaming DataFrames/Datasets is not supported") if que[0] == "conjunto" else r
    r._fl = a._fl or b._fl
    if que[0] == "union": return sin_admitir(r, "Union between streaming and batch DataFrames/Datasets is not supported")
    if que[0] == "conjunto": return sin_admitir(r, f"{que[1]} on a streaming DataFrame/Dataset on the right is not supported" if b._fl else f"{que[1]} of streaming DataFrames/Datasets is not supported")
    t = {"left": "LeftOuter", "right": "RightOuter", "full": "FullOuter", "semi": "LeftSemi", "anti": "LeftAnti"}.get(que[1])
    if t == "FullOuter":
        return sin_admitir(r, "FullOuter joins with streaming DataFrames/Datasets on the " + ("left and a static DataFrame/Dataset on the right" if a._fl else "right and a static DataFrame/Dataset on the left") + " is not supported")
    if t == "RightOuter" and a._fl: return sin_admitir(r, "RightOuter join with a streaming DataFrame/Dataset on the left and a static DataFrame/DataSet on the right not supported")
    if t in ("LeftOuter", "LeftSemi", "LeftAnti") and b._fl: return sin_admitir(r, f"{t} join with a streaming DataFrame/Dataset on the right and a static DataFrame/Dataset on the left is not supported")
    return r

def comprueba(df, modo):
    """Lo que Spark mira al arrancar, antes de leer nada."""
    ags = [m for m in df._fl if isinstance(m, Estado) and m.nombre == "stateStoreSave"]
    if len(ags) > 1:
        raise AnalysisException("_LEGACY_ERROR_TEMP_3102", "Detected pattern of possible 'correctness' issue due to global watermark. The query contains stateful operation which can emit rows older than the current watermark plus allowed late record delay, "
                                "which are \"late rows\" in downstream stateful operations and these rows can be discarded. Please refer the programming guide doc for more details. If you understand the possible risk of correctness issue and still need to "
                                "run the query, you can disable this check by setting the config `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false.;")
    def mal(m, que): raise AnalysisException("STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION", f"Invalid streaming output mode: {m}. This output mode is not supported for {que} on streaming DataFrames/DataSets.", "42KDE")
    if ags and modo == "append": mal(modo, "streaming aggregations without watermark")
    if not ags and modo == "complete": mal(modo, "no streaming aggregations")
    agregada = False
    for m in df._fl:
        agregada |= m in ags
        if isinstance(m, No) and not m.vale(modo, agregada):
            if m.simula: raise NoSimulado(m.simula)
            raise AnalysisException(m.cond, m.t)

# ---------------------------------------------------------------- El checkpoint
class Registros:
    """Una carpeta de anotaciones numeradas: `0`, `1`, `2`... Con `junta`, cada diez se funden en una (`9.compact`)."""
    def __init__(self, sitio): self.sitio = sitio

    def numeros(self):
        ns = [n for n in os.listdir(self.sitio) if re.fullmatch(r"\d+(\.compact)?", n)] if os.path.isdir(self.sitio) else []
        return sorted({int(n.split(".")[0]) for n in ns})

    def lee(self, n):
        for s in (f"{self.sitio}/{n}", f"{self.sitio}/{n}.compact"):
            if os.path.exists(s):
                with open(s, encoding="utf-8") as f: return f.read().split("\n")[1:]

    def todo(self):
        """Todas las anotaciones, sin repetir las que ya están en la última fundida."""
        ns = self.numeros()
        ini = max((n for n in ns if os.path.exists(f"{self.sitio}/{n}.compact")), default=0)
        return [(n, self.lee(n)) for n in ns if n >= ini]

    def apunta(self, n, lineas, todas=None):
        if todas and (n + 1) % 10 == 0: n, lineas = f"{n}.compact", todas()
        graba(f"{self.sitio}/{n}", "\n".join(["v1", *lineas]).encode())

def graba(ruta, b):
    from pyspark.sql._ficheros import _crc
    d, n = os.path.split(ruta)
    os.makedirs(d, exist_ok=True)
    for x, c in ((ruta, b), (f"{d}/.{n}.crc", _crc(b))):
        with open(x, "wb") as f: f.write(c)

_CONF = {"spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider", "spark.sql.streaming.multipleWatermarkPolicy": "min",
         "spark.sql.streaming.aggregation.stateFormatVersion": "2", "spark.sql.streaming.join.stateFormatVersion": "2", "spark.sql.streaming.stateStore.compression.codec": "lz4"}

class Punto:
    """La carpeta del checkpoint: quién es la consulta, qué iba a leer cada lote (`offsets`), cuáles terminaron (`commits`), qué ficheros vio (`sources`) y su memoria (`state`)."""
    def __init__(self, ruta, temporal):
        self.ruta, self.temporal = ruta, temporal
        self.offsets, self.commits = Registros(ruta + "/offsets"), Registros(ruta + "/commits")

    def quien(self):
        s = self.ruta + "/metadata"
        if os.path.exists(s):
            with open(s, encoding="utf-8") as f: return json.loads(f.read())["id"]
        i = str(uuid.uuid4())
        graba(s, json.dumps({"id": i}, separators=(",", ":")).encode())
        return i

    def empieza(self, n, ofs, conf):
        c = {**_CONF, "spark.sql.shuffle.partitions": str(conf.get("spark.sql.shuffle.partitions"))}
        self.offsets.apunta(n, [json.dumps({"batchWatermarkMs": 0, "batchTimestampMs": int(ahora() * 1000), "conf": c}, separators=(",", ":")), *("-" if o is None else json.dumps(o, separators=(",", ":")) for o in ofs)])

    def leido(self, n):
        """Los offsets del lote `n`, y la configuración con la que se calculó."""
        ls = self.offsets.lee(n)
        return [None if l == "-" else json.loads(l) for l in ls[1:]], json.loads(ls[0])["conf"]

    def acaba(self, n): self.commits.apunta(n, ['{"nextBatchWatermarkMs":0}'])

    # --- el estado
    def _delta(self, op, v): return f"{self.ruta}/state/{op}/0/{v}.delta"

    def comprueba_estado(self, estados, hechos):
        """Al volver a arrancar, la consulta debe agrupar por lo mismo y calcular lo mismo."""
        fichas = f"{self.ruta}/state"
        hay = [n for n in sorted(os.listdir(fichas)) if n.isdigit()] if os.path.isdir(fichas) else []
        def lista(ns): return "[" + ", ".join(f"(OperatorId: {i} -> OperatorName: {n})" for i, n in enumerate(ns)) + "]"
        def suyo(i):
            with open(f"{fichas}/{i}/_metadata/metadata", encoding="utf-8") as f: return json.loads(f.read())["operatorInfo"]["operatorName"]
        ahi, aqui = [suyo(i) for i in hay], [e.nombre for e in estados]
        if hechos and estados and not hay:
            raise AnalysisException("STREAMING_STATEFUL_OPERATOR_MISSING_STATE_DIRECTORY", "Cannot restart streaming query with stateful operators because the state directory is empty or missing.\n"
                                    f"Stateful operators in current batch: [{lista(aqui)[1:-1]}].\nThis typically occurs when state files have been deleted or the streaming query was previously run without stateful operators but restarted with "
                                    "stateful operators.\nPlease remove the stateful operators, use a new checkpoint location, or restore the missing state files.", "42K03")
        if hay and ahi != aqui:
            raise AnalysisException("STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA", "Streaming stateful operator name does not match with the operator in state metadata. This likely to happen when user adds/removes/changes stateful operator of "
                                    f"existing streaming query.\nStateful operators in the metadata: {lista(ahi)}; Stateful operators in current batch: {lista(aqui)}.", "42K03")
        for i, e in enumerate(estados):
            s = f"{fichas}/{i}/0/_metadata/schema"
            suyo = {"key": [[n, t] for n, t in e.claves], "value": [[n, t] for n, t in e.valores]}
            if not os.path.exists(s):
                graba(s, json.dumps(suyo).encode()); graba(f"{fichas}/{i}/_metadata/metadata", json.dumps({"operatorInfo": {"operatorId": i, "operatorName": e.nombre}}).encode())
                continue
            with open(s, encoding="utf-8") as f: antes = json.loads(f.read())
            for k in ("key", "value"):
                if (antes[k] if k == "value" else [t for _, t in antes[k]]) == (suyo[k] if k == "value" else [t for _, t in suyo[k]]): continue
                def forma(x): return "StructType(" + ",".join(f"StructField({n},{t},true)" for n, t in x) + ")"
                raise AnalysisException(f"STATE_STORE_{k.upper()}_SCHEMA_NOT_COMPATIBLE", f"Provided {k} schema does not match existing state {k} schema.\nPlease check number and type of fields.\nExisting {k}_schema={forma(antes[k])} and new "
                                        f"{k}_schema={forma(suyo[k])}.\nIf you want to force running the query without schema validation, please set spark.sql.streaming.stateStore.stateSchemaCheck to false.\nHowever, please note that running the query "
                                        "with incompatible schema could cause non-deterministic behavior.", "XXKST")

    def historia(self, op, n):
        filas = []
        for v in range(1, n + 1):
            try:
                with open(self._delta(op, v), "rb") as f: filas += pickle.loads(f.read())
            except FileNotFoundError:
                raise PySparkException("CANNOT_LOAD_STATE_STORE.CANNOT_READ_DELTA_FILE_NOT_EXISTS", f"An error occurred during loading state. Error reading delta file {self._delta(op, v)} of HDFSStateStoreProvider: {self._delta(op, v)} does not exist.", "58030") from None
        return filas

    def recuerda(self, op, n, filas): graba(self._delta(op, n + 1), pickle.dumps(filas))

class Lote:
    """Un micro-lote: lo que hay entre dos puntos de cada fuente."""
    actual = None

    def __init__(self, q, n, desde, hasta):
        self.q, self.n, self.desde, self.hasta = q, n, desde, hasta
        self.leidas, self.cuentas, self._hist = [0] * len(q.fuentes), (0, 0), {}

    def filas_de(self, fuente, pedidas):
        k = self.q.fuentes.index(fuente)
        d = self.q.lectores[k].tabla(self.desde[k], self.hasta[k])
        d._podar(None if pedidas is None else {d.schema.ids[i] for i in pedidas})
        ps = d._partes()
        self.leidas[k] += sum(map(len, ps))
        return ps

    def historia(self, estado):
        op = self.q.estados.index(estado)
        if op not in self._hist: self._hist[op] = self.q.punto.historia(op, self.n)
        return self._hist[op]

    def guarda(self, estado, filas): self.q.punto.recuerda(self.q.estados.index(estado), self.n, filas)

    def partes(self):
        """Calcula el lote. Cada acción que se haga con él lo vuelve a leer, como en Spark."""
        antes = Lote.actual, Poda.pedidas, Poda.mandado
        Lote.actual, Poda.pedidas, Poda.mandado = self, {}, {}
        try: self.q.df._podar(); return self.q.df._partes()
        finally: Lote.actual, Poda.pedidas, Poda.mandado = antes

    def tabla(self, sesion=None):
        """El lote como una tabla normal."""
        d = self.q.df
        esq = StructType([StructField(f.name, f.dataType, f.nullable, f.metadata) for f in d.schema])
        return DataFrame(sesion or d.sparkSession, esq, self.partes, d._stages, lambda: [f"Scan ExistingRDD[{','.join(esq.names)}]"])

# ---------------------------------------------------------------- Las consultas
class Progreso(dict):
    """StreamingQueryProgress: un diccionario que también se lee con puntos y se escribe como JSON."""
    def __init__(self, d, textos=()): super().__init__(d); self._textos = textos
    def __getattr__(self, n):
        if n.startswith("_") or n not in self: raise AttributeError(f"'{type(self).__name__}' object has no attribute '{n}'")
        return self[n]

    def _limpio(self):
        def l(v, k=None):
            if isinstance(v, dict): return {a: l(b, a) for a, b in v.items() if a not in ("eventTime", "observedMetrics", "metrics") or b}
            if isinstance(v, list): return [l(x) for x in v]
            if k in ("startOffset", "endOffset", "latestOffset") and isinstance(v, str): return None if v == "null" else json.loads(v)
            return str(v) if isinstance(v, uuid.UUID) else v
        return l(self)
    @property
    def json(self): return json.dumps(self._limpio(), separators=(",", ":"))
    @property
    def prettyJson(self): return json.dumps(self._limpio(), indent=2)
    def __repr__(self): return json.dumps(self._limpio(), indent=4)
    __str__ = __repr__

class StreamingQueryProgress(Progreso): __module__ = "pyspark.sql.streaming.listener"
class SourceProgress(Progreso): ...
class SinkProgress(Progreso): ...
class StateOperatorProgress(Progreso): ...

class StreamingQuery:
    def __init__(self, df, destino, modo, punto, cuando, nombre):
        self.df, self.destino, self.modo, self.punto, self._cuando, self._nombre = df, destino, modo, punto, cuando, nombre
        self._id, self._run = punto.quien(), str(uuid.uuid4())
        self.fuentes = list(dict.fromkeys(m for m in df._fl if hasattr(m, "abre")))
        self.estados = [m for m in df._fl if isinstance(m, Estado)]
        self.lectores = [f.abre(Registros(f"{punto.ruta}/sources/{i}")) for i, f in enumerate(self.fuentes)]
        self._cada = cuando.get("cada") or 0          # segundos entre lotes; 0, en cuanto pueda
        self._activa, self._fallo, self._progresos, self._vueltas, self._ultima = True, None, [], 0, None
        self._toca, self._quieta, self._hechos, self._pendiente = ahora(), False, None, False
        if cuando["tipo"] in ("availableNow", "once"):
            for l in self.lectores:
                try: l.fija()
                except Exception: l.tope = None          # si la fuente falla, el error sale en el primer lote

    # --- quien es y como va
    @property
    def id(self): return self._id
    @property
    def runId(self): return self._run
    @property
    def name(self): return self._nombre
    @property
    def isActive(self): return self._activa
    @property
    def status(self):
        m = "Stopped" if not self._activa and not self._fallo else f"Terminated with exception: {self._causa}" if self._fallo else "Waiting for data to arrive" if self._vueltas else "Initializing sources"
        return {"message": m, "isDataAvailable": False, "isTriggerActive": False}
    @property
    def recentProgress(self): return list(self._progresos)
    @property
    def lastProgress(self): return self._progresos[-1] if self._progresos else None
    def exception(self): return self._fallo and self._visto
    def explain(self, extended=False): raise NoSimulado("StreamingQuery.explain()")

    # --- trabajar
    def _empieza(self):
        """Mira en el checkpoint por dónde iba. Un lote anotado en `offsets` y no en `commits` se quedó a medias: se repite con los mismos datos."""
        ofs, com, k = self.punto.offsets.numeros(), self.punto.commits.numeros(), len(self.fuentes)
        def de(n):
            js, _ = self.punto.leido(n)
            assert len(js) == k, f"assertion failed: There are [{len(js)}] sources in the checkpoint offsets and now there are [{k}] sources requested by the query. Cannot continue."
            return [None if j is None else l.de_json(j) for l, j in zip(self.lectores, js)]
        self.n, self._hechos, self._hasta = 0, [None] * k, [None] * k
        if ofs:
            self.n = ofs[-1]
            self._hasta = de(self.n)
            self._hechos = de(self.n - 1) if self.n and self.n - 1 in ofs else [None] * k
            if com and com[-1] == self.n: self.n, self._hechos = self.n + 1, self._hasta
            else: self._pendiente = True
        self._revisado = False

    def _vuelta(self, limitado=True):
        """Un disparo. Devuelve si había algo que hacer."""
        self._vueltas += 1
        t0, t, ms = time.time(), ahora(), {}
        def mide(que, f):
            a = time.time(); r = f(); ms[que] = ms.get(que, 0) + int((time.time() - a) * 1000)
            return r
        _dentro[0] += 1
        try:
            if self._hechos is None: self._empieza()
            if not self._pendiente:
                nuevos = mide("latestOffset", lambda: [l.avanza(h, limitado) for l, h in zip(self.lectores, self._hechos)])
                if nuevos == self._hechos:
                    self._quieta = True
                    if not self._progresos: self._apunta(t, t0, ms, None)
                    return False
                self._hasta = nuevos
                mide("walCommit", lambda: self.punto.empieza(self.n, [None if o is None else l.como_json(o) for l, o in zip(self.lectores, nuevos)], self.df.sparkSession.conf))
            if not self._revisado: self.punto.comprueba_estado(self.estados, self.n > 0); self._revisado = True
            lote = Lote(self, self.n, self._hechos, self._hasta)
            mide("addBatch", lambda: self.destino.anade(lote))
            mide("commitOffsets", lambda: self.punto.acaba(self.n))
            self._apunta(t, t0, ms, lote)
            self._hechos, self._pendiente, self.n = self._hasta, False, self.n + 1
            return True
        except NoSimulado: self.stop(); raise
        except Exception as e: self._cae(e); return False
        finally: _dentro[0] -= 1

    def _apunta(self, t, t0, ms, lote):
        dura = max(1, int((time.time() - t0) * 1000))
        ms = dict(sorted({**({"getBatch": 0, "queryPlanning": 0} if lote else {}), **ms, "triggerExecution": dura}.items()))
        hace, self._ultima = None if self._ultima is None else max(t - self._ultima, .001), t
        def ritmo(n, s): return 0.0 if not s or not n else round(n / s, 1)
        def txt(l, o): return "null" if o is None else json.dumps(l.como_json(o), separators=(",", ":"))
        fuentes = []
        for i, l in enumerate(self.lectores):
            n = lote.leidas[i] if lote else 0
            f = l.final(self._hasta[i])
            extra = {}
            if f is not None:
                atras = [v - (self._hasta[i] or {}).get(tp, 0) for tp, v in f.items()] or [0]
                extra = {"avgOffsetsBehindLatest": str(sum(atras) / len(atras)), "maxOffsetsBehindLatest": str(max(atras)), "minOffsetsBehindLatest": str(min(atras))}
            fuentes.append(SourceProgress({"description": l.f.descripcion, "startOffset": txt(l, self._hechos[i]), "endOffset": txt(l, self._hasta[i]), "latestOffset": txt(l, f), "numInputRows": n,
                                           "inputRowsPerSecond": ritmo(n, hace), "processedRowsPerSecond": ritmo(n, dura / 1000), "metrics": extra}))
        n = sum(lote.leidas) if lote else 0
        ops = [StateOperatorProgress({"operatorName": e.nombre, "numRowsTotal": lote.cuentas[0], "numRowsUpdated": lote.cuentas[1], "numRowsRemoved": 0, "numRowsDroppedByWatermark": 0, "numShufflePartitions": 1,
                                      "numStateStoreInstances": 1}) for e in self.estados] if lote else []
        hora = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + f".{int(t * 1000) % 1000:03d}Z"
        self._progresos.append(StreamingQueryProgress({"id": uuid.UUID(self._id), "runId": uuid.UUID(self._run), "name": self._nombre, "timestamp": hora, "batchId": self.n, "batchDuration": dura, "numInputRows": n,
                                                       "inputRowsPerSecond": ritmo(n, hace), "processedRowsPerSecond": ritmo(n, dura / 1000), "durationMs": ms, "eventTime": {}, "stateOperators": ops, "sources": fuentes,
                                                       "sink": SinkProgress({"description": self.destino.descripcion, "numOutputRows": self.destino.filas if lote and self.destino.filas is not None else -1, "metrics": {}}), "observedMetrics": {}}))
        del self._progresos[:-100]

    def _cae(self, e):
        """Un error dentro de un lote para el flujo. El que estaba esperando lo recibe."""
        causa = getattr(e, "causa", None) or str(e)
        def ofs(xs): return "{" + ", ".join(f"{l.f.descripcion}: {json.dumps(l.como_json(o), separators=(',', ':'))}" for l, o in zip(self.lectores, xs) if o is not None) + "}"
        quien = f"[id = {self._id}, runId = {self._run}]"
        self._causa, nada = causa, [None] * len(self.lectores)
        pie = f"=== Streaming Query ===\nIdentifier: {quien}\nCurrent Committed Offsets: {ofs(self._hechos or nada)}\nCurrent Available Offsets: {ofs(getattr(self, '_hasta', None) or nada)}\n\nCurrent State: ACTIVE\nThread State: RUNNABLE"
        self._fallo = StreamingQueryException("STREAM_FAILED", f"Query {quien} terminated with exception: {causa} SQLSTATE: XXKST\n{pie}")
        self._fallo.__cause__ = e
        self._visto = StreamingQueryException("", f"{getattr(e, 'corta', None) or causa}\n\n{pie}")
        self._fin()
        _TODAS_FALLIDAS.append(self)

    def _trabaja(self):
        """Lo que haría Spark ahora mismo. Devuelve si ha avanzado."""
        if not self._activa or self._quieta: return False
        if self._cuando["tipo"] == "once": self._vuelta(False); self._fin(); return True
        if self._cuando["tipo"] == "availableNow":
            while self._activa and self._vuelta(): pass
            self._fin(); return True
        hecho = self._vuelta()
        if self._cada: self._toca = (ahora() // self._cada + 1) * self._cada; return False
        if hecho:
            for q in ACTIVAS:
                if q is not self and not q._cada: q._quieta = False          # puede que lea lo que este acaba de escribir
        return hecho

    def _despierta(self): self._quieta = False

    def processAllAvailable(self):
        """Espera hasta que no quede nada por leer."""
        if self._fallo: raise self._fallo
        if not self._activa: return
        pasa(0, lambda: not self._activa)
        while self._activa and not self._quieta:          # con processingTime, el tiempo avanza hasta el siguiente disparo
            _desfase[0] += max(0, self._toca - ahora()); self._trabaja()
        if self._fallo: raise self._fallo

    def awaitTermination(self, timeout=None):
        if timeout is not None:
            if not isinstance(timeout, (int, float)) or timeout <= 0: raise PySparkValueError("VALUE_NOT_POSITIVE", f"Value for `timeout` must be positive, got '{type(timeout).__name__}'.")
            if self._activa: pasa(timeout, lambda: not self._activa)
        elif self._activa:
            pasa(self._cada * 3, lambda: not self._activa)
            if self._activa: quedarse_esperando("awaitTermination()", self)
        if self._fallo: raise self._fallo
        return None if timeout is None else not self._activa

    def stop(self): self._fin()

    def _fin(self):
        self._activa = False
        if self in ACTIVAS: ACTIVAS.remove(self)
        if self.punto.temporal: shutil.rmtree(self.punto.ruta, ignore_errors=True)

StreamingQuery.__module__ = "pyspark.sql.streaming.query"

def quedarse_esperando(que, q):
    n = len([p for p in q._progresos if p.numInputRows]) if q else 0
    raise PySparkException("SIMULADOR", f"{que} espera hasta que el flujo termine, y este no termina nunca: en Spark real, el programa se quedaría aquí, atento a lo que llegue. "
                           f"Ya ha procesado lo que había ({n} {'lote' if n == 1 else 'lotes'} con datos). Para que acabe solo, usa .trigger(availableNow=True); para esperar un rato, awaitTermination(10).")

class StreamingQueryManager:
    """spark.streams"""
    def __init__(self, sesion): self._s = sesion
    @property
    def active(self): return [q for q in ACTIVAS if q.df.sparkSession is self._s]

    def get(self, id):
        if not isinstance(id, str): raise PySparkValueError("VALUE_NOT_NON_EMPTY_STR", f"Value for `id` must be a non-empty string, got '{id}'.")
        return next((q for q in ACTIVAS if q.id == id), None)

    def awaitAnyTermination(self, timeout=None):
        n = len(self.active)
        def ya(): return bool(_TODAS_FALLIDAS) or len(self.active) < n
        if timeout is not None and (not isinstance(timeout, (int, float)) or timeout <= 0): raise PySparkValueError("VALUE_NOT_POSITIVE", f"Value for `timeout` must be positive, got '{type(timeout).__name__}'.")
        if not ya(): pasa(timeout or 0, ya)
        if _TODAS_FALLIDAS: raise _TODAS_FALLIDAS[0]._fallo
        if timeout is None and not ya() and self.active: quedarse_esperando("awaitAnyTermination()", self.active[0])
        return None if timeout is None else ya()

    def resetTerminated(self): _TODAS_FALLIDAS.clear()
    def addListener(self, listener): raise NoSimulado("spark.streams.addListener()")
    def removeListener(self, listener): raise NoSimulado("spark.streams.removeListener()")

def arranca(df, destino, modo, o, cuando, nombre):
    """writeStream...start()"""
    s = df.sparkSession
    s._viva()
    base = o.get("checkpointlocation")
    if base is None and (c := s.conf.get("spark.sql.streaming.checkpointLocation", None)): base = f"{c}/{nombre or uuid.uuid4()}"
    if base is None and destino.exige: raise AnalysisException("_LEGACY_ERROR_TEMP_1298", 'checkpointLocation must be specified either through option("checkpointLocation", ...) or SparkSession.conf.set("spark.sql.streaming.checkpointLocation", ...).')
    comprueba(df, modo)
    if nombre and any(q.name == nombre for q in ACTIVAS): raise IllegalArgumentException("", f"Cannot start query with name {nombre} as a query with that name is already active in this SparkSession")
    from pyspark.sql._ficheros import _absoluta
    punto = Punto(_absoluta(base) if base else tempfile.mkdtemp(prefix="flujo-").replace("\\", "/"), base is None)
    if base and not destino.sigue(modo) and punto.offsets.numeros():
        raise AnalysisException("_LEGACY_ERROR_TEMP_1299", f"This query does not support recovering from checkpoint location. Delete {base}/offsets to start over.")
    i = punto.quien()
    for q in [q for q in ACTIVAS if q.id == i]: q.stop()          # dos consultas no comparten checkpoint: la nueva para a la que estaba
    q = StreamingQuery(df, destino, modo, punto, cuando, nombre)
    destino.abre(q)
    ACTIVAS.append(q)
    return q

def tras_el_programa():
    """Lo que hay que decir de los flujos cuando el programa ha acabado sin esperarlos."""
    return "".join(f"[Aviso] El flujo {f'«{q.name}» ' if q.name else ''}ha arrancado, pero nadie lo ha esperado: el programa ha terminado antes de que procese nada. Usa processAllAvailable() o awaitTermination().\n" for q in sin_tiempo())
