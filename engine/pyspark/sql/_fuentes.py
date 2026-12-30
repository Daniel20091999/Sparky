"""De dónde lee un flujo: ficheros de una carpeta, Kafka, una tabla Delta o el generador `rate`.

Una `Fuente` es lo que se escribe con spark.readStream. Al arrancar, cada consulta la abre: el `Lector` sabe por dónde va, qué hay nuevo
(`avanza`) y dar las filas entre dos puntos (`tabla`). Los puntos son los offsets que Spark guarda en el checkpoint.
"""
import datetime as dt
import json
import math
import os
import re
from urllib.parse import unquote

from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado
from pyspark.sql import _expr as X, _fechas
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

SOLO_FLUJO = ("maxfilespertrigger", "maxbytespertrigger", "latestfirst", "maxfileage", "filenameonly")


def positivo(o, k, nombre):
    if k not in o: return None
    if not re.fullmatch(r"\s*\+?\d+\s*", o[k]) or int(o[k]) <= 0: raise IllegalArgumentException("", f"Invalid value '{o[k]}' for option '{nombre}', must be a positive integer")
    return int(o[k])


def segundos(t):
    """«5 seconds» o «1 hour 30 minutes», en segundos."""
    n, resto, us = 0, t.strip().lower().removeprefix("interval "), {"microsecond": 1e-6, "millisecond": 1e-3, "second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 604800}
    cs = resto.split()
    def mal(cond, mas): raise IllegalArgumentException(f"INVALID_INTERVAL_FORMAT.{cond}", f"Error parsing '{t}' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. {mas}", "22006")
    if not cs: mal("INPUT_IS_EMPTY", "Interval string cannot be empty.")
    for k in range(0, len(cs), 2):
        if not re.fullmatch(r"[+-]?\d+(\.\d*)?", cs[k]): mal("UNRECOGNIZED_NUMBER", f"Unrecognized number {cs[k]}.")
        if k + 1 == len(cs): mal("MISSING_UNIT", f"Expect a unit name after {cs[k]} but hit EOL.")
        u = cs[k + 1].removesuffix("s")
        if u not in us: mal("INVALID_UNIT", f"Invalid unit '{cs[k + 1]}'.")
        n += float(cs[k]) * us[u]
    return n


class Fuente:
    """Lo común a todas: su esquema y cómo se nombra en los mensajes de Spark."""
    meta = False
    def __init__(self, sesion, o, esq, texto): self.sesion, self.o, self.esq, self.texto = sesion, o, esq, texto


class Lector:
    """Una fuente abierta por una consulta. `tope`: hasta dónde se lee con availableNow, que es lo que había al arrancar."""
    tope = None
    def __init__(self, f, sitio): self.f, self.sitio = f, sitio
    def fija(self): ...
    def como_json(self, x): return x
    def de_json(self, j): return j
    def final(self, x): return None          # latestOffset, solo en Kafka


# ---------------------------------------------------------------- Ficheros
class Ficheros(Fuente):
    meta = True

    def __init__(self, sesion, fmt, ruta, o, esq):
        from pyspark.sql._ficheros import DataFrameReader, _absoluta, _con_file
        if not re.search(r"[*?\[{]", ruta) and not os.path.exists(_absoluta(ruta)): raise AnalysisException("PATH_NOT_FOUND", f"Path does not exist: {ruta}.", "42K03")
        if "cleansource" in o and o["cleansource"].lower() != "off": raise NoSimulado("La opción cleanSource")
        self.fmt, self.ruta, self.abs = fmt, ruta, _absoluta(ruta)
        self.max, self.bytes = positivo(o, "maxfilespertrigger", "maxFilesPerTrigger"), positivo(o, "maxbytespertrigger", "maxBytesPerTrigger")
        if self.max and self.bytes: raise IllegalArgumentException("", "Options 'maxFilesPerTrigger' and 'maxBytesPerTrigger' can't be both set at the same time")
        self.nuevos, self.edad = o.get("latestfirst", "false").lower() == "true", segundos(re.sub(r"(\d)\s*([a-z])\w*$", lambda m: m[1] + " " + {"d": "days", "h": "hours", "m": "minutes", "s": "seconds", "w": "weeks"}[m[2]], o.get("maxfileage", "7 days")))
        self.de_lectura = {k: v for k, v in o.items() if k not in SOLO_FLUJO}
        r = DataFrameReader(sesion).format(fmt)
        r._o, r._esq = dict(self.de_lectura), esq
        super().__init__(sesion, o, r._abrir([ruta]).schema, f"FileSource[{ruta}]")
        self.descripcion = f"FileStreamSource[{_con_file(self.abs)}]"

    def abre(self, sitio): return LectorFicheros(self, sitio)


class LectorFicheros(Lector):
    def __init__(self, f, sitio):
        super().__init__(f, sitio)
        self.lotes, self.vistos = {}, {}
        for n, ls in sitio.todo():
            for e in map(json.loads, ls): self.lotes.setdefault(e["batchId"], {})[e["path"]] = e; self.vistos[e["path"]] = e["timestamp"]
        self.ultimo, self.limpio = max(self.lotes, default=-1), 0
        self._limpia()

    def _limpia(self):
        """Lo que sea más viejo que maxFileAge, contando desde el fichero más nuevo que se ha visto, ya no se mira."""
        if self.vistos and not (self.f.nuevos and self.f.max): self.limpio = max(self.vistos.values()) - self.f.edad * 1000

    def _hay(self):
        from pyspark.sql._ficheros import _uri, listar
        try: fs = [(_uri(x.ruta), int(x.fecha * 1000), x.tam) for x in listar([self.f.ruta], self.f.de_lectura)]
        except AnalysisException: fs = []          # un patron que todavia no cumple nadie
        return sorted(fs, key=lambda x: x[1], reverse=self.f.nuevos)

    def fija(self): self.tope = self._hay()

    def avanza(self, antes, limitado=True):
        fs = [x for x in (self.tope if self.tope is not None else self._hay()) if x[0] not in self.vistos and x[1] >= self.limpio]
        if limitado and self.f.max: fs = fs[:self.f.max]
        if limitado and self.f.bytes:
            k = total = 0
            for x in fs:
                total += x[2]
                if k and total > self.f.bytes: break
                k += 1
            fs = fs[:k]
        if fs:
            self.ultimo += 1
            self.lotes[self.ultimo] = {p: {"path": p, "timestamp": t, "batchId": self.ultimo} for p, t, _ in fs}
            self.vistos.update({p: t for p, t, _ in fs})
            self._limpia()
            self.sitio.apunta(self.ultimo, [json.dumps(e, separators=(",", ":")) for e in self.lotes[self.ultimo].values()], lambda: [json.dumps(e, separators=(",", ":")) for l in self.lotes.values() for e in l.values()])
        return {"logOffset": self.ultimo} if self.ultimo >= 0 else None

    def tabla(self, desde, hasta):
        from pyspark.sql._ficheros import DataFrameReader, _con_file
        a = -1 if desde is None else desde["logOffset"]
        ps = [re.sub(r"^/(?=[A-Za-z]:)", "", unquote(p[7:])) for n, l in sorted(self.lotes.items()) if a < n <= (hasta or {"logOffset": -1})["logOffset"] for p in l]
        if os.path.isdir(self.f.abs) and (fuera := next((p for p in ps if not p.startswith(self.f.abs + "/")), None)): raise IllegalArgumentException("", f"Wrong basePath {self.f.ruta} for the root path: {_con_file(fuera)}")
        r = DataFrameReader(self.f.sesion).format(self.f.fmt)
        r._o, r._esq = {**self.f.de_lectura, **({} if re.search(r"[*?\[{]", self.f.ruta) or os.path.isfile(self.f.abs) else {"basepath": self.f.abs})}, self.f.esq
        d = r._abrir(ps)
        if d.columns == self.f.esq.names: return d
        de = dict(zip(d.columns, d._propias()))
        return d._proyectar([de.get(c.name) or X.Alias(X.Cast(X.Lit(None), c.dataType), c.name) for c in self.f.esq])


# ---------------------------------------------------------------- Kafka
class Kafka(Fuente):
    def __init__(self, sesion, o):
        from pyspark.sql import _kafka as K
        K.revisa(o, True)
        super().__init__(sesion, o, K.esquema(o), "kafka")
        k, v = next((k, o[k]) for k in K.ESTRATEGIAS if k in o)
        self.max = positivo(o, "maxoffsetspertrigger", "maxOffsetsPerTrigger")
        self.descripcion = "KafkaV2[" + {"subscribe": f"Subscribe[{', '.join(x.strip() for x in v.split(','))}]", "subscribepattern": f"SubscribePattern[{v}]", "assign": f"Assign[{v}]"}[k] + "]"

    def abre(self, sitio): return LectorKafka(self, sitio)


class LectorKafka(Lector):
    def __init__(self, f, sitio):
        super().__init__(f, sitio)
        ls = sitio.lee(0)
        self.inicio = self.de_json(json.loads(ls[0])) if ls else None

    def como_json(self, x):
        from pyspark.sql._kafka import como_json
        return como_json(x)
    def de_json(self, j):
        from pyspark.sql._kafka import de_json
        return de_json(j)

    def _fin(self):
        from pyspark.sql import _kafka as K
        return K.finales(K.particiones(self.f.o))

    def fija(self): self.tope = self._fin()

    def desde(self):
        """El punto de partida se decide una vez, la primera, y queda apuntado."""
        from pyspark.sql import _kafka as K
        if self.inicio is None:
            self.inicio = K.resuelve(self.f.o.get("startingoffsets"), K.particiones(self.f.o), "latest")
            self.sitio.apunta(0, [json.dumps(self.como_json(self.inicio), separators=(",", ":"))], None)
        return self.inicio

    def avanza(self, antes, limitado=True):
        antes = self.desde() if antes is None else antes
        fin = self.tope if self.tope is not None else self._fin()
        faltan = {tp: v - antes.get(tp, 0) for tp, v in fin.items()}
        total = sum(faltan.values())
        if not limitado or not self.f.max or total <= self.f.max: return fin
        def parte(n): x = self.f.max * n / total; return math.ceil(x) if x < 1 else math.floor(x)          # a cada particion, segun lo que le falte
        return {tp: min(v, antes.get(tp, 0) + parte(faltan[tp])) for tp, v in fin.items()}

    def final(self, x): return self._fin()

    def tabla(self, desde, hasta):
        from pyspark.sql import _kafka as K
        return K.tramo(self.f.sesion, self.f.o, self.desde() if desde is None else desde, hasta)


# ---------------------------------------------------------------- Delta
class Delta(Fuente):
    """Lee la tabla entera y, después, lo que añada cada versión nueva."""
    def __init__(self, sesion, ruta, o):
        from pyspark.sql import _delta as De
        from pyspark.sql._ficheros import _absoluta, _con_file
        for k in ("startingtimestamp", "readchangefeed", "readchangedata", "excluderegex", "maxbytespertrigger", "witheventtimeorder", "schematrackinglocation"):
            if k in o: raise NoSimulado(f"La opción {k} de un flujo que lee una tabla Delta")
        self.ruta, self.diario = _absoluta(ruta), De.Diario(_absoluta(ruta))
        if not self.diario.existe(): raise AnalysisException("DELTA_SCHEMA_NOT_SET", "Table schema is not set.  Write data into it or use CREATE TABLE to set the schema.")
        super().__init__(sesion, o, StructType([StructField(f.name, f.dataType, f.nullable) for f in self.diario.foto().esq]), "delta")
        self.descripcion, self.max = f"DeltaSource[{_con_file(self.ruta)}]", positivo(o, "maxfilespertrigger", "maxFilesPerTrigger") or 1000

    def abre(self, sitio): return LectorDelta(self, sitio)
    def pide(self, k): return self.o.get(k, "false").lower() == "true"


class LectorDelta(Lector):
    """Un punto es (versión, cuántos ficheros se han leído de ella, ¿es de la primera foto?). Con 0 ficheros, está todo lo anterior a esa versión."""
    def como_json(self, x): return {"sourceVersion": 1, "reservoirId": self.f.diario.foto().meta["id"], "reservoirVersion": x[0], "index": x[1] - 1, "isStartingVersion": x[2]}
    def de_json(self, j): return j["reservoirVersion"], j["index"] + 1, j["isStartingVersion"]
    def fija(self): self.tope = self.f.diario.versiones()[-1]

    def _altas(self, v, primera):
        """Los ficheros que añade la versión `v`; con `primera`, los que forman la tabla entonces."""
        from pyspark.sql._ficheros import _con_file
        d = self.f.diario
        if primera: return sorted((f.a for f in d.foto(v).fs), key=lambda a: (a["modificationTime"], a["path"]))
        acc = d.leer(v)
        altas, bajas = ([a for k, a in acc if k == q and a.get("dataChange", True)] for q in ("add", "remove"))
        if bajas and self.f.pide("skipchangecommits"): return []
        donde = f"This is currently not supported. If {{}} The source table can be found at path {_con_file(self.f.ruta)}."
        if bajas and altas and not self.f.pide("ignorechanges"):
            i = dict(acc)["commitInfo"]
            raise AnalysisException("DELTA_SOURCE_TABLE_IGNORE_CHANGES", f"Detected a data update (for example {i['operation']} (Map({', '.join(f'{k} -> {json.dumps(x)}' for k, x in i['operationParameters'].items())}))) in the source table at version {v}. "
                                    + donde.format("this is going to happen regularly and you are okay to skip changes, set the option 'skipChangeCommits' to 'true'. If you would like the data update to be reflected, please restart this query with a fresh checkpoint directory."))
        if bajas and not altas and not self.f.pide("ignoredeletes") and not self.f.pide("ignorechanges"):
            raise AnalysisException("DELTA_SOURCE_IGNORE_DELETE", f"Detected deleted data (for example {bajas[0]['path']}) from streaming source at version {v}. " + donde.format("you'd like to ignore deletes, set the option 'ignoreDeletes' to 'true'."))
        return altas

    def _inicio(self):
        v, vs = self.f.o.get("startingversion"), self.f.diario.versiones()
        return (vs[-1], 0, True) if v is None else (vs[-1] + 1 if v == "latest" else int(v), 0, False)

    def _tramo(self, desde, hasta=None, n=None):
        """Los ficheros que siguen a `desde`, y el punto al que se llega."""
        (v, k, primera), sal, fin = desde, [], self.tope if self.tope is not None else self.f.diario.versiones()[-1]
        while v <= fin and (hasta is None or (v, k) < hasta[:2]):
            fs = self._altas(v, primera)
            for a in fs[k:]:
                if hasta is not None and (v, k) >= hasta[:2]: break
                if n is not None and len(sal) >= n: return sal, (v, k, primera)
                sal.append((v, a)); k += 1
            if hasta is None or v < hasta[0]: v, k, primera = v + 1, 0, False
            else: break
        return sal, (v, k, primera)

    def avanza(self, antes, limitado=True):
        fs, fin = self._tramo(antes or self._inicio(), n=self.f.max if limitado else None)
        return fin if fs or antes is not None and fin != antes else antes

    def tabla(self, desde, hasta):
        from pyspark.sql import _delta as De
        fs, _ = self._tramo(desde or self._inicio(), hasta) if hasta else ([], None)
        return De.abierta(self.f.sesion, self.f.diario, max((v for v, _ in fs), default=None), [De.FicheroDelta(self.f.ruta, a) for _, a in fs])


# ---------------------------------------------------------------- rate: filas inventadas, tantas por segundo
class Rate(Fuente):
    def __init__(self, sesion, o):
        for k in ("rampuptime",):
            if k in o: raise NoSimulado(f"La opción {k} de rate")
        self.por = positivo(o, "rowspersecond", "rowsPerSecond") or 1
        super().__init__(sesion, o, StructType([StructField("timestamp", TimestampType()), StructField("value", LongType())]), "rate")
        self.descripcion = f"RateStreamV2[rowsPerSecond={self.por}, rampUpTimeSeconds=0, numPartitions={o.get('numpartitions', 'default')}"

    def abre(self, sitio): return LectorRate(self, sitio)


class LectorRate(Lector):
    def __init__(self, f, sitio):
        from pyspark.sql._flujos import ahora
        super().__init__(f, sitio)
        ls = sitio.lee(0)
        self.t0 = int(ls[0]) if ls else int(ahora() * 1000)
        if not ls: sitio.apunta(0, [str(self.t0)], None)

    def avanza(self, antes, limitado=True):
        from pyspark.sql._flujos import ahora
        return max(0, int(ahora() - self.t0 / 1000))

    def tabla(self, desde, hasta):
        n = self.f.por
        filas = [(_fechas.EPOCA + dt.timedelta(milliseconds=self.t0 + i * 1000 // n), i) for i in range((desde or 0) * n, hasta * n)]
        return self.f.sesion._base(filas, self.f.esq, self.f.sesion.sparkContext.defaultParallelism)


def texto_solo(): return StructType([StructField("value", StringType())])
