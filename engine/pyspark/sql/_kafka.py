"""El conector de Kafka de Spark: leer y escribir, por lotes o en un flujo. Los mensajes están en `kafka/_servidor.py`."""
import datetime as dt
import json
import re

from kafka import _servidor as S
from pyspark.errors import AnalysisException, IllegalArgumentException, NoSimulado, Py4JJavaError
from pyspark.sql import _arbol as T, _fechas
from pyspark.sql._nucleo import DataFrame, Row
from pyspark.sql.types import ArrayType, BinaryType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

ESTRATEGIAS = ("subscribe", "subscribepattern", "assign")
_CABECERA = StructType([StructField("key", StringType()), StructField("value", BinaryType())])


def _mal(t, clase=IllegalArgumentException, cond=""): raise clase(cond, t)
def _java(t): return Py4JJavaError("", f"An error occurred while calling o99.load.\n: {t}")


def esquema(o):
    fs = [StructField("key", BinaryType()), StructField("value", BinaryType()), StructField("topic", StringType()), StructField("partition", IntegerType()), StructField("offset", LongType()),
          StructField("timestamp", TimestampType()), StructField("timestampType", IntegerType())]
    return StructType(fs + ([StructField("headers", ArrayType(_CABECERA))] if o.get("includeheaders", "").lower() == "true" else []))


def revisa(o, flujo):
    """Las opciones de una lectura, antes de leer nada."""
    dadas = [k for k in ESTRATEGIAS if k in o]
    if len(dadas) != 1:
        _mal(("Only one of the following options can" if dadas else "One of the following options must") + " be specified for Kafka source: subscribe, subscribepattern, assign. See the docs for more details.")
    for k in ("startingtimestamp", "endingtimestamp", "startingoffsetsbytimestamp", "endingoffsetsbytimestamp", "minpartitions", "maxrecordsperpartition", "minoffsetspertrigger"):
        if k in o: raise NoSimulado(f"La opción {k} de Kafka")
    if "kafka.auto.offset.reset" in o:
        _mal("\nKafka option 'auto.offset.reset' is not supported.\nInstead set the source option 'startingoffsets' to 'earliest' or 'latest'\nto specify where to start. Structured Streaming manages which offsets are consumed\n"
             "internally, rather than relying on the kafkaConsumer to do it. This will ensure that no\ndata is missed when new topics/partitions are dynamically subscribed. Note that\n"
             "'startingoffsets' only applies when a new Streaming query is started, and\nthat resuming will always pick up from where the query left off. See the docs for more\ndetails.\n         ")
    if "kafka.bootstrap.servers" not in o: _mal("Option 'kafka.bootstrap.servers' must be specified for configuring Kafka consumer")
    ini, fin = o.get("startingoffsets", "").strip().lower(), o.get("endingoffsets", "").strip().lower()
    if flujo and fin: _mal("ending offset not valid in streaming queries")
    if not flujo and ini == "latest": _mal("starting offset can't be latest for batch queries on Kafka")
    if not flujo and fin == "earliest": _mal("ending offset can't be earliest for batch queries on Kafka")
    if not flujo and ini.startswith("{"):
        for t, ps in json.loads(o["startingoffsets"]).items():
            for p, v in ps.items():
                if v == -1: _mal(f"startingOffsets for {t}-{p} can't be latest for batch queries on Kafka")


def _conecta(o):
    if not S.responde(o["kafka.bootstrap.servers"]):
        raise _java("java.util.concurrent.ExecutionException: org.apache.kafka.common.errors.TimeoutException: Timed out waiting for a node assignment. En el curso, el servidor de Kafka está en localhost:9092.")


def particiones(o):
    """Las particiones que pide la lectura: [(tema, número)]."""
    _conecta(o)
    if "assign" in o: return sorted((t, int(p)) for t, ps in json.loads(o["assign"]).items() for p in ps)
    if "subscribe" in o:
        ts = [t.strip() for t in o["subscribe"].split(",") if t.strip()]
        if any(t not in S.TEMAS for t in ts):
            raise _java("java.util.concurrent.ExecutionException: org.apache.kafka.common.errors.UnknownTopicOrPartitionException: This server does not host this topic-partition.")
    else: ts = [t for t in S.TEMAS if re.search(o["subscribepattern"], t)]
    return sorted((t, p) for t in ts for p in range(len(S.TEMAS[t])))


def finales(tps): return {tp: len(S.TEMAS[tp[0]][tp[1]]) for tp in tps}


def resuelve(texto, tps, normal):
    """De earliest, latest o un JSON con el offset de cada partición, a números."""
    t, fin = (texto or normal).strip(), finales(tps)
    if t.lower() == "earliest": return dict.fromkeys(tps, 0)
    if t.lower() == "latest": return fin
    dados = {(a, int(p)): v for a, ps in json.loads(t).items() for p, v in ps.items()}
    if set(dados) != set(tps):
        def lista(x): return "Set(" + ", ".join(f"{a}-{p}" for a, p in sorted(x)) + ")"
        raise _java("org.apache.spark.sql.kafka010.KafkaIllegalStateException: Partitions specified for Kafka start offsets don't match what are assigned. Maybe topic partitions are created \n"
                    f"or deleted while the query is running. Use -1 for latest, -2 for earliest.\nSpecified: {lista(dados)} Assigned: {lista(tps)}")
    return {tp: 0 if v == -2 else fin[tp] if v == -1 else v for tp, v in dados.items()}


def como_json(d):
    sal = {}
    for (t, p), v in sorted(d.items()): sal.setdefault(t, {})[str(p)] = v
    return sal


def de_json(j): return {(t, int(p)): v for t, ps in j.items() for p, v in ps.items()}


def filas(tp, desde, hasta, cabeceras):
    t, p = tp
    for i in range(desde, hasta):
        r = S.TEMAS[t][p][i]
        f = (r.clave, r.valor, t, p, i, _fechas.EPOCA + dt.timedelta(milliseconds=r.instante), 0)
        yield f + (([Row._de(_CABECERA.names, (k, v)) for k, v in r.cabeceras] or None,) if cabeceras else ())


def tramo(sesion, o, desde, hasta):
    """La tabla con los mensajes entre dos juegos de offsets. Cada partición de Kafka es una de Spark."""
    esq = esquema(o)
    def fn():
        a, b = (x() if callable(x) else x for x in (desde, hasta))
        for tp in sorted(b):
            if b[tp] > len(S.TEMAS.get(tp[0], [[]] * 99)[tp[1]]):
                raise _java("org.apache.spark.sql.kafka010.KafkaIllegalStateException: Some data may have been lost because they are not available in Kafka any more;\neither the data was aged out by Kafka or the topic may have "
                            "been deleted before all the data in the\ntopic was processed.\nIf you don't want your streaming query to fail on such cases, set the source option failOnDataLoss to false.")
        return [list(filas(tp, a.get(tp, 0), b[tp], len(esq) > 7)) for tp in sorted(b)] or [[]]
    r = DataFrame(sesion, esq, fn, 1, lambda: ["Scan KafkaRelation"])
    return r._es(lambda: T.P("rdd", cols=T.columnas(esq)))


def leer(sesion, o):
    """spark.read.format("kafka")"""
    revisa(o, False)
    return tramo(sesion, o, lambda: resuelve(o.get("startingoffsets"), particiones(o), "earliest"), lambda: resuelve(o.get("endingoffsets"), particiones(o), "latest"))


def comprueba(esq, o):
    """Las columnas que Kafka entiende. Las demás se ignoran sin avisar."""
    ts = {f.name.lower(): (k, f.dataType) for k, f in enumerate(esq)}
    def mal(t): _mal(t, AnalysisException, "_LEGACY_ERROR_TEMP_3080")
    def de(n, valen, pide):
        if n in ts and not isinstance(ts[n][1], valen): mal(f"{n} attribute unsupported type {ts[n][1].simple}. {n} must be a(n) {pide}")
    if "topic" not in o and "topic" not in ts: mal("topic option required when no 'topic' attribute is present. Use the topic option for setting a topic.")
    de("topic", StringType, "string"); de("key", (StringType, BinaryType), "string or binary")
    if "value" not in ts: mal("Required attribute 'value' not found")
    de("value", (StringType, BinaryType), "string or binary"); de("partition", IntegerType, "int")
    return {n: k for n, (k, _) in ts.items()}


def escribir(d, o, modo="append"):
    """df.write.format("kafka"): un mensaje por fila."""
    if modo in ("overwrite", "ignore"): _mal(f"Save mode {modo.title()} not allowed for Kafka. Allowed save modes are Append and ErrorIfExists (default).", AnalysisException, "_LEGACY_ERROR_TEMP_3081")
    ks = comprueba(d.schema, o)
    if "kafka.bootstrap.servers" not in o: raise Py4JJavaError("", "An error occurred while calling o99.save.\n: org.apache.spark.SparkException: Kafka option bootstrap.servers is not set. Please make sure it is set and retry.")
    _conecta(o)
    if "headers" in ks: raise NoSimulado("Escribir cabeceras de Kafka")
    def b(v): return v.encode() if isinstance(v, str) else None if v is None else bytes(v)
    for p in d._ejecutar("write"):
        for f in p:
            S.anadir(o.get("topic") or f[ks["topic"]], b(f[ks["key"]]) if "key" in ks else None, b(f[ks["value"]]), f[ks["partition"]] if "partition" in ks else None)
