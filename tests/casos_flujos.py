"""Casos del bloque 32: Structured Streaming, con ficheros, Kafka y Delta. Los de Delta (`b32_delta`) van en los procesos que llevan su conector."""
_F = r'''import os, json, time, glob, shutil, re, warnings
from pyspark.sql import Window
warnings.simplefilter("ignore"); X = "CARPETA"; shutil.rmtree(X, ignore_errors=True); os.makedirs(X + "/ent"); E = "cuenta STRING, importe INT"; RELOJ = [time.time() - 1000]; AN = dict(availableNow=True)
def prueba(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, str(x).split(" SQLSTATE")[0].strip().split("\n")[0][:300])
def esc(n, *fs, c="ent"):
    RELOJ[0] += 10; r = f"{X}/{c}/{n}"; os.makedirs(os.path.dirname(r), exist_ok=True)
    with open(r, "w") as x: x.write("cuenta,importe\n" + "".join(f"{f}\n" for f in fs))
    os.utime(r, (RELOJ[0], RELOJ[0]))
def flujo(c="ent", **o): return spark.readStream.schema(E).options(header=True, **o).csv(f"{X}/{c}")
def filas(d): return sorted(map(tuple, d.collect()), key=str)
def va(q, s=90): q.awaitTermination(s); return [(p.batchId, p.numInputRows) for p in q.recentProgress]
def corre(d, modo="append", fmt="noop", path=None, fb=None, part=None, **o):
    w = d.writeStream.outputMode(modo).options(**o); w = w.partitionBy(part) if part else w
    return va((w.foreachBatch(fb) if fb else w.format(fmt)).trigger(**AN).start(path))
def lotes(d, modo="append", **o): r = []; corre(d, modo, fb=lambda x, i: r.append((i, filas(x))), **o); return r
def hay(*c): return sorted(f for f in os.listdir("/".join((X,) + c)) if f[0] != ".")
def fin():
    for q in spark.streams.active: q.stop()
    spark.streams.resetTerminated()
esc("a.csv", "ES01,10", "ES02,20"); esc("b.csv", "ES01,5", "ES03,7"); esc("c.csv", "ES02,1")
'''
_K = r'''from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient, TopicPartition
from kafka.admin import NewTopic
S = "localhost:9092"; adm = KafkaAdminClient(bootstrap_servers=S); pro = KafkaProducer(bootstrap_servers=S, key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode()); T = "CARPETA"
def manda(k, v, **o): r = pro.send(T, key=k, value=v, **o).get(timeout=20); return r.partition, r.offset
def lee(**o): return spark.read.format("kafka").options(**{"kafka.bootstrap.servers": S, "subscribe": T, **o}).load()
def fl(**o): return spark.readStream.format("kafka").options(**{"kafka.bootstrap.servers": S, "subscribe": T, **o}).load()
def come(n=None, **o):
    c = KafkaConsumer(T, bootstrap_servers=S, consumer_timeout_ms=3000, **o); r = []
    for m in c:
        r.append((m.partition, m.offset, m.key and m.key.decode(), json.loads(m.value)))
        if len(r) == n: break
    return (len(r) if n else sorted(r)), c
adm.create_topics([NewTopic(T, 3, 1)])
CTAS = ["ES01", "ES04", "ES10", "ES02", "ES07", "ES01"]
'''
_N = {
"b32_basico": r'''m = flujo(); print(m.isStreaming, spark.range(1).isStreaming, m, m.columns); m.printSchema()
prueba("sin esquema", lambda: spark.readStream.csv(X + "/ent")); prueba("no existe", lambda: spark.readStream.schema(E).csv(X + "/nada"))
for n in "show count collect first toPandas isEmpty cache localCheckpoint".split(): prueba(n, lambda: getattr(m, n)())
prueba("write", lambda: m.write.parquet(X + "/z")); prueba("rdd", lambda: m.rdd); prueba("batch", lambda: spark.range(3).writeStream); prueba("mode", lambda: m.writeStream.mode("append"))
q = m.where("importe % 1000 > 5").select("cuenta", (F.col("importe") * 2).alias("d")).writeStream.format("memory").queryName("bas").start(); q.processAllAvailable(); print(q.name, q.isActive, filas(spark.table("bas"))); esc("d.csv", "ES09,9"); q.processAllAvailable(); print(filas(spark.table("bas")), [(p.batchId, p.numInputRows) for p in q.recentProgress], q.lastProgress["numInputRows"], q.lastProgress.sink.description)
esc("d.csv", "ES09,9", "ES11,11"); q.processAllAvailable(); print("cambiado", spark.table("bas").count()); esc("_e.csv", "ZZ,99"); esc(".f.csv", "ZZ,99"); q.processAllAvailable(); print("ocultos", spark.table("bas").count()); os.remove(X + "/ent/a.csv"); q.processAllAvailable(); print("borrado", spark.table("bas").count())
print([x.name for x in spark.streams.active], spark.streams.get(q.id) is None); prueba("mismo nombre", lambda: m.writeStream.format("noop").queryName("bas").start()); prueba("espera", lambda: q.awaitTermination(1)); q.stop(); print(q.isActive, q.status, q.exception(), spark.table("bas").count(), q.awaitTermination()); prueba("cero", lambda: q.awaitTermination(0))
m.createOrReplaceTempView("vf"); s = spark.sql("SELECT cuenta, sum(importe) AS t FROM vf GROUP BY cuenta"); print(s.isStreaming, spark.table("vf").isStreaming); print(lotes(s, "complete")); spark.catalog.dropTempView("vf"); fin()''',
"b32_modos": r'''m = flujo(maxFilesPerTrigger=1); a = m.groupBy("cuenta").agg(F.sum("importe").alias("t"), F.count("*").alias("n"))
for k in ("append", "complete", "update", "todo"): prueba("sin " + k, lambda: lotes(m, k)); prueba("con " + k, lambda: lotes(a, k))
prueba("orden", lambda: corre(m.orderBy("importe"))); prueba("orden update", lambda: corre(a.orderBy("t"), "update")); r = []; corre(a.orderBy(F.desc("t"), "cuenta"), "complete", fb=lambda d, i: r.append([tuple(x) for x in d.collect()])); print(r); prueba("limit complete", lambda: [len(x[1]) for x in lotes(a.orderBy("t").limit(1), "complete")])
prueba("distinct", lambda: lotes(m.select("cuenta").distinct())); prueba("dropDuplicates", lambda: [(i, len(x)) for i, x in lotes(m.dropDuplicates(["cuenta"]))]); prueba("ventana", lambda: corre(m.withColumn("n", F.row_number().over(Window.partitionBy("cuenta").orderBy("importe"))))); prueba("dos", lambda: corre(a.groupBy("n").count(), "complete")); prueba("countDistinct", lambda: corre(m.groupBy().agg(F.countDistinct("cuenta")), "complete")); prueba("approx", lambda: lotes(m.groupBy().agg(F.approx_count_distinct("cuenta")), "complete")); prueba("pivot", lambda: m.groupBy("cuenta").pivot("importe")); prueba("having", lambda: lotes(a.where("t > 10"), "update"))
cli = spark.createDataFrame([("ES01", "Ana"), ("ES02", "Luis")], "cuenta STRING, titular STRING")
for h in ("inner", "left", "right", "full", "left_semi", "left_anti"): prueba("join " + h, lambda: lotes(m.join(cli, "cuenta", h)))
prueba("al reves", lambda: lotes(cli.join(m, "cuenta", "right"))); prueba("al reves mal", lambda: corre(cli.join(m, "cuenta", "left"))); prueba("union mixta", lambda: corre(m.union(spark.createDataFrame([("a", 1)], E)))); prueba("union", lambda: sorted(n for _, n in corre(m.union(m)))); fin()''',
"b32_salidas": r'''m = flujo(); a = m.groupBy("cuenta").count()
prueba("memory", lambda: corre(m, fmt="memory")); prueba("sin ruta", lambda: corre(m, fmt="parquet")); prueba("sin checkpoint", lambda: corre(m, fmt="parquet", path=X + "/s0")); prueba("parquet complete", lambda: corre(a, "complete", "parquet", X + "/s0", checkpointLocation=X + "/c0")); prueba("parquet update", lambda: corre(a, "update", "parquet", X + "/s0", checkpointLocation=X + "/c00")); prueba("formato", lambda: corre(m, fmt="pepe")); prueba("lee formato", lambda: spark.readStream.format("pepe").load())
print(corre(flujo(maxFilesPerTrigger=1), fmt="parquet", path=X + "/s1", checkpointLocation=X + "/c1"), filas(spark.read.parquet(X + "/s1")), hay("c1"), hay("c1", "offsets"), hay("c1", "commits"), hay("s1", "_spark_metadata")); esc("d.csv", "ES09,9"); print(corre(flujo(maxFilesPerTrigger=1), fmt="parquet", path=X + "/s1", checkpointLocation=X + "/c1"), corre(flujo(maxFilesPerTrigger=1), fmt="parquet", path=X + "/s1", checkpointLocation=X + "/c1"), spark.read.parquet(X + "/s1").count())
spark.createDataFrame([("INTRUSO", 1)], E).write.mode("append").parquet(X + "/s1"); print("intruso", spark.read.parquet(X + "/s1").count()); shutil.rmtree(X + "/c1"); print("sin checkpoint", corre(m, fmt="parquet", path=X + "/s1", checkpointLocation=X + "/c1"), spark.read.parquet(X + "/s1").count())
print(corre(m, fmt="parquet", path=X + "/s2", checkpointLocation=X + "/c2", part="cuenta"), sorted(x for x in hay("s2") if x[0] != "_"), filas(spark.read.parquet(X + "/s2"))); print(corre(m, fmt="csv", path=X + "/s3", checkpointLocation=X + "/c3", header=True), filas(spark.read.csv(X + "/s3", header=True)))
def mem(): q = m.writeStream.format("memory").queryName("mm").option("checkpointLocation", X + "/cm").trigger(**AN).start(); va(q); return spark.table("mm").count()
prueba("mem", mem); prueba("mem otra vez", mem); q = a.writeStream.outputMode("complete").format("memory").queryName("mc").start(); q.processAllAvailable(); print(filas(spark.table("mc"))); q.stop()
q = m.writeStream.option("checkpointLocation", X + "/ct").trigger(**AN).toTable("t_flujo"); va(q); print(spark.table("t_flujo").count()); spark.sql("DROP TABLE t_flujo"); fin()''',
"b32_disparo": r'''m = flujo(); w = m.writeStream; prueba("nada", lambda: w.trigger()); prueba("dos", lambda: w.trigger(once=True, availableNow=True)); prueba("malo", lambda: w.trigger(processingTime="cinco segundos").format("noop").start()); prueba("numero", lambda: w.trigger(processingTime=5)); prueba("vacio", lambda: w.trigger(processingTime="")); prueba("False", lambda: w.trigger(availableNow=False)); prueba("nombre", lambda: w.queryName("")); prueba("modo", lambda: w.outputMode(""))
for n in range(4): esc(f"f{n}.csv", f"ES1{n},{n}")
print(corre(m), corre(flujo(maxFilesPerTrigger=3)), corre(flujo(maxFilesPerTrigger=100))); q = flujo(maxFilesPerTrigger=1).writeStream.format("noop").trigger(once=True).start(); print(va(q)); 
try: corre(flujo(maxFilesPerTrigger=0))
except Exception as x: print("Invalid value '0' for option 'maxFilesPerTrigger', must be a positive integer" in str(x))
print(lotes(flujo(maxFilesPerTrigger=3, latestFirst=True))); print(corre(flujo(maxBytesPerTrigger=30)))
r = []; q = m.writeStream.foreachBatch(lambda d, i: r.append((i, d.count()))).trigger(processingTime="2 seconds").start(); q.processAllAvailable(); esc("g.csv", "ES20,1"); time.sleep(5); q.stop(); print(r); fin()''',
"b32_ficheros": r'''for d in (1, 2): esc(f"dia=2026-01-0{d}/a.csv", f"ES0{d},{d}", c="par")
P = lambda e: spark.readStream.schema(e).option("header", True).csv(X + "/par"); P(E).printSchema(); print(lotes(P(E + ", dia DATE")), lotes(P(E)))
def pon(n, dias): esc(n, "Z,1", c="vie"); t = time.time() - dias * 86400; os.utime(f"{X}/vie/{n}", (t, t))
pon("hoy.csv", 0); pon("hace3.csv", 3); pon("hace30.csv", 30); V = lambda **o: corre(flujo("vie", **o), checkpointLocation=X + "/cv"); print(V()); pon("hace20.csv", 20); pon("hace2.csv", 2); print(V(), corre(flujo("vie", maxFilesPerTrigger=1)))
esc("m.csv", "ES01,abc", "ES02,3", c="mal"); print(lotes(flujo("mal")), lotes(flujo("mal", mode="DROPMALFORMED"))); prueba("failfast", lambda: corre(flujo("mal", mode="FAILFAST")))
os.makedirs(X + "/vac"); q = flujo("vac").writeStream.format("noop").trigger(**AN).start(); print(va(q)); esc("k.csv", "ES05,5", c="glo/uno"); esc("k.csv", "ES06,6", c="glo/dos"); print(lotes(flujo("glo/*")))
with open(X + "/ent/j.json", "w") as f: f.write('{"cuenta": "ES30", "importe": 3}\n{"cuenta": "ES31"}\n')
print(lotes(spark.readStream.schema(E).option("pathGlobFilter", "*.json").json(X + "/ent"))); print(lotes(spark.readStream.option("pathGlobFilter", "c.csv").text(X + "/ent"))); d = flujo().select("cuenta", F.regexp_extract(F.input_file_name(), "([^/]+)$", 1).alias("f"), F.col("_metadata.file_name").alias("m")); print(lotes(d.where("f = 'b.csv'"))); fin()''',
"b32_checkpoint": r'''A = lambda: flujo(maxFilesPerTrigger=1).groupBy("cuenta").agg(F.sum("importe").alias("s"), F.count("*").alias("n")); K = dict(checkpointLocation=X + "/ca"); print(lotes(A(), "update", **K)); esc("h.csv", "ES01,100"); print(lotes(A(), "update", **K)); print(hay("ca"), hay("ca", "offsets"), hay("ca", "commits"))
prueba("cambia el calculo", lambda: corre(flujo().groupBy("cuenta").agg(F.max("importe").alias("s")), "update", **K)); prueba("otra clave", lambda: corre(flujo().groupBy("importe").agg(F.sum("importe").alias("s"), F.count("*").alias("n")), "update", **K))
esc("i.csv", "ES01,1"); esc("j.csv", "ES01,2"); r = []
def rompe(d, i):
    r.append((i, filas(d)))
    if i == 2: raise ValueError("se ha ido la luz")
q = flujo(maxFilesPerTrigger=2).writeStream.foreachBatch(rompe).option("checkpointLocation", X + "/cr").trigger(**AN).start(); prueba("falla", q.awaitTermination); print(r, q.isActive, "se ha ido la luz" in str(q.exception()), hay("cr", "offsets"), hay("cr", "commits"))
esc("k.csv", "ES77,1"); r = []; va(flujo(maxFilesPerTrigger=1).writeStream.foreachBatch(lambda d, i: r.append((i, filas(d)))).option("checkpointLocation", X + "/cr").trigger(**AN).start()); print(r)
C = dict(checkpointLocation=X + "/cc"); print(corre(flujo(), **C)); esc("l.csv", "ES01,50"); print(lotes(flujo().where("importe > 10").withColumn("x", F.lit(1)), **C)); prueba("dos fuentes", lambda: corre(flujo().union(flujo()), **C))
spark.conf.set("spark.sql.streaming.checkpointLocation", X + "/todos"); va(flujo().writeStream.format("parquet").queryName("con_nombre").trigger(**AN).start(X + "/st")); print(hay("todos")); spark.conf.unset("spark.sql.streaming.checkpointLocation"); fin()''',
"b32_foreachbatch": r'''def vista(d, i):
    d.createOrReplaceTempView("lote"); prueba("spark.sql", lambda: spark.sql("SELECT * FROM lote").count()); print("la suya", d.sparkSession.sql("SELECT count(*) FROM lote").first()[0], d.isStreaming, type(i).__name__, d.sparkSession is spark)
corre(flujo(), fb=vista); print(corre(flujo(), fb=lambda d, i: (d.count(), d.count()))); print(corre(flujo(), fb=lambda d, i: (d.persist(), d.count(), d.count(), d.unpersist())))
def dos(d, i): d.persist(); d.write.mode("append").parquet(X + "/todo"); d.where("importe < 0 OR importe >= 10").write.mode("overwrite").parquet(f"{X}/gordos/lote={i}"); d.unpersist()
corre(flujo(maxFilesPerTrigger=1), fb=dos); print(filas(spark.read.parquet(X + "/todo")), sorted(hay("gordos")), filas(spark.read.parquet(X + "/gordos")))
prueba("no es funcion", lambda: type(flujo().writeStream.foreachBatch("x")).__name__); prueba("un parametro", lambda: corre(flujo(), fb=lambda d: None))
def mala(d, i): raise RuntimeError("uy")
q = flujo().writeStream.foreachBatch(mala).start(); prueba("falla", q.processAllAvailable); prueba("parar", q.stop); prueba("esperar", q.awaitTermination); prueba("cualquiera", lambda: spark.streams.awaitAnyTermination(1)); spark.streams.resetTerminated(); q = flujo().writeStream.foreachBatch(lambda d, i: d.nada).trigger(**AN).start(); prueba("mal nombre", q.awaitTermination); fin()''',
"b32_delta_flujo": r'''H = lambda: spark.sql("SELECT version, operation, operationParameters.outputMode AS m, operationParameters.epochId AS e FROM (DESCRIBE HISTORY delta.`" + os.path.abspath(X + "/d").replace("\\", "/") + "`)"); D = lambda **o: spark.readStream.format("delta").options(**o).load(X + "/d")
print(corre(flujo(maxFilesPerTrigger=1), fmt="delta", path=X + "/d", checkpointLocation=X + "/c1"), filas(spark.read.format("delta").load(X + "/d")), filas(H())); a = flujo().groupBy("cuenta").agg(F.sum("importe").alias("s")); print(corre(a, "complete", "delta", X + "/d2", checkpointLocation=X + "/c2"), filas(spark.read.format("delta").load(X + "/d2")))
prueba("update", lambda: corre(a, "update", "delta", X + "/d3", checkpointLocation=X + "/c3")); prueba("sin checkpoint", lambda: corre(flujo(), fmt="delta", path=X + "/d4")); K = dict(checkpointLocation=X + "/cf"); print(lotes(D(), **K)); spark.createDataFrame([("ES07", 7)], E).write.format("delta").mode("append").save(X + "/d"); print(lotes(D(), **K)); print([len(x) for _, x in lotes(D(maxFilesPerTrigger=1))], lotes(D(startingVersion=2)), lotes(D(startingVersion="latest")))
from delta.tables import DeltaTable
t = DeltaTable.forPath(spark, X + "/d"); t.delete("cuenta = 'ES07'"); prueba("borrado", lambda: corre(D(), **K)); print(lotes(D(skipChangeCommits=True), **K)); print(lotes(D()))
esc("d.csv", "ES01,-3", "ES08,8")
def junta(d, i): DeltaTable.forPath(d.sparkSession, X + "/s").alias("s").merge(d.groupBy("cuenta").agg(F.sum("importe").alias("importe")).alias("n"), "s.cuenta = n.cuenta").whenMatchedUpdate(set={"saldo": "s.saldo + n.importe"}).whenNotMatchedInsert(values={"cuenta": "n.cuenta", "saldo": "n.importe"}).execute()
spark.createDataFrame([], "cuenta STRING, saldo BIGINT").write.format("delta").save(X + "/s"); corre(flujo(maxFilesPerTrigger=1), fb=junta); print(filas(spark.read.format("delta").load(X + "/s")))
def unavez(d, i): d.write.format("delta").mode("append").option("txnAppId", "movs").option("txnVersion", i).save(X + "/u")
corre(flujo(), fb=unavez); corre(flujo(), fb=unavez); print(spark.read.format("delta").load(X + "/u").count()); fin()''',
"b32_kafka_cliente": _K + r'''print([manda(k, {"n": i}) for i, k in enumerate(CTAS)], manda("ES01", {"n": 9}, partition=0)); print(T in adm.list_topics(), [(x["name"], len(x["partitions"])) for x in adm.describe_topics([T])], pro.partitions_for(T))
r, c = come(group_id=T + "1", auto_offset_reset="earliest"); print(r); c.close(); r, c = come(group_id=T + "1", auto_offset_reset="earliest"); print("otra vez", r); c.close(); r, c = come(group_id=T + "2", auto_offset_reset="earliest"); print("otro grupo", len(r)); c.close(); r, c = come(); print("sin grupo, desde ahora", r); c.close()
r, c = come(2, group_id=T + "3", auto_offset_reset="earliest", enable_auto_commit=False); print(r); c.close(); r, c = come(group_id=T + "3", auto_offset_reset="earliest", enable_auto_commit=False); print("sin anotar, se repite", len(r)); c.commit(); print(sorted((t.partition, c.committed(t), c.position(t)) for t in c.assignment())); c.close(); r, c = come(group_id=T + "3", auto_offset_reset="earliest"); print("anotado", r); c.close()
def tipo(f):
    try: return f()
    except Exception as x: return type(x).__name__, str(x)[:60]
b = KafkaProducer(bootstrap_servers=S); print(tipo(lambda: b.send(T, value="texto")), tipo(lambda: b.send(T)), tipo(lambda: b.send(T, value=b"1", partition=9)), tipo(lambda: adm.create_topics([NewTopic(T, 1, 1)]))[0]); b.close(); print(tipo(lambda: b.send(T, value=b"1")))
c = KafkaConsumer(bootstrap_servers=S, consumer_timeout_ms=3000); t = TopicPartition(T, 0); c.assign([t]); c.seek(t, 1); print([json.loads(m.value) for m in c], c.position(t), c.beginning_offsets([t]), c.end_offsets([t])); c.close()''',
"b32_kafka_lotes": _K + r'''[manda(k, {"cuenta": k, "importe": i * 10}) for i, k in enumerate(CTAS)]; k = lee(); k.printSchema(); print(k.columns, k.isStreaming); q = k.select(F.col("key").cast("string"), F.col("value").cast("string"), "partition", "offset", "timestampType"); print(filas(q)); q.orderBy("partition", "offset").show(3, False); print(type(k.first().value).__name__, k.select((F.col("timestamp") > "2026-01-01").alias("t")).distinct().collect())
d = k.select(F.from_json(F.col("value").cast("string"), "cuenta STRING, importe INT").alias("d")).select("d.*"); print(filas(d), filas(d.groupBy("cuenta").sum("importe")))
print(lee(startingOffsets='{"%s":{"0":1,"1":-2,"2":-2}}' % T).count(), lee(endingOffsets='{"%s":{"0":1,"1":0,"2":-1}}' % T).count()); prueba("sin tema", lambda: spark.read.format("kafka").option("kafka.bootstrap.servers", S).load()); prueba("sin servidor", lambda: spark.read.format("kafka").option("subscribe", T).load()); prueba("latest", lambda: lee(startingOffsets="latest").count()); prueba("ending", lambda: lee(endingOffsets="earliest").count()); prueba("incompletos", lambda: lee(startingOffsets='{"%s":{"0":1}}' % T).count())
g = lambda x, **o: x.write.format("kafka").options(**{"kafka.bootstrap.servers": S, "topic": T + "b", **o}).save(); s = spark.createDataFrame([("ES01", 1.5), ("ES02", 2.5)], "cuenta STRING, importe DOUBLE")
prueba("sin value", lambda: g(s)); prueba("value double", lambda: g(s.select(F.col("importe").alias("value")))); prueba("sin topic", lambda: s.select(F.col("cuenta").alias("value")).write.format("kafka").option("kafka.bootstrap.servers", S).save()); prueba("clave int", lambda: g(s.select(F.lit(1).alias("key"), F.col("cuenta").alias("value")))); prueba("overwrite", lambda: s.select(F.col("cuenta").alias("value")).write.format("kafka").mode("overwrite").option("kafka.bootstrap.servers", S).option("topic", T).save())
prueba("bien", lambda: g(s.select(F.col("cuenta").alias("key"), F.to_json(F.struct("*")).alias("value")))); print(filas(lee(subscribe=T + "b").select(F.col("key").cast("string"), F.col("value").cast("string"), "topic")), adm.describe_topics([T + "b"])[0]["partitions"].__len__()); prueba("con columna topic", lambda: g(s.select(F.lit(T + "c").alias("topic"), F.col("cuenta").alias("value")), topic=T + "c")); print(lee(subscribe=f"{T}b,{T}c").count(), lee(subscribePattern=T + ".*").count())''',
"b32_kafka_flujo": _K + r'''[manda(k, {"cuenta": k, "importe": i * 10}) for i, k in enumerate(CTAS)]; V = lambda d: d.select(F.from_json(F.col("value").cast("string"), "cuenta STRING, importe INT").alias("d")).select("d.*")
q = V(fl()).writeStream.format("memory").queryName("kf").start(); q.processAllAvailable(); print("de serie", spark.table("kf").count()); manda("ES01", {"cuenta": "ES01", "importe": 1000}); q.processAllAvailable(); print(filas(spark.table("kf"))); q.stop()
E0 = dict(startingOffsets="earliest"); K = dict(checkpointLocation=X + "/k"); print(lotes(V(fl(**E0)), **K)); manda("ES04", {"cuenta": "ES04", "importe": 5}); print(lotes(V(fl(**E0)), **K), hay("k"), hay("k", "offsets")); print([[json.loads(l) for l in open(f"{X}/k/offsets/{i}").read().split("\n")[2:]] for i in (0, 1)]); print(sum(n for _, n in corre(fl(maxOffsetsPerTrigger=3, **E0))), len(corre(fl(maxOffsetsPerTrigger=3, **E0))) > 1); print(lotes(V(fl(**E0)).groupBy("cuenta").agg(F.sum("importe").alias("t")), "complete"))
p = json.loads(json.dumps([dict(description=x.description, n=x.numInputRows, fin=json.loads(x.endOffset)) for x in q.lastProgress.sources])); print(p)
G = {"kafka.bootstrap.servers": S, "topic": T + "sal"}; print(corre(V(fl(**E0)).where("importe >= 40").select(F.col("cuenta").alias("key"), F.to_json(F.struct("*")).alias("value")), fmt="kafka", checkpointLocation=X + "/k2", **G), filas(lee(subscribe=T + "sal").select(F.col("key").cast("string"), F.col("value").cast("string")))); prueba("sin value", lambda: corre(fl().select("key"), fmt="kafka", checkpointLocation=X + "/k3", **G)); prueba("sin checkpoint", lambda: corre(fl(), fmt="kafka", **G)); prueba("ending", lambda: fl(endingOffsets="latest")); fin()''',
}
CASOS_FLUJOS = {k: (_F + v).replace("CARPETA", k.replace("b32_", "f32")) for k, v in _N.items()}
