"""Casos del bloque 26: dónde se configura Spark, qué se puede cambiar en marcha y cómo se parten los ficheros al leer."""
_C = r'''import os, shutil
from pyspark import SparkConf
def prueba(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, str(x).split(" SQLSTATE")[0].split("\n")[0][:400])
def con(f, **k):
    k = {"spark.sql." + a.replace("__", "."): v for a, v in k.items()}
    for a, v in k.items(): spark.conf.set(a, v)
    try: return f()
    finally: [spark.conf.unset(a) for a in k]
'''
_CLAVES = """spark.executor.memory spark.executor.cores spark.executor.instances spark.executor.memoryOverhead spark.executor.memoryOverheadFactor spark.driver.memory spark.driver.cores spark.driver.maxResultSize spark.default.parallelism spark.cores.max
spark.memory.fraction spark.memory.storageFraction spark.memory.offHeap.enabled spark.memory.offHeap.size spark.task.cpus spark.task.maxFailures spark.speculation spark.serializer spark.locality.wait spark.network.timeout spark.shuffle.compress
spark.dynamicAllocation.enabled spark.dynamicAllocation.minExecutors spark.dynamicAllocation.maxExecutors spark.dynamicAllocation.initialExecutors spark.dynamicAllocation.executorIdleTimeout spark.dynamicAllocation.cachedExecutorIdleTimeout spark.dynamicAllocation.schedulerBacklogTimeout spark.dynamicAllocation.shuffleTracking.enabled
spark.shuffle.service.enabled spark.decommission.enabled spark.eventLog.enabled spark.eventLog.dir spark.ui.port spark.ui.enabled spark.submit.deployMode spark.app.name spark.master spark.yarn.queue spark.kubernetes.namespace spark.local.dir spark.jars.packages spark.no.existe
spark.sql.shuffle.partitions spark.sql.files.maxPartitionBytes spark.sql.files.openCostInBytes spark.sql.files.minPartitionNum spark.sql.adaptive.enabled spark.sql.adaptive.advisoryPartitionSizeInBytes spark.sql.autoBroadcastJoinThreshold spark.sql.session.timeZone spark.sql.ansi.enabled
spark.sql.warehouse.dir spark.sql.extensions spark.sql.catalogImplementation spark.sql.no.existe spark.sql.shuffle.particiones"""
CASOS_CONF = {k: _C + v for k, v in {
"b26_tipos": f'claves = """{_CLAVES}""".split()\n' + r'''for k in claves: prueba(k, lambda: spark.conf.isModifiable(k))
for k in claves[:46]:
    if k not in ("spark.app.name", "spark.master"): prueba("set " + k, lambda: spark.conf.set(k, "1"))
for k in ("spark.yarn.queue", "spark.kubernetes.namespace", "spark.no.existe", "spark.local.dir"): prueba("get " + k, lambda: spark.conf.get(k)); spark.conf.unset(k)
for k in ("spark.executor.memory", "spark.sql.warehouse.dir", "spark.sql.shuffle.particiones", "spark.sql.nada"): prueba("unset " + k, lambda: spark.conf.unset(k))
for k in ("spark.sql.warehouse.dir", "spark.sql.extensions", "spark.sql.shuffle.particiones"): prueba("set " + k, lambda: spark.conf.set(k, "x"))
prueba("mal escrita", lambda: spark.conf.get("spark.sql.shuffle.particiones")); spark.conf.unset("spark.sql.shuffle.particiones"); prueba("quitada", lambda: spark.conf.get("spark.sql.shuffle.particiones"))
for k in ("spark.executor.memory", "spark.executor.cores", "spark.default.parallelism"): prueba("get " + k, lambda: spark.conf.get(k)); prueba("con valor", lambda: spark.conf.get(k, "el de fábrica")); prueba("contexto", lambda: sc.getConf().get(k))''',
"b26_sql": r'''n = spark.conf.get("spark.sql.shuffle.partitions")
for q in ("SET spark.executor.memory=8g", "SET spark.executor.memory", "SET spark.sql.autoBroadcastJoinThreshold", "SET spark.sql.autoBroadcastJoinThreshold=50MB", "SET spark.sql.autoBroadcastJoinThreshold", "RESET spark.sql.autoBroadcastJoinThreshold", "SET spark.sql.autoBroadcastJoinThreshold", "RESET spark.executor.memory", "RESET spark.sql.warehouse.dir", "RESET spark.no.existe", "SET spark.no.existe", "SET spark.no.existe=1", "SET spark.no.existe", "RESET spark.no.existe", "SET spark.no.existe", "SET spark.sql.warehouse.dir=x"):
    prueba(q, lambda: [tuple(f) for f in spark.sql(q).collect()])
spark.conf.set("spark.sql.files.maxPartitionBytes", "16MB"); spark.conf.set("spark.no.existe", "1"); print(spark.sql("RESET").collect()); prueba("tras RESET", lambda: spark.conf.get("spark.sql.files.maxPartitionBytes")); prueba("tras RESET", lambda: spark.conf.get("spark.no.existe")); spark.conf.set("spark.sql.shuffle.partitions", n)''',
"b26_valores": r'''M, B, S = "spark.sql.files.maxPartitionBytes", "spark.sql.autoBroadcastJoinThreshold", "spark.sql.shuffle.partitions"; n = spark.conf.get(S)
for k, vs in {M: ("64MB", "64m", "64 MB", "1g", 1048576, "1.5g", "64 megas", "mucho", "", -1, 0), B: ("50MB", "-1", -1, 0, "20m", "grande"), S: (8, "8", " 8 ", 0, -3, "ocho", "8.5", 2.5), "spark.sql.adaptive.enabled": (True, False, "true", "FALSE", "si", 1), "spark.sql.adaptive.advisoryPartitionSizeInBytes": ("128MB", "x"), "spark.sql.files.minPartitionNum": (3, 0, "x"), "spark.sql.broadcastTimeout": (600, "600", "10m", "x"), "spark.sql.adaptive.coalescePartitions.initialPartitionNum": (400, 0)}.items():
    for v in vs: prueba(f"{k[10:]} {v!r}", lambda: (spark.conf.set(k, v), spark.conf.get(k))[1])
    spark.conf.unset(k)
for k in (M, B, "spark.sql.files.openCostInBytes", "spark.sql.adaptive.enabled", "spark.sql.adaptive.advisoryPartitionSizeInBytes", "spark.sql.files.minPartitionNum", "spark.sql.files.maxPartitionNum", "spark.sql.broadcastTimeout", "spark.sql.adaptive.coalescePartitions.initialPartitionNum", "spark.sql.adaptive.coalescePartitions.minPartitionSize", "spark.sql.adaptive.coalescePartitions.parallelismFirst", "spark.sql.leafNodeDefaultParallelism"): prueba(k, lambda: spark.conf.get(k))
spark.conf.set(S, n)''',
"b26_sesion": r'''S, M = "spark.sql.shuffle.partitions", "spark.executor.memory"; n = spark.conf.get(S)
s = SparkSession.builder.config(M, "8g").config(S, 7).config("spark.sql.warehouse.dir", "otro").appName("otra").getOrCreate(); print(s is spark, s.conf.get(S), s.conf.get(M), sc.getConf().get(M), s.conf.get("spark.sql.warehouse.dir").endswith("otro"), sc.appName == "otra")
prueba("quitar", lambda: spark.conf.unset(M)); otra = spark.newSession(); print(otra.conf.get(S) == sc.getConf().get(S, "200"), otra.conf.get(M, "no")); otra.conf.set(S, 9); print(spark.conf.get(S), otra.conf.get(S)); spark.conf.set(S, n)
t = spark.conf.getAll; print(type(t).__name__, t[S] == n, "spark.master" in t, "spark.app.name" in t, "spark.sql.files.maxPartitionBytes" in t); spark.conf.set("spark.sql.files.maxPartitionBytes", "32MB"); print(spark.conf.getAll["spark.sql.files.maxPartitionBytes"]); spark.conf.unset("spark.sql.files.maxPartitionBytes"); print("spark.sql.files.maxPartitionBytes" in spark.conf.getAll)
c = dict(sc.getConf().getAll()); print(type(sc.getConf()).__name__, "spark.master" in c, c["spark.master"] == sc.master, sc.getConf().contains("spark.master"), sc.getConf().contains("spark.nada")); sc.getConf().set("spark.nada", "1"); print(sc.getConf().contains("spark.nada"), sc.defaultParallelism)''',
"b26_sparkconf": r'''c = SparkConf(False); print(c.getAll(), repr(c.toDebugString())); print(c.set("spark.b", "2") is c, c.setAll([("spark.a", "1"), ("spark.c", 3)]) is c, sorted(c.getAll()), c.toDebugString())
c.setIfMissing("spark.a", "9").setIfMissing("spark.d", "4"); print(c.get("spark.a"), c.get("spark.d"), c.get("spark.e"), c.get("spark.e", "no"), c.contains("spark.a"), c.contains("spark.e")); c.setAppName("cierre").setMaster("local[2]").setExecutorEnv("ENTORNO", "pre").setExecutorEnv(pairs=[("X", "1")]); print(sorted(c.getAll()))
prueba("env", lambda: c.setExecutorEnv("A", "1", [("B", "2")])); prueba("env vacio", lambda: c.setExecutorEnv()); c.set("spark.g", True); print(c.get("spark.g")); c.set("spark.a", "otra"); print(c.toDebugString())''',
"b26_trozos": r'''shutil.rmtree("tz", ignore_errors=True); os.makedirs("tz/c"); os.makedirs("tz/v")
with open("tz/c/a.csv", "w", newline="\n") as f: f.write("id,importe\n" + "".join(f"{i},{i * 7 % 1000:04}\n" for i in range(1000, 5000)))
for k in range(6):
    with open(f"tz/v/{k}.csv", "w", newline="\n") as f: f.write("".join(f"{k * 1000 + i:05}\n" for i in range(200)))
def ver(r, **k):
    def f():
        d = spark.read.csv(r, header=r == "tz/c", schema="id INT, importe INT" if r == "tz/c" else "id INT"); g = d.rdd.glom().collect(); return d.rdd.getNumPartitions(), [len(x) for x in g][:12], [x[0][0] for x in g if x][:12] if r == "tz/c" else "orden: el del disco", d.count()
    print(r, k, con(f, **k))
o = {"files__openCostInBytes": 0}
ver("tz/c"); ver("tz/c", files__maxPartitionBytes=10000); ver("tz/c", files__maxPartitionBytes="8k"); ver("tz/c", files__maxPartitionBytes=10000, **o); ver("tz/c", files__maxPartitionBytes=100000, **o); ver("tz/c", files__openCostInBytes=5000); ver("tz/c", files__minPartitionNum=2, **o); ver("tz/c", files__minPartitionNum=10, **o)
ver("tz/v"); ver("tz/v", **o); ver("tz/v", files__maxPartitionBytes=2500, **o); ver("tz/v", files__maxPartitionBytes=2500, files__openCostInBytes=100); ver("tz/v", files__maxPartitionBytes=500, **o); ver("tz/v", files__minPartitionNum=1, **o); ver("tz/c", files__maxPartitionBytes=4000, files__maxPartitionNum=3, **o); ver("tz/v", files__maxPartitionBytes=1300, files__maxPartitionNum=2, **o)
t = lambda: spark.read.text("tz/c"); print(con(lambda: ([len(x) for x in t().rdd.glom().collect()], t().count()), files__maxPartitionBytes=9000)); j = spark.read.csv("tz/c", header=True).coalesce(1); j.write.mode("overwrite").json("tz/j"); print(con(lambda: ([len(x) for x in spark.read.json("tz/j").rdd.glom().collect()], spark.read.json("tz/j").where("id > 4990").count()), files__maxPartitionBytes=30000))
j.write.mode("overwrite").option("compression", "gzip").csv("tz/z"); print(con(lambda: spark.read.csv("tz/z").rdd.getNumPartitions(), files__maxPartitionBytes=2000)); print(con(lambda: spark.read.option("multiLine", True).csv("tz/c").rdd.getNumPartitions(), files__maxPartitionBytes=2000)); print(con(lambda: (spark.read.option("wholetext", True).text("tz/c").rdd.getNumPartitions(), [len(x[0]) for x in spark.read.option("wholetext", True).text("tz/c").collect()][:3]), files__maxPartitionBytes=2000)); print(con(lambda: (spark.read.text("tz/c", wholetext=True).rdd.getNumPartitions(), [len(x[0]) for x in spark.read.text("tz/c", wholetext=True).collect()]), files__maxPartitionBytes=2000))
con(lambda: spark.read.csv("tz/c", header=True).groupBy(F.spark_partition_id().alias("p")).count().orderBy("p").show(), files__maxPartitionBytes=20000)''',
"b26_trozos_parquet": r'''shutil.rmtree("tp", ignore_errors=True); spark.range(0, 20000, 1, 1).select("id", (F.col("id") * 7919 % 100003).alias("v")).write.parquet("tp"); t = os.path.getsize(next("tp/" + f for f in os.listdir("tp") if f.startswith("part")))
def f(): d = spark.read.parquet("tp"); g = [len(x) for x in d.rdd.glom().collect()]; return len(g), sorted(g)[-2:], d.count(), d.where("id < 5").count()
for n in (1, 2, 3, 5): print(n, con(f, files__maxPartitionBytes=t // n + 1, files__openCostInBytes=0))''',
}.items()}
