"""Casos del bloque 23: cache, persist, qué se reconoce como igual, tablas guardadas por nombre y checkpoint."""
_M = r'''
import contextlib, io, os, re, shutil
from pyspark import StorageLevel
if not os.path.exists("memo/m"):
    spark.range(120).selectExpr("id", "concat('ES0', id % 6) cuenta", "cast(id * 10 as int) importe").write.parquet("memo/m")
    spark.range(6).selectExpr("concat('ES0', id) cuenta", "concat('Cliente ', id) nombre").write.parquet("memo/c")
m, c = spark.read.parquet("memo/m"), spark.read.parquet("memo/c"); spark.catalog.clearCache()
def S(d): return str(d.storageLevel)
def plano(t):
    ids, t = {}, re.sub(r"Location: .*?, PartitionFilters", "PartitionFilters", t); t = re.sub(r"plan_id=\d+|RDD\[\d+\]", "", t)
    return re.sub(r"#(\d+)L?", lambda x: "@" + str(ids.setdefault(x[1], len(ids))), t)
def ve(d, modo="simple", ids=True):
    b, n = io.StringIO(), spark.conf.get("spark.sql.shuffle.partitions"); spark.conf.set("spark.sql.shuffle.partitions", 4)
    with contextlib.redirect_stdout(b): d().explain(mode=modo)
    spark.conf.set("spark.sql.shuffle.partitions", n); t = plano(b.getvalue()); print(t if ids else re.sub(r"@\d+", "", t))
def prueba(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, str(x).split(" SQLSTATE")[0][:400])
'''
CASOS_MEMORIA = {k: _M + v + "\nspark.catalog.clearCache()" for k, v in {
"b23_niveles": r'''print(S(m), repr(m.storageLevel), m.is_cached)
for n in "NONE MEMORY_ONLY MEMORY_ONLY_2 MEMORY_AND_DISK MEMORY_AND_DISK_2 MEMORY_AND_DISK_DESER DISK_ONLY DISK_ONLY_2 DISK_ONLY_3 OFF_HEAP".split():
    x = m.persist(getattr(StorageLevel, n)); print(n, S(x), repr(x.storageLevel), x.is_cached); x.unpersist()
print(m.cache() is m, S(m), repr(m.storageLevel), m.is_cached, m.unpersist() is m, S(m), m.is_cached); m.persist(); print(S(m)); m.unpersist(blocking=True)
l = StorageLevel(True, False, False, False, 1); m.persist(l); print(S(m), l == StorageLevel.DISK_ONLY, m.storageLevel == StorageLevel.DISK_ONLY)
prueba("texto", lambda: m.persist("DISK_ONLY")); prueba("None", lambda: m.persist(None)); prueba("no existe", lambda: StorageLevel.MEMORY_ONLY_SER)
m.persist(StorageLevel.MEMORY_ONLY); print("se queda", S(m)); m.unpersist(); m.persist(StorageLevel.MEMORY_ONLY); print(S(m))''',
"b23_igual": r'''q = m.filter("importe > 100"); q.cache()
for n, d in {"otra": m.filter("importe > 100"), "where": m.where(F.col("importe") > 100), "releida": spark.read.parquet("memo/m").filter("importe > 100"), "al reves": m.filter("100 < importe"), "otro valor": m.filter("importe > 101"), "sobre ella": q.select("id"),
             "todas": m.filter("importe > 100").select("*"), "una a una": m.select("id", "cuenta", "importe").filter("importe > 100"), "en otro orden": m.filter("importe > 100").select("cuenta", "id", "importe"), "otra vez": q.filter("importe > 100"), "la de abajo": m}.items(): print(n, d.is_cached, S(d))
spark.catalog.clearCache(); a = m.filter("id > 5 and importe < 900").select("id", "importe").cache()
for n, d in {"and": m.filter("importe < 900 and id > 5").select("id", "importe"), "columnas": m.filter("id > 5 and importe < 900").select("importe", "id"), "dos": m.filter("id > 5").filter("importe < 900").select("id", "importe"), "alias": m.filter("id > 5 and importe < 900").select("id", F.col("importe").alias("importe"))}.items(): print(n, S(d))
spark.catalog.clearCache(); g = m.groupBy("cuenta").agg(F.sum("importe").alias("t")).cache(); print(S(m.groupBy("cuenta").agg(F.sum("importe").alias("total"))), S(m.groupBy("cuenta").agg(F.max("importe").alias("t"))))
m.createOrReplaceTempView("memo_m"); print(S(spark.sql("SELECT cuenta, sum(importe) AS t FROM memo_m GROUP BY cuenta"))); spark.catalog.dropTempView("memo_m")
o = m.groupBy("cuenta").agg(F.sum("importe").alias("t")); o.unpersist(); print(S(g), g.is_cached, S(o), o.is_cached)''',
"b23_planes": r'''q = m.filter("importe > 100").cache(); ve(lambda: q); ve(lambda: m.filter("importe > 100").select("id")); ve(lambda: q.filter("id > 5").select("cuenta")); ve(lambda: m.select("id")); q.unpersist(); ve(lambda: q)
for n in "MEMORY_ONLY MEMORY_AND_DISK DISK_ONLY MEMORY_ONLY_2 DISK_ONLY_3 OFF_HEAP".split(): m.persist(getattr(StorageLevel, n)); ve(lambda: m.select("id")); m.unpersist()
q.cache().count(); ve(lambda: q); ve(lambda: q, "extended"); q.unpersist()''',
"b23_planes2": r'''g = m.groupBy("cuenta").count().cache(); ve(lambda: m.join(g, "cuenta"), ids=False); ve(lambda: g.orderBy("cuenta")); ve(lambda: g.filter("count > 3")); g.unpersist()
a = m.filter("id > 5").cache(); b = a.filter("importe > 10").cache(); ve(lambda: b); a.unpersist(); print(S(a), S(b)); ve(lambda: b.select("*")); b.unpersist()
a = m.filter("id > 7"); b = a.select("id"); a.cache(); ve(lambda: b); a.unpersist(); ve(lambda: c.cache().join(m, "cuenta").select("nombre", "importe"))''',
"b23_escribir": r'''d = "memo/w"; spark.range(10).coalesce(1).write.mode("overwrite").parquet(d); f = spark.read.parquet(d).cache(); print(f.count())
spark.range(3).coalesce(1).write.mode("append").parquet(d); print("append", f.count(), S(f), spark.read.parquet(d).count())
g = spark.read.parquet(d).filter("id >= 0").cache(); print(g.count()); spark.range(2).coalesce(1).write.mode("append").parquet(d); print("derivada", g.count(), f.count())
shutil.copy([d + "/" + x for x in sorted(os.listdir(d)) if x.startswith("part")][0], d + "/part-otro.parquet"); print("por fuera", spark.read.parquet(d).count() == f.count(), g.count() == f.count())
f.unpersist(); g.unpersist(); print(spark.read.parquet(d).count() > 15)
f = spark.read.parquet(d).cache(); n = f.count(); shutil.copy([d + "/" + x for x in sorted(os.listdir(d)) if x.startswith("part")][0], d + "/part-mas.parquet"); print(spark.read.parquet(d).count() == n, spark.catalog.refreshByPath(d), spark.read.parquet(d).count() > n)
spark.range(4).write.mode("overwrite").parquet(d); print("overwrite", f.count(), S(f)); prueba("encima", lambda: f.limit(2).write.mode("overwrite").parquet(d)); print(f.count(), spark.read.parquet(d).count())''',
"b23_nombres": r'''cat = spark.catalog; spark.sql("DROP TABLE IF EXISTS memo_t"); spark.range(5).write.saveAsTable("memo_t"); cat.cacheTable("memo_t"); print(cat.isCached("memo_t"), S(spark.table("memo_t")), spark.table("memo_t").count()); ve(lambda: spark.table("memo_t"))
spark.sql("INSERT INTO memo_t VALUES (9)"); print(cat.isCached("memo_t"), spark.table("memo_t").count()); spark.range(2).write.mode("overwrite").saveAsTable("memo_t"); print(cat.isCached("memo_t"), spark.table("memo_t").count())
spark.sql("DROP TABLE memo_t"); spark.range(4).write.saveAsTable("memo_t"); print(cat.isCached("memo_t"), spark.table("memo_t").count()); spark.sql("DROP TABLE memo_t")
m.createOrReplaceTempView("memo_v"); cat.cacheTable("memo_v"); print(cat.isCached("memo_v"), S(m), m.is_cached); m.filter("id > 3").createOrReplaceTempView("memo_v"); print(cat.isCached("memo_v"), S(m))
cat.cacheTable("memo_v", StorageLevel.DISK_ONLY); print(S(spark.table("memo_v"))); cat.uncacheTable("memo_v"); print(cat.isCached("memo_v"))
for n in "NONE MEMORY_ONLY MEMORY_ONLY_SER MEMORY_AND_DISK_2 MEMORY_AND_DISK_SER disk_only DISK_ONLY_3 OFF_HEAP".split(): spark.sql(f"CACHE LAZY TABLE memo_v OPTIONS ('storageLevel' '{n}')"); print(n, S(spark.table("memo_v"))); spark.sql("UNCACHE TABLE memo_v")
prueba("solo de Python", lambda: spark.sql("CACHE TABLE memo_v OPTIONS ('storageLevel' 'MEMORY_AND_DISK_DESER')")); print(cat.isCached("memo_v"))
spark.sql("CACHE TABLE memo_v"); print(cat.isCached("memo_v")); spark.sql("CLEAR CACHE"); print(cat.isCached("memo_v"))
spark.sql("CACHE TABLE memo_r AS SELECT cuenta, count(*) n FROM memo_v GROUP BY cuenta"); print(cat.isCached("memo_r"), spark.table("memo_r").count(), spark.sql("UNCACHE TABLE IF EXISTS nohay").collect())
prueba("ya esta", lambda: spark.sql("CACHE TABLE memo_r AS SELECT 1")); prueba("nivel", lambda: spark.sql("CACHE TABLE memo_x OPTIONS ('storageLevel' 'NADA') AS SELECT 1")); prueba("no hay", lambda: cat.isCached("nohay"))
m.cache(); m.createOrReplaceTempView("memo_v"); print(cat.isCached("memo_v")); cat.dropTempView("memo_v"); print(S(m), m.is_cached); cat.dropTempView("memo_r")''',
"b23_checkpoint": r'''sc.setCheckpointDir("memo/puntos"); ficheros = lambda: sum(x.startswith("part") for _, _, fs in os.walk("memo/puntos") for x in fs)
k = m.groupBy("cuenta").agg(F.sum("importe").alias("t")).orderBy("cuenta"); n = ficheros(); p = k.checkpoint(); print(ficheros() > n, p.is_cached, S(p), p.columns); p.show(); ve(lambda: p); ve(lambda: p.filter("t > 5").select("cuenta")); ve(lambda: p.orderBy("cuenta"))
n = ficheros(); z = m.filter("id > 3").checkpoint(eager=False); print(ficheros() == n); z.count(); print(ficheros() > n)
l = m.withColumn("k", F.col("id") + 1).localCheckpoint(); ve(lambda: l); print(l.count(), l.is_cached, S(l)); print(m.localCheckpoint(storageLevel=StorageLevel.DISK_ONLY).count(), m.localCheckpoint(False).count())''',
"b23_conf": r'''for k in ("spark.sql.defaultCacheStorageLevel", "spark.sql.inMemoryColumnarStorage.compressed", "spark.sql.inMemoryColumnarStorage.batchSize", "spark.sql.autoBroadcastJoinThreshold", "spark.memory.fraction", "spark.memory.storageFraction", "spark.executor.memory", "spark.driver.maxResultSize", "spark.memory.offHeap.enabled"): prueba(k, lambda: spark.conf.get(k))
print(sc.getConf().get("spark.executor.memory"), sc.getConf().get("spark.memory.fraction", "0.6"))''',
"b23_trabajos": r'''t = sc.statusTracker()
def cuantos(f): sc.setJobGroup("memo", ""); a = set(t.getJobIdsForGroup("memo")); f(); r = len(set(t.getJobIdsForGroup("memo")) - a); return r
q = m.filter("importe > 5").cache(); print(q.count(), q.count(), m.filter("importe > 5").count()); print([r.id for r in q.orderBy(F.desc("id")).take(3)]); print(sorted(q.toLocalIterator(), key=lambda r: r.id)[:2])''',
}.items()}
