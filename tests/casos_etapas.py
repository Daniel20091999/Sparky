"""Casos del bloque 20: trabajos, etapas y reparto de las filas. Cada uno debe imprimir lo mismo en el simulador y en PySpark real."""
_R = r'''
import time, re, contextlib, io
from pyspark import TaskContext, StorageLevel
from pyspark.sql import Window
def v(*fs):
    for k, f in enumerate(fs):
        g = f"g{time.time_ns()}{k}"; sc.setJobGroup(g, "x"); f(); time.sleep(.4); st = sc.statusTracker()
        print(k, [(i.status, [(re.sub(r" at .*", "", e.name), e.numTasks, e.numCompletedTasks, e.numFailedTasks, e.numActiveTasks, e.currentAttemptId) for e in map(st.getStageInfo, sorted(i.stageIds))]) for i in map(st.getJobInfo, sorted(st.getJobIdsForGroup(g)))])
def r(d):
    s = {}
    for f in d.select("*", F.spark_partition_id()).collect(): s.setdefault(f[-1], []).append(tuple(f)[:-1])
    print({k: sorted(x, key=str) for k, x in sorted(s.items())})
def x(d):
    b = io.StringIO()
    with contextlib.redirect_stdout(b): d.explain()
    print([re.sub(r"\s+", "", t)[:60] for t in re.findall(r"(?<!Broadcast)Exchange ((?:hash|range|RoundRobin)\w+\(.*?\d\)|SinglePartition)", re.sub(r"#\d+L?", "", b.getvalue()))])
C = [("ES01", 1, "MX"), ("ES02", 2, "ES"), ("ES01", 3, "ES"), ("ES03", 4, "FR"), ("ES04", 5, "MX"), ("ES05", 6, None), ("ES02", 7, "ES"), ("ES06", 8, "IT")]
m = spark.createDataFrame(C, "cuenta STRING, imp INT, pais STRING"); b = spark.createDataFrame([("ES", "E"), ("MX", "M")], "pais STRING, n STRING")
@contextlib.contextmanager
def con(**k):
    k = {"spark.sql." + a.replace("_", "."): c for a, c in k.items()}; antes = {a: spark.conf.get(a) for a in k}
    for a, c in k.items(): spark.conf.set(a, c)
    try: yield
    finally: [spark.conf.set(a, c) for a, c in antes.items()]
'''
CASOS_ETAPAS = {
"b22_propiedades": r'''
p = lambda *ks: print([sc.getLocalProperty(k) for k in ks]); D, G = "spark.job.description", "spark.jobGroup.id"
sc.setJobGroup("uno", "x"); p(D, G); sc.setJobDescription("Total por zona"); p(D, G); sc.setJobGroup("dos", "otra"); p(D, G); sc.setJobDescription(None); p(D, G)
sc.setLocalProperty("mi.clave", "3"); p("mi.clave", "nada"); sc.setLocalProperty("mi.clave", None); p("mi.clave")
for f in (lambda: sc.setLocalProperty("mi.clave", 3), lambda: sc.setJobDescription(3)):
    try: f()
    except Exception as e: print(type(e).__name__, "does not exist" in str(e))
p(D, G)''',
"b20_trabajos": _R + r'''
p = sc.parallelize([("a", 1), ("b", 2), ("a", 3)], 3); k = p.reduceByKey(max, 2); k2 = k.map(lambda x: (x[1], x[0])).groupByKey(5)
v(p.count, k.collect, k.collect, k2.count, k2.count, lambda: k.union(p).count(), lambda: p.take(1), lambda: p.take(3), p.first, p.isEmpty)
v(lambda: p.sortByKey().collect(), lambda: p.sortBy(lambda x: x[1]).count(), lambda: p.join(p).collect(), lambda: p.repartition(2).count(), lambda: p.coalesce(2).count(), lambda: p.coalesce(1).count(), lambda: p.coalesce(1, True).count(), lambda: p.distinct().count(), lambda: p.partitionBy(4).reduceByKey(max).count())
v(lambda: p.values().sum(), lambda: p.foreach(str), lambda: p.values().reduce(max), p.countByKey, lambda: p.zipWithIndex().count(), lambda: p.subtractByKey(k).count(), lambda: p.cartesian(p).count(), lambda: p.groupBy(len).count(), lambda: sc.runJob(p, list, [0, 2]))
c = k2.mapValues(list).cache(); v(c.count, c.count); q = p.partitionBy(2).cache(); q.count(); v(lambda: q.reduceByKey(max).count(), lambda: q.join(q).count(), lambda: q.mapValues(str).groupByKey().count(), lambda: q.map(lambda x: x).groupByKey().count())''',
"b20_estado": _R + r'''
st = sc.statusTracker(); print(type(st).__name__, st.getJobIdsForGroup("nada"), st.getJobInfo(99999), st.getStageInfo(99999), list(st.getActiveJobsIds()), list(st.getActiveStageIds())); sc.setJobGroup("uno", "x"); sc.parallelize([1, 2], 2).count(); sc.parallelize([1, 2], 2).count(); time.sleep(.4)
i = st.getJobIdsForGroup("uno"); print(len(i), abs(i[0] - i[1])); j = st.getJobInfo(max(i)); print(type(j).__name__, j._fields, j.jobId == max(i), len(j.stageIds)); e = st.getStageInfo(j.stageIds[0]); print(type(e).__name__, e._fields, e.stageId == j.stageIds[0], re.sub(r" at .*", "", e.name))
sc.setJobGroup("mal", "x")
def f(z): raise ValueError("no")
try: sc.parallelize([1]).map(f).count()
except Exception as z: print(type(z).__name__)
time.sleep(.4); print([st.getJobInfo(t).status for t in st.getJobIdsForGroup("mal")])
p = sc.parallelize([("a", 1), ("b", 2)], 2); s = p.map(lambda t: (t[0], TaskContext.get().stageId())).reduceByKey(max).map(lambda t: TaskContext.get().stageId() - t[1]); print(s.collect(), s.collect())''',
"b20_reparto": _R + r'''
for a in ("true", "false"):
    for n in (4, 3, 7):
        with con(adaptive_enabled=a, shuffle_partitions=n):
            print(a, n); r(m.groupBy("cuenta").agg(F.sum("imp").alias("s"))); r(m.groupBy("pais").count()); r(m.groupBy("pais", "cuenta").count()); r(m.groupBy(F.col("imp") % 3).count()); r(m.select("pais").distinct()); r(m.dropDuplicates(["cuenta"]).select("cuenta")); r(m.groupBy().sum("imp")); r(m.groupBy("cuenta").count().filter("count > 1"))
            r(m.orderBy("imp")); r(m.orderBy("pais")); r(m.orderBy(F.desc("cuenta"))); r(m.orderBy("imp").limit(3)); r(m.repartition("cuenta")); r(m.repartition(3, "cuenta")); r(m.repartitionByRange("imp")); r(m.repartition(6, "cuenta").groupBy("cuenta").count()); r(m.repartition(5, "pais").select("pais").distinct())
            r(m.withColumn("r", F.row_number().over(Window.partitionBy("cuenta").orderBy("imp")))); r(m.withColumn("r", F.sum("imp").over(Window.orderBy("imp")))); r(m.repartition(5, "cuenta").withColumn("r", F.sum("imp").over(Window.partitionBy("cuenta"))))
            r(m.join(F.broadcast(b), "pais")); r(m.join(F.broadcast(b), "pais", "left")); r(F.broadcast(b).join(m, "pais")); r(m.join(F.broadcast(b), "pais", "left_anti"))
            with con(autoBroadcastJoinThreshold=-1): r(m.join(b, "pais")); r(m.join(b, "pais", "left")); r(b.join(m, "pais", "right")); r(m.join(b, "pais", "full")); r(m.join(b, "pais", "semi")); r(m.repartition(7, "pais").join(b, "pais")); r(m.repartition(7, "pais").join(b.repartition(7, "pais"), "pais"))''',
"b20_mezclas": _R + r'''
w = Window.partitionBy("cuenta"); o = w.orderBy("imp"); q = Window.partitionBy("pais")
with con(autoBroadcastJoinThreshold=-1, shuffle_partitions=4):
    for d in (m.groupBy("cuenta").count(), m.groupBy("cuenta").count().orderBy("cuenta"), m.repartition(8, "cuenta").groupBy("cuenta").count(), m.repartition("cuenta").groupBy("cuenta").count(), m.repartition(8, "cuenta").groupBy("cuenta", "pais").count(), m.repartition(8, "cuenta", "pais").groupBy("cuenta").count(), m.repartition(8).groupBy("cuenta").count(),
              m.groupBy("cuenta").agg(F.sum("imp").alias("s")).withColumn("r", F.max("s").over(w)), m.withColumn("r", F.sum("imp").over(w)).groupBy("cuenta").agg(F.max("r")), m.withColumn("r", F.sum("imp").over(w)).withColumn("n", F.row_number().over(o)), m.withColumns({"r": F.sum("imp").over(w), "n": F.row_number().over(o)}),
              m.withColumns({"r": F.sum("imp").over(w), "n": F.count("*").over(q)}), m.repartition(8, "cuenta").withColumn("r", F.sum("imp").over(w)), m.withColumn("t", F.sum("imp").over(w)).withColumn("r", F.sum("imp").over(Window.partitionBy("cuenta", "pais"))),
              m.join(b, "pais"), m.join(b, "pais").groupBy("pais").count(), m.join(b, "pais").groupBy("cuenta").count(), m.groupBy("pais").count().join(b, "pais"), m.repartition(8, "pais").join(b, "pais"), m.join(F.broadcast(b), "pais").groupBy("cuenta").count(), m.join(b, "pais").withColumn("r", F.sum("imp").over(q)),
              m.dropDuplicates(["cuenta"]).groupBy("cuenta").count(), m.select("cuenta").distinct().groupBy("cuenta").count(), m.filter("imp > 2").coalesce(1).select("imp"), m.union(m).groupBy("cuenta").count(), m.orderBy("imp").limit(2), m.orderBy("imp").limit(2).groupBy("pais").count(), m.orderBy("pais").select("imp"), m.agg(F.sum("imp")), m.withColumnRenamed("cuenta", "c").groupBy("c").count(), m.repartition(8, "cuenta").withColumn("x", F.lit(1)).filter("imp > 1").groupBy("cuenta").count(), m.repartition(8, "cuenta").withColumn("cuenta", F.upper("cuenta")).groupBy("cuenta").count()): x(d)''',
}
