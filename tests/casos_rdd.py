"""Casos del bloque 19: RDD. Cada uno debe imprimir lo mismo en el simulador y en PySpark real."""
_R = r'''
import re
from pyspark import StorageLevel, TaskContext, AccumulatorParam
def g(r): print(r.glom().collect(), r.getNumPartitions())
def gs(r): print(sorted(r.glom().collect()), r.getNumPartitions())          # Linux no lista los ficheros de una carpeta por orden
def e(f):
    try: print(f())
    except Exception as x: s = str(x); print(type(x).__name__, "|", re.sub(r"\bo\d+", "o99", s.split("\n")[0]) if "PythonRDD" not in s else re.search(r"\n: (.*)", s)[1].strip(), "|", [l for l in s.split("\n") if re.match(r"\w*(Error|Exception)", l)][:1])
def li(r): print(re.sub(r"\[\d+\] at .*?( \[|$)", r"\1", r.toDebugString().decode(), flags=re.M).replace("[Memory Serialized 1x Replicated]", "[M]"))
'''
CASOS_RDD = {
"b19_crear": _R + r'''
for n in (1, 3, 4, 7): g(sc.parallelize(list(range(11)), n)); g(sc.parallelize(range(11), n)); g(sc.parallelize(range(20, 0, -3), n))
g(sc.parallelize([], 3)); g(sc.parallelize({"b": 1, "a": 2}, 2)); g(sc.parallelize((x for x in "hola"), 2)); g(sc.range(2, 9, 2, 2)); g(sc.range(4)); print(sc.emptyRDD().collect(), sc.emptyRDD().getNumPartitions(), sc.emptyRDD().isEmpty())
print(sc.defaultParallelism, sc.defaultMinPartitions, sc)
l = [1, 2]; r = sc.parallelize(l); l.append(3); print(r.collect()); print([type(x).__name__ for x in (r, r.map(str), sc.range(2))])
r = sc.parallelize([1, 2]); print(re.sub(r"\d+", "N", repr(r)), re.sub(r"\d+", "N", repr(r.map(str))), r.name(), r.setName("cuentas").name(), re.sub(r"\d+", "N", repr(r)))''',
"b19_reparto": _R + r'''
from decimal import Decimal; from datetime import date, datetime
c = ["ES", "MX", "", "ñandú", "€uro", "😀", "a" * 7, "b" * 8, "c" * 20, "ES0049", None, 0, 1, -1, 7, 2**61 - 1, 2**70, -2**65, 2.5, -0.1, 1e300, float("inf"), 3.0, True, Decimal("12.34"), ("ES", 1), ("a", ("b", None)), (), date(2025, 1, 31), datetime(2025, 1, 31, 9, 30), b"xyz"]
r = sc.parallelize([(k, 1) for k in c], 2); g(r.partitionBy(5).keys()); g(r.partitionBy(16).keys())
g(r.partitionBy(3, lambda k: len(str(k))).keys()); g(sc.parallelize([("a", 1)] * 3 + [("b", 2)], 2).partitionBy(None))''',
"b19_map": _R + r'''
r = sc.parallelize(["10,ES", "20,MX", "", "30,ES"], 2); g(r.map(lambda s: s.split(","))); g(r.flatMap(lambda s: s.split(","))); g(r.filter(None)); g(r.map(len)); g(r.keyBy(len)); g(r.flatMap(lambda s: []))
def suma(it): yield sum(it)
n = sc.parallelize(range(1, 11), 3); g(n.mapPartitions(suma)); g(n.mapPartitions(lambda it: [max(it)])); g(n.mapPartitionsWithIndex(lambda k, it: [(k, len(list(it)))])); g(n.zipWithIndex()); g(n.zipWithUniqueId()); e(lambda: n.mapPartitions(lambda it: 5).collect()); e(lambda: n.mapPartitions(lambda it: None).collect())
g(n.sample(False, .5, 7)); g(n.sample(True, .5, 7)); print([p.collect() for p in n.randomSplit([.6, .4], 3)]); print(n.takeSample(False, 3, 5), n.takeSample(True, 4, 5), n.takeSample(False, 20, 5)); g(n.keyBy(lambda x: x % 2).sampleByKey(False, {0: .9, 1: .2}, 4))
print(n.map(lambda x: TaskContext.get().partitionId()).collect(), TaskContext.get()); e(lambda: n.map(lambda x: next(iter([]))).collect())''',
"b19_acciones": _R + r'''
n = sc.parallelize([5, 3, 8, 1, 9, 2, 7], 3); print(n.reduce(lambda a, b: a + b), n.reduce(lambda a, b: a - b), n.fold(0, lambda a, b: a + b), n.fold(1, lambda a, b: a + b), n.sum(), n.count(), n.max(), n.min(), n.max(key=lambda x: -x), n.min(key=lambda x: x % 5))
print(n.aggregate((0, 0), lambda a, x: (a[0] + x, a[1] + 1), lambda a, b: (a[0] + b[0], a[1] + b[1])), n.treeReduce(lambda a, b: a + b), n.treeAggregate(0, lambda a, b: a + b, lambda a, b: a + b)); print(n.mean(), n.variance(), n.stdev(), n.sampleStdev(), n.sampleVariance(), n.stats(), __import__("re").sub(r"np.float64\((.*?)\)", r"\1", str(n.stats().asDict())))
print(n.take(2), n.take(0), n.take(50), n.first(), n.top(3), n.top(2, key=lambda x: -x), n.takeOrdered(3), n.takeOrdered(2, key=lambda x: -x), n.isEmpty(), n.filter(lambda x: x > 100).isEmpty(), list(n.toLocalIterator()))
print(n.histogram(3), n.histogram([0, 5, 10]), n.histogram([0, 2, 10]), sc.parallelize(["b", "a", "d", "f"]).histogram(["a", "c", "f"]), n.countByValue(), sc.parallelize([("a", 1), ("b", 1), ("a", 5)]).countByKey(), type(n.countByValue()).__name__)
v = sc.parallelize([]); [e(f) for f in (lambda: v.reduce(max), v.first, v.max, v.sum, v.count, v.mean, lambda: v.fold(3, max), lambda: v.top(2), lambda: v.takeOrdered(2), lambda: n.takeOrdered(-1), lambda: n.histogram(0), lambda: n.histogram([1]), lambda: n.histogram([3, 1]), lambda: n.histogram("a"))]
e(lambda: n.foreach(lambda x: None)); e(lambda: n.foreachPartition(lambda it: len(list(it)))); e(lambda: n.foreachPartition(lambda it: 1 / 0)); print(sc.runJob(n, lambda it: [sum(it)], [0, 2]))''',
"b19_clave": _R + r'''
r = sc.parallelize([("ES", 10), ("MX", 5), ("ES", 7), ("FR", 2), ("MX", 1), ("PT", 4)], 3); o = sc.parallelize([("ES", "España"), ("MX", "México"), ("IT", "Italia"), ("ES", "Spain")], 2)
g(r.mapValues(lambda v: v * 2)); g(r.flatMapValues(lambda v: range(v % 3))); g(r.keys()); g(r.values()); g(r.reduceByKey(lambda a, b: a + b)); g(r.reduceByKey(lambda a, b: a + b, 2)); g(r.groupByKey().mapValues(list)); g(r.groupByKey(2).mapValues(len)); g(r.groupBy(lambda x: x[1] % 2).mapValues(list))
g(r.aggregateByKey((0, 0), lambda a, v: (a[0] + v, a[1] + 1), lambda a, b: (a[0] + b[0], a[1] + b[1]))); g(r.combineByKey(lambda v: [v], lambda a, v: a + [v], lambda a, b: a + b)); g(r.foldByKey(100, lambda a, b: a + b)); print(r.reduceByKeyLocally(max), r.collectAsMap(), r.lookup("ES"), r.lookup("ZZ"))
g(r.join(o)); g(r.leftOuterJoin(o)); g(r.rightOuterJoin(o)); g(r.fullOuterJoin(o, 2)); g(r.cogroup(o).mapValues(lambda t: [sorted(map(str, x)) for x in t])); g(r.groupWith(o, o).mapValues(lambda t: tuple(map(len, t)))); g(r.subtractByKey(o)); g(r.sortByKey()); g(r.sortByKey(False)); g(r.sortByKey(numPartitions=2, keyfunc=str.lower)); g(r.sortByKey(numPartitions=1))
g(r.repartitionAndSortWithinPartitions(2)); g(r.repartitionAndSortWithinPartitions(2, lambda k: ord(k[0]), False)); g(r.sortBy(lambda x: -x[1])); g(r.sortBy(lambda x: x[1], False, 2)); l = []; [e(f) for f in (lambda: sc.parallelize([1, 2]).reduceByKey(max).collect(), lambda: sc.parallelize([1, 2]).keys().collect(), lambda: sc.parallelize(["ab", "cd"]).reduceByKey(max).collect(), lambda: sc.parallelize(["abc"]).groupByKey().collect())]''',
"b19_conjuntos": _R + r'''
a, b = sc.parallelize([1, 2, 2, 3, 5], 2), sc.parallelize([2, 3, 3, 4], 2); g(a.union(b)); g(a + b); g(sc.union([a, b, a])); g(a.intersection(b)); g(a.subtract(b)); g(a.distinct()); g(a.distinct(1)); g(a.cartesian(sc.parallelize("xy", 2))); g(sc.parallelize(range(4), 2).zip(sc.parallelize("abcd", 2)))
e(lambda: sc.parallelize(range(4), 2).zip(sc.parallelize(range(4), 3)).collect()); e(lambda: a + 3)
for n in (1, 2, 3, 9): g(sc.parallelize(range(47), 5).repartition(n)); g(sc.parallelize(range(12), 5).coalesce(n)); g(sc.parallelize(range(12), 5).coalesce(n, True))
g(sc.parallelize(range(25), 2).map(lambda x: x).repartition(3)); e(lambda: a.coalesce(0))''',
"b19_viaje": _R + r'''
c, l, d = 0, [], {"ES": 1}
def suma(x):
    global c; c += x; l.append(x); d["ES"] = 9; return (c, len(l))
print(sc.parallelize([1, 2, 3, 4], 2).map(suma).collect(), c, l, d)
u = 5; r = sc.parallelize([1, 7, 9]).filter(lambda x: x > u); u = 8; print(r.collect()); u = 0; print(r.collect(), r.count())
fs = [sc.parallelize([1, 2, 3]).map(lambda x: x * k) for k in range(3)]; print([f.collect() for f in fs]); x = sc.parallelize(range(10))
for k in (2, 3): x = x.filter(lambda n: n % k)
print(x.collect()); sc.parallelize([1, 2]).foreach(print); datos = [[1], [2]]; p = sc.parallelize(datos, 1); print(p.map(lambda z: z.append(0) or z).collect(), datos, p.collect())
def fact(n): return 1 if n < 2 else n * fact(n - 1)
class Caja:
    def __init__(self, t): self.t = t
    def mas(self, x): return x + self.t
print(sc.parallelize([3, 4, 5]).map(fact).collect(), sc.parallelize([1]).map(Caja(5).mas).collect(), sc.parallelize([1]).map(lambda x, y=[7]: (x, y)).collect())
q = sc.parallelize([1]); [e(f) for f in (lambda: q.map(lambda x: sc.parallelize([x])).collect(), lambda: q.map(lambda x: spark.range(x).count()).collect(), lambda: q.map(lambda x: q.count()).collect(), lambda: q.map(lambda x: df.count()).collect(), lambda: sc.broadcast(q), lambda: sc.broadcast(sc))]
def malo(x): raise ValueError(f"raro {x}")
e(lambda: q.map(malo).collect()); e(lambda: q.map(lambda x: x["a"]).count()); e(lambda: q.map(int).map(lambda x: x / 0).reduce(max)); e(lambda: q.map(malo).take(1)); q.map(malo); print("sin acción no hay error")''',
"b19_broadcast": _R + r'''
t = {"ES": "España", "MX": "México"}; b = sc.broadcast(t); r = sc.parallelize(["ES", "FR", "MX"]); print(r.map(lambda k: b.value.get(k, "?")).collect(), type(b).__name__, b.value)
t["FR"] = "Francia"; print(r.map(lambda k: b.value.get(k, "?")).collect(), b.value); b.unpersist(); print(r.map(lambda k: b.value.get(k, "?")).collect()); b.value["FR"] = "local"; print(b.value, r.map(lambda k: b.value.get(k, "?")).collect())
b.destroy(); e(lambda: r.map(lambda k: b.value.get(k, "?")).collect()); s = sc.broadcast({1, 2}); print(sc.parallelize(range(4)).filter(lambda x: x in s.value).collect()); e(lambda: r.map(lambda k: s.unpersist()).collect()); n = sc.broadcast(10); u = sc.parallelize([1]).map(lambda x: x * n.value); print(u.collect()); n = sc.broadcast(20); print(u.collect(), sc.parallelize([1]).map(lambda x: x * n.value).collect())''',
"b19_acumuladores": _R + r'''
a = sc.accumulator(0); r = sc.parallelize(["1", "x", "3", "y"], 2)
def leer(s):
    try: return [int(s)]
    except ValueError: a.add(1); return []
m = r.flatMap(leer); print(a.value, m.collect(), a.value, m.count(), a.value, a, repr(a)[:15]); a.value = 0; m.cache(); print(m.count(), m.sum(), a.value); m.unpersist(); print(m.count(), a.value)
f = sc.accumulator(1.5); r.foreach(lambda s: f.add(1)); print(f.value); f += 2; print(f.value); i = sc.accumulator(0)
def sumar(x):
    global i; i += x
sc.parallelize([1, 2, 3]).foreach(sumar); print(i.value); e(lambda: r.map(lambda s: a.value).collect()); e(lambda: sc.accumulator("x")); e(lambda: sc.accumulator([]))
class Dicc(AccumulatorParam):
    def zero(self, v): return {}
    def addInPlace(self, x, y):
        for k, v in y.items(): x[k] = x.get(k, 0) + v
        return x
z = sc.accumulator({}, Dicc()); r.foreach(lambda s: z.add({len(s): 1, s: 1})); print(sorted(z.value.items(), key=str))
a.value = 0; k = sc.parallelize([("a", 1), ("b", 2), ("a", 3)], 2).map(lambda t: (a.add(1), t)[1]).reduceByKey(max); print(k.count(), a.value, sorted(k.collect()), a.value); a.value = 0; t = sc.parallelize(range(100), 4).map(lambda x: (a.add(1), x)[1]); print(t.take(3), a.value, t.first(), a.value, t.take(30)[-1], a.value); a.value = 0
def falla(x):
    a.add(1)
    if x == 3: raise ValueError("no")
e(lambda: sc.parallelize([1, 2, 3], 1).foreach(falla)); print(a.value); o = sc.parallelize([3, 1, 2], 2).map(lambda x: (a.add(1), x)[1]).sortBy(lambda x: x); print(a.value, o.collect(), a.value)''',
"b19_linaje": _R + r'''
r = sc.parallelize([("a", 1), ("b", 2), ("a", 3)], 4); m = r.map(lambda x: x).filter(lambda x: True); li(r); li(m); k = m.reduceByKey(max); li(k); li(k.mapValues(str).sortByKey()); li(r.join(r)); li(r.union(m)); li(r.repartition(2)); li(r.coalesce(2)); li(r.partitionBy(2).join(r.partitionBy(2))); li(r.distinct()); li(r.cartesian(r)); li(r.reduceByKey(max, 12).mapValues(str).groupByKey(2))
p = r.partitionBy(4); print(p.partitioner is not None, p.mapValues(str).partitioner is not None, p.map(lambda x: x).partitioner, p.filter(None).partitioner == p.partitioner, p.keys().partitioner); li(p.reduceByKey(max)); li(p.groupByKey()); li(p.map(lambda x: x).reduceByKey(max))
c = m.cache(); print(c.is_cached, c.getStorageLevel(), repr(c.getStorageLevel()), c.count()); x = c.map(lambda x: x).toDebugString().decode(); print("CachedPartitions: 4" in x); c.unpersist(); print(c.is_cached, c.getStorageLevel()); d = r.map(str).persist(StorageLevel.DISK_ONLY); print(d.getStorageLevel(), d.count()); e(lambda: d.cache()); li(c.map(lambda x: x))''',
"b19_puntos": _R + r'''
r = sc.parallelize(range(6), 2).map(lambda x: x + 1); e(lambda: r.checkpoint()) if not sc.getCheckpointDir() else None; sc.setCheckpointDir("puntos"); a = sc.accumulator(0); r = sc.parallelize(range(6), 2).map(lambda x: (a.add(1), x + 1)[1])
r.checkpoint(); print(r.isCheckpointed(), r.getCheckpointFile(), a.value); print(r.sum(), a.value, r.isCheckpointed(), r.getCheckpointFile() is not None); print(r.count(), r.collect(), a.value); li(r); li(r.map(str).keyBy(len).reduceByKey(max))
a.value = 0; c = sc.parallelize(range(6), 2).map(lambda x: (a.add(1), x + 1)[1]).cache(); c.checkpoint(); print(c.count(), a.value, c.isCheckpointed()); a.value = 0; l = sc.parallelize(range(6), 2).map(lambda x: (a.add(1), x + 1)[1]); l.localCheckpoint(); print(l.isLocallyCheckpointed(), l.count(), a.value, l.isCheckpointed(), l.sum(), a.value); print(re.sub(r"\[\d+\] at .*", "", l.toDebugString().decode()).split("\n")[-1])''',
"b19_ficheros": _R + r'''
import os
def pon(n, t):
    os.makedirs(os.path.dirname(n) or ".", exist_ok=True); open(n, "w", encoding="utf-8", newline="").write(t)
pon("r1.txt", "uno\ndos\ntres\ncuatro\ncinco\nseis\nñandú\n"); pon("r2.txt", "a\r\nb\r\n\r\nsin fin"); pon("rv.txt", ""); pon("rc/a.txt", "1\n2\n3\n"); pon("rc/b.txt", "4\n5\n"); pon("rc/_no.txt", "9\n")
g(sc.textFile("r1.txt")); g(sc.textFile("r1.txt", 3)); g(sc.textFile("r1.txt", 1)); g(sc.textFile("r1.txt", 5)); g(sc.textFile("r2.txt")); g(sc.textFile("rv.txt")); gs(sc.textFile("rc")); g(sc.textFile("rc/*.txt", 4)); g(sc.textFile("r1.txt,r2.txt")); print([(k.rsplit("/", 1)[1], k[:6], v) for k, v in sorted(sc.wholeTextFiles("rc").collect())])
f = sc.textFile("noesta.txt"); [e(x) for x in (f.count, f.getNumPartitions, f.collect)]; sc.parallelize([1, "dos", ("t", 3), None, 2.50], 2).saveAsTextFile("sal"); print(sorted(x for x in os.listdir("sal") if x[0] != "."), open("sal/part-00000", encoding="utf-8").read(), open("sal/part-00001", encoding="utf-8").read()); gs(sc.textFile("sal")); e(lambda: sc.parallelize([1]).saveAsTextFile("sal"))
sc.parallelize(["a", "b"], 3).saveAsTextFile("sal2", "org.apache.hadoop.io.compress.GzipCodec"); print(sorted(x for x in os.listdir("sal2") if x[0] != ".")); gs(sc.textFile("sal2")); li(sc.textFile("r1.txt")) if False else print(sc.textFile("r1.txt").name())''',
"b19_tablas": _R + r'''
d = spark.createDataFrame([(1, "ES", 2.5), (2, None, None)], "id INT, p STRING, i DOUBLE"); r = d.rdd; print(r.collect(), r.map(lambda f: (f.id, f["p"], f[2])).collect(), r.map(lambda f: f.asDict()).collect()[0], type(r.first()).__name__)
def tb(x): x.printSchema(); x.orderBy(x.columns[0]).show()
s = sc.parallelize([(1, "a"), (2, "b"), (3, None)], 2); tb(s.toDF()); tb(s.toDF(["id", "t"])); tb(s.toDF("id INT, t STRING")); tb(spark.createDataFrame(s, ["id"])); tb(sc.parallelize([Row(id=1, n="x"), Row(id=2, n="y")]).toDF()); tb(sc.parallelize([{"b": 1, "a": "z"}]).toDF()); tb(spark.createDataFrame(sc.parallelize([1, 2]), "int")); tb(spark.createDataFrame(sc.parallelize([1, 2]).map(lambda x: (x,)), "n LONG"))
[e(f) for f in (lambda: sc.parallelize([1, 2]).toDF(), lambda: sc.parallelize([]).toDF(), lambda: sc.parallelize([(None, 1)]).toDF(), lambda: sc.parallelize([("a", 1)]).toDF("x INT, y INT").collect(), lambda: sc.parallelize([(1, 2), (3,)], 1).toDF(["a", "b"]).collect() and 0)]
tb(sc.parallelize([(None, 1), ("a", 2)], 1).toDF(["x", "y"])); z = sc.parallelize([(1, 1), (2.5, 2)], 1).toDF(["x", "y"]); tb(z); tb(sc.parallelize([(1.5, 1), (2, 2)], 1).toDF(["x", "y"])); print(s.toDF(["id", "t"]).rdd.getNumPartitions(), s.toDF(["id", "t"]).rdd.glom().collect()); print(d.rdd.map(lambda f: Row(id=f.id, doble=(f.i or 0) * 2)).toDF().collect()); w = sc.parallelize([Row(a=1), Row(a=1)]).distinct().count(); print(w)
import pickle; x = pickle.loads(pickle.dumps(Row(a=1, b="z"))); print(x, x.a); P = Row("n", "v"); print(sc.parallelize([(1, 2)]).map(lambda t: P(*t)).collect(), sc.parallelize([("a", [1, 2]), ("b", [])]).toDF(["k", "l"]).dtypes)''',
"b19_intentos": _R + r'''
print(sc.master, sc.appName, sc.version, sc.getConf().get("spark.app.name")); e(lambda: type(sc)("local", "otro") and 0) if 0 else 0; print(type(sc).getOrCreate() is sc)
print([t.collect() for t in [sc.parallelize(range(6), 3).mapPartitionsWithIndex(lambda k, it: [(k, TaskContext.get().partitionId(), TaskContext.get().attemptNumber(), len(list(it)))])]])
j = sc.parallelize(range(8), 4); a = sc.accumulator(0); c = j.map(lambda x: (a.add(1), x)[1]).cache(); print(c.first(), a.value, c.take(3), a.value, c.count(), a.value, c.count(), a.value); s = j.map(lambda x: (x % 2, x)).partitionBy(2).cache(); print(s.mapValues(lambda v: v + 1).reduceByKey(max).collect())''',
}
