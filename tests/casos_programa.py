"""Casos del bloque 27: metricas con observe(), ficheros para los executors, el registro en JSON y lo que dicen los errores de un programa."""
_C = r'''import os, shutil, json, logging, sys, importlib, zipfile, io
from pyspark.sql import Observation
def prueba(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, str(x).split(" SQLSTATE")[0].split("\n")[0][:300])
b = spark.range(0, 100, 1, 4).withColumn("v", F.col("id") * 2.5)
def o(accion, *m, base=None):
    ob = Observation("x"); accion((base or b).observe(ob, *(m or (F.count("*").alias("n"), F.sum("v").alias("s"))))); return ob.get
'''
CASOS_PROGRAMA = {k: _C + v for k, v in {
"b27_observe": r'''for n, f in {"count": lambda x: x.count(), "collect": lambda x: x.collect(), "filtro": lambda x: x.where("id < 10").collect(), "filtro y count": lambda x: x.where("id < 10").count(), "select": lambda x: x.select("id").collect(),
    "group": lambda x: x.groupBy((F.col("id") % 3).alias("g")).count().collect(), "orden y limit": lambda x: x.orderBy("v").limit(3).collect(), "parquet": lambda x: x.write.mode("overwrite").parquet("obs_p"), "join": lambda x: x.join(b.limit(3).select("id"), "id").collect(), "union": lambda x: x.union(b).count(), "toPandas": lambda x: len(x.toPandas())}.items(): prueba(n, lambda: o(f))
print(spark.read.parquet("obs_p").count()); shutil.rmtree("obs_p"); poca = spark.createDataFrame([(1, 2.0), (2, None), (3, 4.5)], "id INT, v DOUBLE"); prueba("show entero", lambda: o(lambda x: x.show(), base=poca)); prueba("take de mas", lambda: o(lambda x: x.take(10), base=poca)); prueba("limit de mas", lambda: o(lambda x: x.limit(10).collect(), base=poca))
prueba("vacia", lambda: o(lambda x: x.collect(), base=b.where("id < 0"))); prueba("varias", lambda: o(lambda x: x.collect(), F.count(F.lit(1)), F.max("v"), F.min("id") + 1, F.lit(3), F.count_if(F.col("v").isNull()).alias("nulos"), F.sum(F.when(F.col("id") > 5, 1).otherwise(0)).alias("k"), F.avg("v"), F.collect_list("id").alias("l"), base=poca))
def dos(): ob = Observation("r2"); x = b.observe(ob, F.count("*").alias("n")); a = (x.count(), ob.get); x.where("id < 3").collect(); return a, ob.get
def cadena(): p, q = Observation("a1"), Observation(); b.observe(p, F.count("*").alias("n")).where("id < 7").observe(q, F.count("*").alias("n")).collect(); return p.get, q.get
def cache(): a = Observation("c"); x = b.observe(a, F.count("*").alias("n")).cache(); x.count(); x.count(); r = a.get; x.unpersist(); return r
prueba("dos acciones", dos); prueba("cadena", cadena); prueba("cache", cache)
t = b.observe(Observation("t"), F.count("*")); print(t.columns, t.dtypes, t.rdd.getNumPartitions())''',
"b27_observe_mal": r'''prueba("distinct", lambda: o(lambda x: x.collect(), F.countDistinct("v"))); prueba("suelta", lambda: o(lambda x: x.collect(), F.col("v"))); prueba("mezcla", lambda: o(lambda x: x.collect(), F.sum("v") + F.col("id"))); prueba("no esta", lambda: o(lambda x: x.collect(), F.sum("nada")))
prueba("sin observar", lambda: Observation("a").get); prueba("sin nombre", lambda: Observation("")); prueba("numero", lambda: Observation(3)); prueba("vacio", lambda: b.observe(Observation("z"))); prueba("texto", lambda: b.observe("nom", F.count("*")).count()); prueba("sql", lambda: b.observe(Observation("k"), "count(*)")); prueba("otra cosa", lambda: b.observe(3, F.count("*")))
prueba("mismo nombre", lambda: b.observe(Observation("m"), F.count("*")).observe(Observation("m"), F.count("*")).collect())
def otra(): ob = Observation("r"); b.observe(ob, F.count("*").alias("n")).collect(); b.observe(ob, F.count("*").alias("n"))
prueba("repetida", otra)''',
"b27_transform": r'''def mas(df, n, *, col="id"): return df.withColumn("m", F.col(col) + n)
def fabrica(n): return lambda df: df.where(F.col("id") < n)
import functools
print(b.transform(mas, 5).transform(mas, 1, col="v").transform(fabrica(3)).collect()); print(functools.reduce(lambda d, f: d.transform(f), [fabrica(9), fabrica(2)], b).count(), b.transform(functools.partial(mas, n=2)).columns)
prueba("nada", lambda: b.transform(lambda d: None)); prueba("lista", lambda: b.transform(lambda d: d.collect())); prueba("con parentesis", lambda: b.transform(fabrica(3)(b))); prueba("sin argumento", lambda: b.transform(mas))''',
"b27_ficheros": r'''from pyspark import SparkFiles
os.makedirs("pf", exist_ok=True); marca = str(sc.applicationId).replace("-", "_") + "".join(c for c in str(os.getpid()))
open("pf/mod27.py", "w").write("def f(x): return x * 2\n"); open("pf/tasas27.txt", "w").write("0.21")
with zipfile.ZipFile("pf/paq27.zip", "w") as z: z.writestr("paq27/__init__.py", "__version__ = '1.4.0'\n"); z.writestr("paq27/reglas.py", "def g(x): return x + 1\n")
sys.path[:] = [p for p in sys.path if p not in ("", ".")]; print(sc.listFiles == [], prueba("antes", lambda: importlib.import_module("paq27")))
print(sc.addFile("pf/tasas27.txt"), sc.addPyFile("pf/mod27.py"), sc.addPyFile("pf/paq27.zip")); print(open(SparkFiles.get("tasas27.txt")).read(), sorted(x.rsplit("/", 1)[1] for x in sc.listFiles), SparkFiles.get("x") == os.path.abspath(os.path.join(SparkFiles.getRootDirectory(), "x")))
import mod27, paq27, paq27.reglas as r27
print(mod27.f(4), paq27.__version__, r27.g(1), os.path.basename(mod27.__file__), "paq27.zip" in paq27.__file__); print(sc.parallelize([1, 2], 2).map(lambda x: mod27.f(x) + r27.g(x)).collect(), b.limit(2).select(F.udf(mod27.f, "bigint")("id").alias("d")).collect())
sc.addPyFile("pf/mod27.py"); print(len(sc.listFiles)); from py4j.protocol import Py4JJavaError
for r in ("pf/nada.txt", "pf"):
    try: sc.addFile(r)
    except Py4JJavaError as e: print("does not exist" in str(e), "is a directory" in str(e), isinstance(e, __import__("pyspark").errors.PySparkException))
prueba("crear", lambda: SparkFiles())''',
"b27_registro": r'''import pyspark.logger as L
def saca(f, nivel="INFO"):
    l, s = L.PySparkLogger.getLogger("prueba27"), io.StringIO(); [l.removeHandler(h) for h in l.handlers[:]]; l.addHandler(logging.StreamHandler(s)); l.setLevel(nivel); apagado = logging.root.manager.disable; logging.disable(logging.NOTSET)
    try: f(l)
    finally: logging.disable(apagado)
    for t in s.getvalue().splitlines(): d = json.loads(t); d.pop("ts"); [e.pop("stacktrace") for e in [d.get("exception")] if e]; print(json.dumps(d, ensure_ascii=False), t.startswith('{"ts": "'))
def rompe(l):
    try: 1 / 0
    except ZeroDivisionError: l.exception("no sale", paso="cobrar"); l.error("otra vez", exc_info=True)
saca(lambda l: (l.info("leídas", filas=30, dia="2026-01-15"), l.warning("quedan %s de %d", "pocas", 3, umbral=0.5), l.debug("nada"), l.error("fin"), l.critical("mal", extra={"a": 1}))); saca(rompe); saca(lambda l: (l.info("no"), l.warning("si", x=None, y=[1, 2])), "WARNING")
print(type(L.PySparkLogger.getLogger("otra27")).__name__, L.PySparkLogger.getLogger("otra27").level, len(L.PySparkLogger.getLogger("otra27").handlers), logging.getLogger("normal27").__class__.__name__, L.PySparkLogger.getLogger("otra27") is logging.getLogger("otra27"))
open("reg27.json", "w", encoding="utf-8").write('{"ts": "2026-01-15 03:00:01.250", "level": "INFO", "logger": "comisiones", "msg": "leídas", "context": {"filas": 30, "dia": "2026-01-15"}}\n{"ts": "2026-01-15 03:00:09.100", "level": "ERROR", "logger": "comisiones", "msg": "roto", "context": {}, "exception": {"class": "ValueError", "msg": "x", "stacktrace": [{"class": null, "method": "main", "file": "p.py", "line": "7"}]}}\n')
d = spark.read.schema(L.SPARK_LOG_SCHEMA).json("reg27.json"); d.printSchema(); d.select("ts", "level", "msg", F.col("context")["filas"].alias("filas"), "exception.class", F.col("exception.stacktrace")[0]["method"].alias("donde")).show(truncate=False)''',
"b27_errores": r'''from pyspark.errors import AnalysisException, PySparkException, ParseException
def clase(n, f):
    try: f(); print(n, "sin error")
    except PySparkException as e: print(n, type(e).__name__, e.getCondition(), isinstance(e, AnalysisException))
clase("ruta", lambda: spark.read.parquet("no/existe")); clase("columna", lambda: b.select("nada")); clase("tabla", lambda: spark.table("ninguna")); clase("sql", lambda: spark.sql("SELEC 1")); clase("existe", lambda: (b.limit(1).write.parquet("ya27"), b.write.parquet("ya27"))); shutil.rmtree("ya27", ignore_errors=True)
clase("modo", lambda: b.write.mode("raro").parquet("x")); clase("texto", lambda: spark.createDataFrame([("x",)], "a STRING").select(F.col("a").cast("int")).collect()); clase("cero", lambda: b.select(F.col("id") / F.lit(0)).collect()); prueba("formato", lambda: spark.read.format("raro").load("x")); prueba("escribir", lambda: b.write.format("raro").save("x")); clase("vaga", lambda: b.select(F.col("id") / F.lit(0)))''',
"b27_sin_sesion": r'''import subprocess
print(subprocess.run([sys.executable, "-X", "utf8", "-c", """
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType
def p(n, f):
    try: print(n, type(f()).__name__)
    except Exception as e: print(n, type(e).__name__, str(e))
g = lambda t: t
p("texto", lambda: F.udf(g, "string")); p("tipo", lambda: F.udf(g, StringType())); p("sin tipo", lambda: F.udf(g)); p("deco texto", lambda: F.udf("string")(g)); p("deco tipo", lambda: F.udf(StringType())(g)); p("por nombre", lambda: F.udf(returnType="int")(g))
p("col", lambda: F.col("a")); p("lit", lambda: F.lit(1)); p("count", lambda: F.count("*")); p("sum", lambda: F.sum("a")); p("upper", lambda: F.upper("a")); p("expr", lambda: F.expr("a + 1"))
"""], env=os.environ | {"PYTHONPATH": os.pathsep.join(x for x in sys.path if x)}, capture_output=True, text=True, encoding="utf-8").stdout)''',
}.items()}
