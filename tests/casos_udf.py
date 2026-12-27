"""Casos del bloque 25: funciones propias, por filas, con pandas y de tabla."""
_U = r'''
import contextlib, io, os, re, warnings
import pandas as pd
from pyspark.sql.types import *
warnings.simplefilter("ignore")
def corto(x):
    """El error en una linea: el tipo, la clase y, si viene de Python, su ultima linea."""
    t = str(x).split("SQLSTATE")[0].strip(); ls = [l for l in t.splitlines() if l.strip()]
    return f"{type(x).__name__} [{getattr(x, 'getCondition', lambda: '')()}] " + (ls[0][:300] if "Traceback" not in t else ls[0][:200] + " // " + ls[-1][:300])
def prueba(n, f):
    try: r = f()
    except Exception as x: print(n, "!!", corto(x)); return
    print(n, "=>", r)
def filas(d): return f"{[(f.name, f.dataType.simpleString(), f.nullable) for f in d.schema]} " + " ".join(sorted(repr(tuple(r)) for r in d.collect()))
def ve(n, f): prueba(n, lambda: filas(f()))
def plan(d, modo="simple", **k):
    antes = {a: spark.conf.get("spark.sql." + a.replace("__", "."), None) for a in k}
    for a, v in k.items(): spark.conf.set("spark.sql." + a.replace("__", "."), v)
    b = io.StringIO()
    with contextlib.redirect_stdout(b): d().explain(mode=modo)
    for a, v in antes.items(): spark.conf.set("spark.sql." + a.replace("__", "."), v) if v is not None else spark.conf.unset("spark.sql." + a.replace("__", "."))
    t = re.sub(r"Location: .*?, PartitionFilters", "PartitionFilters", b.getvalue()); t = re.sub(r"plan_id=\d+", "", t); t = re.sub(r"0x[0-9a-f]+", "0x", t); t = re.sub(r"sizeInBytes=[^)]*", "sizeInBytes=", t.replace(", 200)", ", 4)"))
    ids = {}; print(re.sub(r"#(\d+)(L?)", lambda x: "@" + str(ids.setdefault(x[1], len(ids))) + x[2], t))
if not os.path.exists("udfs/m"):
    spark.range(20).selectExpr("id", "concat('ES0', id % 3) cuenta", "cast(id * 10 as double) importe", "if(id % 5 = 0, null, concat('CAFÉ ', id)) concepto").coalesce(1).write.parquet("udfs/m")
    spark.range(3).selectExpr("concat('ES0', id) cuenta", "concat('Cliente ', id) nombre").coalesce(1).write.parquet("udfs/c")
m, c = spark.read.parquet("udfs/m"), spark.read.parquet("udfs/c")
'''
CASOS_UDF = {k: _U + v for k, v in {
"b25_ajustes": r'''for k in ["execution.pythonUDF.arrow.enabled", "execution.pythonUDTF.arrow.enabled", "execution.arrow.pyspark.enabled", "execution.arrow.pyspark.fallback.enabled", "execution.arrow.maxRecordsPerBatch",
          "execution.arrow.maxBytesPerBatch", "execution.pythonUDF.pandas.preferIntExtensionDtype", "experimental.optimizer.transpilePyUDFs", "legacy.execution.pythonUDF.pandas.conversion.enabled", "execution.pandas.convertToArrowArraySafely", "legacy.execution.pandas.groupedMap.assignColumnsByName",
          "execution.pandas.inferPandasDictAsMap", "execution.pandas.structHandlingMode", "execution.pyspark.udf.simplifiedTraceback.enabled"]:
    prueba(k, lambda: spark.conf.get("spark.sql." + k))
for k in ["spark.python.worker.reuse", "spark.python.worker.memory", "spark.executor.pyspark.memory"]: prueba(k, lambda: spark.conf.get(k, "nada"))''',
"b25_azar": r'''
acc = spark.sparkContext.accumulator(0)
def f(x): acc.add(1); return x * 2
n = F.udf(f, "bigint").asNondeterministic(); u = F.udf(f, "bigint"); si = F.udf(lambda x: bool(acc.add(1)) or x > 5, "boolean").asNondeterministic()
def cu(t, d, ver=True): acc.value = 0; r = d().collect(); print(t, acc.value, len(r)); ver and plan(d)
for o, d in dict(memoria=spark.range(20).selectExpr("id", "id % 5 zona"), disco=m.selectExpr("id", "cuenta zona")).items():
    z = "zona = 'ES01'" if o == "disco" else "zona = 3"
    cu(o + " otra", lambda: d.withColumn("a", n("id")).where(z))
    cu(o + " otra det", lambda: d.withColumn("a", u("id")).where(z))
    cu(o + " ella", lambda: d.withColumn("a", n("id")).where("a > 20"))
    cu(o + " las dos", lambda: d.withColumn("a", n("id")).where("a > 20").where(z))
    cu(o + " antes", lambda: d.where(z).withColumn("a", n("id")))
    cu(o + " filtro y otro", lambda: d.where(si("id")).where(z), False)
    cu(o + " otro y filtro", lambda: d.where(z).where(si("id")), False)
    cu(o + " juntos", lambda: d.where(si("id") & F.expr(z)), False)
    cu(o + " juntos al reves", lambda: d.where(F.expr(z) & si("id")), False)
    cu(o + " drop", lambda: d.withColumn("a", n("id")).drop("a").where(z), False)''',
"b25_crear": r'''
@F.udf
def tapa(x): return None if x is None else "****" + x[-2:]
@F.udf("int")
def largo(x): return -1 if x is None else len(x)
@F.udf(returnType=DoubleType())
def doble(x): return x * 2
con = F.udf(lambda x: x + 1, LongType())
def suma(a, b=10): return a + b
s = F.udf(suma, "bigint")
for n, u in dict(tapa=tapa, largo=largo, doble=doble, con=con, s=s).items(): prueba(n, lambda: (type(u).__name__, u.__name__, str(u.returnType), u.evalType, u.deterministic, u.func.__name__))
ve("select", lambda: m.select("id", tapa("concepto"), largo("concepto"), doble("importe").alias("d"), con("id"), s("id", F.lit(5)), s("id", "id"), s("id")).limit(4))
ve("con nombre", lambda: m.select(s(a="id", b=F.lit(3)), s(b="id", a=F.lit(3))).limit(3))
ve("dentro", lambda: m.select(F.upper(tapa(F.lower("concepto"))), con(con("id")), con(F.col("id") * 2) + 1).limit(3))
ve("filtro", lambda: m.where(largo("concepto") > 6).select("id"))
ve("grupo", lambda: m.groupBy(largo("concepto").alias("l")).count())
ve("grupo2", lambda: m.groupBy(largo("concepto")).agg(con(F.count("*")), F.sum(con("id"))))
ve("orden", lambda: m.orderBy(con("id").desc()).select("id").limit(2))
ve("when", lambda: m.select(F.when(F.col("id") > 2, con("id")).otherwise(0)).limit(5))
ve("join", lambda: m.join(c, largo(m.cuenta) + F.length(c.nombre) > 100).select("id"))
ve("join2", lambda: m.join(c, tapa(m.cuenta) == tapa(c.cuenta)).select("id", "nombre"))
prueba("fuera", lambda: (s.func(1, 2), suma(1)))
prueba("a mano", lambda: s(1, 2)); prueba("sin argumentos", lambda: str(F.udf(lambda: 1, "int")()))
ve("sin argumentos", lambda: m.select(F.udf(lambda: 1, "int")()).limit(2))''',
"b25_sql": r'''
def iva(x, t=21): return None if x is None else round(x * t / 100, 2)
r = spark.udf.register("iva", iva, "double")
prueba("devuelve", lambda: (type(r).__name__, r.__name__, r.deterministic, r.evalType))
m.createOrReplaceTempView("movu")
ve("sql", lambda: spark.sql("SELECT id, iva(importe), IVA(importe, 10) AS diez FROM movu ORDER BY id LIMIT 3"))
ve("con nombre", lambda: spark.sql("SELECT iva(importe, t => 4) FROM movu WHERE id = 3"))
ve("expr", lambda: m.selectExpr("iva(importe) i").limit(2))
ve("F.expr", lambda: m.select(F.expr("iva(importe)")).limit(2))
ve("call_udf", lambda: m.select(F.call_udf("iva", "importe")).limit(2))
ve("filtro", lambda: spark.sql("SELECT id FROM movu WHERE iva(importe) > 38"))
ve("agg", lambda: spark.sql("SELECT cuenta, iva(sum(importe)) FROM movu GROUP BY cuenta"))
u = F.udf(lambda x: x * 2, "double"); r = spark.udf.register("dob", u); prueba("de udf", lambda: (r.__name__, str(r("id"))))
ve("dob", lambda: spark.sql("SELECT dob(importe) FROM movu LIMIT 2"))
prueba("udf y tipo", lambda: spark.udf.register("dob2", u, "int"))
spark.udf.register("txt", lambda x: x); ve("sin tipo", lambda: spark.sql("SELECT txt(id) FROM movu LIMIT 2"))
ve("no esta", lambda: spark.sql("SELECT nada(id) FROM movu"))
prueba("no es funcion", lambda: spark.udf.register("z", 3))
prueba("existe", lambda: (spark.catalog.functionExists("iva"), spark.catalog.functionExists("ivas")))''',
"b25_tipos": r'''
VALS = [None, True, 1, 300, 2**40, 1.0, 1.5, "a", "7", date(2026, 1, 5), datetime(2026, 1, 5, 10, 20), Decimal("2.5"), [1, 2], (1, 2), {"a": 1}, Row(a=1, b=2)]
nada = {"string": (9, 10, 13, 15)}          # sin Arrow, un texto con una fecha o una tupla lleva la basura de Java
for t in ["string", "int", "double", "boolean", "date", "decimal(10,2)", "array<int>", "map<string,int>", "struct<a:int,b:int>"]:
    ks = [k for k, v in enumerate(VALS) if k not in nada.get(t, ()) and not (t in ("date", "struct<a:int,b:int>") and k not in (0, 9, 10, 12, 13, 14)) and k != 15]
    ve(f"pickle {t}", lambda: spark.range(len(VALS), numPartitions=1).where(F.col("id").isin(ks)).select("id", F.udf(lambda k: VALS[k], t, useArrow=False)("id").alias("v")))
for t, vs in {"int": (1, 1.5, float("nan"), "a", "7", True, [1]), "double": (1, "7", "a", True), "string": VALS[:9] + VALS[9:], "boolean": (1, 0, "true", "a"), "date": (1, "2026-01-05", datetime(2026, 1, 5, 10)), "timestamp": (datetime(2026, 1, 5), "2026-01-05"),
              "decimal(10,2)": (Decimal("2.5"), 1), "array<int>": ([1], (1, 2), 3, ["7"]), "map<string,int>": ({"a": 1}, 3), "struct<a:int,b:int>": ((1, 2), {"b": 1}, 3)}.items():
    for v in vs: ve(f"arrow {t} <- {v!r}", lambda: spark.range(1, numPartitions=1).select(F.udf(lambda _: v, t)("id").alias("v")))''',

"b25_tipos_pandas": r'''
def da(t, v, n=1):
    @F.pandas_udf(t)
    def f(s): return pd.Series(v)
    ve(f"{t} <- {v!r}", lambda: spark.range(len(v), numPartitions=1).select(f("id").alias("v")))
for t, vs in {"int": ([1.0, None], [1.5], ["7"], ["a"], [True], [2**40]), "double": ([1, 2], [None, 1], ["1"], [True]), "string": (["a", None], [1], ["a", 1], [True], [date(2026, 1, 5)]), "boolean": ([True, None], [1], ["true"]),
              "date": ([date(2026, 1, 5), None], pd.to_datetime(["2026-01-05"]), ["2026-01-05"]), "timestamp": (pd.to_datetime(["2026-01-05 10:00", None]), ["2026-01-05"], [datetime(2026, 1, 5)]), "decimal(10,2)": ([Decimal("2.5")], [2.5], [2]),
              "array<int>": ([[1, 2], None], [(1, 2)], [3], [[1.0]]), "map<string,int>": ([{"a": 1}, None],), "bigint": ([1, None], [2**40])}.items():
    for v in vs: da(t, v)
@F.pandas_udf("a int, b string")
def dos(s): return pd.DataFrame({"b": ["x"] * len(s), "a": s})
ve("struct", lambda: m.select(dos("id")).limit(2))
@F.pandas_udf("a int, b string")
def mal(s): return pd.DataFrame({"a": s})
ve("struct mal", lambda: m.select(mal("id")).limit(2))
@F.pandas_udf("bigint")
def junta(s): return s["id"] + s["importe"].astype("int64")
ve("recibe struct", lambda: m.select(junta(F.struct("id", "importe"))).limit(3))
@F.pandas_udf("double")
def dif(a: pd.Series, b: pd.Series) -> float: return (a - b).max()
ve("agregada de dos", lambda: m.groupBy("cuenta").agg(dif("importe", "id"))); ve("agregada y clave", lambda: m.groupBy("cuenta").agg(F.upper("cuenta"), dif("importe", "id").alias("d"), (dif("id", "id") + 1).alias("e")))
ve("agregada nulos", lambda: m.groupBy("cuenta").agg(F.pandas_udf(lambda s: int(s.isna().sum()), "int", F.PandasUDFType.GROUPED_AGG)("concepto").alias("n")))
ve("grupo de expresion", lambda: m.groupBy((F.col("id") % 2).alias("p")).agg(dif("importe", "id").alias("d")))
ve("struct corta", lambda: m.select(F.udf(lambda x: (1,), "a int, b int")("id")).limit(1)); ve("struct corta sin arrow", lambda: m.select(F.udf(lambda x: (1,), "a int, b int", useArrow=False)("id")).limit(1))
ve("con struct", lambda: m.select(F.udf(lambda r: f"{type(r).__name__} {r.id} {r['importe']}")(F.struct("id", "importe")).alias("x")).limit(2)); ve("con lista", lambda: m.groupBy("cuenta").agg(F.collect_list("id").alias("l")).select("cuenta", F.udf(lambda l: f"{type(l).__name__} {sum(l)}")("l").alias("s")))
ve("con lista sin arrow", lambda: m.groupBy("cuenta").agg(F.collect_list("id").alias("l")).select("cuenta", F.udf(lambda l: f"{type(l).__name__} {sum(l)}", useArrow=False)("l").alias("s")))
ve("con fecha", lambda: m.limit(1).select(F.udf(lambda d, t: f"{d!r} {t!r}")(F.lit(date(2026, 1, 5)), F.lit(datetime(2026, 1, 5, 10))).alias("x")))
ve("con decimal y mapa", lambda: m.limit(1).select(F.udf(lambda d, k: f"{d!r} {k!r}")(F.lit(Decimal("2.50")), F.create_map(F.lit("a"), F.lit(1))).alias("x")))
''',

"b25_errores": r'''
import time
def div(x): return 100 / x
for usa in (True, False):
    d = F.udf(div, "double", useArrow=usa)
    ve(f"cero {usa}", lambda: m.select(d("id")))
    ve(f"none {usa}", lambda: m.select(F.udf(lambda x: x.upper(), "string", useArrow=usa)("concepto")))
    ve(f"tipo {usa}", lambda: m.select(F.udf(lambda x: "a", "int", useArrow=usa)("id")).limit(2))
    ve(f"clave {usa}", lambda: m.select(F.udf(lambda x: {"a": 1}[x], "int", useArrow=usa)("cuenta")))
    ve(f"mal argumentos {usa}", lambda: m.select(F.udf(lambda x: 1, "int", useArrow=usa)("cuenta", "id")))
    ve(f"spark dentro {usa}", lambda: m.select(F.udf(lambda x: spark.range(3).count(), "int", useArrow=usa)("cuenta")))
    ve(f"df dentro {usa}", lambda: m.select(F.udf(lambda x: m.count(), "int", useArrow=usa)("cuenta")))
    ve(f"F dentro {usa}", lambda: m.select(F.udf(lambda x: F.upper(x), "string", useArrow=usa)("cuenta")).limit(1))
    ve(f"agrega dentro {usa}", lambda: m.select(F.udf(lambda x: 1, "int", useArrow=usa)(F.sum("id"))))
prueba("tipo malo", lambda: F.udf(lambda x: x, "entero")("id"))
prueba("tipo malo 2", lambda: F.udf(lambda x: x, int)("id"))
prueba("no llamable", lambda: F.udf(3, "int"))
prueba("texto", lambda: F.udf("int")(3))
ve("columna mal", lambda: m.select(F.udf(lambda x: x)("nada")))
ve("sin columnas", lambda: m.select(F.udf(lambda x: 1, "int")()))
ve("arg de mas nombre", lambda: m.select(F.udf(lambda x: 1, "int")(z="id")))
f = F.udf(div, "double")
try: m.select(f("id")).collect()
except Exception as e: print(re.sub(r'File ".*?"', 'File "X"', str(e)).split("SQLSTATE")[0], "|", e.getCondition())
''',
"b25_estado": r'''
veces = sc.accumulator(0)
def cuenta(x):
    veces.add(1); return x
u = F.udf(cuenta, "bigint")
def con(n, f): veces.value = 0; f(); print(n, veces.value)
con("collect", lambda: m.select(u("id")).collect()); con("count", lambda: m.select(u("id")).count()); con("dos veces", lambda: m.select(u("id"), u("id")).collect())
con("dos veces alias", lambda: m.withColumn("a", u("id")).withColumn("b", F.col("a") + 1).withColumn("c", F.col("a") + 2).collect())
con("filtro antes", lambda: m.where("id < 5").select(u("id")).collect()); con("filtro despues", lambda: m.select("id", u("id").alias("a")).where("id < 5").collect())
con("filtro por ella", lambda: m.select("id", u("id").alias("a")).where("a < 5").collect()); con("quitada", lambda: m.withColumn("a", u("id")).drop("a").collect())
con("when", lambda: m.select(F.when(F.col("id") > 14, u("id"))).collect()); con("filtro y udf", lambda: m.where((F.col("id") < 5) & (u("id") > 2)).collect())
con("grupo", lambda: m.groupBy(u("id") % 2).count().collect()); con("coalesce", lambda: m.select(F.coalesce(F.col("concepto"), u("id").cast("string"))).collect())
con("orden", lambda: m.orderBy(u("id")).collect()); con("anidada", lambda: m.select(u(u("id"))).collect())
n = u.asNondeterministic(); con("no det", lambda: m.withColumn("a", n("id")).withColumn("b", F.col("a") + 1).withColumn("c", F.col("a") + 2).collect()); prueba("det", lambda: (n.deterministic, u.deterministic))
total = 0
def apunta(x):
    global total; total += 1; return total
print(sorted(r[0] for r in spark.range(6, numPartitions=2).select(F.udf(apunta, "int")("id")).collect()), total)
b = sc.broadcast({"ES00": "uno"}); print(sorted(set(r[0] or "-" for r in m.select(F.udf(lambda x: b.value.get(x))("cuenta")).collect())))
''',
"b25_planes": r'''
def d2(x): return x * 2
u = F.udf(d2, "double"); p = F.udf(d2, "double", useArrow=False); t = F.udf(lambda x: x, "string")
for f in (u, p):
    plan(lambda: m.select(f("importe"))); plan(lambda: m.select("id", f("importe").alias("d")).where("d > 5")); plan(lambda: m.where(f("importe") > 5).select("id")); plan(lambda: m.withColumn("d", f("importe")).where("id > 3"))
plan(lambda: m.select(u("importe"), u("id"), p("id"))); plan(lambda: m.select(u(u("importe")))); plan(lambda: m.select(u("importe") + 1)); plan(lambda: m.select(u(F.col("importe") + 1).alias("x")))
plan(lambda: m.groupBy(t("cuenta").alias("c")).agg(F.sum("importe"))); plan(lambda: m.groupBy("cuenta").agg(F.sum(u("importe")).alias("s"))); plan(lambda: m.groupBy("cuenta").agg(u(F.sum("importe")).alias("s")))
plan(lambda: m.join(c, "cuenta").select("id", t("nombre"))); plan(lambda: m.withColumn("k", t("cuenta")).join(c, F.col("k") == c.cuenta))
plan(lambda: m.withColumn("a", u("importe")).withColumn("b", F.col("a") + 1)); plan(lambda: m.withColumn("a", u("importe")).withColumn("b", u("a"))); plan(lambda: m.withColumn("a", u("importe")).drop("a"))
plan(lambda: m.orderBy(u("importe"))); plan(lambda: m.select(F.when(F.col("id") > 3, u("importe"))))
plan(lambda: m.where((F.col("id") > 3) & (u("importe") > 5)).select("id"))
''',
"b25_planes_modos": r'''
def d2(x): return x * 2
u = F.udf(d2, "double"); p = F.udf(d2, "double", useArrow=False)
for f in (u, p):
    for modo in ("extended", "formatted", "cost"): plan(lambda: m.select("id", f("importe").alias("d")).where("d > 5"), modo)
plan(lambda: m.select("id", u("importe").alias("d")).where("id > 5"), "extended"); plan(lambda: m.groupBy("cuenta").agg(F.sum(u("importe")).alias("s")), "extended")
spark.udf.register("d2", d2, "double"); m.createOrReplaceTempView("movu"); plan(lambda: spark.sql("SELECT id, d2(importe) AS d FROM movu WHERE id > 5"), "extended")
''',
"b25_planes_pandas": r'''
@F.pandas_udf("double")
def iva(s: pd.Series) -> pd.Series: return s * .21
@F.pandas_udf("double")
def media(s: pd.Series) -> float: return s.mean()
def igual(g): return g
def trozos(it): yield from it
plan(lambda: m.select("id", iva("importe"))); plan(lambda: m.where(iva("importe") > 5)); plan(lambda: m.groupBy("cuenta").agg(media("importe"))); plan(lambda: m.groupBy("cuenta").agg(media("importe").alias("a"), media("id").alias("b")))
plan(lambda: m.select("cuenta", "importe").groupBy("cuenta").applyInPandas(igual, "cuenta string, importe double")); plan(lambda: m.groupBy("cuenta").applyInPandas(igual, m.schema)); plan(lambda: m.mapInPandas(trozos, m.schema)); plan(lambda: m.where("id > 3").mapInPandas(trozos, m.schema).where("importe > 5"))
plan(lambda: m.groupBy("cuenta").cogroup(c.groupBy("cuenta")).applyInPandas(lambda a, b: a, m.schema))
W = __import__("pyspark.sql.window", fromlist=["Window"]).Window
plan(lambda: m.withColumn("x", media("importe").over(W.partitionBy("cuenta"))))
plan(lambda: m.groupBy("cuenta").applyInPandas(igual, m.schema), "extended"); plan(lambda: m.mapInPandas(trozos, m.schema), "extended"); plan(lambda: m.mapInPandas(trozos, m.schema), "formatted"); plan(lambda: m.groupBy("cuenta").applyInPandas(igual, m.schema), "formatted")
''',
"b25_pandas": r'''
from typing import Iterator, Tuple
@F.pandas_udf("double")
def iva(s: pd.Series) -> pd.Series: return s * .21
@F.pandas_udf("string")
def junta(a: pd.Series, b: pd.Series) -> pd.Series: return a + "/" + b
@F.pandas_udf("bigint")
def tam(s: pd.Series) -> pd.Series: return pd.Series([len(s)] * len(s))
@F.pandas_udf("double")
def media(s: pd.Series) -> float: return s.mean()
@F.pandas_udf("bigint")
def it(xs: Iterator[pd.Series]) -> Iterator[pd.Series]:
    mas = 100
    for s in xs: yield s + mas
@F.pandas_udf("bigint")
def it2(xs: Iterator[Tuple[pd.Series, pd.Series]]) -> Iterator[pd.Series]:
    for a, b in xs: yield a + b
@F.pandas_udf("a bigint, b string")
def dos(s: pd.Series) -> pd.DataFrame: return pd.DataFrame({"a": s, "b": s.astype(str)})
for u in (iva, junta, tam, media, it, it2, dos): prueba(u.__name__, lambda: (u.evalType, str(u.returnType)))
ve("iva", lambda: m.select(iva("importe")).limit(3)); ve("junta", lambda: m.select(junta("cuenta", "concepto")).limit(3)); ve("tam", lambda: m.select(tam("id")).distinct())
ve("media", lambda: m.groupBy("cuenta").agg(media("importe"))); ve("media sola", lambda: m.agg(media("importe").alias("a"))); ve("media con sum", lambda: m.groupBy("cuenta").agg(media("importe"), F.sum("id")))
ve("media en select", lambda: m.select(media("importe"))); ve("it", lambda: m.select(it("id")).limit(2)); ve("it2", lambda: m.select(it2("id", "id")).limit(2)); ve("dos", lambda: m.select(dos("id").alias("x")).select("x.*").limit(2))
ve("agg escalar", lambda: m.groupBy("cuenta").agg(iva("importe"))); ve("agg escalar2", lambda: m.groupBy("cuenta").agg(iva(F.sum("importe"))))
from pyspark.sql.window import Window as W
ve("ventana", lambda: m.withColumn("x", media("importe").over(W.partitionBy("cuenta"))).select("id", "x").where("id < 4")); ve("ventana marco", lambda: m.withColumn("x", media("importe").over(W.partitionBy("cuenta").orderBy("id").rowsBetween(-1, 0))).select("id", "x").where("id < 9"))
spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", 6); print(sorted(r[0] for r in m.select(tam("id")).collect())); print(sorted(r[0] for r in spark.range(20, numPartitions=2).select(tam("id")).collect())); spark.conf.unset("spark.sql.execution.arrow.maxRecordsPerBatch")
@F.pandas_udf("string")
def como(s: pd.Series) -> pd.Series: return pd.Series([f"{s.dtype} {type(s.iloc[0]).__name__} {s.name} {list(s.index)[:2]}"] * len(s))
t = spark.createDataFrame([(1, 2, 1.5, "a", date(2026,1,5), datetime(2026,1,5,10), Decimal("2.5"), True, [1,2], {"a":1}, Row(x=1), b"z")], "i int, l bigint, d double, s string, f date, ts timestamp, de decimal(10,2), b boolean, li array<int>, ma map<string,int>, st struct<x:int>, bi binary").coalesce(1)
n = t.select(*[F.lit(None).cast(f.dataType).alias(f.name) for f in t.schema]); mez = t.union(n).coalesce(1)
for d, q in ((t, "lleno"), (mez, "con nulo")):
    for k in d.columns: ve(q + " " + k, lambda: d.select(como(k).alias("x")).distinct())
''',
"b25_pandas_mal": r'''
def P(t, f, *k):
    return lambda: m.select(F.pandas_udf(f, t)(*(k or ("importe",)))).limit(3)
def a(s: pd.Series) -> pd.Series: return s.head(2)
ve("corto", P("double", a))
def a(s: pd.Series) -> pd.Series: return "x"
ve("texto", P("double", a))
def a(s: pd.Series) -> pd.Series: return 3
ve("numero", P("double", a))
def a(s: pd.Series) -> pd.Series: return [1.0] * len(s)
ve("lista", P("double", a))
def a(s: pd.Series) -> pd.Series: return s
ve("double a int", P("int", a)); ve("double a string", P("string", a)); ve("texto a double", P("double", a, "cuenta")); ve("int a double", P("double", a, "id")); ve("double a bigint", P("bigint", a)); ve("id a int", P("int", a, "id"))
def a(s: pd.Series) -> pd.Series: return s / 3
ve("decimales a int", P("int", a))
def a(s: pd.Series) -> pd.Series: return s.where(s > 5)
ve("nan", P("double", a)); ve("nan a int", P("int", a)); ve("nan a id", P("bigint", a, "id"))
def a(s: pd.Series) -> pd.Series: return s.str.upper()
ve("upper", P("string", a, "concepto")); ve("str de numero", P("string", a))
def a(s: pd.Series) -> pd.Series: return s.str.len()
ve("len", P("int", a, "concepto")); ve("len double", P("double", a, "concepto"))
def a(s): return s
prueba("sin pistas", lambda: F.pandas_udf(a, "double").evalType); ve("sin pistas", P("double", a))
def a(s: pd.Series) -> int: return s.max()
ve("agg en select", P("bigint", a, "id"))
def a(s: pd.Series) -> pd.Series: return s
prueba("sin tipo", lambda: F.pandas_udf(a)); prueba("tipo mal", lambda: F.pandas_udf(a, "nada")); ve("filtro", lambda: m.where(F.pandas_udf(a, "double")("importe") > 180))
def a(x: int) -> int: return x
prueba("pistas de python", lambda: F.pandas_udf(a, "int").evalType)
def a(s: pd.Series) -> pd.Series:
    if s.max() > 100: raise ValueError("importe raro")
    return s
ve("lanza", P("double", a))
''',
"b25_apply": r'''
def suyo(g):
    g["pct"] = g["importe"] / g["importe"].sum() * 100
    return g[["id", "cuenta", "pct"]].head(2)
ve("pct", lambda: m.groupBy("cuenta").applyInPandas(suyo, "id bigint, cuenta string, pct double"))
def con(k, g): return pd.DataFrame([(k[0], len(g), g["importe"].max())])
ve("clave", lambda: m.groupBy("cuenta").applyInPandas(con, "c string, n bigint, m double"))
ve("dos claves", lambda: m.groupBy("cuenta", F.col("id") % 2).applyInPandas(lambda k, g: pd.DataFrame([k + (len(g),)]), "c string, par bigint, n bigint"))
ve("sin claves", lambda: m.groupBy().applyInPandas(lambda g: pd.DataFrame({"n": [len(g)]}), "n bigint"))
ve("vacio", lambda: m.groupBy("cuenta").applyInPandas(lambda g: g[g.id > 100], m.schema))
ve("otro orden", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"b": [1], "a": ["x"]}), "a string, b bigint"))
ve("otros nombres", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"z": ["x"], "y": [1]}), "a string, b bigint"))
ve("falta", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": ["x"]}), "a string, b bigint"))
ve("sobra", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": ["x"], "b": [1], "c": [2]}), "a string, b bigint"))
ve("sin nombres falta", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame([("x",)]), "a string, b bigint"))
ve("no df", lambda: m.groupBy("cuenta").applyInPandas(lambda g: 3, "a string, b bigint"))
ve("no df s", lambda: m.groupBy("cuenta").applyInPandas(lambda g: g.id, "a string, b bigint"))
ve("no df none", lambda: m.groupBy("cuenta").applyInPandas(lambda g: None, "a string, b bigint"))
ve("tipo", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": ["x"]}), "a double"))
ve("tipo int a double", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": [1]}), "a double"))
ve("tipo double a int", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": [1.0]}), "a int"))
ve("tipo double a int2", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": [1.5]}), "a int"))
ve("int a string", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": [1]}), "a string"))
prueba("esquema", lambda: m.groupBy("cuenta").applyInPandas(suyo, "int")); prueba("esquema", lambda: m.groupBy("cuenta").applyInPandas(suyo)); prueba("func", lambda: m.groupBy("cuenta").applyInPandas(3, "a int"))
ve("tres", lambda: m.groupBy("cuenta").applyInPandas(lambda a, b, d: a, "a int"))
ve("indice", lambda: m.groupBy("cuenta").applyInPandas(lambda g: g.groupby("cuenta")["importe"].sum().to_frame(), "importe double")); ve("reset", lambda: m.groupBy("cuenta").applyInPandas(lambda g: g.groupby("cuenta")["importe"].sum().reset_index(), "cuenta string, importe double"))
ve("tipos de grupo", lambda: m.groupBy("cuenta").applyInPandas(lambda g: pd.DataFrame({"a": [str([str(x) for x in g.dtypes])]}), "a string").distinct())
nul = spark.createDataFrame([(None, 1), (None, 2), ("a", 3), ("a", None)], "k string, v int")
ve("nulos", lambda: nul.groupBy("k").applyInPandas(lambda k, g: pd.DataFrame({"k": [repr(k)], "n": [len(g)], "t": [str(g.v.dtype)], "s": [g.v.sum()]}), "k string, n int, t string, s double"))
def lanza(g): raise ValueError("grupo raro " + g.cuenta.iloc[0])
ve("lanza", lambda: m.where("cuenta = 'ES01'").groupBy("cuenta").applyInPandas(lanza, "a int"))
ve("cogrupo", lambda: m.groupBy("cuenta").cogroup(c.where("cuenta <> 'ES00'").groupBy("cuenta")).applyInPandas(lambda a, b: pd.DataFrame({"n": [len(a)], "k": [len(b)]}), "n int, k int"))
ve("cogrupo clave", lambda: m.groupBy("cuenta").cogroup(c.where("cuenta <> 'ES00'").groupBy("cuenta")).applyInPandas(lambda k, a, b: a.merge(b, on="cuenta", how="left").head(1)[["id", "cuenta", "nombre"]], "id bigint, cuenta string, nombre string"))
W = __import__("pyspark.sql.window", fromlist=["Window"]).Window
@F.pandas_udf("double")
def media(s: pd.Series) -> float: return s.mean()
ve("agg con pivot", lambda: m.groupBy().agg(media("importe")))
prueba("tipo raro", lambda: m.groupBy("cuenta").applyInPandas(suyo, ["a"]))
''',
"b25_map": r'''
def filtra(it):
    for p in it: yield p[p.id > 15]
ve("filtra", lambda: m.mapInPandas(filtra, m.schema))
def cuenta(it):
    n = t = 0
    for p in it: n += len(p); t += 1
    yield pd.DataFrame({"n": [n], "t": [t]})
ve("cuenta", lambda: spark.range(25, numPartitions=1).mapInPandas(cuenta, "n bigint, t bigint")); ve("cuenta 3", lambda: spark.range(25, numPartitions=3).mapInPandas(cuenta, "n bigint, t bigint"))
spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", 10); ve("lotes de 10", lambda: spark.range(25, numPartitions=1).mapInPandas(cuenta, "n bigint, t bigint")); spark.conf.unset("spark.sql.execution.arrow.maxRecordsPerBatch")
ve("sobra delante", lambda: m.mapInPandas(lambda it: (x[["cuenta", "id"]] for x in it), "id bigint")); ve("sobra en medio", lambda: m.mapInPandas(lambda it: it, "id bigint, importe double")); ve("sobran detras", lambda: m.mapInPandas(lambda it: it, "cuenta string, id bigint").limit(2)); ve("lista", lambda: m.mapInPandas(lambda it: [pd.DataFrame({"a": [1]})], "a int"))
ve("falta", lambda: m.mapInPandas(lambda it: (p[["id"]] for p in it), "id bigint, cuenta string")); ve("sobra", lambda: m.mapInPandas(filtra, "id bigint")); ve("vacia", lambda: spark.range(0).mapInPandas(cuenta, "n bigint, t bigint"))
ve("vacia particion", lambda: spark.range(1, numPartitions=3).mapInPandas(cuenta, "n bigint, t bigint")); prueba("sin esquema", lambda: m.mapInPandas(filtra))
''',
"b25_topandas": r'''
print(m.orderBy("id").limit(4).toPandas()); p = m.orderBy("id").toPandas(); print(type(p).__name__, p.shape, [str(x) for x in p.dtypes])
print(p.groupby("cuenta")["importe"].sum()); print(p.describe())
t = spark.createDataFrame([(1, 2, 1.5, "a", date(2026,1,5), datetime(2026,1,5,10), Decimal("2.5"), True, [1,2]), (None,) * 9], "i int, l bigint, d double, s string, f date, ts timestamp, de decimal(10,2), b boolean, li array<int>").coalesce(1)
print(m.where("id = 1").select(F.struct("id", "cuenta").alias("s")).toPandas()["s"][0]); q = t.toPandas(); print(q.T); print([str(x) for x in q.dtypes]); print([type(x).__name__ for x in q.iloc[0]]); print([repr(x) for x in q.iloc[1]]); q = t.where("i = 1").toPandas(); print([str(x) for x in q.dtypes])
print(m.where("id > 100").toPandas()); print([str(x) for x in m.where("id > 100").toPandas().dtypes])
x = pd.DataFrame({"id": [1, 2, 3], "nombre": ["Ana", None, "Eva"], "saldo": [1.5, float("nan"), 3.0], "dia": pd.to_datetime(["2026-01-05", "2026-01-06", None]), "b": [True, False, True]})
ve("crear", lambda: spark.createDataFrame(x)); ve("crear con ddl", lambda: spark.createDataFrame(x[["id", "nombre"]], "a int, b string")); ve("nombres", lambda: spark.createDataFrame(x[["id", "nombre"]], ["a", "b"])); ve("con hueco", lambda: spark.createDataFrame(pd.DataFrame({"n": [1, None]})))
ve("ddl distinto", lambda: spark.createDataFrame(x[["id"]], "id string")); ve("ddl mal", lambda: spark.createDataFrame(x[["nombre"]], "id int")); ve("vacia", lambda: spark.createDataFrame(pd.DataFrame({"a": pd.Series([], dtype="int64")}))); ve("mezcla", lambda: spark.createDataFrame(pd.DataFrame({"a": [1, "x"]})))
ve("esquema int", lambda: spark.createDataFrame(pd.DataFrame({"a": [1.0, 2.0]}), "a int")); ve("indice", lambda: spark.createDataFrame(p.groupby("cuenta")["importe"].sum().reset_index()))
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false"); print(m.orderBy("id").limit(2).toPandas()); ve("crear sin arrow", lambda: spark.createDataFrame(x)); spark.conf.unset("spark.sql.execution.arrow.pyspark.enabled")
prueba("particiones", lambda: spark.createDataFrame(x).rdd.getNumPartitions())
''',
"b25_udtf": r'''
@F.udtf(returnType="palabra: string, largo: int")
class Palabras:
    def eval(self, t):
        for p in (t or "").split(): yield p, len(p)
prueba("clase", lambda: (type(Palabras).__name__, Palabras.evalType, Palabras.deterministic, str(Palabras.returnType)))
ve("suelta", lambda: Palabras(F.lit("pago en tienda"))); spark.udtf.register("palabras", Palabras)
ve("sql", lambda: spark.sql("SELECT * FROM palabras('uno dos')")); m.createOrReplaceTempView("movu"); c.createOrReplaceTempView("cu")
ve("lateral", lambda: spark.sql("SELECT id, p.* FROM movu, LATERAL palabras(concepto) p WHERE id < 3")); ve("lateral izq", lambda: spark.sql("SELECT id, palabra FROM movu LEFT JOIN LATERAL palabras(concepto) ON true WHERE id < 2")); ve("lateral alias", lambda: spark.sql("SELECT id, w FROM movu, LATERAL palabras(concepto) AS p(w, n) WHERE id < 3")); ve("view", lambda: spark.sql("SELECT id, w, n FROM movu LATERAL VIEW palabras(concepto) p AS w, n WHERE id < 2"))
ve("lateralJoin", lambda: m.where("id < 3").lateralJoin(Palabras(F.col("concepto").outer())).select("id", "palabra"))
@F.udtf(returnType="n: int, total: double")
class Suma:
    def __init__(self): self.n, self.t = 0, 0.0
    def eval(self, fila): self.n += 1; self.t += fila["importe"]
    def terminate(self): yield self.n, self.t
spark.udtf.register("suma_t", Suma)
ve("tabla", lambda: spark.sql("SELECT * FROM suma_t(TABLE(movu) PARTITION BY cuenta)")); ve("tabla una", lambda: spark.sql("SELECT * FROM suma_t(TABLE(movu) WITH SINGLE PARTITION)")); ve("tabla consulta", lambda: spark.sql("SELECT * FROM suma_t(TABLE(SELECT * FROM movu WHERE id < 5) WITH SINGLE PARTITION)")); ve("asTable", lambda: Suma(m.asTable().partitionBy("cuenta"))); ve("asTable orden", lambda: Suma(m.asTable().partitionBy("cuenta").orderBy("id"))); ve("asTable una", lambda: Suma(m.asTable().withSinglePartition())); ve("asTable nada", lambda: Suma(m.asTable()).agg(F.sum("n"), F.sum("total")))
@F.udtf(returnType="cuenta: string, desde: bigint, saldo: double")
class Racha:
    def __init__(self): self.s, self.u = 0.0, None
    def eval(self, f):
        self.s += f["importe"]; self.u = f["cuenta"]
        if self.s > 200: yield f.cuenta, f["id"], self.s; self.s = 0.0
    def terminate(self):
        if self.s: yield self.u, None, self.s
spark.udtf.register("racha", Racha); ve("racha", lambda: spark.sql("SELECT * FROM racha(TABLE(movu) PARTITION BY cuenta ORDER BY id)")); ve("racha desc", lambda: spark.sql("SELECT * FROM racha(TABLE(movu) PARTITION BY cuenta ORDER BY id DESC)"))
def H(t, f, **k): return F.udtf(type("Z", (), {"eval": f, **k}), returnType=t)
ve("return tupla", lambda: H("a: int", lambda self, x: [(1,)])(F.lit(1))); ve("return suelto", lambda: H("a: int", lambda self, x: 1)(F.lit(1)))
def y(self, x): yield 1
ve("cede suelto", lambda: H("a: int", y)(F.lit(1)))
def y(self, x): yield 1, 2
ve("cede de mas", lambda: H("a: int", y)(F.lit(1)))
def y(self, x): yield ("a",)
ve("cede otro tipo", lambda: H("a: int", y)(F.lit(1))); ve("cede otro tipo sin arrow", lambda: F.udtf(type("Z", (), {"eval": y}), returnType="a: int", useArrow=False)(F.lit(1)))
def y(self, x): raise ValueError("vaya")
ve("lanza", lambda: H("a: int", y)(F.lit(1)))
def y(self, x): yield {"a": 1}
ve("cede dic", lambda: H("a: int", y)(F.lit(1)))
def y(self, x): yield Row(b=2, a=1)
ve("cede fila", lambda: H("a: int, b: int", y)(F.lit(1)))
ve("argumentos", lambda: Palabras(F.lit("a"), F.lit("b"))); prueba("sin eval", lambda: F.udtf(type("Z", (), {}), returnType="a: int")); prueba("sin tipo", lambda: F.udtf(type("Z", (), {"eval": y}))); prueba("funcion", lambda: F.udtf(lambda x: x, returnType="a: int")); prueba("tipo no tabla", lambda: F.udtf(type("Z", (), {"eval": y}), returnType="int")(F.lit(1)))
prueba("registrar mal", lambda: spark.udtf.register("z", lambda x: x)); ve("no esta", lambda: spark.sql("SELECT * FROM nadat(1)")); ve("columna sin outer", lambda: Palabras("concepto"))
''',
}.items()}
CASOS_UDF["b25_mas"] = _U + r'''
@F.udtf(returnType="p: string, n: int")
class Cuenta:
    def __init__(self): self.n = 0
    def eval(self, t): self.n += 1; yield t, self.n
    def terminate(self): yield "fin", self.n
spark.udtf.register("cuenta", Cuenta); m.createOrReplaceTempView("movu")
ve("lateral con fin", lambda: spark.sql("SELECT id, p, n FROM movu, LATERAL cuenta(cuenta) WHERE id < 3"))
def H(t, f): return F.udtf(type("Z", (), {"eval": f}), returnType=t)
for t, v in (("a int", "7"), ("a int", 1.5), ("a double", 1), ("a string", 1), ("a double", "x"), ("a date", date(2026, 1, 5)), ("a string", date(2026, 1, 5)), ("a array<int>", [1])):
    def y(self, x): yield (v,)
    ve(f"udtf {t} <- {v!r}", lambda: H(t, y)(F.lit(1)))
def y(self, x): return None
ve("udtf nada", lambda: H("a int", y)(F.lit(1)))
def y(self, x): yield None
ve("udtf cede None", lambda: H("a int, b int", y)(F.lit(1)))
def y(self, a, b=5): yield a + b,
spark.udtf.register("resta", H("a int", y)); ve("udtf con nombre", lambda: spark.sql("SELECT * FROM resta(b => 1, a => 2)")); ve("udtf defecto", lambda: spark.sql("SELECT * FROM resta(2) AS t(z)")); ve("udtf faltan", lambda: spark.sql("SELECT * FROM resta()"))
spark.udf.register("upper", lambda x: "mia"); ve("pisar upper", lambda: spark.sql("SELECT upper('a') x")); ve("F.upper", lambda: m.select(F.upper("cuenta")).distinct())
spark.udf.register("miudf", lambda x: "uno"); spark.udf.register("miudf", lambda x: "dos"); ve("otra vez", lambda: spark.sql("SELECT miudf(1) x"))
u = F.udf(lambda x: x + 1, "bigint")
ve("distinct", lambda: m.select((u("id") % 3).alias("x")).distinct()); ve("cacheada", lambda: m.withColumn("x", u("id")).cache().where("x > 19").select("x")); ve("union", lambda: m.select(u("id").alias("x")).union(m.select("id")).where("x > 18")); ve("dropDuplicates", lambda: m.withColumn("x", u("id") % 2).dropDuplicates(["x"]).select("x"))
ve("ventana sobre udf", lambda: m.withColumn("x", F.sum(u("id")).over(__import__("pyspark.sql.window", fromlist=["Window"]).Window.partitionBy("cuenta"))).select("cuenta", "x").distinct())
ve("explode de udf", lambda: m.where("id = 1").select(F.explode(F.udf(lambda x: x.split(), "array<string>")("concepto")).alias("p"))); ve("isNull de udf", lambda: m.where(u("id").isNull()).select("id")); ve("sum", lambda: m.agg(F.sum(u("id")), F.max(u("id"))))
f = 2; g = F.udf(lambda x: x * f, "bigint"); a = m.select(g("id").alias("x")).agg(F.sum("x")); f = 3; print(a.collect()[0][0], m.select(g("id").alias("x")).agg(F.sum("x")).collect()[0][0])
class Tasa:
    def __call__(self, x): return x * 2
ve("objeto", lambda: m.select(F.udf(Tasa(), "bigint")("id")).limit(1))
@F.udf("a: int, b: string")
def dos(x): return x, "t"
ve("campos", lambda: m.select(dos("id").alias("s")).select("s.a", "s.b").limit(1)); ve("campos dentro", lambda: m.withColumn("s", dos("id")).select("id", "s.*").limit(1))
ve("iter corto", lambda: m.select(F.pandas_udf(lambda it: (s.head(1) for s in it), "bigint", F.PandasUDFType.SCALAR_ITER)("id")))
ve("toPandas tipos", lambda: spark.createDataFrame(m.where("id < 3").toPandas()))
ve("map distinto", lambda: spark.range(3, numPartitions=1).mapInPandas(lambda it: (pd.DataFrame({"x": p.id * 2, "y": "a"}) for p in it), "x bigint, y string")); ve("map sin nombres", lambda: spark.range(3, numPartitions=1).mapInPandas(lambda it: (pd.DataFrame([[1, "a"]]) for p in it), "x bigint, y string"))
prueba("map argumentos", lambda: m.mapInPandas(lambda: 1, "a int")); prueba("cogrupo argumentos", lambda: m.groupBy("cuenta").cogroup(c.groupBy("cuenta")).applyInPandas(lambda a: a, "a int")); prueba("map esquema", lambda: m.mapInPandas(lambda it: it, "int"))
ve("apply con clave de expresion", lambda: m.groupBy((F.col("id") % 2).alias("p")).applyInPandas(lambda k, g: pd.DataFrame({"p": [k[0]], "n": [len(g)], "c": [",".join(g.columns)]}), "p bigint, n int, c string"))
'''
CASOS_UDF["b25_planes_mas"] = _U + r'''
def d2(x): return x * 2
W = __import__("pyspark.sql.window", fromlist=["Window"]).Window
u = F.udf(d2, "double"); p = F.udf(d2, "double", useArrow=False); n = F.udf(d2, "bigint"); si = F.udf(lambda x: x > 5, "boolean"); az = F.udf(d2, "double").asNondeterministic(); kw = F.udf(lambda x, tasa: x * tasa, "double")
@F.pandas_udf("double")
def media(s: pd.Series) -> float: return s.mean()
def trozos(it): yield from it
for f in (u, p): plan(lambda: m.select(f("importe").alias("d")).limit(3)); plan(lambda: m.withColumn("d", f("importe")).orderBy("id").limit(3)); plan(lambda: m.orderBy(f("importe")).limit(3))
plan(lambda: m.select(u("importe"), u("importe").alias("b"))); plan(lambda: m.select(u(u("importe") + 1) + u("id"))); plan(lambda: m.select(n("id"), (n("id") + 1).alias("z"))); plan(lambda: m.where(si("importe"))); plan(lambda: m.where(~si("importe")).select("id")); plan(lambda: m.select(az("importe").alias("x")).where("x > 3")); plan(lambda: m.select(kw("importe", tasa=F.lit(0.21)).alias("x"))); plan(lambda: m.select(u(p("importe"))))
plan(lambda: m.withColumn("t", F.sum(u("importe")).over(W.partitionBy("cuenta")))); plan(lambda: m.select(u("importe").alias("x")).union(m.select("importe"))); plan(lambda: m.select(u("importe").alias("x")).distinct()); plan(lambda: m.withColumn("x", u("importe")).groupBy("cuenta").agg(F.max("x"), F.min("x")))
plan(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("s")).where(u("s") > 5)); plan(lambda: m.withColumn("x", u("importe")).where("x > 5 and id > 3").groupBy("cuenta").count()); plan(lambda: m.repartition(2).select(u("importe"))); plan(lambda: spark.range(5).select(n("id"))); plan(lambda: m.withColumn("x", u("importe")).join(c, "cuenta").select("x", "nombre"))
spark.udf.register("d2", u); spark.udf.register("med", media); m.createOrReplaceTempView("movu"); plan(lambda: spark.sql("SELECT d2(id) k, sum(importe) s FROM movu GROUP BY d2(id)")); plan(lambda: spark.sql("SELECT cuenta, d2(sum(importe)) s FROM movu GROUP BY cuenta HAVING d2(sum(importe)) > 5")); plan(lambda: spark.sql("SELECT cuenta, med(importe) s FROM movu GROUP BY cuenta"), "extended")
for modo in ("extended", "formatted", "cost"): plan(lambda: m.groupBy("cuenta").agg(media("importe").alias("a")), modo)
plan(lambda: m.agg(media("importe"))); plan(lambda: m.select(u("importe").alias("d"), "id"), "extended"); plan(lambda: m.select(u("importe")), "extended"); plan(lambda: m.where(u("importe") > 5), "extended"); plan(lambda: m.mapInPandas(trozos, m.schema).groupBy("cuenta").count(), "cost")
plan(lambda: m.withColumn("x", media("importe").over(W.partitionBy("cuenta").orderBy("id").rowsBetween(-1, 0))), "extended"); plan(lambda: m.withColumn("x", media("importe").over(W.partitionBy("cuenta"))), "formatted")
plan(lambda: m.groupBy("cuenta").applyInPandas(lambda g: g, m.schema).where("importe > 5").select("id")); plan(lambda: m.groupBy((F.col("id") % 2).alias("p")).applyInPandas(lambda g: g, m.schema))
k = m.withColumn("x", u("importe")).cache(); plan(lambda: m.withColumn("x", u("importe")).select("x")); plan(lambda: k.where("x > 5")); k.unpersist()
'''
CASOS_UDF["b25_planes_otros"] = _U + r'''
W = __import__("pyspark.sql.window", fromlist=["Window"]).Window
w = W.partitionBy("cuenta"); u = F.udf(lambda x: x * 2, "double"); si = F.udf(lambda x: x > 5, "boolean")
plan(lambda: m.withColumn("t", F.sum(F.col("importe") * 2).over(w))); plan(lambda: m.withColumn("t", F.sum(F.col("importe") * 2).over(w)), "extended"); plan(lambda: m.select("id", F.max(F.upper("concepto")).over(w).alias("a"), F.sum(F.col("importe") + 1).over(w).alias("b"))); plan(lambda: m.select("id", (F.sum(F.col("importe") * 2).over(w) + F.sum(F.col("importe") * 2).over(w)).alias("b"))); plan(lambda: m.select("id", F.lag(F.col("importe") * 2).over(w.orderBy("id")).alias("b")))
k = m.withColumn("x", F.col("importe") * 2).cache(); plan(lambda: m.withColumn("x", F.col("importe") * 2).select("x")); plan(lambda: k.where("x > 5")); plan(lambda: k.where("x > 5"), "extended"); k.unpersist()
plan(lambda: m.select("id", F.sum("importe").over(W.partitionBy(F.upper("cuenta"))).alias("b"))); plan(lambda: m.select("id", F.rank().over(w.orderBy(F.col("importe") * 2)).alias("b"))); plan(lambda: m.where(si("importe")), "formatted"); plan(lambda: m.select(u("importe")).limit(3), "extended"); plan(lambda: m.withColumn("t", F.sum(u("importe")).over(w)), "extended")
'''
CASOS_UDF["b25_udtf_args"] = _U + r'''
def y(self, *a): yield str([x if not isinstance(x, Row) else tuple(x) for x in a]),
spark.udtf.register("dice", F.udtf(type("Z", (), {"eval": y}), returnType="x string")); m.where("id < 5").createOrReplaceTempView("movu")
for t in ("TABLE(movu) PARTITION BY cuenta ORDER BY id, 100.0D", "TABLE(movu) PARTITION BY cuenta ORDER BY (id, importe), 1", "TABLE(movu) PARTITION BY (cuenta, id) ORDER BY id DESC, 1", "1, TABLE(movu) PARTITION BY cuenta ORDER BY id", "TABLE(movu) PARTITION BY cuenta, id", "TABLE(movu) WITH SINGLE PARTITION, 2", "TABLE(movu) PARTITION BY cuenta, 2"):
    ve(t, lambda: spark.sql(f"SELECT x FROM dice({t})"))
'''
