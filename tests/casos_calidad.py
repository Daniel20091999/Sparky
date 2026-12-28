"""Casos del bloque 29: raise_error y assert_true (cuándo saltan y qué dejan al fallar), huellas y sumas que se salen."""
_C = r'''import glob, os
from decimal import Decimal
from pyspark.sql import Window
def ve(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, x.getCondition() if hasattr(x, "getCondition") else "", str(x).split(" SQLSTATE")[0].splitlines()[0][:200])
t = spark.createDataFrame([(1, 100.0), (2, -5.0), (3, None)], "id INT, imp DOUBLE")
g = t.withColumn("ctl", F.assert_true(F.col("imp") > 0, "malo"))
mal = t.withColumn("imp", F.when(F.col("imp") < 0, F.raise_error("negativo")).otherwise(F.col("imp")))
'''
CASOS_CALIDAD = {k: _C + v for k, v in {
"b29_raise_error": r'''ve("collect", lambda: mal.collect()); ve("sin malas", lambda: mal.where("id <> 2").orderBy("id").collect()); mal.printSchema(); g.printSchema(); print(mal.dtypes, g.dtypes)
ve("columna", lambda: t.where("id = 2").select(F.raise_error(F.concat(F.lit("id "), F.col("id")))).collect()); ve("texto suelto", lambda: t.select(F.raise_error("id")).collect()); ve("no texto", lambda: t.select(F.raise_error(5)).collect())
ve("assert nulo", lambda: t.where("id = 3").select(F.assert_true(F.col("imp") > 0)).collect()); ve("assert bien", lambda: t.where("id = 1").select(F.assert_true(F.col("imp") > 0).alias("a")).collect()); ve("mensaje columna", lambda: t.where("id < 3").select(F.assert_true(F.col("imp") > 0, F.concat(F.lit("id "), F.col("id")))).collect())
ve("sql", lambda: spark.sql("select id, assert_true(imp > 0, concat('id ', id)) c from values (1, 5.0), (2, -1.0) as t(id, imp)").collect()); ve("sql raise", lambda: spark.sql("select raise_error('no')").collect()); ve("vacia", lambda: mal.limit(0).collect())''',
"b29_que_salta": r'''for n, f in {"count": lambda: g.count(), "drop": lambda: g.drop("ctl").count(), "otra": lambda: sorted(g.select("id").collect()), "agg otra": lambda: g.agg(F.sum("id")).collect(), "union": lambda: g.union(g).count(), "group": lambda: g.groupBy("id").count().count(), "vacio": lambda: g.isEmpty(),
    "join otra": lambda: len(g.join(t.select("id"), "id").select("id").collect()), "agg ctl": lambda: g.agg(F.count("ctl")).collect(), "distinct": lambda: g.distinct().count(), "foreach": lambda: g.foreach(lambda f: None), "rdd": lambda: g.rdd.count(), "filtro ctl": lambda: g.where("ctl is null").select("id").collect(),
    "filtro": lambda: g.where("imp > 0").collect(), "filtro mal": lambda: g.where("id > 1").collect(), "show": lambda: g.show(), "first": lambda: g.first(), "limit": lambda: g.limit(1).collect(), "take": lambda: g.take(2), "vista": lambda: (g.createOrReplaceTempView("vv"), spark.sql("select count(*) from vv").collect())[1]}.items(): ve(n, f)
c = g.cache(); ve("cache", lambda: c.count()); c.unpersist()''',
"b29_escribir_y_fallar": r'''b = spark.createDataFrame([(7, 70.0)], "id INT, imp DOUBLE"); n = lambda r: len(glob.glob(r + "/*.parquet")) > 0
b.write.mode("overwrite").parquet("c1"); b.write.mode("overwrite").parquet("c2"); b.write.mode("overwrite").saveAsTable("t29")
ve("overwrite", lambda: mal.write.mode("overwrite").parquet("c1")); print(n("c1")); ve("append", lambda: mal.write.mode("append").parquet("c2")); print(spark.read.parquet("c2").collect())
ve("tabla", lambda: mal.write.mode("overwrite").saveAsTable("t29")); print(spark.catalog.tableExists("t29")); 
g.where("id = 1").write.mode("overwrite").parquet("c3"); print(spark.read.parquet("c3").dtypes, spark.read.parquet("c3").collect()); ve("csv", lambda: g.where("id = 1").write.mode("overwrite").csv("c4"))''',
"b29_primeras": r'''for n in (1, 2, 3, 4, 5, 8, 9, 30):
    d = spark.range(1, n + 1, 1, 4).select("id", F.when(F.col("id") < n, 1.0).otherwise(-1.0).alias("imp")).withColumn("ctl", F.assert_true(F.col("imp") > 0, "malo"))
    ve(f"first {n}", lambda: d.first().id); ve(f"take {n}", lambda: len(d.take(2))); ve(f"limit {n}", lambda: len(d.limit(1).collect())); ve(f"take 7 {n}", lambda: len(d.take(7)))''',
"b29_huellas": r'''ve("se sale", lambda: spark.range(100).agg(F.sum(F.xxhash64("id"))).collect()); ve("decimal", lambda: spark.range(100).agg(F.sum(F.xxhash64("id").cast("decimal(38,0)"))).collect()); ve("suma larga", lambda: spark.createDataFrame([(2**63 - 1,), (1,)], "n BIGINT").agg(F.sum("n")).collect()); ve("try", lambda: spark.createDataFrame([(2**63 - 1,), (1,)], "n BIGINT").agg(F.try_sum("n")).collect())
d = spark.createDataFrame([("A", None), (None, "A")], "x STRING, y STRING"); print(len({f[0] for f in d.select(F.xxhash64("x", "y")).collect()}), len({f[0] for f in d.select(F.xxhash64("x", F.col("x").isNull(), "y", F.col("y").isNull())).collect()})); print(spark.sql("select xxhash64(1) = xxhash64(1L) i, xxhash64('1') = xxhash64(1) s").collect())
n = spark.createDataFrame([(1, 5), (1, 3), (2, 5), (2, 5), (3, None)], "k INT, v INT"); n.groupBy("k").agg(F.bit_xor("v").alias("x"), F.bit_or("v").alias("o"), F.bit_and("v").alias("a")).orderBy("k").show(); n.agg(F.bit_xor("v").alias("x")).printSchema(); spark.sql("select bit_xor(x) a, bit_or(cast(x as tinyint)) b, bit_and(x) c from values (6), (3) as t(x)").show()''',
"b29_reglas": r'''print(t.where("imp > 0").count(), t.where("NOT (imp > 0)").count(), t.where(~F.coalesce(F.col("imp") > 0, F.lit(False))).count()); t.select("id", F.array_compact(F.array(F.when(F.col("imp") < 0, "neg"), F.when(F.col("imp").isNull(), "nulo"))).alias("m")).withColumn("n", F.size("m")).show()
t.select(F.to_json(F.struct("*")).alias("a"), F.to_json(F.struct("*"), {"ignoreNullFields": "false"}).alias("b")).show(truncate=False)
w = Window.orderBy("id").rowsBetween(-2, -1); ve("mediana", lambda: t.withColumn("m", F.median("imp").over(w)).collect()); t.withColumn("m", F.percentile_approx("id", 0.5).over(w)).orderBy("id").show(); spark.sql("select timestampdiff(HOUR, timestamp'2026-01-13 05:50', timestamp'2026-01-15 07:00') h").show()''',
}.items()}
