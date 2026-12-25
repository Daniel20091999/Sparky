"""Casos del bloque 21: el texto de explain() en todos sus modos. Cada uno debe imprimir lo mismo en el simulador y en PySpark real."""
_P = r'''
import contextlib, io, os, re
from pyspark.sql import Window
def con_tablas():
    if not os.path.exists("planes/movs"):
        a = spark.createDataFrame([("ES01", 120.5, "MX", "2026-01-01", 1), ("ES02", 3.0, "ES", "2026-01-02", 2), ("ES01", 30.0, "ES", "2026-01-02", 3)] * 3, "cuenta STRING, importe DOUBLE, pais STRING, dia STRING, n INT")
        a.write.parquet("planes/movs"); a.write.partitionBy("dia").parquet("planes/pord"); a.write.option("header", True).csv("planes/mcsv"); a.write.json("planes/mjson")
        spark.createDataFrame([("ES01", "Ana", 30), ("ES02", "Luis", 40)], "cuenta STRING, nombre STRING, edad INT").write.parquet("planes/cli")
        spark.createDataFrame([("ES", "Madrid"), ("MX", "Puebla")], "pais STRING, ciudad STRING").write.parquet("planes/ofi")
        spark.createDataFrame([("a", 1.0, 1, True), (None, 2.0, None, None)], "c STRING, i DOUBLE, n INT, b BOOLEAN").write.parquet("planes/raros")
con_tablas()
movs = spark.createDataFrame([("ES01", 120.5, "MX", "2026-01-01", 1)], "cuenta STRING, importe DOUBLE, pais STRING, dia STRING, n INT").unpersist()
cli = spark.createDataFrame([("ES01", "Ana", 30)], "cuenta STRING, nombre STRING, edad INT").unpersist()
m, c, d_, o, z = (spark.read.parquet("planes/" + x) for x in ("movs", "cli", "pord", "ofi", "raros")); k = spark.read.csv("planes/mcsv", header=True, schema=movs.schema); js = spark.read.schema(movs.schema).json("planes/mjson")
m.createOrReplaceTempView("movs"); c.createOrReplaceTempView("cli")
def limpio(t):
    ids, t = {}, re.sub(r"(applySchemaToPythonRDD at )[^,\s]+", r"\1X", re.sub(r"(CTERelation(?:Def|Ref)) \d+", r"\1 N", t)).replace("\r\n", "\n")          # en Windows, la consulta a una base de datos acaba así
    t = re.sub(r"(Location: \w+ ?(?:\(\d+ paths\))?)\[[^\]]*\]", r"\1", t); t = re.sub(r"sizeInBytes=(?!8\.0 EiB)[^,)]*(\)|, rowCount=\d+)", r"\1", t); t = re.sub(r"plan_id=\d+|RDD\[\d+\]", "", t)
    return re.sub(r"#(\d+)", lambda x: "@" + str(ids.setdefault(x[1], len(ids))), t)
@contextlib.contextmanager
def con(**k):
    k = {"spark.sql." + a.replace("_", "."): v for a, v in {"shuffle_partitions": 4, "maxMetadataStringLength": 5000, **k}.items()}; antes = {a: spark.conf.get(a, None) for a in k}
    for a, v in k.items(): spark.conf.set(a, v)
    try: yield
    finally: [spark.conf.set(a, v) if v is not None else spark.conf.unset(a) for a, v in antes.items()]
def hace(f, **k):
    b = io.StringIO()
    with con(**k), contextlib.redirect_stdout(b):
        try: f()
        except Exception as e: print(type(e).__name__, str(e).split(" SQLSTATE")[0])
    print(limpio(b.getvalue())); spark.catalog.clearCache()
def ve(f, modo=True, **k): hace(lambda: f().explain(modo), **k)
'''
CASOS_PLANES = {
"b21_proyecta": _P + r'''
ve(lambda: m.select("cuenta","importe"))
ve(lambda: m.select("*"))
ve(lambda: m.select(F.col("importe")*2))
ve(lambda: m.select((F.col("importe")*2).alias("x"),F.upper("pais").alias("p")))
ve(lambda: m.withColumn("a",F.col("n")+1).withColumn("b",F.col("a")*2))
ve(lambda: m.withColumn("a",F.col("n")+1).withColumn("b",F.col("a")*2).select("b"))
ve(lambda: m.withColumn("a",F.col("n")+1).withColumn("b",F.col("a")*2).select("a","b","cuenta"))
ve(lambda: m.select("cuenta","pais","n").select("pais","n").select("n"))
ve(lambda: m.withColumnRenamed("pais","p").select("p"))
ve(lambda: m.drop("dia"))
ve(lambda: m.select(F.lit(1).alias("uno"),"n"))
ve(lambda: m.select((F.lit(2)*3+1).alias("k"),"n"))
ve(lambda: m.select(F.round("importe",2).alias("r"),F.abs("n").alias("a"),F.length("pais")))
ve(lambda: m.select(F.concat("cuenta",F.lit("-"),"pais").alias("k")))
ve(lambda: m.select(F.coalesce("pais",F.lit("??")).alias("p")))
ve(lambda: m.select(F.when(F.col("n")>1,"a").when(F.col("n")<0,"b").otherwise("c").alias("t")))
ve(lambda: m.select(F.col("n").cast("string"),F.col("n").cast("bigint").alias("l")))
ve(lambda: m.select(F.substring("cuenta",1,2).alias("s"),F.trim("pais").alias("t"),F.lower("pais").alias("l")))
ve(lambda: m.select(F.to_date("dia").alias("d"),F.year(F.to_date("dia")).alias("y")))
ve(lambda: m.select(m.cuenta,m["importe"]+m.n))
ve(lambda: m.selectExpr("importe * 2 as d","upper(pais)"))
ve(lambda: m.select(F.expr("n + 1"),F.col("n")-1,F.col("n")/2,F.col("n")%2))
ve(lambda: m.withColumn("importe",F.col("importe")*2))
ve(lambda: m.withColumns({"a":F.col("n")+1,"b":F.lit("x")}))
ve(lambda: m.select("n","n"))
''',
"b21_filtra": _P + r'''
ve(lambda: m.filter(F.col("importe")>10))
ve(lambda: m.filter("importe > 10"))
ve(lambda: m.filter(m.importe>10))
ve(lambda: m.filter("importe > 10").filter("pais = 'ES'"))
ve(lambda: m.filter((F.col("importe")>10)&(F.col("pais")=="ES")))
ve(lambda: m.filter((F.col("importe")>10)|(F.col("pais")=="ES")))
ve(lambda: m.filter(F.col("pais")!="ES"))
ve(lambda: m.filter(~(F.col("pais")=="ES")))
ve(lambda: m.filter(F.col("pais").isin("ES","FR")))
ve(lambda: m.filter(F.col("pais").isin("ES")))
ve(lambda: m.filter(F.col("pais").like("E%")))
ve(lambda: m.filter(F.col("pais").startswith("E")))
ve(lambda: m.filter(F.upper("pais")=="ES"))
ve(lambda: m.filter(F.col("pais").isNull()))
ve(lambda: m.filter(F.col("pais").isNotNull()))
ve(lambda: m.filter("n between 1 and 3"))
ve(lambda: m.filter("1 = 1"))
ve(lambda: m.filter("n > 1 and n > 1"))
ve(lambda: m.filter("n > 5 + 5"))
ve(lambda: m.filter("n + 1 > 5"))
ve(lambda: m.filter("n = 1 or n = 2"))
ve(lambda: m.withColumn("d",F.col("importe")*2).filter("d > 10"))
ve(lambda: m.withColumn("d",F.col("importe")*2).filter("n > 1"))
ve(lambda: m.select("cuenta","n").filter("n > 1").select("cuenta"))
ve(lambda: m.filter("n > 1").select("cuenta").filter("cuenta = 'ES01'"))
ve(lambda: m.filter("not (n > 1)"))
ve(lambda: m.filter("1 = 2"))
ve(lambda: m.filter("true and n > 1"))
ve(lambda: m.filter("pais = 'ES' and pais = 'ES' and n = 1"))
ve(lambda: m.filter(F.col("n").cast("string")=="1"))
ve(lambda: m.filter("n = '1'"))
ve(lambda: m.filter("n > 1.5"))
ve(lambda: m.filter(F.length("cuenta")>3))
ve(lambda: m.filter(F.col("n").isin(1,2,3)))
ve(lambda: m.filter("not (pais = 'ES' or n = 1)"))
ve(lambda: m.filter(F.col("pais").contains("S")))
ve(lambda: m.filter(F.col("pais").like("%S")))
ve(lambda: m.filter(F.col("pais").like("E_")))
ve(lambda: m.filter("not pais in ('ES','MX')"))
ve(lambda: m.filter("n > importe"))
ve(lambda: m.filter(F.coalesce("n",F.lit(0))>1))
ve(lambda: m.dropna(subset=["pais"]))
ve(lambda: m.filter("pais = null"))
ve(lambda: m.filter("n >= 1").where("n <= 5").where("n != 3").select("n"))
ve(lambda: m.filter("n = 1 and (pais = 'ES' or pais = 'MX')"))
ve(lambda: m.filter("importe = 1"))
ve(lambda: m.filter(F.trim("pais")=="ES").select("n"))
''',
"b21_lee": _P + r'''
ve(lambda: d_.filter("dia = '2026-01-01'"))
ve(lambda: d_.filter("dia >= '2026-01-01' and n > 1").select("cuenta"))
ve(lambda: d_.select("dia"))
ve(lambda: d_.filter(F.year("dia")==2026).select("n"))
ve(lambda: d_.groupBy("dia").count())
ve(lambda: k.filter("n > 1").select("cuenta"))
ve(lambda: js.filter("n > 1").select("cuenta"))
ve(lambda: movs.filter("n > 1").select("cuenta"))
ve(lambda: movs.select("n"))
ve(lambda: spark.range(100))
ve(lambda: spark.range(5,100,5).filter("id > 7"))
ve(lambda: d_.filter("dia in ('2026-01-01','2026-01-02')").select("n"))
ve(lambda: m.select("cuenta"))
ve(lambda: d_.filter(F.col("dia")==F.lit("2026-01-01").cast("date")))
ve(lambda: k)
ve(lambda: movs)
ve(lambda: spark.range(10).select("id"))
ve(lambda: k.groupBy("pais").count())
''',
"b21_agrupa": _P + r'''
ve(lambda: m.groupBy("cuenta").count())
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")))
ve(lambda: m.groupBy("cuenta").sum("importe"))
ve(lambda: m.groupBy("cuenta","pais").agg(F.avg("importe").alias("a"),F.max("n").alias("b"),F.min("importe").alias("c")))
ve(lambda: m.agg(F.sum("importe")))
ve(lambda: m.groupBy("cuenta").agg(F.max("pais").alias("p")))
ve(lambda: m.groupBy("cuenta").agg(F.countDistinct("pais").alias("p")))
ve(lambda: m.groupBy("cuenta").agg(F.countDistinct("pais").alias("p"),F.sum("n").alias("s")))
ve(lambda: m.groupBy("cuenta").agg(F.collect_list("pais").alias("p")))
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).filter("t > 5"))
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).filter("cuenta = 'ES01'"))
ve(lambda: m.filter("pais = 'ES'").groupBy("cuenta").agg(F.sum("importe").alias("t")).orderBy(F.desc("t")))
ve(lambda: m.groupBy(F.upper("pais").alias("p")).count())
ve(lambda: m.groupBy("n").agg((F.sum("importe")/F.count("*")).alias("m")))
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).select("t"))
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t"),F.count("*").alias("k")).select("cuenta"))
ve(lambda: m.groupBy("cuenta").agg(F.sum("n").alias("t")).groupBy("cuenta").count())
ve(lambda: m.groupBy("cuenta","pais").count().groupBy("cuenta").count())
ve(lambda: m.withColumn("x",F.col("importe")*2).groupBy("cuenta").agg(F.sum("x").alias("t")))
ve(lambda: m.groupBy("cuenta").agg(F.count("pais").alias("c"),F.sum("importe").alias("t"),F.sum("importe").alias("u")))
ve(lambda: m.groupBy("importe").count())
ve(lambda: m.groupBy("cuenta").agg(F.round(F.sum("importe"),2).alias("t")))
ve(lambda: m.groupBy("cuenta").agg(F.sum(F.when(F.col("pais")=="ES",F.col("importe")).otherwise(0)).alias("es")))
ve(lambda: m.distinct())
ve(lambda: m.select("pais").distinct())
ve(lambda: m.dropDuplicates(["cuenta"]))
ve(lambda: m.select("pais").distinct().count and m.select("pais").distinct().groupBy().count())
ve(lambda: m.groupBy("cuenta").agg(F.stddev("importe").alias("s")))
ve(lambda: m.groupBy("cuenta").agg(F.first("importe").alias("s")))
ve(lambda: m.orderBy("n").groupBy("cuenta").count())
ve(lambda: m.select("cuenta","n").groupBy("cuenta").agg(F.sum("n")))
ve(lambda: m.groupBy("cuenta").agg(F.sum("n").alias("t")).orderBy("cuenta"))
ve(lambda: m.groupBy().count())
''',
"b21_ordena": _P + r'''
ve(lambda: m.orderBy("n"))
ve(lambda: m.orderBy(F.desc("n"),"cuenta").select("cuenta"))
ve(lambda: m.orderBy("n").limit(3))
ve(lambda: m.select("cuenta","n").orderBy(F.col("n").desc()).limit(5))
ve(lambda: m.limit(3))
ve(lambda: m.filter("n > 1").limit(3))
ve(lambda: m.limit(10).limit(3))
ve(lambda: m.orderBy("n").filter("n > 1"))
ve(lambda: m.limit(3).filter("n > 1"))
ve(lambda: m.orderBy("n").orderBy("cuenta"))
ve(lambda: m.orderBy("n").select("cuenta").limit(3))
ve(lambda: m.limit(3).groupBy("cuenta").count())
ve(lambda: m.sortWithinPartitions("n"))
ve(lambda: m.orderBy(F.col("n")*-1))
''',
"b21_reparte": _P + r'''
ve(lambda: m.repartition(8))
ve(lambda: m.repartition(8,"cuenta"))
ve(lambda: m.repartition("cuenta"))
ve(lambda: m.coalesce(1))
ve(lambda: m.repartition(8,"cuenta").groupBy("cuenta").count())
ve(lambda: m.repartition(8).filter("n > 1"))
ve(lambda: m.repartitionByRange(3,"n"))
ve(lambda: m.repartition(8,"cuenta").select("n"))
''',
"b21_une": _P + r'''
ve(lambda: m.select("cuenta").union(c.select("cuenta")))
ve(lambda: m.select("cuenta").union(c.select("cuenta")).filter("cuenta = 'ES01'"))
ve(lambda: m.union(m).groupBy("cuenta").count())
ve(lambda: m.filter("n = 1").union(m.filter("n = 2")).select("cuenta"))
ve(lambda: m.select("cuenta").union(c.select("cuenta")).union(c.select("nombre")))
ve(lambda: movs.select("cuenta").union(cli.select("cuenta")).distinct())
''',
"b21_ventanas": _P + r'''
ve(lambda: m.withColumn("r",F.row_number().over(Window.partitionBy("cuenta").orderBy("n"))))
ve(lambda: m.withColumn("r",F.row_number().over(Window.partitionBy("cuenta").orderBy(F.desc("importe")))).filter("r = 1"))
ve(lambda: m.withColumn("r",F.sum("importe").over(Window.partitionBy("cuenta"))))
ve(lambda: m.withColumn("r",F.row_number().over(Window.partitionBy("cuenta").orderBy(F.desc("importe")))).filter("cuenta = 'ES01'"))
ve(lambda: m.select("cuenta",F.rank().over(Window.orderBy("n")).alias("r")))
ve(lambda: m.withColumn("r",F.row_number().over(Window.partitionBy("cuenta").orderBy("n"))).filter("r <= 2").select("cuenta","r"))
ve(lambda: m.withColumn("t",F.sum("importe").over(Window.partitionBy("cuenta"))).withColumn("p",F.col("importe")/F.col("t")))
''',
"b21_join": _P + r'''
ve(lambda: m.join(c,"cuenta"))
ve(lambda: m.join(c,m.cuenta==c.cuenta))
ve(lambda: m.join(c,"cuenta","left"))
ve(lambda: m.join(c,"cuenta").select("nombre","importe"))
ve(lambda: m.join(c,"cuenta").filter("edad > 30").select("nombre","importe"))
ve(lambda: m.join(c,"cuenta","left").filter("edad > 30"))
ve(lambda: m.join(c,"cuenta","left").filter("importe > 30"))
ve(lambda: m.join(c,"cuenta","semi"))
ve(lambda: m.join(c,"cuenta","anti"))
ve(lambda: m.join(c,"cuenta","full"))
ve(lambda: m.join(c,"cuenta","right"))
ve(lambda: m.join(c,"cuenta").filter("cuenta = 'ES01'"))
ve(lambda: m.crossJoin(o))
ve(lambda: m.join(F.broadcast(c),"cuenta"))
ve(lambda: F.broadcast(m).join(c,"cuenta"))
ve(lambda: m.join(c,"cuenta").groupBy("nombre").agg(F.sum("importe").alias("t")))
ve(lambda: m.join(c,"cuenta").join(o,"pais").select("nombre","ciudad","importe"))
ve(lambda: m.join(o,(m.pais==o.pais)&(m.n>1)))
ve(lambda: m.join(o,m.pais>o.pais))
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).join(c,"cuenta"))
ve(lambda: m.join(c,m.n==c.edad))
ve(lambda: m.join(c,["cuenta"]).select(m.cuenta,"n"))
ve(lambda: movs.join(cli,"cuenta"))
ve(lambda: movs.join(F.broadcast(cli),"cuenta").groupBy("nombre").count())
ve(lambda: m.join(c,"cuenta","left").select("cuenta","importe"))
ve(lambda: m.hint("merge").join(c,"cuenta"))
ve(lambda: m.join(c.distinct(),"cuenta"))
ve(lambda: m.join(c,"cuenta").filter("importe > edad"))
''',
"b21_guarda": _P + r'''
def f0():
    x=m.filter("n > 1").cache()
    x.select("cuenta").explain(True)
hace(f0)
def f1():
    x=movs.cache()
    x.groupBy("cuenta").count().explain(True)
hace(f1)
def f2():
    x=m.cache()
    x.explain(True)
    x.unpersist()
    x.explain()
hace(f2)
def f3():
    x=m.groupBy("cuenta").count().cache()
    x.filter("count > 1").explain()
hace(f3)
''',
"b21_sql": _P + r'''
ve(lambda: spark.sql("select * from movs"))
ve(lambda: spark.sql("select cuenta, importe * 2 as d from movs where pais = 'ES' and importe > 10"))
ve(lambda: spark.sql("select cuenta, sum(importe) t from movs where pais='ES' group by cuenta having sum(importe) > 3 order by t desc"))
ve(lambda: spark.sql("select m.cuenta, c.nombre from movs m join cli c on m.cuenta = c.cuenta where c.edad > 30"))
ve(lambda: spark.sql("select distinct pais from movs"))
ve(lambda: spark.sql("select pais, count(*) from movs group by pais order by pais limit 3"))
ve(lambda: spark.sql("select nombre, sum(importe) as t from movs join cli using (cuenta) group by nombre"))
ve(lambda: spark.sql("with x as (select cuenta, n from movs where n > 1) select cuenta from x where n < 5"))
ve(lambda: spark.sql("select * from (select cuenta, n from movs) t where n = 1"))
ve(lambda: spark.table("movs").filter("n = 1"))
ve(lambda: spark.sql("select cuenta, row_number() over (partition by cuenta order by n) r from movs"))
ve(lambda: spark.sql("select /*+ BROADCAST(c) */ m.cuenta from movs m left join cli c on m.cuenta = c.cuenta"))
ve(lambda: spark.sql("select max(importe) from movs"))
ve(lambda: spark.sql("select cuenta from movs where cuenta in (select cuenta from cli)"))
''',
"b21_fijo": _P + r'''
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")), False, adaptive_enabled='false')
ve(lambda: m.groupBy("cuenta","pais").agg(F.avg("importe").alias("a"),F.max("n").alias("b"),F.min("importe").alias("c")), False, adaptive_enabled='false')
ve(lambda: m.agg(F.sum("importe")), False, adaptive_enabled='false')
ve(lambda: m.groupBy("cuenta").agg(F.max("pais").alias("p")), False, adaptive_enabled='false')
ve(lambda: m.groupBy("cuenta").agg(F.countDistinct("pais").alias("p")), False, adaptive_enabled='false')
ve(lambda: m.groupBy("cuenta").agg(F.collect_list("pais").alias("p")), False, adaptive_enabled='false')
ve(lambda: m.filter("pais = 'ES'").groupBy("cuenta").agg(F.sum("importe").alias("t")).orderBy(F.desc("t")), False, adaptive_enabled='false')
ve(lambda: m.groupBy("cuenta").agg(F.sum("n").alias("t")).groupBy("cuenta").count(), False, adaptive_enabled='false')
ve(lambda: m.orderBy("n"), False, adaptive_enabled='false')
ve(lambda: m.orderBy("n").limit(3), False, adaptive_enabled='false')
ve(lambda: m.repartition(8,"cuenta"), False, adaptive_enabled='false')
ve(lambda: m.union(m).groupBy("cuenta").count(), False, adaptive_enabled='false')
ve(lambda: m.withColumn("r",F.row_number().over(Window.partitionBy("cuenta").orderBy("n"))), False, adaptive_enabled='false')
ve(lambda: m.withColumn("r",F.row_number().over(Window.partitionBy("cuenta").orderBy(F.desc("importe")))).filter("r = 1"), False, adaptive_enabled='false')
ve(lambda: m.join(c,"cuenta"), False, adaptive_enabled='false')
ve(lambda: m.join(c,"cuenta").select("nombre","importe"), False, adaptive_enabled='false')
ve(lambda: m.join(c,"cuenta").groupBy("nombre").agg(F.sum("importe").alias("t")), False, adaptive_enabled='false')
ve(lambda: m.join(c,"cuenta").join(o,"pais").select("nombre","ciudad","importe"), False, adaptive_enabled='false')
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).join(c,"cuenta"), False, adaptive_enabled='false')
ve(lambda: m.select("cuenta").union(c.select("cuenta")), False, adaptive_enabled='false')
ve(lambda: m.join(c,"cuenta","left"), False, adaptive_enabled='false')
ve(lambda: m.limit(3).groupBy("cuenta").count(), False, adaptive_enabled='false')
ve(lambda: m.groupBy("cuenta","pais").count().groupBy("cuenta").count(), False, adaptive_enabled='false')
ve(lambda: m.join(c,"cuenta"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","left"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").select("nombre","importe"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","semi"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","full"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","right"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").groupBy("nombre").agg(F.sum("importe").alias("t")), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").join(o,"pais").select("nombre","ciudad","importe"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).join(c,"cuenta"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,m.n==c.edad), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").filter("cuenta = 'ES01'"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(o,(m.pais==o.pais)&(m.n>1)), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").filter("importe > edad"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,["cuenta"]).select(m.cuenta,"n"), False, adaptive_enabled='false', autoBroadcastJoinThreshold='-1')
''',
"b21_sin_copia": _P + r'''
ve(lambda: m.join(c,"cuenta"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","left"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").select("nombre","importe"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","semi"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","full"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta","right"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").groupBy("nombre").agg(F.sum("importe").alias("t")), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").join(o,"pais").select("nombre","ciudad","importe"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).join(c,"cuenta"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,m.n==c.edad), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").filter("cuenta = 'ES01'"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(o,(m.pais==o.pais)&(m.n>1)), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").filter("importe > edad"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,["cuenta"]).select(m.cuenta,"n"), False, autoBroadcastJoinThreshold='-1')
''',
"b21_fichas": _P + r'''
ve(lambda: m.withColumn("a",F.col("n")+1).withColumn("b",F.col("a")*2).select("b"), 'formatted')
ve(lambda: m.filter((F.col("importe")>10)&(F.col("pais")=="ES")), 'formatted')
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")), 'formatted')
ve(lambda: m.filter("pais = 'ES'").groupBy("cuenta").agg(F.sum("importe").alias("t")).orderBy(F.desc("t")), 'formatted')
ve(lambda: m.join(c,"cuenta").select("nombre","importe"), 'formatted')
ve(lambda: m.join(c,"cuenta").filter("edad > 30").select("nombre","importe"), 'formatted')
ve(lambda: m.orderBy("n").limit(3), 'formatted')
ve(lambda: m.orderBy("n"), 'formatted')
ve(lambda: d_.filter("dia >= '2026-01-01' and n > 1").select("cuenta"), 'formatted')
ve(lambda: movs.filter("n > 1").select("cuenta"), 'formatted')
ve(lambda: m.select("cuenta").union(c.select("cuenta")), 'formatted')
ve(lambda: m.withColumn("r",F.row_number().over(Window.partitionBy("cuenta").orderBy("n"))), 'formatted')
def f12():
    x=m.filter("n > 1").cache()
    x.select("cuenta").explain(True)
hace(f12, 'formatted')
ve(lambda: m.join(o,m.pais>o.pais), 'formatted')
ve(lambda: spark.range(100), 'formatted')
ve(lambda: m.limit(3), 'formatted')
ve(lambda: m.repartition(8,"cuenta"), 'formatted')
ve(lambda: m.select("pais").distinct(), 'formatted')
ve(lambda: k.filter("n > 1").select("cuenta"), 'formatted')
ve(lambda: spark.sql("select cuenta, sum(importe) t from movs where pais='ES' group by cuenta having sum(importe) > 3 order by t desc"), 'formatted')
''',
"b21_coste": _P + r'''
ve(lambda: spark.range(100), 'cost')
ve(lambda: spark.range(5,100,5).filter("id > 7"), 'cost')
ve(lambda: m.withColumn("a",F.col("n")+1).withColumn("b",F.col("a")*2).select("b"), 'cost')
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")), 'cost')
ve(lambda: m.join(c,"cuenta").select("nombre","importe"), 'cost')
ve(lambda: movs.filter("n > 1").select("cuenta"), 'cost')
ve(lambda: m.groupBy("cuenta").count(), 'cost')
ve(lambda: m.orderBy("n").limit(3), 'cost')
ve(lambda: movs.join(cli,"cuenta"), 'cost')
''',
"b21_funciones": _P + r'''
ve(lambda: m.select((F.initcap("pais")).alias("k")))
ve(lambda: m.select((F.reverse("pais")).alias("k")))
ve(lambda: m.select((F.lpad("pais",5,"0")).alias("k")))
ve(lambda: m.select((F.rpad("pais",5,"0")).alias("k")))
ve(lambda: m.select((F.regexp_replace("pais","E","x")).alias("k")))
ve(lambda: m.select((F.regexp_extract("pais","(E)",1)).alias("k")))
ve(lambda: m.select((F.split("pais","E")).alias("k")))
ve(lambda: m.select((F.concat_ws("-","cuenta","pais")).alias("k")))
ve(lambda: m.select((F.ltrim("pais")).alias("k")))
ve(lambda: m.select((F.rtrim("pais")).alias("k")))
ve(lambda: m.select((F.instr("pais","E")).alias("k")))
ve(lambda: m.select((F.translate("pais","E","x")).alias("k")))
ve(lambda: m.select((F.md5("pais")).alias("k")))
ve(lambda: m.select((F.sha2("pais",256)).alias("k")))
ve(lambda: m.select((F.hash("pais","n")).alias("k")))
ve(lambda: m.select((F.month(F.to_date("dia"))).alias("k")))
ve(lambda: m.select((F.dayofmonth(F.to_date("dia"))).alias("k")))
ve(lambda: m.select((F.quarter(F.to_date("dia"))).alias("k")))
ve(lambda: m.select((F.dayofweek(F.to_date("dia"))).alias("k")))
ve(lambda: m.select((F.date_add(F.to_date("dia"),1)).alias("k")))
ve(lambda: m.select((F.months_between(F.to_date("dia"),F.to_date("dia"))).alias("k")))
ve(lambda: m.select((F.trunc(F.to_date("dia"),"month")).alias("k")))
ve(lambda: m.select((F.date_trunc("month",F.to_date("dia"))).alias("k")))
ve(lambda: m.select((F.date_format(F.to_date("dia"),"yyyy-MM")).alias("k")))
ve(lambda: m.select((F.last_day(F.to_date("dia"))).alias("k")))
ve(lambda: m.select((F.add_months(F.to_date("dia"),2)).alias("k")))
ve(lambda: m.select((F.to_timestamp("dia")).alias("k")))
ve(lambda: m.select((F.year("dia")).alias("k")))
ve(lambda: m.select((F.sqrt("importe")).alias("k")))
ve(lambda: m.select((F.pow("n",2)).alias("k")))
ve(lambda: m.select((F.floor("importe")).alias("k")))
ve(lambda: m.select((F.ceil("importe")).alias("k")))
ve(lambda: m.select((F.exp("importe")).alias("k")))
ve(lambda: m.select((F.log("importe")).alias("k")))
ve(lambda: m.select((F.greatest("n",F.lit(2))).alias("k")))
ve(lambda: m.select((F.least("n",F.lit(2))).alias("k")))
ve(lambda: m.select((F.signum("importe")).alias("k")))
ve(lambda: m.select((F.isnull("pais")).alias("k")))
ve(lambda: m.select((F.isnan("importe")).alias("k")))
ve(lambda: m.select((F.nvl("pais",F.lit("x"))).alias("k")))
ve(lambda: m.select((F.nullif("pais",F.lit("x"))).alias("k")))
ve(lambda: m.select((F.nanvl("importe",F.lit(0.0))).alias("k")))
ve(lambda: m.select((F.round("importe")).alias("k")))
ve(lambda: m.select((F.bround("importe",1)).alias("k")))
ve(lambda: m.select((F.abs("importe")).alias("k")))
ve(lambda: m.select((F.array("n","n")).alias("k")))
ve(lambda: m.select((F.struct("n","pais")).alias("k")))
ve(lambda: m.select((F.size(F.array("n","n"))).alias("k")))
ve(lambda: m.select((F.create_map("pais","n")).alias("k")))
ve(lambda: m.select((F.monotonically_increasing_id()).alias("k")))
ve(lambda: m.select((F.rand(1)).alias("k")))
ve(lambda: m.select((F.ifnull("pais",F.lit("x"))).alias("k")))
ve(lambda: m.select((F.expr("if(n>1,'a','b')")).alias("k")))
ve(lambda: m.select((-F.col("n")).alias("k")))
ve(lambda: m.select((F.col("n")%2==0).alias("k")))
ve(lambda: m.select((F.col("importe").cast("decimal(10,2)")).alias("k")))
ve(lambda: m.select((F.col("importe").cast("decimal(10,2)")*2).alias("k")))
ve(lambda: m.select((F.col("n")*1.5).alias("k")))
ve(lambda: m.select((F.col("dia").substr(1,4)).alias("k")))
ve(lambda: m.select((F.col("pais").rlike("^E")).alias("k")))
ve(lambda: m.select((F.expr("n div 2")).alias("k")))
ve(lambda: m.select((F.col("n").between(1,3)).alias("k")))
ve(lambda: m.select((F.expr("cast(n as double) / 3")).alias("k")))
ve(lambda: m.select((F.length(F.concat("pais","cuenta"))).alias("k")))
ve(lambda: m.select((F.lit("x")).alias("k")))
ve(lambda: m.select((F.lit(None).cast("string")).alias("k")))
ve(lambda: m.select((F.date_sub(F.to_date("dia"),1)).alias("k")))
''',
"b21_agrupa2": _P + r'''
ve(lambda: m.groupBy("pais").agg(F.max("importe"),F.min("n").alias("b")))
ve(lambda: m.groupBy("pais").agg(F.sum(F.col("importe").cast("decimal(10,2)")).alias("d")))
ve(lambda: m.groupBy("pais").agg(F.avg(F.col("importe").cast("decimal(10,2)")).alias("d")))
ve(lambda: m.groupBy("pais").agg(F.last("n").alias("l"),F.variance("importe").alias("v")))
ve(lambda: m.groupBy("pais").agg(F.collect_set("cuenta").alias("l"),F.sum("n")))
ve(lambda: m.agg(F.countDistinct("cuenta")))
ve(lambda: m.agg(F.count("*").alias("a"),F.count("n").alias("b"),F.max("pais")))
ve(lambda: m.groupBy("pais").agg(F.sum(F.col("n")*2).alias("s")))
ve(lambda: m.groupBy("pais").agg((F.sum("importe")*2).alias("s"),F.sum("importe").alias("t")).filter("s > 3"))
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).withColumn("u",F.col("t")*2))
ve(lambda: m.groupBy("cuenta").agg(F.sum("importe").alias("t")).withColumn("u",F.col("t")*2).filter("u > 3"))
ve(lambda: m.groupBy(F.col("cuenta").alias("c")).agg(F.sum("importe").alias("t")))
ve(lambda: m.groupBy(F.year(F.to_date("dia")).alias("y"),"pais").agg(F.sum("importe").alias("t")).orderBy("y","pais"))
ve(lambda: m.dropDuplicates(["cuenta"]).select("cuenta","n").filter("n > 1"))
ve(lambda: m.groupBy("cuenta").count().filter(F.col("count")>1))
ve(lambda: m.groupBy("cuenta").count().orderBy(F.desc("count")).limit(3))
ve(lambda: m.filter("n>1").count and m.filter("n > 1").agg(F.count("*")))
ve(lambda: m.groupBy("cuenta").max("n"))
ve(lambda: m.groupBy("cuenta").agg({"importe":"sum"}))
''',
"b21_filtra2": _P + r'''
ve(lambda: m.filter(F.col("n")>1.5))
ve(lambda: m.filter(F.col("n")<=1.5))
ve(lambda: m.filter(F.col("n")>=2.0))
ve(lambda: m.filter("n <= 1.5"))
ve(lambda: m.filter(F.col("importe")>=100))
ve(lambda: m.filter("importe between 1 and 3"))
ve(lambda: m.filter("10 < importe"))
ve(lambda: m.filter(F.lit(5)<F.col("n")))
ve(lambda: m.filter(F.col("n").isin(list(range(12)))))
ve(lambda: m.filter(~F.col("pais").isin("ES","MX")))
ve(lambda: m.filter("pais like '%ES%'"))
ve(lambda: m.filter("pais is not null and n is null"))
ve(lambda: m.filter(F.to_date("dia")>="2026-01-01"))
ve(lambda: m.filter(F.to_date("dia")>=F.lit("2026-01-01").cast("date")))
ve(lambda: m.filter(F.year(F.to_date("dia"))==2026))
ve(lambda: m.filter(F.col("dia")>="2026-01-01"))
ve(lambda: m.filter((F.col("pais")=="ES")&(F.col("n")>1)&(F.col("importe")>2)))
ve(lambda: m.filter("pais = 'ES' or (n > 1 and importe > 2)"))
ve(lambda: m.filter((F.col("n")>1)&(F.col("n")>1)))
ve(lambda: m.filter("n > 1").filter("n > 1"))
ve(lambda: m.filter("n % 2 = 0"))
ve(lambda: m.filter("upper(pais) = 'ES'").select("n"))
ve(lambda: m.filter(F.length("pais")==2))
ve(lambda: m.filter("coalesce(pais,'x') = 'ES'"))
ve(lambda: m.filter("n <=> 1"))
ve(lambda: m.filter("n != 1"))
ve(lambda: m.filter("importe * 2 > 10"))
ve(lambda: m.filter("cast(dia as date) = date'2026-01-01'"))
ve(lambda: m.filter("n > 1 and 1 = 1"))
ve(lambda: m.filter("n > 1 or 1 = 1"))
ve(lambda: m.filter("n + 0 > 1"))
ve(lambda: m.withColumn("z",F.lit("ES")).filter("z = 'ES'"))
ve(lambda: m.withColumn("z",F.lit("ES")).filter("z = 'FR'"))
ve(lambda: m.withColumn("z",F.when(F.col("n")>1,"a").otherwise("b")).filter("z = 'a'"))
ve(lambda: m.fillna(0,["n"]))
ve(lambda: m.fillna("x"))
ve(lambda: m.dropna())
ve(lambda: m.filter("not (n = 1 and pais = 'ES')"))
ve(lambda: m.filter(F.col("pais")==F.col("cuenta")))
ve(lambda: m.filter("(n > 1) = true"))
''',
"b21_ordena2": _P + r'''
ve(lambda: m.limit(3).select("n"))
ve(lambda: m.select("n").limit(3))
ve(lambda: m.union(m).limit(3))
ve(lambda: m.union(m).filter("n > 1").select("cuenta"))
ve(lambda: m.unionByName(m))
ve(lambda: m.orderBy("n").limit(3).select("cuenta"))
ve(lambda: m.orderBy("n").select("cuenta").filter("cuenta = 'ES01'"))
ve(lambda: m.orderBy("n").withColumn("k",F.col("n")*2))
ve(lambda: m.orderBy("importe","n",ascending=[False,True]))
ve(lambda: m.repartition(1))
ve(lambda: m.repartition(4).repartition(2))
ve(lambda: m.repartition(4).coalesce(2))
ve(lambda: m.coalesce(2).coalesce(1))
ve(lambda: m.repartition(4,"cuenta").groupBy("cuenta").sum("importe"))
ve(lambda: m.select("cuenta").distinct().orderBy("cuenta"))
ve(lambda: m.repartition(4,"cuenta").repartition(4,"pais"))
ve(lambda: m.orderBy("n").count and m.orderBy("n").groupBy("pais").sum("n"))
ve(lambda: m.limit(3).count and m.limit(3).agg(F.count("*")))
ve(lambda: m.select("cuenta","n").sort("n").limit(2).filter("n > 1"))
''',
"b21_join2": _P + r'''
ve(lambda: m.join(m,"cuenta"))
ve(lambda: m.join(m.groupBy("cuenta").agg(F.sum("importe").alias("t")),"cuenta"))
ve(lambda: m.alias("a").join(m.alias("b"),F.col("a.n")==F.col("b.n")).select("a.cuenta"))
ve(lambda: m.join(c,"cuenta").drop("edad"))
ve(lambda: m.filter("n > 1").join(c.filter("edad > 30"),"cuenta"))
ve(lambda: m.join(c,(m.cuenta==c.cuenta)&(c.edad>30),"left"))
ve(lambda: m.join(c,(m.cuenta==c.cuenta)&(m.n>1),"left"))
ve(lambda: m.join(c,"cuenta","left").filter("edad is null"))
ve(lambda: m.join(c,"cuenta").orderBy("n").limit(3))
ve(lambda: m.join(c,"cuenta").select("cuenta").distinct())
ve(lambda: m.join(F.broadcast(c),"cuenta","left").groupBy("nombre").agg(F.count("*").alias("k")))
ve(lambda: m.join(c,"cuenta","right").filter("n > 1"))
ve(lambda: m.join(c,"cuenta","full").filter("n > 1"))
ve(lambda: m.join(c,"cuenta","semi").select("n"))
ve(lambda: m.join(c.withColumn("k",F.upper("cuenta")),m.cuenta==F.col("k")))
ve(lambda: m.join(o,"pais").join(c,"cuenta").groupBy("ciudad").agg(F.sum("importe").alias("t")).orderBy("ciudad"))
ve(lambda: m.join(c.select("cuenta","edad"),"cuenta").filter("edad > 30").select("importe"))
ve(lambda: m.join(c,m.cuenta==c.cuenta,"semi"))
ve(lambda: m.join(c,m.cuenta==c.cuenta).select(m.cuenta,c.nombre))
ve(lambda: m.crossJoin(c).filter(m.cuenta==c.cuenta))
ve(lambda: m.join(o,"pais","anti"))
ve(lambda: m.join(c,(m.cuenta==c.cuenta)&(m.n==c.edad)))
ve(lambda: m.join(c,F.upper(m.cuenta)==c.cuenta))
ve(lambda: m.join(c,m.n.cast("bigint")==c.edad))
''',
"b21_ventanas2": _P + r'''
ve(lambda: m.withColumn("a",F.lag("n").over(Window.partitionBy("cuenta").orderBy("dia"))))
ve(lambda: m.withColumn("a",F.lead("n",2,0).over(Window.partitionBy("cuenta").orderBy("dia"))))
ve(lambda: m.withColumn("a",F.col("n")-F.lag("n").over(Window.partitionBy("cuenta").orderBy("dia"))))
ve(lambda: m.withColumn("a",F.sum("importe").over(Window.partitionBy("cuenta").orderBy("dia").rowsBetween(-2,0))))
ve(lambda: m.withColumn("a",F.row_number().over(Window.partitionBy("cuenta").orderBy("dia"))).withColumn("b",F.sum("n").over(Window.partitionBy("cuenta"))))
ve(lambda: m.withColumn("a",F.row_number().over(Window.partitionBy("cuenta").orderBy("dia"))).select("n"))
ve(lambda: m.withColumn("a",F.rank().over(Window.partitionBy("cuenta").orderBy("dia"))).filter("a <= 2"))
ve(lambda: m.withColumn("a",F.dense_rank().over(Window.partitionBy("cuenta").orderBy("dia"))).filter("a < 3").drop("a"))
ve(lambda: m.withColumn("a",F.avg("importe").over(Window.partitionBy("cuenta"))).filter("importe > a"))
ve(lambda: m.select("cuenta",F.ntile(2).over(Window.orderBy("n")).alias("k")))
''',
"b21_guarda2": _P + r'''
def f0():
    x=m.select("n","importe").cache()
    x.filter("n > 1").explain()
hace(f0)
def f1():
    x=m.select("n","importe").cache()
    x.explain()
    x.groupBy("n").count().explain()
hace(f1)
def f2():
    x=m.filter("n > 1")
    x.explain()
    x.cache()
    x.explain()
    x.select("n").explain()
hace(f2)
def f3():
    x=m.cache()
    x.join(c,"cuenta").explain()
hace(f3)
def f4():
    x=m.cache()
    x.filter("pais = 'ES'").select("n").explain()
hace(f4)
def f5():
    x=c.cache()
    m.join(x,"cuenta").select("nombre").explain()
hace(f5)
''',
"b21_tablas": _P + r'''
def f0():
    m.write.mode("overwrite").saveAsTable("tmov")
    spark.table("tmov").filter("n > 1").explain(True)
hace(f0)
def f1():
    m.write.mode("overwrite").partitionBy("pais").saveAsTable("tpar")
    spark.table("tpar").filter("pais = 'ES'").explain(True)
hace(f1)
hace(lambda: spark.sql("select a.cuenta, sum(a.importe) t from tmov a join cli c on a.cuenta=c.cuenta group by a.cuenta").explain(True))
''',
"b21_sql2": _P + r'''
ve(lambda: spark.sql("select cuenta, case when n > 1 then 'a' else 'b' end as c from movs"))
ve(lambda: spark.sql("select cuenta, count(*) as k from movs group by cuenta order by k desc limit 2"))
ve(lambda: spark.sql("select cuenta from movs union all select cuenta from cli"))
ve(lambda: spark.sql("select cuenta from movs union select cuenta from cli"))
ve(lambda: spark.sql("select m.*, c.nombre from movs m left join cli c on m.cuenta = c.cuenta"))
ve(lambda: spark.sql("with x as (select cuenta, sum(importe) t from movs group by cuenta) select * from x where t > 5 order by t"))
ve(lambda: spark.sql("select upper(pais) p, sum(importe) from movs group by upper(pais)"))
ve(lambda: spark.sql("select pais, sum(importe) s from movs group by pais having count(*) > 1"))
ve(lambda: spark.sql("select pais from movs order by n"))
ve(lambda: spark.sql("select pais, sum(importe) s from movs group by pais order by sum(n)"))
ve(lambda: spark.sql("select cuenta from movs where cuenta not in (select cuenta from cli)"))
ve(lambda: spark.sql("select nombre from movs, cli where movs.cuenta = cli.cuenta and n > 1"))
ve(lambda: spark.sql("select 1 as a"))
ve(lambda: spark.sql("select * from movs where cuenta in (select cuenta from cli where edad > 30) and n > 1"))
ve(lambda: spark.sql("select distinct cuenta, pais from movs where n > 1"))
ve(lambda: spark.sql("explain select n from movs where n > 1").show and spark.table("movs").select("n").where("n > 1"))
''',
"b21_explain": _P + r'''
hace(lambda: print(spark.sql("explain cost select id from range(10)").first()[0]))
hace(lambda: m.explain(extended="cost"))
hace(lambda: print(m.explain()))
''',
"b21_fijo_b": _P + r'''
ve(lambda: m.groupBy("pais").agg(F.max("importe"),F.min("n").alias("b")), False, adaptive_enabled='false')
ve(lambda: m.groupBy("pais").agg(F.collect_set("cuenta").alias("l"),F.sum("n")), False, adaptive_enabled='false')
ve(lambda: m.groupBy("pais").agg((F.sum("importe")*2).alias("s"),F.sum("importe").alias("t")).filter("s > 3"), False, adaptive_enabled='false')
ve(lambda: m.union(m).limit(3), False, adaptive_enabled='false')
ve(lambda: m.orderBy("n").limit(3).select("cuenta"), False, adaptive_enabled='false')
ve(lambda: m.join(m,"cuenta"), False, adaptive_enabled='false')
ve(lambda: m.join(m.groupBy("cuenta").agg(F.sum("importe").alias("t")),"cuenta"), False, adaptive_enabled='false')
ve(lambda: m.join(c,"cuenta").orderBy("n").limit(3), False, adaptive_enabled='false')
ve(lambda: m.join(o,"pais").join(c,"cuenta").groupBy("ciudad").agg(F.sum("importe").alias("t")).orderBy("ciudad"), False, adaptive_enabled='false')
ve(lambda: m.withColumn("a",F.lag("n").over(Window.partitionBy("cuenta").orderBy("dia"))), False, adaptive_enabled='false')
ve(lambda: m.withColumn("a",F.col("n")-F.lag("n").over(Window.partitionBy("cuenta").orderBy("dia"))), False, adaptive_enabled='false')
ve(lambda: m.withColumn("a",F.dense_rank().over(Window.partitionBy("cuenta").orderBy("dia"))).filter("a < 3").drop("a"), False, adaptive_enabled='false')
ve(lambda: m.join(c,m.n.cast("bigint")==c.edad), False, adaptive_enabled='false')
''',
"b21_sin_copia_b": _P + r'''
ve(lambda: m.join(m,"cuenta"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(m.groupBy("cuenta").agg(F.sum("importe").alias("t")),"cuenta"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.alias("a").join(m.alias("b"),F.col("a.n")==F.col("b.n")).select("a.cuenta"), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c.withColumn("k",F.upper("cuenta")),m.cuenta==F.col("k")), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.crossJoin(c).filter(m.cuenta==c.cuenta), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,(m.cuenta==c.cuenta)&(m.n==c.edad)), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,m.n.cast("bigint")==c.edad), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,"cuenta").select("cuenta").distinct(), False, autoBroadcastJoinThreshold='-1')
ve(lambda: m.join(c,F.upper(m.cuenta)==c.cuenta), False, autoBroadcastJoinThreshold='-1')
''',
"b21_fichas_b": _P + r'''
ve(lambda: m.groupBy("pais").agg(F.max("importe"),F.min("n").alias("b")), 'formatted')
ve(lambda: m.limit(3).select("n"), 'formatted')
ve(lambda: m.union(m).limit(3), 'formatted')
ve(lambda: m.repartition(1), 'formatted')
ve(lambda: m.repartition(4).coalesce(2), 'formatted')
ve(lambda: m.join(c,(m.cuenta==c.cuenta)&(c.edad>30),"left"), 'formatted')
ve(lambda: m.join(c,(m.cuenta==c.cuenta)&(m.n>1),"left"), 'formatted')
ve(lambda: m.join(c,"cuenta","left").filter("edad is null"), 'formatted')
ve(lambda: m.withColumn("z",F.lit("ES")).filter("z = 'FR'"), 'formatted')
ve(lambda: m.withColumn("a",F.col("n")-F.lag("n").over(Window.partitionBy("cuenta").orderBy("dia"))), 'formatted')
ve(lambda: m.withColumn("z",F.lit("ES")).filter("z = 'ES'"), 'formatted')
''',
"b21_varios": _P + r'''
ve(lambda: z.fillna(0))
ve(lambda: z.fillna({"i":1.5,"c":"z"}))
ve(lambda: z.fillna(True))
ve(lambda: z.fillna(2.5))
ve(lambda: z.filter("n = 2.0"))
ve(lambda: z.filter("n*1 > 2"))
ve(lambda: z.filter("n - 0 > 2"))
ve(lambda: z.withColumn("z",F.when(F.col("n")>1,"a").when(F.col("n")>0,"c").otherwise("b")).filter("z = 'a'"))
ve(lambda: z.withColumn("z",F.when(F.col("n")>1,"a").otherwise("b")).filter("z = 'b'"))
ve(lambda: z.withColumn("z",F.when(F.col("n")>1,"a")).filter("z = 'a'"))
ve(lambda: spark.range(10).groupBy("id").count())
ve(lambda: spark.range(10).orderBy("id"))
ve(lambda: spark.range(10).groupBy("id").agg(F.sum(F.col("id").cast("decimal(8,2)")).alias("d")))
ve(lambda: z.join(z.withColumnRenamed("i","j"),"c","left").limit(3))
ve(lambda: z.join(z.withColumnRenamed("i","j"),"c").limit(3))
ve(lambda: z.replace("a","b"))
ve(lambda: z.filter("b"))
ve(lambda: z.filter("not b"))
ve(lambda: z.filter(F.col("b")==True))
ve(lambda: z.selectExpr("n","n as k").filter("k > 1 and n > 1"))
ve(lambda: z.groupBy("n").agg(F.sum("i").alias("t")).filter("n > 1").select("t"))
ve(lambda: z.sort("n").distinct())
ve(lambda: z.filter("n > 1").select("c").distinct().count and z.filter("n in (1)"))
ve(lambda: z.selectExpr("n/2 as a").filter("a > 1"))
ve(lambda: spark.createDataFrame([(1,)],"a int").unpersist().filter("a > 1").groupBy("a").count())
ve(lambda: z.filter("i > 1 and n > 1 and c > 'a' and c < 'z'").select("n"))
hace(lambda: print(repr(spark.sql("explain select n from movs").first()[0][-9:]), repr(spark.sql("explain extended select n from movs").first()[0][-9:]), spark.sql("explain select n from movs").schema))
''',
"b21_estadisticas": _P + r'''
P = ["ES", "ES", "ES", "FR", "PT", "ES", "FR", "ES", "PT", None]
def tabla(n, filas, esq): spark.createDataFrame(filas, esq).coalesce(1).write.mode("overwrite").saveAsTable(n)
tabla("mov", [(i, f"ES{i%20:02d}", P[i % 10], float(i * 10), i % 7 if i % 11 else None) for i in range(1, 101)], "id BIGINT, cuenta STRING, pais STRING, importe DOUBLE, n INT")
tabla("cl", [(f"ES{i:02d}", ["Ana", "Luis", "Marta"][i % 3], 20 + i) for i in range(20)], "cuenta STRING, nombre STRING, edad INT"); tabla("ofic", [(p, p * 2) for p in ("ES", "FR", "PT", "IT")], "pais STRING, ciudad STRING")
def s(q): return spark.sql(q)
def fila(): print([re.sub(r"\d+ bytes", "", r[1]) for r in s("DESCRIBE EXTENDED mov").collect() if r[0] == "Statistics"])
fila(); hace(lambda: s("ANALYZE TABLE mov COMPUTE STATISTICS").show()); fila(); hace(lambda: s("DESCRIBE EXTENDED mov cuenta").show()); hace(lambda: s("DESCRIBE mov cuenta").show())
s("ANALYZE TABLE mov COMPUTE STATISTICS FOR COLUMNS cuenta, N"); hace(lambda: s("DESCRIBE EXTENDED mov n").show()); hace(lambda: s("DESC FORMATTED mov importe").show())
for t in ("mov", "cl", "ofic"): s(f"ANALYZE TABLE {t} COMPUTE STATISTICS FOR ALL COLUMNS")
for x in ("id", "cuenta", "pais", "importe"): hace(lambda: s(f"DESCRIBE EXTENDED mov {x}").show(truncate=False))
hace(lambda: s("DESCRIBE EXTENDED mov nada")); hace(lambda: s("ANALYZE TABLE mov COMPUTE STATISTICS FOR COLUMNS nada"))
def ver(q): hace(lambda: print(re.sub(r"sizeInBytes=", "tam=", s("EXPLAIN COST " + q).first()[0])), cbo_enabled=True)
for q in """select * from mov
select id from mov
select cuenta, n from mov
select * from mov where pais = 'ES'
select * from mov where pais = 'XX'
select * from mov where importe > 500
select * from mov where importe >= 900
select * from mov where importe < 5
select * from mov where importe > 1000
select * from mov where n = 3
select * from mov where n = 99
select * from mov where pais is null
select * from mov where pais is not null
select * from mov where pais = 'ES' and importe > 500
select * from mov where pais = 'ES' or importe > 500
select * from mov where pais in ('ES','FR')
select * from mov where n in (1,2,99)
select * from mov where pais <> 'ES'
select * from mov where pais like 'E%'
select * from mov where importe between 100 and 200
select id from mov where importe * 2 > 100
select pais, sum(importe) t from mov group by pais
select pais, cuenta, count(*) from mov group by pais, cuenta
select sum(importe) t from mov
select distinct cuenta from mov
select m.id, c.nombre from mov m join cl c on m.cuenta = c.cuenta
select m.id, c.nombre from mov m join cl c on m.cuenta = c.cuenta where c.edad = 25
select m.id, c.nombre from mov m join cl c on m.cuenta = c.cuenta where c.edad > 30
select m.id, c.nombre from mov m left join cl c on m.cuenta = c.cuenta
select id from mov where cuenta in (select cuenta from cl)
select * from mov order by id limit 5
select * from mov limit 5
select id, importe * 2 d from mov where importe > 500
select pais, count(*) from mov where importe > 500 group by pais
select * from mov where n < 3 and n > 1
select * from mov where not (pais = 'ES' and n = 2)
select n, max(id) from mov where n in (1, 2, 3) group by n
select m.id from mov m right join cl c on m.cuenta = c.cuenta
select m.id from mov m full join cl c on m.cuenta = c.cuenta
select * from cl where edad = 25 and nombre = 'Ana'
select c.nombre, count(*) k from mov m join cl c on m.cuenta = c.cuenta group by c.nombre
select cuenta, n from mov where n <= 6
select m.id from mov m left anti join cl c on m.cuenta = c.cuenta
select * from mov where id >= 100
select * from mov where id < 100
select pais as p from mov where pais is not null
select * from cl cross join ofic""".split("\n"): ver(q)
q = "select m.id, c.nombre from mov m join cl c on m.cuenta = c.cuenta where c.edad = 25"
hace(lambda: s(q).explain(), cbo_enabled=True, autoBroadcastJoinThreshold=300); hace(lambda: s(q).explain(), autoBroadcastJoinThreshold=300)
s("insert into mov values (200, 'ES01', 'ES', 1.0, 1)"); fila(); hace(lambda: s("DESCRIBE EXTENDED mov n").show()); s("DROP TABLE mov"); s("DROP TABLE cl"); s("DROP TABLE ofic")
''',
"b21_en_cubos": _P + r'''
from pyspark.sql.window import Window
a=spark.createDataFrame([(1,"ES01"),(2,"ES02")],"id int, cuenta string"); b=spark.createDataFrame([("ES01","Ana")],"cuenta string, titular string"); a.unpersist(); b.unpersist()
for n, x, k in (("b1", a, 4), ("b2", b, 4), ("b3", b, 3), ("b4", b, 8)): spark.sql("DROP TABLE IF EXISTS " + n); x.write.bucketBy(k, "cuenta").sortBy("cuenta").saveAsTable(n)
t = spark.table("b1"); u = spark.table("b2"); S = {"autoBroadcastJoinThreshold": -1}
ve(lambda: t.join(u, "cuenta"), False, **S)
ve(lambda: t.groupBy("cuenta").count(), False)
ve(lambda: t.filter("cuenta='ES01'"), False)
ve(lambda: t.groupBy("id").count(), False)
ve(lambda: t.join(F.broadcast(u), "cuenta").groupBy("cuenta").count(), False)
hace(lambda: t.filter("cuenta IN ('ES01','ES02')").groupBy("cuenta").count().explain(mode="formatted"))
ve(lambda: t.filter("cuenta = 'ES01'").join(u, "cuenta"), False, **S)
ve(lambda: t.join(a, "id"), False, **S)
ve(lambda: t.join(b, "cuenta"), False, **S)
ve(lambda: t.join(spark.table("b3"), "cuenta"), False, **S)
ve(lambda: t.join(spark.table("b4"), "cuenta"), False, **S)
ve(lambda: t.select("id").distinct(), False)
ve(lambda: t.orderBy("cuenta"), False)
ve(lambda: t.withColumn("n", F.row_number().over(Window.partitionBy("cuenta").orderBy("id"))), False)
ve(lambda: t.distinct().select("id").distinct())
for n in ("b1", "b2", "b3", "b4"): spark.sql("DROP TABLE " + n)
''',
"b21_mas_reglas": _P + r'''
ve(lambda: m.filter("cuenta = cuenta"))
ve(lambda: m.distinct().distinct())
ve(lambda: m.filter("(pais='ES' AND n > 1) OR (pais='ES' AND n < 0)"))
ve(lambda: m.filter("(pais='ES' AND n > 1) OR pais='ES'"))
ve(lambda: m.join(c, "cuenta").filter("cuenta = 'ES01'"))
ve(lambda: m.orderBy("n").groupBy("pais").count())
ve(lambda: m.filter("n > 5 AND 1 = 0"))
''',
"b21_carpetas": _P + r'''
a = spark.createDataFrame([("ES01",120,"2026-01-15","ES",1),("ES02",35,"2026-01-20","MX",1),("ES01",80,"2026-02-03","ES",2)],"cuenta string, importe int, dia string, pais string, mes int").withColumn("dia",F.to_date("dia"))
a.write.mode("overwrite").partitionBy("mes").parquet("planes/pmes"); t = spark.read.parquet("planes/pmes")
for f in ("importe > 50 AND mes = 1", "year(dia) = 2026", "dia BETWEEN '2026-01-01' AND '2026-12-31'", "importe * 2 > 100", "upper(pais) = 'ES'", "cast(importe as string) = '120'", "importe > 50 OR mes = 1", "mes IN (1, 2)", "mes + 1 = 2"): ve(lambda: t.filter(f).select("cuenta"), False)
ve(lambda: t.groupBy("cuenta").count(), False)
hace(lambda: t.select("cuenta").explain(mode="formatted"))
q = lambda: t.filter("importe > 50").groupBy("pais").agg(F.sum("importe").alias("t")).orderBy("pais")
ve(q, False, adaptive_enabled=False); ve(q, False, adaptive_enabled=False, codegen_wholeStage=False); ve(q, False, codegen_wholeStage=False)
''',
"b21_ramas_y_funciones": _P + r'''
t = spark.createDataFrame([("a",1.5,1,"2026-01-01")],"s string, d double, n int, f string").withColumn("dt",F.to_date("f")).withColumn("ts",F.to_timestamp("f")); t.write.mode("overwrite").parquet("planes/ramas"); t = spark.read.parquet("planes/ramas")
for e in "if(n > 1, n, 0) = 1|if(n > 1, 'a', s) = 'a'|if(n>1, n, n+1) > 1|case when n > 1 then n when n < 0 then 0 else 5 end > 1|case when n > 1 then n when n < 0 then d else 5 end > 1|nullif(s,'') = 'a'|nullif(s,'') is not null|case when n > 1 then 'a' when n > 0 then 'b' end = 'a'|not (if(n > 1, n, 0) > 1)|if(n > 1, 'x', null) = 'x'|case when s = 'a' then n else 0 end = 0".split("|"): ve(lambda: t.filter(e).select("n")); ve(lambda: t.selectExpr(e + " as x"))
for e in ['round(d,1) > 1', 'bround(d) > 1', 'floor(d) > 1', 'ceil(d) > 1', 'abs(n) > 1', 'sqrt(d) > 1', 'exp(d) > 1', "date_format(dt,'yyyy') = '2026'", 'year(ts) = 2026', 'quarter(dt) = 1', 'dayofweek(dt) = 1', "last_day(dt) = '2026-01-31'", "date_add(dt,1) = '2026-01-02'", "datediff(dt,'2026-01-01') > 1", "add_months(dt,1) > '2026-01-01'", "trunc(dt,'MM') = '2026-01-01'", "date_trunc('month',ts) > '2026-01-01'", "months_between(dt,'2025-01-01') > 1", 'hour(ts) = 1', "to_date(s) = '2026-01-01'", 'length(s) > 1', "lower(s) = 'a'", "trim(s) = 'a'", "ltrim(s) = 'a'", "replace(s,'a','b') = 'b'", "regexp_replace(s,'a','b') = 'b'", "regexp_extract(s,'(a)',1) = 'a'", "lpad(s,3,'0') = '00a'", "concat(s,'x') = 'ax'", "substr(s,1,1) = 'a'", "left(s,1) = 'a'", "instr(s,'a') > 0", "initcap(s) = 'A'", "reverse(s) = 'a'", 'minute(ts) = 1', 'second(ts) = 1', 'hour(dt) = 1', "translate(s,'a','b') = 'b'", "s rlike 'a'", 'nullif(n,0) > 1', 'greatest(n,1) > 1', 'least(n,1) > 0', 'if(n > 1, n, 0) > 1', 'case when n > 1 then n end > 1', 'hash(n) > 1', "md5(s) = 'a'", 'n is null', 'isnan(d)', 'n % 2 = 0', 'pmod(n,2) = 0', 'n div 2 = 1', '-n > 1', 'n <=> 1', 'n <=> null', 'not (n <=> 1)', 'd / 2 > 1', 'cast(n as double) > 1', 'cast(s as int) > 1', 's = 1', 'n = 1.0', 'try_cast(s as int) > 1', 'weekofyear(dt) = 1', "upper(trim(s)) = 'A'"]: ve(lambda: t.filter(e).select("n"), False)
''',
"b21_misma_pregunta": _P + r'''
from pyspark.sql.window import Window
x = spark.createDataFrame([("ES01",120,"ES","2026-01-02"),("ES02",35,"MX","2026-01-03"),("ES01",80,"ES","2026-01-04"),(None,5,"ES","2026-01-04")],"cuenta string, importe int, pais string, dia string").unpersist(); b = spark.createDataFrame([("ES02",),("ES02",)],"cuenta string").unpersist()
x.createOrReplaceTempView("movs"); b.createOrReplaceTempView("bloqueadas")
ve(lambda: spark.sql("SELECT * FROM movs WHERE cuenta IN (SELECT cuenta FROM bloqueadas)")); ve(lambda: x.join(b,"cuenta","left_semi"))
ve(lambda: spark.sql("SELECT * FROM movs WHERE cuenta NOT IN (SELECT cuenta FROM bloqueadas)")); ve(lambda: x.join(b,"cuenta","left_anti"))
ve(lambda: x.groupBy("pais").agg(F.max_by("importe","dia").alias("a"), F.min_by("cuenta","dia").alias("b")))
ve(lambda: x.groupBy("cuenta").agg(F.max(F.struct("dia","importe")).alias("u")).select("cuenta","u.importe"))
ve(lambda: x.withColumn("n",F.row_number().over(Window.partitionBy("cuenta").orderBy(F.desc("dia")))).filter("n = 1").select("cuenta","importe"))
hace(lambda: x.groupBy("pais").agg(F.max_by("importe","dia")).explain(mode="formatted"))
''',
"b21_jdbc_y_quitadas": _P + r'''
import sqlite3
if not os.path.exists("planes/banco.db"):
    b = sqlite3.connect("planes/banco.db"); b.executescript("CREATE TABLE movs (id INTEGER PRIMARY KEY, cuenta TEXT, importe REAL, dia TEXT); INSERT INTO movs VALUES (1, 'ES01', -20.5, '2025-01-05'), (2, 'ES02', 100, '2025-01-05');"); b.close()
j = spark.read.jdbc("jdbc:sqlite:planes/banco.db", "movs"); p = spark.read.jdbc("jdbc:sqlite:planes/banco.db", "movs", column="id", lowerBound=0, upperBound=10, numPartitions=2)
sin = spark.read.format("jdbc").option("url", "jdbc:sqlite:planes/banco.db").option("dbtable", "movs").option("pushDownPredicate", "false").load()
F1 = [lambda: j, lambda: j.where("dia >= '2025-01-01' AND dia < '2025-02-01'"), lambda: j.where("importe > 5 AND upper(cuenta) = 'ES01'").select("id"), lambda: j.groupBy("cuenta").agg(F.sum("importe").alias("t")), lambda: sin.where("importe > 5")]
for f in F1: ve(f); hace(lambda: f().explain(mode="formatted")); hace(lambda: f().explain(mode="cost"))
for f in (lambda: j.where(F.substring("dia", 1, 7) == "2025-01"), lambda: j.limit(3), lambda: p.select("cuenta", "importe").where("importe > 0"), lambda: j.groupBy().count(), lambda: j.orderBy("importe").limit(2), lambda: j.where("cuenta IN ('a', 'b') OR id = 1"), lambda: j.where("cuenta LIKE 'ES%'"), lambda: j.where("NOT (cuenta = 'x')"), lambda: j.select("dia", "id"), lambda: j.join(j.select("cuenta", F.col("id").alias("i")), "cuenta")): ve(f, False)
for t in (j, m):          # filtrar y ordenar por una columna que el select ha quitado
    ve(lambda: t.select("dia", (F.col("importe") + 1).alias("k"), "cuenta").where("importe > 1 AND length(dia) > 3"))
    ve(lambda: t.select("dia", (F.col("importe") + 1).alias("k")).orderBy("cuenta"))
''',
"b21_decimales": _P + r'''
import sqlite3
if not os.path.exists("planes/dec.db"):
    b = sqlite3.connect("planes/dec.db"); b.executescript("CREATE TABLE movs (id INTEGER PRIMARY KEY, importe DECIMAL(10,2));"); b.close()
spark.sql("SELECT 1 id, CAST(1 AS DECIMAL(10,2)) importe").write.mode("overwrite").parquet("planes/dec")
for t in (spark.read.parquet("planes/dec"), spark.read.jdbc("jdbc:sqlite:planes/dec.db", "movs")):
    for x in ("importe < 0", "importe < -10", "importe > 1.5", "importe > 1.234", "importe < 1.236", "importe <= 1.234", "5 < importe", "importe != 3", "importe = 7", "importe IN (3)", "importe IN (1, 2)", "importe BETWEEN 1 AND 2.5", "importe * 2 > 5"): ve(lambda: t.where(x).select("id"))
    ve(lambda: t.where(F.col("importe") > 5.5), False); hace(lambda: t.where("importe > 0.5").explain(mode="formatted")); ve(lambda: t.groupBy("id").agg(F.sum("importe").alias("t")).where("t > 100"))
''',
"b21_ajustes": r'''
for k in "autoBroadcastJoinThreshold sources.partitionOverwriteMode cbo.enabled adaptive.enabled mapKeyDedupPolicy codegen.wholeStage parquet.mergeSchema files.maxRecordsPerFile caseSensitive pivotMaxValues maxMetadataStringLength files.maxPartitionBytes files.openCostInBytes adaptive.skewJoin.enabled adaptive.advisoryPartitionSizeInBytes broadcastTimeout parquet.compression.codec".split(): print(k, spark.conf.get("spark.sql." + k))
def hace(f):
    try: print(f())
    except Exception as e: print(type(e).__name__, str(e))
n = "spark.sql.adaptive.enabled"
spark.conf.unset(n)
for f in (lambda: spark.conf.get("spark.sql.nada"), lambda: spark.conf.get("spark.nada", "x"), lambda: spark.conf.get(n, None), lambda: spark.conf.set(n, "None"), lambda: spark.conf.set(n, None), lambda: spark.conf.set("spark.sql.shuffle.partitions", "hola"), lambda: sc.getConf().get("spark.nada")): hace(f)
spark.conf.set(n, False); print(spark.conf.get(n)); spark.conf.set(n, "true"); spark.conf.unset(n); print(spark.conf.get(n))
''',
# Ordenar una sola vez: la ordenación de una ventana sirve para la siguiente si esta solo pide más columnas.
"b22_ordenar": _P + r'''
w = Window.partitionBy("cuenta"); f = lambda v: F.row_number().over(v); t = lambda: m.withColumn("t", F.sum("importe").over(w))
for d in (lambda: t().withColumn("r", f(w.orderBy(F.desc("importe"), "n"))), lambda: t().withColumn("p", F.round(100 * F.col("importe") / F.col("t"), 1)).withColumn("r", f(w.orderBy("n"))),
          lambda: t().withColumn("a", F.sum("importe").over(w.orderBy("n"))).withColumn("r", f(w.orderBy("n", "dia"))), lambda: t().withColumn("r", f(w.orderBy("n"))).withColumn("a", F.sum("importe").over(w.orderBy("dia"))),
          lambda: t().withColumn("r", f(w.orderBy("t"))), lambda: t().filter("t > 1").withColumn("r", f(w.orderBy("n"))), lambda: t().withColumn("r", f(Window.partitionBy("cuenta", "pais").orderBy("n"))),
          lambda: t().withColumnRenamed("cuenta", "q").withColumnRenamed("n", "k").withColumn("r", f(Window.partitionBy("q").orderBy("k"))), lambda: t().select("cuenta", "t", "n").withColumn("r", f(w.orderBy("n"))),
          lambda: t().orderBy("cuenta", "n"), lambda: t().sortWithinPartitions("cuenta", "n"), lambda: t().sortWithinPartitions("n"), lambda: t().withColumn("r", f(w.orderBy(F.desc("importe")))).filter("r <= 2"),
          lambda: m.repartition(3, "cuenta").sortWithinPartitions("cuenta").withColumn("r", f(w.orderBy("n"))), lambda: m.repartition(3, "cuenta").sortWithinPartitions("cuenta").select("cuenta", "n").withColumn("r", f(w.orderBy("n"))),
          lambda: m.join(c, "cuenta").withColumn("r", f(w.orderBy("n")))): ve(d, False, autoBroadcastJoinThreshold=-1)
ve(lambda: t().withColumn("r", f(w.orderBy("n"))), "formatted"); t().withColumn("r", f(w.orderBy("n"))).orderBy("n", "cuenta", "r", "importe").show()
''',
}
