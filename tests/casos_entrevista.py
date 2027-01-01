"""Bloque 37: las trampas clásicas de las entrevistas y de la certificación. Lo demás que afirma el bloque se ejecuta con las preguntas (`codigo` y `sale`) y la teoría."""
_T = '''
from pyspark.sql import Window
def T(f):
    try:
        r = f()
        print(type(r).__name__, r if not hasattr(r, "collect") else sorted(map(repr, r.collect())))
    except Exception as e: print(type(e).__name__, getattr(e, "getCondition", lambda: None)(), str(e).split(" SQLSTATE")[0].split("\\n")[0][:200])
e = spark.createDataFrame([("Ana","IT",100),("Luis","IT",90),("Eva","IT",90),("Leo","RH",70),("Zoe","RH",None)], "nombre STRING, dep STRING, sueldo INT")
b = spark.createDataFrame([("IT",1),("IT",2),(None,3)], "dep STRING, x INT")
'''
CASOS_ENTREVISTA = {
    "b37_ordenar": _T + '''
T(lambda: e.sort("sueldo", descending=True).collect())
T(lambda: e.orderBy("dep", "nombre", lo_que_sea=1).collect())
T(lambda: e.sortWithinPartitions("nombre", descending=True).count())
T(lambda: e.sort(["dep", "nombre"], ascending=[False, True]).first()[0])
''',
    "b37_trampas": _T + '''
T(lambda: e.where((F.col("sueldo") > 80) and (F.col("dep") == "IT")))
T(lambda: e.where(F.col("sueldo") > 80 & F.col("dep") == "IT"))
T(lambda: e.agg(sum("sueldo")))
T(lambda: e.groupBy("dep").show())
T(lambda: e.groupBy("dep").agg("nombre"))
T(lambda: e.withColumn("z", 5))
T(lambda: [c for c in F.col("x")])
T(lambda: e.where(F.col("sueldo") == None).count())
T(lambda: e.join(b, e.dep == b.dep).select("dep"))
T(lambda: e.where(F.row_number().over(Window.orderBy("sueldo")) == 1))
T(lambda: (type(e.head()).__name__, type(e.head(1)).__name__, type(e.take(1)).__name__))
T(lambda: (e.withColumnRenamed("noesta", "x").columns, e.drop("noesta").columns))
T(lambda: spark.range(1).select(F.udf(lambda x: spark.range(x).count(), "int")("id")).collect())
''',
    "b37_cuentas": _T + '''
T(lambda: (e.join(b, "dep", "left_semi").count(), e.join(b, "dep").count(), e.join(b, "dep", "left_anti").count(), e.crossJoin(b).count()))
T(lambda: (e.na.drop().count(), e.na.drop("all").count(), e.dropna(thresh=3).count(), e.na.drop(subset=["sueldo"]).count()))
T(lambda: (spark.range(100).repartition(8).rdd.getNumPartitions(), spark.range(100).coalesce(8).rdd.getNumPartitions(), spark.range(100).coalesce(2).rdd.getNumPartitions()))
e.createOrReplaceTempView("e"); b.createOrReplaceTempView("b")
T(lambda: spark.sql("select nombre from e where dep not in (select dep from b)"))
T(lambda: spark.sql("select nombre from e where not exists (select 1 from b where b.dep = e.dep)"))
T(lambda: spark.sql("select id, last_value(id) over (order by id) a, last_value(id) over (order by id rows between unbounded preceding and unbounded following) b from range(3)"))
'''}
