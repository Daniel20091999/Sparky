"""Casos del bloque 31, lección 9: las mismas consultas con el modo ANSI apagado, como en Spark 3, y encendido."""
CASOS_MIGRAR = {k: r'''
def prueba(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, str(x).split(" SQLSTATE")[0].split("\n")[0][:300])
d = spark.createDataFrame([("1", "2026-01-15", 10, 0, [1, 2]), ("abc", "15/01/2026", 2000000000, 3, []), (" 7 ", None, 2000000000, None, None)], "t STRING, f STRING, n INT, z INT, l ARRAY<INT>")
''' + v for k, v in {
"b31_ansi": r'''
for a in ("false", "true"):
    spark.conf.set("spark.sql.ansi.enabled", a); print("ANSI", a)
    for q in """cast('abc' as int)|cast(' 7 ' as int)|cast('3.7' as int)|cast('15/01/2026' as date)|cast('quizas' as boolean)|cast('x' as double)|1/0|5 % 0|2000000000 + 2000000000|cast(3000000000 as int)|cast(3e10 as int)|cast(1234567.891 as decimal(5,2))
array(1,2)[5]|element_at(array(1,2),5)|map('a',1)['b']|element_at(map('a',1),'b')|size(cast(null as array<int>))|size(null)|size(map())|cardinality(cast(null as map<string,int>))|'1.0' = 1|'a' = 1|'1' = 1|coalesce(1,'x')|typeof(coalesce(1,'x'))|typeof(array(1,'a'))|typeof(if(true,1,'a'))|'2' + 1|typeof('2' + 1)|typeof('5' * 2)
round(2.5)|date_add('2026-01-15', 1)|to_date('15/01/2026','yyyy-MM-dd')|to_date('2026-1-5')|to_timestamp('mal')|try_cast('a' as int)|try_divide(1,0)|try_add(2000000000,2000000000)|get(array(1,2),5)|try_element_at(array(1,2),5)|try_to_date('mal')|try_to_timestamp('mal')|try_to_number('x','999')|-(-2147483648)|abs(cast(-2147483648 as int))""".replace("\n", "|").split("|"):
        prueba(q, lambda: spark.sql("select " + q + " as r").collect())
''',
"b31_ansi_tabla": r'''
for a in ("false", "true"):
    spark.conf.set("spark.sql.ansi.enabled", a); print("ANSI", a)
    prueba("cast", lambda: d.select(F.col("t").cast("int").alias("r")).collect())
    prueba("div", lambda: d.select((F.col("n") / F.col("z")).alias("r")).collect())
    prueba("to_date", lambda: d.select(F.to_date("f").alias("r")).collect())
    prueba("to_date con forma", lambda: d.select(F.to_date("f", "yyyy-MM-dd").alias("r")).collect())
    prueba("donde", lambda: d.where("t > 5").select("t").collect())
    prueba("donde2", lambda: d.where(F.col("t") == 1).select("t").collect())
    prueba("size", lambda: d.select(F.size("l").alias("r")).collect())
    prueba("size esquema", lambda: d.select(F.size("l").alias("r")).schema)
    prueba("item", lambda: d.select(F.col("l")[1].alias("r")).collect())
    prueba("suma", lambda: d.select((F.col("n") + F.col("n")).alias("r")).collect())
    prueba("agrega", lambda: d.agg(F.sum("n").alias("s"), F.avg("z").alias("m")).collect())
    prueba("union", lambda: spark.sql("select 1 a union all select 'b'").collect())
    prueba("union2", lambda: spark.sql("select 1 a union all select '2'").dtypes)
    prueba("join", lambda: d.join(spark.createDataFrame([(1, "uno")], "k INT, q STRING"), F.expr("t = k")).select("q").collect())
    prueba("try_cast", lambda: d.select(F.col("t").try_cast("int").alias("r")).collect())
    prueba("isin", lambda: d.where(F.col("t").isin(1, 7)).select("t").collect())
    prueba("between", lambda: d.where(F.col("t").between(0, 9)).select("t").collect())
    prueba("sum texto", lambda: d.agg(F.sum("t").alias("s")).collect())
    prueba("orden", lambda: d.select(F.greatest(F.col("n"), F.lit("5")).alias("r")).collect())
''',
"b31_estrella": r'''
ns = {}; exec("from pyspark.sql.functions import *", ns)
print([k for k in ("DataFrame", "Column", "StructType", "sum", "max", "col", "Dict", "udf") if k in ns])
u = F.udf(lambda x: 1.0 * len(x), "int"); prueba("udf", lambda: d.select(u("t").alias("r")).collect())
u2 = F.udf(lambda x: str(len(x)), "int"); prueba("udf2", lambda: d.select(u2("t").alias("r")).collect())
prueba("mapa", lambda: spark.createDataFrame([({"a": 1, "b": "x"},)], ["m"]).collect())
prueba("ñ", lambda: spark.sql("select encode('ñ€','ISO-8859-1') r").collect())
try: spark.sql("select 1 r where 1 ! in (2)")
except Exception as x: print("!", type(x).__name__)
prueba("cte", lambda: spark.sql("with t as (select 1 a), u as (with t as (select 2 a) select * from t) select * from u").collect())
prueba("tabla", lambda: (spark.sql("drop table if exists b31_t"), spark.sql("create table b31_t (a int)"), [r[1] for r in spark.sql("describe extended b31_t").collect() if r[0] == "Provider"], spark.sql("drop table b31_t"))[2])
spark.conf.set("spark.sql.ansi.enabled", "true")
'''}.items()}
