"""Fragmentos que deben imprimir lo mismo en el simulador y en PySpark real."""
BASE = '''
from pyspark.sql import SparkSession, Row, functions as F
from pyspark.sql.types import *
from datetime import date, datetime
from decimal import Decimal
spark = SparkSession.builder.master("local[4]").appName("curso").getOrCreate()
sc = spark.sparkContext
df = spark.createDataFrame([(1,"ES",100.0,"2025-01-03"),(2,"MX",None,"2025-02-10"),(3,"ES",50.5,None),
    (4,None,12345678.9,"2025-03-01"),(5,"PE",-20.0,"2025-01-31"),(6,"MX",0.0005,"2024-12-31")],
    ["id","pais","importe","fecha"])
dec = spark.createDataFrame([(1,Decimal("10.50")),(2,Decimal("3.25")),(3,None)], "id INT, d DECIMAL(12,2)")
'''
CASOS = {
"show": 'df.show(); df.show(2); df.show(1, truncate=False); df.show(3, 5); print(df)',
"esquema": 'df.printSchema(); print(df.dtypes, df.columns); print(df.schema); dec.printSchema(); dec.show()',
"row": 'print(df.first(), df.take(2), df.head(1), df.tail(1)); r=df.first(); print(r.pais, r["id"], r[0], r.asDict())',
"select": 'df.select("id","pais").show(); df.select("PAIS", df.id, df["importe"]*2, F.col("importe")/3).show(); df.select("*", F.lit(1), F.lit("a").alias("b")).show()',
"nombres": 'df.select(F.col("id")>1, F.col("pais")=="ES", F.col("pais")!="ES", (F.col("id")>1)&(F.col("id")<4), ~(F.col("id")>1), F.col("pais").isin("ES","MX"), F.col("importe").isNull(), F.col("pais").like("E%"), F.col("id").between(1,3), -F.col("id"), F.col("id")%2, F.col("id").cast("string"), 5-F.col("id")).show(truncate=False)',
"nombres_f": 'df.select(F.upper("pais"),F.round("importe",1),F.length("pais"),F.concat("pais",F.lit("-"),"id"),F.concat_ws("/","pais","id"),F.coalesce("pais",F.lit("??")),F.substring("pais",1,1),F.abs("importe"),F.ceil("importe"),F.floor("importe"),F.when(F.col("id")>3,"a").when(F.col("id")>2,"b").otherwise("c"),F.lpad("pais",4,"0"),F.initcap("pais")).show(truncate=False)',
"nulable": 'df.select(F.lit(1).alias("a"),F.col("id").isNull().alias("b"),F.coalesce("pais",F.lit("x")).alias("c"),F.when(F.col("id")>1,1).alias("d"),F.when(F.col("id")>1,1).otherwise(2).alias("e")).printSchema()',
"filtros": 'df.filter(F.col("importe")>60).show(); df.filter("importe > 60 and pais = \'ES\'").show(); df.where("pais is null or id in (1,2)").show(); df.filter(~(F.col("pais")=="ES")).show(); df.filter("pais not like \'E%\' or id between 1 and 2").show(); df.filter(df.importe.isNotNull() & (df.id != 1)).show()',
"nuevas": 'df.withColumn("x",F.col("id")*2).withColumn("id",F.col("id")+0.5).drop("fecha").withColumnRenamed("pais","p").show(); df.withColumn("i",F.col("importe").cast("int")).printSchema(); df.selectExpr("id*2 as doble","upper(pais) p","case when id>3 then \'alto\' else \'bajo\' end as n","id/2","1.5*id").show()',
"casts": 'df.selectExpr("cast(id as string)","cast(id as string) as t","id+cast(id as int)").show(2); df.select(F.col("id").cast("int")+1, F.upper(F.col("pais").cast("string")), (F.col("id")*2).cast("double"), F.col("id").cast("double").alias("z")).show(2)',
"orden": 'df.orderBy("importe").show(); df.orderBy(F.desc("importe")).show(); df.orderBy(F.col("pais").asc_nulls_last(),F.col("id").desc()).show(); df.sort("pais","id",ascending=[False,True]).show()',
"nulos": 'df.fillna(0).show(); df.fillna("?",subset=["pais"]).show(); df.fillna({"pais":"??","importe":1}).show(); df.dropna().show(); df.na.drop(how="all",subset=["pais","importe"]).show(); df.dropna(thresh=3).show(); df.fillna(0).printSchema()',
"grupos": 'df.groupBy("pais").count().orderBy("pais").show(); df.groupBy("pais").agg(F.sum("importe"),F.count("*"),F.count("importe").alias("n"),F.avg("id"),F.max("importe"),F.min("fecha"),F.countDistinct("importe")).orderBy("pais").show(truncate=False); df.agg(F.sum("id"),F.avg("importe")).show(); df.groupBy("pais").sum("id").orderBy("pais").printSchema(); df.groupBy("pais").agg((F.sum("importe")/F.count("*")).alias("m")).orderBy("pais").show(); df.select(F.max("id")).show()',
"decimal": 'dec.select(F.col("d")*2,F.col("d")+1,F.col("d")*F.lit(Decimal("0.21")),F.col("d")/3,F.col("d")+F.col("d"),F.col("d")*1.5).show(truncate=False); dec.select(F.col("d")*F.col("d"),F.round("d",1)).printSchema(); dec.agg(F.sum("d"),F.avg("d")).show(); dec.agg(F.sum("d"),F.avg("d")).printSchema(); dec.withColumn("x",F.col("d").cast("double")).show(); dec.filter("d > 5").show()',
"distinto": 'df.select("pais").distinct().orderBy("pais").show(); df.dropDuplicates(["pais"]).select("pais").orderBy("pais").show(); print(df.union(df).count(), df.limit(3).count(), df.union(df).distinct().count())',
"fechas": 'd=df.select("id",F.to_date("fecha").alias("f")); d.printSchema(); d.select("f",F.year("f"),F.month("f"),F.dayofmonth("f"),F.dayofweek("f"),F.date_add("f",30),F.datediff(F.lit("2025-04-01"),"f")).show(); d.filter(F.col("f")>="2025-02-01").show(); d.orderBy("f").show()',
"tipos": 'spark.createDataFrame([(1,True,date(2025,1,2),datetime(2025,1,2,3,4,5),[1,2])],["a","b","c","d","e"]).show(); spark.createDataFrame([(1,True,date(2025,1,2),datetime(2025,1,2,3,4,5),[1,2])],["a","b","c","d","e"]).printSchema(); spark.createDataFrame([{"a":1,"b":"x"},{"a":2,"b":None}]).show(); spark.createDataFrame([Row(a=1,b=2.5)]).show(); spark.createDataFrame([(1,2)]).show(); spark.range(3).show(); spark.range(3).printSchema()',
"structtype": 's=StructType([StructField("id",IntegerType(),False),StructField("n",StringType(),True)]); d=spark.createDataFrame([(1,"a"),(2,None)],s); d.printSchema(); d.show(); print(d.schema["id"], d.schema.fieldNames(), d.schema.simpleString())',
"particiones": 'print(df.rdd.getNumPartitions(), df.rdd.glom().map(len).collect()); print(sc.parallelize(range(10),3).glom().collect()); print(df.repartition(2).rdd.getNumPartitions(), df.coalesce(1).rdd.getNumPartitions(), sc.defaultParallelism)',
"rdd": 'r=sc.parallelize([("ES",10),("MX",5),("ES",7)]); print(sorted(r.reduceByKey(lambda a,b:a+b).collect()), r.count(), r.first(), r.map(lambda x:x[1]).sum(), r.mapValues(lambda v:v*2).collect(), r.filter(lambda x:x[1]>5).collect(), r.values().reduce(lambda a,b:max(a,b)), r.sortBy(lambda x:x[1]).collect(), sc.parallelize(["a b","c"]).flatMap(lambda s:s.split()).collect(), sc.parallelize(range(5)).take(2)); r.toDF(["p","v"]).show()',
"explotar": 'd=df.groupBy("pais").agg(F.collect_list("id").alias("ids")).orderBy("pais"); d.show(); d.printSchema(); d.select("pais",F.explode("ids").alias("i")).show(); d.select(F.size("ids")).show()',
"sesion": 'print(spark.version, sc.appName, sc.master); s=SparkSession.builder.master("local[3]").appName("otra").getOrCreate(); print(s is spark, s.sparkContext.appName, s.conf.get("spark.app.name"), s.conf.get("spark.master"), sc.defaultParallelism)',
}
ERRORES = {
"col": 'df.select("noexiste")', "col_f": 'df.filter(F.col("impote")>1)', "attr": 'df.foo', "mezcla": 'spark.createDataFrame([(1,100),(2,50.5)],["a","b"])',
"todonulo": 'spark.createDataFrame([(1,None)],["a","b"])', "vacio": 'spark.createDataFrame([],["a"])', "and": 'df.filter((F.col("id")>1) and (F.col("id")<3))',
"agr": 'df.groupBy("pais").agg(F.col("importe"))', "cero": 'df.select(F.col("id")/0).collect()', "castmal": 'df.limit(1).select(F.col("pais").cast("int")).collect()',
"sintaxis": 'df.filter("importe >")', "nocol": 'df.withColumn("x", 1)', "union": 'df.union(df.select("id"))', "tipo": 'spark.createDataFrame([(1,"x")],"a INT, b INT")',
"nonulo": 'spark.createDataFrame([(None,)],StructType([StructField("a",IntegerType(),False)]))', "suelto": 'spark.createDataFrame([1,2],["a"])',
"filtronb": 'df.filter("id + 1")', "itera": '[x for x in F.col("a")]', "sumalista": 'F.sum([1, 2])', "absnum": 'F.abs(-3)', "maxgen": 'F.max(x for x in [1, 2])',
"asterisco": 'exec("from pyspark.sql.functions import *; sum([1.5, 2.5])", {})', "asterisco2": 'exec("from pyspark.sql.functions import *; max(3, 5)", {})', "getitem": 'df["zzz"]',
}
