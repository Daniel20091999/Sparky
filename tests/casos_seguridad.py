"""Casos del bloque 30: resúmenes, HMAC, cifrado AES, binarios, lo que enseñan los planes y lo que no hay en Spark (permisos)."""
_C = r'''import os
K, IV = "0123456789abcdef", F.unhex(F.lit("00" * 12))
def ve(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, x.getCondition() if hasattr(x, "getCondition") else "", " ".join(str(x).split(" SQLSTATE")[0].split("\n"))[:330])
def q(*es):
    for e in es: ve(e, lambda: (lambda d: (d.collect(), d.dtypes[0], d.schema[0].nullable))(spark.sql("select " + e)))
t = spark.createDataFrame([(1, "12345678Z", "Ana"), (2, "87654321X", "Ñico"), (3, None, "Eva")], "id INT, dni STRING, n STRING")
'''
CASOS_SEGURIDAD = {k: _C + v for k, v in {
"b30_binarios": r'''q("hex('ES')", "hex(255)", "hex(-1)", "hex(unhex('0a'))", "hex(null)", "unhex('4553')", "unhex('zz')", "unhex('455')", "base64('hola')", "unbase64('aG9sYQ==')", "unbase64('aG9sYQ')", "unbase64('??')", "cast(unbase64('aG9sYQ==') as string)", "encode('ñ', 'utf-8')", "decode(encode('ñ', 'utf-8'), 'utf-8')",
  "to_binary('4553')", "to_binary('ES', 'utf-8')", "to_binary('zz')", "try_to_binary('zz')", "length(unhex('4553'))", "cast('ES' as binary)", "cast(unhex('ff') as string)", "unhex('4553') = 'ES'", "crc32('ES')", "concat(unhex('45'), unhex('53'))", "concat(unhex('45'), 'S')", "upper(unhex('6573'))", "sha2(unhex('4553'), 256)", "sha2('ES', 100)", "sha('ES')", "md5(unhex('ff'))", "base64(null)", "cast(5 as binary)")
b = t.select("id", F.encode("dni", "utf-8").alias("b"), F.hex("id").alias("h"), F.hex("n").alias("hn")); b.printSchema(); b.show(); b.show(truncate=False); print(b.collect(), b.dtypes); b.groupBy("b").count().orderBy("b").show(); print(b.join(b.select("b"), "b").count())
b.write.mode("overwrite").parquet("bin"); print(sorted(spark.read.parquet("bin").collect()), spark.read.parquet("bin").dtypes); print(spark.createDataFrame([(b"ab",)], "x BINARY").collect(), spark.createDataFrame([(b"ab",)], ["x"]).dtypes); b.select(F.xxhash64("b"), F.hash("b"), F.to_json(F.struct("b")).alias("j")).show(truncate=False)
print(F.hmac("a", "b"), F.aes_encrypt("a", "b"), F.aes_encrypt("a", F.lit("k"), F.lit("ECB")), F.aes_decrypt("a", "b"), F.hex("a"), F.unhex("a"), F.base64("a"), F.unbase64("a"), F.sha2("a", 256))''',
"b30_hmac": r'''q("hex(hmac('clave', 'ES01'))", "hmac('clave', 'ES01')", "hex(hmac('clave', 'ES01', 'sha512'))", "hex(hmac('clave', 'ES01', 'md5'))", "hex(hmac('clave', 'ES01', 'SHA-1'))", "hmac('clave', 'ES01', 'xx')", "hmac(null, 'a')", "hmac('', 'a')", "hmac(5, 'a')", "hmac('clave', 5)")
d = t.select("id", F.hmac(F.lit("clave"), "dni")); d.printSchema(); d.show(); t.select(F.hex(F.hmac(F.lit("clave"), "dni")).alias("h"), F.sha2(F.concat(F.lit("sal"), "dni"), 256).alias("s")).show(truncate=False)
ve("bits", lambda: t.select(F.sha2("dni", 100)).collect()); ve("numero", lambda: t.select(F.hmac(F.lit("k"), "id")).collect()); ve("resumen de numero", lambda: t.select(F.sha2("id", 256)).collect())''',
"b30_aes": r'''q(*(f"hex(aes_encrypt('hola', '{K}', {r}))" for r in ("'GCM', 'DEFAULT', unhex('000000000000000000000000')", "'GCM', 'DEFAULT', unhex('000000000000000000000000'), 'aad'", "'ECB', 'PKCS'", "'ecb'", "'CBC', 'PKCS', unhex('00000000000000000000000000000000')")), f"length(aes_encrypt('hola', '{K}'))", f"cast(aes_decrypt(aes_encrypt('ñandú', '{K}'), '{K}') as string)", f"aes_decrypt(aes_encrypt('hola', '{K}'), 'otraclave1234567')", f"try_aes_decrypt(aes_encrypt('hola', '{K}'), 'otraclave1234567')",
  "aes_encrypt('hola', 'corta')", f"try_aes_decrypt(aes_encrypt('hola', '{K}'), 'corta')", f"aes_encrypt('hola', '{K}', 'XXX')", f"aes_encrypt('hola', '{K}', 'ECB', 'NONE')", f"aes_encrypt(null, '{K}')", "aes_encrypt('hola', null)", f"aes_encrypt(5, '{K}')", f"aes_encrypt('hola', '{K}', 'GCM', 'DEFAULT', '12')", f"aes_encrypt('hola', '{K}', 'ECB', 'PKCS', unhex('000000000000000000000000'))", f"aes_encrypt('hola', '{K}', 'CBC', 'PKCS', '', 'aad')",
  f"aes_decrypt('hola', '{K}')", f"aes_decrypt('hola que tal estas', '{K}')", f"aes_decrypt('hola', '{K}', 'ECB')", f"aes_decrypt(aes_encrypt('hola', '{K}', 'ECB'), 'otraclave1234567', 'ECB')", f"aes_decrypt(aes_encrypt('hola', '{K}', 'GCM', 'DEFAULT', '', 'a'), '{K}', 'GCM', 'DEFAULT', 'b')", f"cast(aes_decrypt(aes_encrypt(repeat('ab', 40), '{K}{K}'), '{K}{K}') as string)", f"cast(aes_decrypt(aes_encrypt(repeat('ab', 40), '{K}{K[:8]}', 'CBC'), '{K}{K[:8]}', 'CBC') as string)")
d = t.withColumn("c", F.base64(F.aes_encrypt("dni", F.lit(K)))); d.printSchema(); print([f.c and len(f.c) for f in d.collect()], d.where("dni is not null").select("c").distinct().count()); d.select(F.aes_decrypt(F.unbase64("c"), F.lit(K)).cast("string").alias("x"), F.aes_decrypt(F.unbase64("c"), F.lit(K))).show()
g = t.withColumn("k", F.when(F.col("id") == 1, F.lit(K)).when(F.col("id") == 2, F.lit(K[::-1]))); g = g.withColumn("c", F.aes_encrypt("n", "k", iv=IV)); g.select("id", F.hex("c")).show(truncate=False); g.withColumn("k", F.when(F.col("id") == 1, F.col("k"))).select("id", F.try_aes_decrypt("c", "k").cast("string").alias("n")).show()
t.select(F.aes_encrypt("dni", F.lit(K), F.lit("ECB"))).show()''',
"b30_planes": r'''t.unpersist(); a = t.select(F.hex(F.hmac(F.lit("clave"), "dni")).alias("h"), F.base64(F.aes_encrypt("dni", F.lit(K))).alias("c"), F.sha2(F.concat(F.lit("sal"), "dni"), 256).alias("s"), F.mask("dni").alias("m")); a.explain(True)
t.select(F.aes_decrypt(F.unbase64("dni"), F.lit(K)).cast("string").alias("d"), F.unhex("n").alias("u"), F.try_aes_decrypt("n", F.lit(K)).alias("e")).explain(True); t.where("dni = '12345678Z'").explain(True)
spark.conf.set("spark.sql.redaction.string.regex", "0x[0-9A-F]{8,}|[0-9]{8}[A-Z]"); a.explain(); t.where("dni = '12345678Z'").explain(True); t.createOrReplaceTempView("v30"); print(spark.sql("explain select id from v30 where dni = '12345678Z'").first()[0]); spark.conf.unset("spark.sql.redaction.string.regex"); t.where("dni = '12345678Z'").explain()''',
"b30_avisos": r'''ve("cast", lambda: t.where("id = 1").select(F.col("dni").cast("int")).collect()); ve("fecha", lambda: t.where("id = 1").select(F.to_date("dni")).collect()); ve("try", lambda: t.select(F.col("dni").try_cast("int")).collect())
for k in ("spark.mi.clave", "spark.mi.password", "spark.mi.secret", "spark.mi.token"): spark.conf.set(k, "x"); print(k, spark.conf.get(k), spark.sql(f"SET {k}").collect())
for s in ("GRANT SELECT ON TABLE t TO ana", "REVOKE SELECT ON TABLE t FROM ana", "CREATE ROLE a", "SHOW ROLES"): ve(s, lambda: spark.sql(s))
print(t.withColumn("dni", F.mask("dni")).collect(), t.first())''',
"b30_uuid": r'''d = spark.range(6).select("id", F.uuid(), F.uuid().alias("b"), F.expr("uuid()").alias("c")); d.printSchema()
u = [r.b for r in d.collect()]; print(len(set(u)), u == [r.b for r in d.collect()], {(len(x), x[14], x[19] in "89ab") for x in u}, d.where("b = c").count())
import re, io, contextlib
s = io.StringIO()
with contextlib.redirect_stdout(s): spark.range(3).withColumn("u", F.uuid()).where("id > 1").explain()
print(re.sub(r"(?<![#0-9])-?[0-9]{6,}", "N", re.sub(r"splits=[0-9]+", "", s.getvalue())))
g = spark.createDataFrame([(1,)], "id INT").withColumn("c", F.aes_encrypt(F.lit("a"), F.lit(K))); h = spark.range(2).select(F.aes_encrypt(F.col("id").cast("string"), F.lit(K)).alias("c"))
print(h.first().c == h.first().c)''',
"b30_etiquetas": r'''from pyspark.sql.types import *
m=lambda d:[(f.name,f.metadata) for f in d.schema]
c=spark.createDataFrame([(1,"12345678Z",5),(2,None,6)],"id INT, dni STRING, n INT").withMetadata("dni",{"personal":True,"nivel":3})
o=spark.createDataFrame([(1,"a")],"id INT, k STRING").withMetadata("k",{"x":"y"})
ve("esq",lambda:m(c)); ve("join",lambda:m(c.join(o,"id"))); ve("izq",lambda:m(c.join(o,"id","left").select("k","dni")))
ve("filtro",lambda:m(c.where("id=1").orderBy("n").limit(1).distinct())); ve("union",lambda:m(c.union(c))); ve("union2",lambda:m(c.union(spark.createDataFrame([(1,"b",2)],"id INT, dni STRING, n INT")))); ve("union3",lambda:m(spark.createDataFrame([(1,"b",2)],"id INT, dni STRING, n INT").union(c)))
ve("grupo",lambda:m(c.groupBy("dni").agg(F.max("n").alias("n"),F.max("dni").alias("mx"),F.count("*").alias("k"))))
ve("alias",lambda:m(c.select(F.col("dni").alias("a"),F.col("n").alias("b",metadata={"q":1}),F.upper("dni").alias("c",metadata={"w":2}),F.col("dni").alias("d",metadata={}))))
ve("cast",lambda:m(c.select(F.col("dni").cast("string"),F.col("dni").cast("binary").alias("z"),F.coalesce("dni",F.lit("")).alias("w"))))
ve("fillna",lambda:m(c.fillna("x"))); ve("dropna",lambda:m(c.dropna())); ve("drop",lambda:m(c.drop("n"))); ve("dedup",lambda:m(c.dropDuplicates(["dni"])))
ve("replace",lambda:m(c.replace("a","b"))); ve("toDF",lambda:m(c.toDF("a","b","c"))); ve("cambia",lambda:m(c.withColumn("dni",F.mask("dni"))))
ve("mal2",lambda:c.withMetadata("dni","x"))
ve("json",lambda:c.schema.json()); ve("repr",lambda:c.schema["dni"]); ve("igual",lambda:c.schema==c.withMetadata("dni",{}).schema)
ve("mano",lambda:m(spark.createDataFrame([("a",)],StructType([StructField("x",StringType(),True,{"personal":True})]))))
ve("cache",lambda:m(c.cache())); c.unpersist()
c.createOrReplaceTempView("vv"); ve("sql",lambda:m(spark.sql("select id, dni, dni as d, upper(dni) u from vv"))); ve("tabla",lambda:m(spark.table("vv")))
c.write.mode("overwrite").parquet("m31"); ve("parquet",lambda:m(spark.read.parquet("m31"))); c.write.mode("overwrite").json("m32"); ve("json",lambda:m(spark.read.json("m32")))
c.write.mode("overwrite").partitionBy("n").parquet("m33"); ve("part",lambda:m(spark.read.parquet("m33")))
spark.sql("DROP TABLE IF EXISTS tm30"); c.write.saveAsTable("tm30"); ve("table",lambda:m(spark.table("tm30"))); spark.sql("DROP TABLE tm30")
ve("add",lambda:StructType().add("a","string",True,{"c":1}).json())
w=__import__("pyspark.sql.window",fromlist=["Window"]).Window
ve("ventana",lambda:m(c.withColumn("k",F.count("*").over(w.partitionBy("dni"))))); ve("printSchema",lambda:c.printSchema())''',
"b30_grupos": r'''p = spark.createDataFrame([("41001", 34, "M"), ("41001", 36, "M"), ("41002", 35, "H"), ("11001", 71, "H"), ("11002", 78, "H"), ("41001", 33, "H")], "cp STRING, edad INT, sexo STRING")
g = p.select(F.rpad(F.substring("cp", 1, 2), 5, "*").alias("cp"), F.concat(F.expr("edad div 10 * 10"), F.lit("-"), F.expr("edad div 10 * 10 + 9")).alias("edad"), "sexo"); g.show(); g.groupBy("cp", "edad").count().orderBy("cp", "edad").show(); p.groupBy(p.columns).count().agg(F.min("count").alias("k")).show(); p.agg(F.approx_count_distinct("cp")).show()''',
}.items()}
# Delta: lo que queda de un cliente borrado. Empieza por b17 para ir con su conector
CASOS_SEGURIDAD["b17_supresion"] = r'''import glob, os, json
def ve(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, str(x).splitlines()[0][:60])
busca = lambda c, x: sorted({"diario" if "_delta_log" in f else "datos" for f in glob.glob(c + "/**", recursive=True) if os.path.isfile(f) and x.encode() in open(f, "rb").read()})
d = spark.createDataFrame([(1, "12345678Z", "Ana"), (2, "87654321X", "Luis"), (3, "11111111H", "Eva")], "id INT, dni STRING, n STRING").coalesce(1)
d.write.format("delta").mode("overwrite").save("cli30"); print([busca("cli30", x) for x in ("12345678Z", "11111111H", "Eva")])
from delta.tables import DeltaTable
t = DeltaTable.forPath(spark, "cli30"); t.delete("id = 3"); lee = lambda v: spark.read.format("delta").option("versionAsOf", v).load("cli30").count()
print(lee(1), lee(0), busca("cli30", "11111111H"), busca("cli30", "Eva")); spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false"); t.vacuum(0); print(busca("cli30", "11111111H"), busca("cli30", "Eva")); ve("ayer", lambda: lee(0))
t.delete("dni = '12345678Z'"); t.vacuum(0); print(busca("cli30", "12345678Z"))
spark.sql("DROP TABLE IF EXISTS cli31"); spark.sql("CREATE TABLE cli31 (id INT, dni STRING, n STRING) USING DELTA TBLPROPERTIES ('delta.dataSkippingStatsColumns' = 'id')"); d.write.format("delta").mode("append").saveAsTable("cli31")
r = spark.sql("DESCRIBE DETAIL cli31").first()["location"]; r = __import__("urllib.parse").parse.unquote(__import__("re").sub("^file:/+", "" if os.name == "nt" else "/", r)); print(os.path.isdir(r), busca(r, "11111111H")); DeltaTable.forName(spark, "cli31").delete("id = 3"); DeltaTable.forName(spark, "cli31").vacuum(0); print(busca(r, "11111111H"), spark.table("cli31").count())
s = [json.loads(l)["add"]["stats"] for f in glob.glob(r + "/_delta_log/*.json") for l in open(f) if '"add"' in l]; print(sorted(s)); spark.conf.unset("spark.databricks.delta.retentionDurationCheck.enabled")'''

CASOS_SEGURIDAD["b17_apuntes"] = r"""import glob, json
from delta.tables import DeltaTable
def ap(r):
    f = sorted(glob.glob(r + "/_delta_log/*.json"))[-1]
    return sorted(json.dumps({k: v for k, v in json.loads(json.loads(l)["add"]["stats"]).items()}, sort_keys=True) for l in open(f, encoding="utf8") if '"add"' in l)
import os
R = os.path.abspath("ap30").replace("\\", "/")
spark.sql(f"CREATE TABLE ap30 (id INT, dni STRING, n INT) USING DELTA LOCATION '{R}' TBLPROPERTIES ('delta.dataSkippingStatsColumns' = 'id, n')")
d = spark.createDataFrame([(1, "a", 10), (2, "b", 20), (3, "c", None)], "id INT, dni STRING, n INT").coalesce(1)
d.write.format("delta").mode("append").save(R); print("append", ap(R))
t = DeltaTable.forPath(spark, R); t.update("id = 2", {"n": "21"}); print("update", ap(R))
t.delete("id = 1"); print("delete", ap(R))
t.alias("t").merge(d.where("id < 3").alias("o"), "t.id = o.id").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute(); print("merge", ap(R))
d.write.format("delta").mode("append").save(R); t.optimize().executeCompaction(); print("optimize", ap(R))
d.write.format("delta").mode("overwrite").save(R); print("overwrite", ap(R))
d.write.format("delta").mode("overwrite").option("replaceWhere", "id > 0").save(R); print("replaceWhere", ap(R))
d.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(R); print("esquema", ap(R))
spark.sql(f"ALTER TABLE ap30 SET TBLPROPERTIES ('delta.dataSkippingStatsColumns' = '`n`')"); d.write.format("delta").mode("append").save(R); print("cambia", ap(R)); spark.sql("DROP TABLE ap30")"""
