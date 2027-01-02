"""Bloques 38 y 39: lo que los proyectos dan por hecho de Spark y no sale en ninguna lección ejecutándose. Los proyectos enteros los ejecutan la teoría y los ejercicios."""
CASOS_PROYECTO = {
    "b38_columnas_cambiadas": '''
import os, tempfile
d = tempfile.mkdtemp().replace("\\\\", "/")
for n, t in (("a.csv", "id;tipo;importe\\n1;abono;5,00\\n"), ("b.csv", "id;importe;tipo\\n2;7,00;cargo\\n")):
    with open(d + "/" + n, "w") as f: f.write(t)
t = spark.read.option("sep", ";").option("header", True).csv(d)
print(sorted(map(tuple, t.select("id", "tipo", "importe").collect())) in ([("1", "abono", "5,00"), ("2", "7,00", "cargo")], [("1", "5,00", "abono"), ("2", "cargo", "7,00")]))
''',
    "b38_marcas": '''
import tempfile
d = tempfile.mkdtemp().replace("\\\\", "/")
for n, t in (("1", '{"dia": "2026-03-27", "arranque": true}'), ("2", '{"dia": "2026-03-30", "buenos": 7, "saldos": {"EUR": "5.10"}}')):
    with open(d + "/" + n + ".json", "w") as f: f.write(t)
t = spark.read.json(d)
t.printSchema()
t.where("arranque IS NULL").select("dia", "buenos", "saldos.EUR").show()
''',
    "b38_particiones_distintas": '''
import tempfile
d = tempfile.mkdtemp().replace("\\\\", "/")
spark.createDataFrame([(1,)], "id INT").write.parquet(d + "/dia=2026-03-27")
spark.createDataFrame([(2, "x")], "id INT, motivo STRING").write.parquet(d + "/dia=2026-03-30")
t = spark.read.option("mergeSchema", True).parquet(d)
t.printSchema(); t.orderBy("id").show()
''',
    "b38_importes": '''
t = spark.createDataFrame([("1.250,40",), ("1250.40",), ("12,5",), (" 75,40 ",), ("-1.000,00",), ("1.25,40",), ("",), (None,)], "x STRING")
x = F.trim("x")
t.select("x", F.when(x.rlike(r"^-?(\\d+|\\d{1,3}(\\.\\d{3})+),\\d{2}$"), F.translate(x, ",.", ".")).cast("decimal(18,2)").alias("d")).show()
''',
    "b39_lote_que_se_repite": '''
import os, tempfile
from pyspark.errors import StreamingQueryException
d = tempfile.mkdtemp().replace("\\\\", "/"); os.makedirs(d + "/e")
with open(d + "/e/1.txt", "w") as f: f.write("a\\nb\\n")
vistos = []
def lote(df, n):
    vistos.append((n, sorted(x.value for x in df.collect())))
    if len(vistos) == 1: raise ConnectionError("se ha ido la luz")
def lanzar():
    q = spark.readStream.text(d + "/e").writeStream.foreachBatch(lote).option("checkpointLocation", d + "/c").trigger(availableNow=True).start()
    try: q.awaitTermination()
    except StreamingQueryException as e: print("cae", "se ha ido la luz" in str(e), q.isActive, q.exception() is not None)
def numeros(c): return sorted(int(n) for n in os.listdir(d + "/c/" + c) if n.isdigit())
lanzar(); print(numeros("offsets"), numeros("commits") if os.path.isdir(d + "/c/commits") else [])
lanzar(); print(numeros("offsets"), numeros("commits"))
lanzar(); print(vistos)
''',
    "b39_particiones_del_estado": '''
import os, tempfile
d = tempfile.mkdtemp().replace("\\\\", "/"); os.makedirs(d + "/e")
antes = spark.conf.get("spark.sql.shuffle.partitions")
for n, p in ((1, 3), (2, 5)):
    with open(f"{d}/e/{n}.txt", "w") as f: f.write("a\\nb\\n")
    spark.conf.set("spark.sql.shuffle.partitions", p)
    q = (spark.readStream.text(d + "/e").groupBy("value").count().writeStream.outputMode("complete").foreachBatch(lambda df, n: print(sorted(map(tuple, df.collect()))))
         .option("checkpointLocation", d + "/c").trigger(availableNow=True).start())
    q.awaitTermination()
spark.conf.set("spark.sql.shuffle.partitions", antes)
''',
    "b39_archivo_sin_control": '''
import os, shutil, tempfile
d = tempfile.mkdtemp().replace("\\\\", "/"); os.makedirs(d + "/e")
with open(d + "/e/1.txt", "w") as f: f.write("a\\nb\\n")
def lanzar():
    spark.readStream.text(d + "/e").writeStream.format("delta").option("checkpointLocation", d + "/c").trigger(availableNow=True).start(d + "/t").awaitTermination()
    print(spark.read.format("delta").load(d + "/t").count())
lanzar(); lanzar(); shutil.rmtree(d + "/c"); lanzar()
''',
}
