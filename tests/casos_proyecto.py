"""Bloque 38: lo que el proyecto da por hecho de Spark y no sale en ninguna lección ejecutándose. El proyecto entero lo ejecutan la teoría y los ejercicios."""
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
}
