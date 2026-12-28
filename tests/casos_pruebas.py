"""Casos del bloque 28: assertDataFrameEqual y assertSchemaEqual, y lo que hace falta para probar con pytest."""
_C = r'''import re, datetime as dt, inspect
from decimal import Decimal
from pyspark.sql import Row
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
def ve(n, *a, f=assertDataFrameEqual, **k):
    try: print(n, "=>", f(*a, **k))
    except Exception as x: print(n, "!!", type(x).__name__, x.getCondition() if hasattr(x, "getCondition") else "", "\n" + re.sub(r"\x1b\[\d+m", "", str(x)).split(" SQLSTATE")[0].split(" SQLSTATE")[0])
T = lambda filas, esq="cuenta STRING, importe DOUBLE": spark.createDataFrame(filas, esq)
a = T([("ES01", 1.8), ("ES02", 0.2), ("ES03", None)])
'''
CASOS_PRUEBAS = {k: _C + v for k, v in {
"b28_filas": r'''ve("igual", a, a); ve("otro orden", a, T([("ES03", None), ("ES02", 0.2), ("ES01", 1.8)])); ve("con orden", a, T([("ES03", None), ("ES02", 0.2), ("ES01", 1.8)]), checkRowOrder=True)
ve("un valor", a, T([("ES01", 1.8), ("ES02", 0.3), ("ES03", None)])); ve("falta", a, T([("ES01", 1.8), ("ES03", None)])); ve("sobra", a, T([("ES01", 1.8), ("ES02", 0.2), ("ES025", 7.0), ("ES03", None)])); ve("falta con orden", a, T([("ES01", 1.8), ("ES03", None)]), checkRowOrder=True)
ve("vacias", T([]), T([])); ve("contra vacia", a, T([])); ve("vacia contra", T([]), a); ve("repetida", T([("A", 1.0), ("A", 1.0)]), T([("A", 1.0)])); ve("nulo", a, T([("ES01", 1.8), ("ES02", 0.2), ("ES03", 0.0)])); ve("todo mal", a, T([("X", 1.0), ("Y", 2.0), ("Z", 3.0)]))
ve("cambia de sitio", T([("B", 1.0), ("C", 1.0)]), T([("A", 1.0), ("B", 1.0)]))''',
"b28_filas_opciones": r'''g = T([(f"ES{i:02}", float(i)) for i in range(12)]); h = T([(f"ES{i:02}", float(i if i % 4 else -i - 1)) for i in range(12)])
ve("todas", g, h); ve("solo distintas", g, h, showOnlyDiff=True); ve("max 1", g, h, maxErrors=1); ve("max 2 distintas", g, h, maxErrors=2, showOnlyDiff=True); ve("max 0", g, h, maxErrors=0)
def datos(**k):
    try: assertDataFrameEqual(g, h, **k)
    except AssertionError as e: print(e.data)
datos(); datos(includeDiffRows=True); datos(includeDiffRows=True, maxErrors=1); ve("solo distintas, falta", g, h.where("cuenta < 'ES09'"), showOnlyDiff=True); ve("max, falta", g, h.where("cuenta < 'ES09'"), maxErrors=2)''',
"b28_tolerancia": r'''x = T([("A", 0.1 + 0.2)]); ve("suma", x, T([("A", 0.3)])); ve("exacta", x, T([("A", 0.3)]), rtol=0, atol=0); ve("cent", T([("A", 100000.01)]), T([("A", 100000.0)])); ve("dos cent", T([("A", 1000.02)]), T([("A", 1000.0)])); ve("millon", T([("A", 1000001.0)]), T([("A", 1000000.0)])); ve("millon estricto", T([("A", 1000001.0)]), T([("A", 1000000.0)]), rtol=0, atol=0.005)
ve("cero", T([("A", 1e-9)]), T([("A", 0.0)])); ve("cero no", T([("A", 1e-7)]), T([("A", 0.0)])); ve("atol", T([("A", 1.004)]), T([("A", 1.0)]), rtol=0, atol=0.01); D = "c STRING, v DECIMAL(12,2)"
ve("decimal", T([("A", Decimal("100000.01"))], D), T([("A", Decimal("100000.00"))], D)); ve("decimal mal", T([("A", Decimal("1000.02"))], D), T([("A", Decimal("1000.00"))], D)); ve("decimal exacto", T([("A", Decimal("100000.01"))], D), T([("A", Decimal("100000.00"))], D), rtol=0, atol=0)
ve("nan", T([("A", float("nan"))]), T([("A", float("nan"))])); ve("nan y uno", T([("A", float("nan"))]), T([("A", 1.0)])); ve("nan y nulo", T([("A", float("nan"))]), T([("A", None)])); ve("inf", T([("A", float("inf"))]), T([("A", float("inf"))])); ve("lista", T([(1, [0.1 + 0.2])], "i INT, v ARRAY<DOUBLE>"), T([(1, [0.3])], "i INT, v ARRAY<DOUBLE>")); ve("mapa", T([(1, {"a": 1.0})], "i INT, v MAP<STRING,DOUBLE>"), T([(1, {"a": 1.0, "b": 2.0})], "i INT, v MAP<STRING,DOUBLE>")); ve("struct", T([(1, (1, 0.1 + 0.2))], "i INT, v STRUCT<a: INT, b: DOUBLE>"), T([(1, (1, 0.3))], "i INT, v STRUCT<a: INT, b: DOUBLE>"))
ve("fecha", T([(dt.date(2026, 1, 15),)], "d DATE"), T([(dt.date(2026, 1, 16),)], "d DATE"))''',
"b28_esquema": r'''ve("tipo", T([(1,)], "n INT"), T([(1,)], "n BIGINT")); ve("nombre", T([(1,)], "n INT"), T([(1,)], "m INT")); ve("de mas", T([(1, 2)], "n INT, m INT"), T([(1,)], "n INT")); ve("orden cols", T([(1, "a")], "n INT, t STRING"), T([("a", 1)], "t STRING, n INT")); ve("orden cols si", T([(1, "a")], "n INT, t STRING"), T([("a", 1)], "t STRING, n INT"), ignoreColumnOrder=True)
ve("nulos", T([(1,)], "n INT NOT NULL"), T([(1,)], "n INT")); ve("nulos no", T([(1,)], "n INT NOT NULL"), T([(1,)], "n INT"), ignoreNullable=False); ve("sin nombre", T([(1,)], "n INT"), T([(1,)], "m INT"), ignoreColumnName=True); ve("sin nombre mal", T([(1,)], "n INT"), T([(2,)], "m INT"), ignoreColumnName=True)
ve("sin tipo", T([(1, 2.0)], "n INT, d DOUBLE"), T([(1, 2)], "n BIGINT, d INT"), ignoreColumnType=True); ve("sin tipo mal", T([(1, 2.5)], "n INT, d DOUBLE"), T([(1, 2)], "n BIGINT, d INT"), ignoreColumnType=True); ve("decimal", T([(Decimal("1.00"),)], "d DECIMAL(10,2)"), T([(Decimal("1.00"),)], "d DECIMAL(12,2)")); ve("esquema antes que filas", T([(1,)], "n INT"), T([(9,)], "n BIGINT"))
S = lambda x: T([], x).schema; E = lambda n, *q, **k: ve(n, *q, f=assertSchemaEqual, **k)
E("bien", S("a INT, b STRING"), S("a INT, b STRING")); E("lista", S("a ARRAY<INT>"), S("a ARRAY<BIGINT>")); E("dentro", S("a STRUCT<x: INT>"), S("a STRUCT<y: INT>")); E("nulo", S("a INT NOT NULL"), S("a INT")); E("nulo no", S("a INT NOT NULL"), S("a INT"), ignoreNullable=False); E("orden", S("a INT, b STRING"), S("b STRING, a INT")); E("orden si", S("a INT, b STRING"), S("b STRING, a INT"), ignoreColumnOrder=True); E("nombre", S("a INT"), S("b INT"), ignoreColumnName=True)
E("no es", "a INT", S("a INT")); E("no es 2", S("a INT"), None)''',
"b28_listas": r'''ve("lista", a, [Row(cuenta="ES01", importe=1.8), Row(cuenta="ES02", importe=0.2), Row(cuenta="ES03", importe=None)]); ve("lista mal", a, [Row(cuenta="ES01", importe=1.8)]); ve("dos listas", [Row(a=1)], [Row(a=1)]); ve("dos listas mal", [Row(a=1)], [Row(a=2)]); ve("tuplas", a, [("ES01", 1.8), ("ES02", 0.2), ("ES03", None)]); ve("tuplas bien?", T([(1, "a")], "n INT, t STRING"), [(1, "a")]); ve("otro nombre", T([(1,)], "n INT"), [Row(m=1)]); ve("tipo", T([(1,)], "n INT"), [Row(n=1.0)]); ve("tipo 2", T([(1.0,)], "n DOUBLE"), [Row(n=1)])
ve("texto", a, "hola"); ve("texto 2", "hola", a); ve("nada", a, None); ve("nada 2", None, a); ve("nadas", None, None); ve("diccionario", a, {"a": 1}); print(*[[(k, p.default if p.default is not p.empty else "-") for k, p in inspect.signature(f).parameters.items()] for f in (assertDataFrameEqual, assertSchemaEqual)], sep="\n")
try: assertDataFrameEqual(a, T([]))
except AssertionError as e: print(isinstance(e, __import__("pyspark").errors.PySparkException), type(e).__module__)
print(T([(1, "a")], "n INT, t STRING").collect() == [(1, "a")], T([(1,)], "n INT").first() == Row(n=1), T([(1,)], "n INT").first() == Row(m=1), a.schema == T([], "cuenta STRING, importe DOUBLE").schema, a.isStreaming)
try: 1 / 0
except ZeroDivisionError: pass
try: a.select("nada")
except Exception as e: print(type(e).__module__, type(e).__name__)
print(type(spark).__module__)''',
"b28_sintetico": r'''n = spark.range(1000).select(F.concat(F.lit("ES"), F.lpad(F.col("id") % 50, 4, "0")).alias("cuenta"), F.round(F.rand(7) * 1000, 2).alias("importe"), F.date_add(F.lit("2026-01-01"), (F.col("id") % 31).cast("int")).alias("dia"), F.when(F.rand(8) < 0.05, None).otherwise(F.lit("nomina")).alias("tipo"))
n.orderBy("importe").show(3); print(n.count(), n.dtypes); n.agg(F.round(F.sum("importe"), 2).alias("suma"), F.min("importe"), F.max("importe"), F.count("tipo"), F.countDistinct("cuenta")).show(); print(n.where("id is null").count() if "id" in n.columns else "sin id"); assertDataFrameEqual(n, n)
spark.range(6).select("id", F.element_at(F.array(F.lit("a"), F.lit("b"), F.lit("c")), (F.col("id") % 3 + 1).cast("int")).alias("t"), F.round(F.randn(3), 9).alias("g")).show(truncate=False); spark.range(5).select(F.sequence(F.lit(1), F.col("id") + 1).alias("s")).select(F.explode("s").alias("x")).groupBy("x").count().orderBy("x").show()''',
}.items()}
