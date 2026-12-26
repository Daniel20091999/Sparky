"""Casos del bloque 24: con qué pieza se hace cada join, las pistas y la poda dinámica de particiones."""
from casos_planes import _P
_J = _P + r'''
def pieza(d, **k):
    b = io.StringIO()
    with con(**k), contextlib.redirect_stdout(b): d().explain()
    return " | ".join(l.strip(" +-:")[:150] for l in limpio(b.getvalue()).splitlines() if re.search(r"Join |Cartesian", l))
def intenta(f):
    try: print(f())
    except Exception as e: print(type(e).__name__, str(e).split(" SQLSTATE")[0])
TIPOS, PISTAS = ["inner", "left", "right", "full", "semi", "anti"], ["broadcast", "merge", "shuffle_hash", "shuffle_replicate_nl"]
if not os.path.exists("planes/cal"):
    x = spark.createDataFrame([(i, f"ES{i % 5:02d}", f"2026-12-0{i % 4 + 1}", i * 1.5, i % 3) for i in range(24)], "id INT, cuenta STRING, dia STRING, importe DOUBLE, zona INT").withColumn("dia", F.to_date("dia"))
    x.write.partitionBy("dia").parquet("planes/movd"); x.write.partitionBy("zona").parquet("planes/movz")
    k_ = spark.createDataFrame([(f"2026-12-0{i}", "festivo" if i == 2 else "normal", i == 2, i) for i in range(1, 5)], "dia STRING, tipo STRING, esf BOOLEAN, n INT").withColumn("dia", F.to_date("dia")); k_.write.parquet("planes/cal")
    spark.createDataFrame([(0, "Norte"), (1, "Sur"), (2, "Este")], "zona INT, nombre STRING").write.parquet("planes/zonas")
md, mz, cal, zo = (spark.read.parquet("planes/" + x) for x in ("movd", "movz", "cal", "zonas"))
fes = cal.filter("tipo = 'festivo'")
'''
CASOS_JOINS = {
"b24_pistas": _J + r'''
for t in TIPOS:
    for h in PISTAS: print(t, h, pieza(lambda: m.join(c.hint(h), "cuenta", t)), "//", pieza(lambda: m.hint(h).join(c, "cuenta", t)))
for a in PISTAS:
    for b in PISTAS: print(a, b, pieza(lambda: m.hint(a).join(c.hint(b), "cuenta")), "//", pieza(lambda: m.hint(a).join(c.hint(b), "cuenta", "left")))
''',
"b24_pistas_sin_igualdad": _J + r'''
for t in TIPOS:
    print(t, pieza(lambda: m.join(c, m.cuenta < c.cuenta, t)), "//", pieza(lambda: m.join(c, m.cuenta < c.cuenta, t), autoBroadcastJoinThreshold=-1))
    for h in PISTAS: print(t, h, pieza(lambda: m.join(c.hint(h), m.cuenta < c.cuenta, t)), "//", pieza(lambda: m.hint(h).join(c, m.cuenta < c.cuenta, t)))
''',
"b24_pistas_sql": _J + r'''
for h in ["BROADCAST(c)", "MAPJOIN(c)", "MERGE(c)", "SHUFFLE_MERGE(c)", "MERGEJOIN(m)", "SHUFFLE_HASH(c)", "shuffle_hash(m)", "SHUFFLE_REPLICATE_NL(c)", "BROADCAST(x)", "MERGE(m, c)", "MERGE(c), BROADCAST(c)", "BROADCAST(c), MERGE(m, c)", "SHUFFLE_HASH(c), MERGE(m)", "NADA(c)", "BROADCAST(m), BROADCAST(c)"]:
    print(h, pieza(lambda: spark.sql(f"SELECT /*+ {h} */ m.importe, c.edad FROM movs m JOIN cli c ON m.cuenta = c.cuenta")))
for x in (lambda: c.hint("merge").hint("broadcast"), lambda: c.hint("broadcast").hint("merge"), lambda: c.hint("merge").filter("edad > 1"), lambda: c.hint("shuffle_hash").select("cuenta"), lambda: c.hint("SHUFFLE_HASH"), lambda: c.hint("nada"), lambda: c.hint("shuffle_hash").alias("z")): print(pieza(lambda: m.join(x(), "cuenta")))
for h in PISTAS: m.join(c.hint(h), "cuenta").groupBy("cuenta").count().orderBy("cuenta").show()
''',
"b24_shuffle_hash": _J + r'''
q = lambda: m.join(c.hint("shuffle_hash"), "cuenta")
for modo in (False, True, "formatted"): ve(q, modo)
ve(q, False, adaptive_enabled=False)
for t in ("left", "full", "semi"): ve(lambda: m.join(c.hint("shuffle_hash"), "cuenta", t), False, adaptive_enabled=False)
ve(lambda: q().groupBy("cuenta").count(), False); ve(lambda: q().orderBy("cuenta"), False)
ve(lambda: m.join(c.hint("shuffle_hash"), ["cuenta"]).select("cuenta", "edad").where("importe > 5"), False)
ve(lambda: m.join(c.hint("shuffle_replicate_nl"), "cuenta"), False); ve(lambda: m.join(c.hint("shuffle_replicate_nl"), "cuenta"), "formatted")
ve(lambda: spark.sql("SELECT /*+ SHUFFLE_HASH(c) */ m.importe FROM movs m JOIN cli c ON m.cuenta = c.cuenta"))
ve(lambda: spark.sql("SELECT /*+ MERGE(c, m) */ m.importe FROM movs m JOIN cli c ON m.cuenta = c.cuenta"))
''',
"b24_preferencia": _J + r'''
grande = lambda: m.union(m).union(m).union(m)
for a, b in ((m, c), (c, m)):
    for t in ("inner", "left", "right", "semi"): print(t, pieza(lambda: a.join(b, "cuenta", t), join_preferSortMergeJoin=False, autoBroadcastJoinThreshold=-1))
for k in "join.preferSortMergeJoin adaptive.skewJoin.enabled adaptive.skewJoin.skewedPartitionFactor adaptive.skewJoin.skewedPartitionThresholdInBytes adaptive.forceOptimizeSkewedJoin adaptive.localShuffleReader.enabled adaptive.maxShuffledHashJoinLocalMapThreshold optimizer.dynamicPartitionPruning.enabled optimizer.dynamicPartitionPruning.reuseBroadcastOnly shuffledHashJoinFactor exchange.reuse autoBroadcastJoinThreshold broadcastTimeout maxBroadcastTableSize adaptive.nonEmptyPartitionRatioForBroadcastJoin".split(): intenta(lambda: k + " " + spark.conf.get("spark.sql." + k))
print(spark.conf.get("spark.sql.adaptive.autoBroadcastJoinThreshold", None))
''',
"b24_poda": _J + r'''
q = lambda: md.join(fes, "dia")
for modo in (False, True, "formatted"): ve(q, modo)
ve(lambda: fes.join(md, "dia"), False); ve(lambda: q().groupBy("cuenta").agg(F.sum("importe").alias("t")), False); ve(lambda: q().select("importe"), False); ve(lambda: q().select("importe"), "formatted")
ve(lambda: md.where("importe > 5").join(fes, "dia"), False); ve(lambda: md.where("dia > '2026-12-01'").join(fes, "dia"), False)
ve(lambda: md.join(fes, md.dia == fes.dia), False)
ve(lambda: md.join(cal.where("n IN (1, 2)"), "dia"), False); ve(lambda: md.join(cal.where("n > 1 AND tipo = 'festivo'"), "dia"), False); ve(lambda: md.join(cal.where("n > 2 OR tipo = 'festivo'"), "dia"), False)
''',
"b24_poda_tipos": _J + r'''
for t in ("left", "right", "semi", "anti", "full"): ve(lambda: md.join(fes, "dia", t), False)
for t in ("left", "right", "semi", "anti"): ve(lambda: fes.join(md, "dia", t), False)
''',
"b24_sin_poda": _J + r'''
ve(lambda: md.join(cal, "dia"), False); ve(lambda: md.join(cal.where("esf"), "dia"), False); ve(lambda: md.join(cal.where("esf = true"), "dia"), False); ve(lambda: md.join(cal.where("tipo IS NOT NULL"), "dia"), False)
ve(lambda: md.join(fes, "dia"), False, optimizer_dynamicPartitionPruning_enabled=False)
ve(lambda: md.join(cal.where("tipo != 'normal'"), "dia"), False)
''',
"b24_poda_otras": _J + r'''
q = lambda: md.join(fes, "dia")
ve(q, False, adaptive_enabled=False); ve(lambda: q().groupBy("cuenta").count(), False, adaptive_enabled=False); ve(q, "formatted", adaptive_enabled=False)
ve(lambda: md.join(fes.hint("merge"), "dia"), False); ve(q, False, autoBroadcastJoinThreshold=-1); ve(q, False, autoBroadcastJoinThreshold=-1, adaptive_enabled=False); ve(lambda: md.join(fes.hint("shuffle_hash"), "dia"), False)
ve(lambda: mz.join(zo.where("nombre = 'Sur'"), "zona"), False); ve(lambda: mz.join(zo.where("nombre = 'Sur'"), "zona").groupBy("nombre").agg(F.sum("importe").alias("t")), False)
md.createOrReplaceTempView("md"); cal.createOrReplaceTempView("cal")
ve(lambda: spark.sql("SELECT m.importe, k.tipo FROM md m JOIN cal k ON m.dia = k.dia WHERE k.tipo = 'festivo'"))
ve(lambda: spark.sql("SELECT importe FROM md WHERE dia IN (SELECT dia FROM cal WHERE tipo = 'festivo')"))
ve(lambda: spark.sql("SELECT /*+ BROADCAST(k) */ m.importe FROM md m JOIN cal k ON m.dia = k.dia WHERE k.tipo = 'festivo'"), False)
ve(lambda: md.join(F.broadcast(fes.select("dia")), "dia"), False); ve(lambda: md.join(F.broadcast(fes.groupBy("dia").agg(F.max("n").alias("n"))), "dia"), False)
''',
}
