"""Casos del bloque 33: ventanas, marcas de agua, repetidos, joins entre flujos, estado propio y vigilancia."""
_F = r'''import os, json, time, shutil, re, warnings, datetime as dt
warnings.simplefilter("ignore"); X = "CARPETA"; shutil.rmtree(X, ignore_errors=True); RELOJ = [time.time() - 10000]; D = "2026-01-05 "; E = "id INT, cuenta STRING, hora TIMESTAMP, importe INT"
def corta(x):
    s = str(x)
    if "STREAM_FAILED" not in s[:30]: return s.split(" SQLSTATE")[0].strip().split("\n")[0][:300]
    s = s.split("terminated with exception:")[1].split("=== Streaming")[0]; ls = [l.strip() for l in s.split("\n") if re.match(r"\s*[\w.]*(Error|Exception)\b", l)]
    return (ls[-1] if ls else s.strip().split("\n")[0]).split(" SQLSTATE")[0].split("event time columns:")[0][:300]
def prueba(n, f):
    try: print(n, "=>", f())
    except Exception as x: print(n, "!!", type(x).__name__, corta(x))
def esc(n, *fs, c="ent"):
    RELOJ[0] += 10; r = f"{X}/{c}/{n}"; os.makedirs(os.path.dirname(r), exist_ok=True)
    with open(r, "w") as x: x.write("".join(f.replace("@", D) + "\n" for f in fs))
    os.utime(r, (RELOJ[0], RELOJ[0]))
def flujo(c="ent", e=E, **o): return spark.readStream.schema(e).options(**{"maxFilesPerTrigger": 1, **o}).csv(f"{X}/{c}")
def fija(c="ent", e=E): return spark.read.schema(e).csv(f"{X}/{c}")
def ve(v): return v if v is None or isinstance(v, (int, str, float)) else str(v).replace("2026-01-05 ", "").replace("datetime.datetime", "")
def filas(d): return sorted((tuple(ve(v) for v in f) for f in d.collect()), key=str)
def lotes(d, modo="append", ops=True, **o):
    r = {}; q = d.writeStream.outputMode(modo).options(**o).foreachBatch(lambda x, i: r.update({i: filas(x)})).trigger(availableNow=True).start(); q.awaitTermination(150)
    return "".join(f"\n  {p.batchId} {p.eventTime.get('watermark', '')[11:16]} {r.get(p.batchId)} {[(z.operatorName, z.numRowsTotal, z.numRowsUpdated, z.numRowsRemoved, z.numRowsDroppedByWatermark) for z in p.stateOperators] if ops else ''}" for p in q.recentProgress)
def fin():
    for q in spark.streams.active: q.stop()
    spark.streams.resetTerminated()
'''
_A = r'''esc("1.csv", "1,A,@10:01:00,10", "2,B,@10:04:00,20"); esc("2.csv", "4,A,@10:31:00,1"); esc("3.csv", "5,A,@10:02:00,7", "6,A,@10:03:00,8", "7,B,@10:03:00,9", "8,A,@10:32:00,1", "8,A,@10:20:00,1")
esc("4.csv", "9,A,@10:02:00,70", "10,A,@10:03:00,80", "11,B,@10:03:00,90", "8,A,@10:33:00,1"); esc("5.csv", "12,A,@10:50:00,2", "1,A,@10:01:00,10"); esc("6.csv", "13,A,@10:51:00,2", "2,B,@10:04:00,20", "4,A,@10:31:00,1", "4,A,@10:52:00,1")
m = flujo(); w = m.withWatermark("hora", "10 minutes"); s = fija(); V = F.window("hora", "10 minutes")
def suma(d, *k): return d.groupBy(*k).agg(F.sum("importe").alias("t"))
'''
_J = r'''P = "id INT, cuenta STRING, hp TIMESTAMP, importe INT"; R = "ref INT, hc TIMESTAMP"
esc("1.csv", "1,A,@10:00:00,10", "2,B,@10:02:00,20", c="pag"); esc("2.csv", "3,C,@10:10:00,30", c="pag"); esc("3.csv", "4,D,@10:40:00,40", c="pag"); esc("4.csv", "5,E,@11:30:00,50", c="pag")
esc("1.csv", "1,@10:03:00", c="con"); esc("2.csv", "3,@10:12:00", "3,@10:13:00", c="con"); esc("3.csv", "2,@10:41:00", "9,@10:42:00", c="con"); esc("4.csv", "5,@11:31:00", "4,@10:42:00", c="con")
p = flujo("pag", P); c = flujo("con", R); pw = p.withWatermark("hp", "10 minutes"); cw = c.withWatermark("hc", "20 minutes"); K = F.expr("id = ref"); H = F.expr("id = ref AND hc >= hp AND hc <= hp + INTERVAL 15 MINUTES")
'''
_E = r'''from pyspark.sql import Row
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle, TwsTester
esc("1.csv", "1,A,@10:01:00,10", "2,B,@10:04:00,20", "3,A,@10:02:00,5"); esc("2.csv", "4,A,@10:31:00,1", "4,C,@10:31:00,1"); esc("3.csv", "5,A,@10:52:00,7", "6,B,@10:05:00,7"); esc("4.csv", "7,B,@11:52:00,7")
m = flujo(); w = m.withWatermark("hora", "10 minutes"); S = "cuenta STRING, n INT, t BIGINT"; ROCKS = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
class Cuenta(StatefulProcessor):
    def init(self, h): self.n = h.getValueState("n", "n INT, t BIGINT")
    def handleInputRows(self, key, rows, tv):
        n, t = self.n.get() or (0, 0)
        for r in rows: n += 1; t += r.importe
        self.n.update((n, t)); yield Row(cuenta=key[0], n=n, t=t)
def tws(p, e, modo="Update", tiempo="None", d=None): return lotes((d or m).groupBy("cuenta").transformWithState(p, e, modo, tiempo), modo.lower())
'''
_N = {
"b33_ventanas": _A + r'''for k in ("append", "update", "complete"): prueba("sin " + k, lambda: lotes(suma(m, V, "cuenta"), k)); prueba("con " + k, lambda: lotes(suma(w, V, "cuenta"), k))
print(suma(m, V, "cuenta").schema.simpleString()); suma(s, V).printSchema(); suma(s, V, "cuenta").orderBy("window", "cuenta").show(50, False)
for n, a in {"desliza": ("10 minutes", "5 minutes"), "empieza": ("1 hour", None, "15 minutes"), "dia": ("1 day",), "dia Madrid": ("1 day", None, "23 hours"), "semana": ("1 week",), "mes": ("1 month",), "mala": ("diez",), "al reves": ("5 minutes", "10 minutes"), "90": ("90 minutes",), "larga": ("1 hour 30 minutes",), "cero": ("0 minutes",)}.items(): prueba(n, lambda: filas(s.groupBy(F.window("hora", *a)).count()))
prueba("texto", lambda: s.groupBy(F.window("importe", "5 minutes")).count()); prueba("dos", lambda: s.groupBy(F.window("hora", "10 minutes"), F.window("hora", "5 minutes")).count().count()); prueba("nulo", lambda: spark.sql("select cast(null as timestamp) h union all select timestamp'2026-01-05 10:00:00' h").groupBy(F.window("h", "5 minutes")).count().show(5, False))
s.select("id", F.window("hora", "10 minutes", "5 minutes").alias("v")).select("id", "v.start", "v.end").orderBy("id", "start").show(6, False); s.withColumn("v", V).where("id < 5").orderBy("id").show(5, False); suma(s, V).select(F.date_format("window.start", "HH:mm").alias("desde"), "t", F.window_time("window").alias("wt")).orderBy("desde").show(9, False)
s.createOrReplaceTempView("s"); spark.sql("select window(hora, '10 minutes').start i, sum(importe) t from s group by window(hora, '10 minutes') order by 1").show(50, False); spark.sql("select window.start i, count(*) from s group by window(hora, '10 minutes', '5 minutes') order by 1").show(50, False); print(suma(s, V, "cuenta").drop("window").columns, F.window("hora", "10 minutes", "5 minutes", "1 minute")); fin()''',
"b33_marcas": _A + r'''prueba("tarde update", lambda: lotes(suma(w, V), "update")); prueba("por hora", lambda: lotes(w.groupBy("hora").count())); prueba("sin hora append", lambda: lotes(suma(w, "cuenta"))); prueba("sin hora update", lambda: lotes(suma(w, "cuenta"), "update")); prueba("sin hora complete", lambda: lotes(suma(w, "cuenta"), "complete")); prueba("solo marca", lambda: lotes(w))
prueba("lote", lambda: s.withWatermark("hora", "1 hour").count()); prueba("texto", lambda: m.withWatermark("cuenta", "10 minutes").columns); prueba("mala", lambda: m.withWatermark("hora", "diez")); prueba("numero", lambda: m.withWatermark("hora", 10)); prueba("vacia", lambda: m.withWatermark("hora", ""))
prueba("desliza", lambda: lotes(suma(w, F.window("hora", "10 minutes", "5 minutes")))); prueba("columna antes", lambda: lotes(w.withColumn("v", V).groupBy("v").count())); prueba("truncada", lambda: lotes(w.groupBy(F.date_trunc("hour", "hora").alias("h")).count())); prueba("encadenada", lambda: lotes(suma(w, V, "cuenta").groupBy(F.window(F.window_time("window"), "20 minutes")).agg(F.max("t").alias("x"))))
C = X + "/c"; q = w.groupBy(V).count().writeStream.format("noop").option("checkpointLocation", C).trigger(once=True).start(); q.awaitTermination(60); print("once", [(p.batchId, p.numInputRows) for p in q.recentProgress]); prueba("tras once", lambda: lotes(w.groupBy(V).count(), checkpointLocation=C)); esc("7.csv", "20,A,@10:02:00,1", "21,A,@11:22:00,1"); prueba("con dato", lambda: lotes(w.groupBy(V).count(), checkpointLocation=C)); fin()''',
"b33_sesiones": _A + r'''Z = F.session_window("hora", "5 minutes")
for k in ("append", "complete", "update"): prueba("sesion " + k, lambda: lotes(suma(w, "cuenta", Z), k))
prueba("sin marca", lambda: lotes(suma(m, "cuenta", Z), "complete")); prueba("en lote", lambda: suma(s, "cuenta", Z).orderBy("cuenta", "session_window").show(20, False)); prueba("global", lambda: filas(suma(s, Z))); prueba("con nombre", lambda: s.groupBy("cuenta", Z.alias("z")).agg(F.count("*").alias("n")).select("cuenta", "z.start", "z.end", "n").orderBy("cuenta", "start").show())
prueba("dinamico", lambda: filas(s.groupBy("cuenta", F.session_window("hora", F.when(F.col("cuenta") == "A", "10 minutes").otherwise("1 minute"))).count())); s.createOrReplaceTempView("s"); spark.sql("select cuenta, session_window.start i, count(*) n from s group by cuenta, session_window(hora, '5 minutes') order by 1, 2").show(); prueba("ventana y sesion", lambda: s.groupBy(V, Z).count().show()); fin()''',
"b33_repetidos": _A + r'''prueba("id", lambda: lotes(w.dropDuplicates(["id"]))); prueba("id y hora", lambda: lotes(w.dropDuplicates(["id", "hora"]))); prueba("sin marca", lambda: lotes(m.dropDuplicates(["id"]))); prueba("dentro", lambda: lotes(w.dropDuplicatesWithinWatermark(["id"]))); prueba("dentro update", lambda: lotes(w.dropDuplicatesWithinWatermark(["id"]), "update"))
prueba("dentro sin marca", lambda: lotes(m.dropDuplicatesWithinWatermark(["id"]))); prueba("dentro en lote", lambda: s.dropDuplicatesWithinWatermark(["id"]).count()); prueba("distinct", lambda: lotes(w.select("cuenta", "hora").distinct())); prueba("y ventana", lambda: lotes(w.dropDuplicatesWithinWatermark(["id"]).groupBy(V).count())); fin()''',
"b33_cruces": _J + r'''for h in ("inner", "left", "left_semi"): prueba("sin marca " + h, lambda: lotes(p.join(c, K, h))); prueba("sin rango " + h, lambda: lotes(pw.join(cw, K, h)))
for h in ("inner", "left", "right", "full", "left_semi", "left_anti"): prueba("rango " + h, lambda: lotes(pw.join(cw, H, h)))
prueba("una marca", lambda: lotes(pw.join(c, H, "left"))); prueba("otra marca", lambda: lotes(p.join(cw, H, "left"))); prueba("inner una", lambda: lotes(pw.join(c, H))); fin()''',
"b33_cruces2": _J + r'''prueba("update", lambda: lotes(pw.join(cw, H), "update")); prueba("update left", lambda: lotes(pw.join(cw, H, "left"), "update")); prueba("complete", lambda: lotes(pw.join(cw, H), "complete")); prueba("solo rango", lambda: lotes(pw.join(cw, F.expr("hc >= hp"))))
spark.conf.set("spark.sql.streaming.multipleWatermarkPolicy", "max"); prueba("max", lambda: lotes(pw.join(cw, H, "left"))); spark.conf.unset("spark.sql.streaming.multipleWatermarkPolicy"); prueba("y ventana", lambda: lotes(pw.join(cw, H).groupBy(F.window("hp", "10 minutes")).count())); prueba("union", lambda: lotes(pw.select("id", F.col("hp").alias("h")).union(cw.select("ref", "hc")).groupBy(F.window("h", "10 minutes")).count()))
for n, x in {"<": "id = ref + 100 AND hc < hp + INTERVAL 20 MINUTES", ">=": "id = ref + 100 AND hc >= hp", "between": "id = ref + 100 AND hc BETWEEN hp - INTERVAL 5 MINUTES AND hp + INTERVAL 18 MINUTES", "igual hora": "hp = hc"}.items(): prueba(n, lambda: lotes(pw.join(cw, F.expr(x), "full")))
prueba("api", lambda: lotes(pw.join(cw, (F.col("id") == F.col("ref")) & (F.col("hc") <= F.col("hp") + F.expr("INTERVAL 20 MINUTES")), "left"))); prueba("nombre", lambda: lotes(pw.join(cw.withColumnRenamed("ref", "id"), ["id"], "left"))); fin()''',
"b33_estado": _E + r'''prueba("sin rocks", lambda: tws(Cuenta(), S)); spark.conf.set("spark.sql.streaming.stateStore.providerClass", ROCKS); prueba("con rocks", lambda: tws(Cuenta(), S)); prueba("en lote", lambda: filas(fija().groupBy("cuenta").transformWithState(Cuenta(), S, "Update", "None")))
class Listas(StatefulProcessor):
    def init(self, h): self.l = h.getListState("l", "importe INT"); self.m = h.getMapState("m", "c STRING", "n INT")
    def handleInputRows(self, key, rows, tv):
        for r in rows: self.l.appendValue((r.importe,)); k = ("par" if r.id % 2 == 0 else "impar",); self.m.updateValue(k, ((self.m.getValue(k) or (0,))[0] + 1,))
        yield Row(q=f"{key} {self.l.exists()} {list(self.l.get())} {sorted(self.m.iterator())} {self.m.containsKey(('par',))} {self.m.getValue(('no',))}")
        x = list(self.l.get())
        if len(x) > 2: self.l.put(x[-2:]); self.m.removeKey(("par",))
prueba("listas", lambda: tws(Listas(), "q STRING"))
t = TwsTester(Cuenta()); print(t.test("A", [Row(importe=3), Row(importe=4)]), t.test("A", [Row(importe=1)]), t.test("B", [Row(importe=9)]), t.peekValueState("n", "A")); fin(); spark.conf.unset("spark.sql.streaming.stateStore.providerClass")''',
"b33_estado2": _E + r'''spark.conf.set("spark.sql.streaming.stateStore.providerClass", ROCKS)
class Caduca(StatefulProcessor):
    def init(self, h): self.h = h; self.u = h.getValueState("u", "n INT, ult BIGINT")
    def handleInputRows(self, key, rows, tv):
        n, ult = self.u.get() or (0, 0)
        if ult: self.h.deleteTimer(ult)
        for r in rows: n += 1; ult = max(ult, int(r.hora.timestamp() * 1000) + 15 * 60000)
        self.h.registerTimer(ult); self.u.update((n, ult)); yield Row(cuenta=key[0], q="vivo", n=n)
    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo): yield Row(cuenta=key[0], q=f"caduca {expiredTimerInfo.getExpiryTimeInMs()} {timerValues.getCurrentWatermarkInMs()}", n=self.u.get()[0]); self.u.clear()
prueba("caduca", lambda: tws(Caduca(), "cuenta STRING, q STRING, n INT", "Append", "EventTime", w)); prueba("sin modo", lambda: tws(Caduca(), "cuenta STRING, q STRING, n INT", "Update", "None", w))
class Rota(Cuenta):
    def handleInputRows(self, key, rows, tv): raise ValueError("uy")
prueba("rota", lambda: tws(Rota(), S)); prueba("mal modo", lambda: m.groupBy("cuenta").transformWithState(Cuenta(), S, "pepe", "None"))
def hora(r): return int(r.hora.timestamp() * 1000)
t = TwsTester(Caduca(), timeMode="EventTime", eventTimeExtractor=hora); H = lambda h, n: dt.datetime(2026, 1, 5, h, n, tzinfo=dt.timezone.utc)
print(t.test("A", [Row(hora=H(10, 0))]), t.test("A", [Row(hora=H(10, 5))]), t.setWatermark(hora(Row(hora=H(10, 15)))), t.setWatermark(hora(Row(hora=H(10, 21)))), t.peekValueState("u", "A")); prueba("atras", lambda: t.setWatermark(5)); fin(); spark.conf.unset("spark.sql.streaming.stateStore.providerClass")''',
"b33_vigilar": _A + r'''from pyspark.sql import Observation
from pyspark.sql.streaming import StreamingQueryListener
R = []
class Vigia(StreamingQueryListener):
    def onQueryStarted(self, e): R.append(("empieza", e.name))
    def onQueryProgress(self, e): p = e.progress; R.append((p.name, p.batchId, p.numInputRows, {k: v.asDict() for k, v in p.observedMetrics.items()}, p.sources[0].description.split("[")[0], type(p).__name__, p.json[:6], p.prettyJson.split()[:3]))
    def onQueryTerminated(self, e): R.append(("acaba", e.exception is None, e.errorClassOnException))
v = Vigia(); spark.streams.addListener(v)
def lanza(d, n, modo="append", fb=None):
    e = d.writeStream.queryName(n).outputMode(modo); q = (e.foreachBatch(fb) if fb else e.format("noop")).trigger(availableNow=True).start()
    try: q.awaitTermination(60)
    except Exception as x: print(type(x).__name__)
    a = time.time()
    while time.time() < a + 20 and not any(x[0] == "acaba" for x in R): time.sleep(0.2)
    print(n, sorted(R, key=lambda x: (["empieza", n, "acaba"].index(x[0]), x[1]))); R.clear(); return q
q = lanza(m.observe("cal", F.count(F.lit(1)).alias("n"), F.max("hora").alias("h"), F.sum(F.when(F.col("importe") > 9, 1).otherwise(0)).alias("altos")), "uno"); p = q.lastProgress; print(p.observedMetrics, p.json[:7], p["batchId"], p.prettyJson[:8].split(), p.sources[0]["numInputRows"])
q = lanza(suma(w, V), "dos", "update"); print(sorted(q.lastProgress.eventTime), [(x.operatorName, x.numRowsTotal) for x in q.lastProgress.stateOperators])
def mala(d, i): raise ValueError("uy")
lanza(m, "tres", fb=mala); spark.streams.removeListener(v); prueba("objeto", lambda: lotes(m.observe(Observation("x"), F.count(F.lit(1)).alias("n"))))
class Medio(StreamingQueryListener):
    def onQueryProgress(self, e): pass
prueba("medio", lambda: Medio()); fin()''',
# con algo guardado, el simulador compara planes, y el de una ventana no lo sabe escribir
"b33_guardado": _A + r'''otra = spark.range(3).cache(); otra.count()
prueba("tabla", lambda: filas(suma(s, V))); prueba("sesion", lambda: filas(suma(s, F.session_window("hora", "5 minutes")))); prueba("columna", lambda: filas(s.withColumn("v", V)))
prueba("flujo", lambda: lotes(suma(w, V, "cuenta"))); prueba("repes", lambda: lotes(suma(w.dropDuplicatesWithinWatermark(["id"]), V)))
g = suma(s, V).cache(); prueba("ventana guardada", lambda: (g.count(), g.is_cached, filas(g), filas(g.filter("t > 5"))))
prueba("y join", lambda: filas(g.join(otra, g.t == otra.id, "left"))); g.unpersist(); otra.unpersist(); prueba("sin nada", lambda: filas(suma(s, V))); fin()''',
}
CASOS_TIEMPO = {k: (_F + v).replace("CARPETA", k.replace("b33_", "t33")) for k, v in _N.items()}
