"""Cada solución debe aprobar, cada código inicial suspender, y la salida coincidir entre motores.

Uso: validar_ejercicios.py salida.json [--sim] [i/n]
"""
import contextlib, io, json, os, pathlib, re, shlex, sys
import yaml
RAIZ = pathlib.Path(__file__).resolve().parent.parent
SIM, SALIDA = "--sim" in sys.argv, os.path.abspath(sys.argv[1])
if SIM: sys.path.insert(0, str(RAIZ / "engine"))
else:
    import pyspark.sql                              # el real, antes de que engine/ entre en la ruta
    sys.path.append(str(RAIZ / "engine"))
    import logging, rapido
    logging.getLogger("py4j").setLevel(logging.WARNING)          # Java tira cuando quiere las funciones de un foreachBatch anterior, y py4j lo apunta en mitad de otra lección
import corrector                                    # cambia a su carpeta de trabajo, que es la que verá Spark al arrancar
from pyspark.sql import SparkSession
SIN_WINDOWS = re.compile(r"HADOOP_HOME|NativeIO\$Windows")          # Hive necesita en Windows ficheros de Hadoop: eso lo contrasta GitHub
def sin_tablas(s):
    """La sesión se reutiliza: que no queden vistas ni tablas del ejercicio anterior."""
    for q in s.streams.active: q.stop()          # los flujos que siguen en marcha
    s.streams.resetTerminated()
    s.catalog.setCurrentDatabase("default")
    s.catalog.clearCache()          # lo guardado se reconoce por la consulta: otro ejercicio podría leerlo
    for d in s.catalog.listDatabases():
        if d.name != "default": s.sql(f"DROP DATABASE `{d.name}` CASCADE")
    for t in s.catalog.listTables(): s.catalog.dropTempView(t.name) if t.isTemporary else s.sql(f"DROP {'VIEW' if t.tableType == 'VIEW' else 'TABLE'} default.`{t.name}`")
def limpio():
    """Cierra la sesión. Tras usar Hive, también Java: su metastore sigue abierto dentro, y se rompe al vaciar la carpeta."""
    global hubo_hive
    if not (hive or hubo_hive) and (s := SparkSession.getActiveSession()):
        try: sin_tablas(s)
        except Exception as e:          # en Windows, tras un `addFile` ya no funciona nada de esa sesión: basta con cerrarla
            if not SIN_WINDOWS.search(str(e)): raise
    cerrar()
    if (hive or hubo_hive) and not SIM:
        from pyspark import SparkContext as C
        if C._gateway: C._gateway.shutdown(); os.system(f"taskkill /f /t /pid {C._gateway.proc.pid} >nul") if os.name == "nt" else C._gateway.proc.stdin.close(); C._gateway.proc.wait(60); C._gateway = C._jvm = None
    hubo_hive = False
hive, hubo_hive, vistas, original = False, False, {}, corrector.referencia
def referencia(ej):
    """La solución se calcula una vez por ejercicio, no en cada corrección."""
    if ej["id"] not in vistas: vistas[ej["id"]] = original(ej)
    return vistas[ej["id"]]
corrector.referencia = referencia
if not SIM:          # cada ejecución con Kafka estrena servidor, como en la web
    import kafka_real; corre = corrector.ejecutar
    def ejecutar(cod, *a):
        ns, txt, err = corre(kafka_real.con_puerto(cod), *a)
        return ns, kafka_real.sin_puerto(txt), err and kafka_real.sin_puerto(err)
    corrector.ejecutar = ejecutar
from corrector import corregir, ejecutar
if not SIM:          # abrir Spark real en cada pytest serían varios segundos: se queda la misma sesión
    lanza, para = corrector.lanza_pytest, SparkSession.stop
    def sin_cerrar(*a):
        s = SparkSession.builder.getOrCreate(); antes, SparkSession.stop = dict(s.conf.getAll), lambda s: None
        try: return lanza(*a)
        finally:          # como si se hubiera cerrado: sin vistas, y con los ajustes de antes
            SparkSession.stop = para; sin_tablas(s)
            for k, v in dict(s.conf.getAll).items():
                if k not in antes: s.conf.unset(k)
                elif antes[k] != v: s.conf.set(k, antes[k])
    corrector.lanza_pytest = sin_cerrar
i, n = map(int, next((a for a in sys.argv[2:] if "/" in a), "0/1").split("/"))
for _k in ("CI", "BUILD_NUMBER"): os.environ.pop(_k, None)          # en un servidor, pytest no recorta el resumen, y no saldría lo que ve quien estudia
SOLO = os.environ.get("SOLO", "").split()
LECCIONES = [r for r in sorted((RAIZ / "content").glob("b*/l*.yaml")) if not SOLO or f"{r.parent.name}-{r.stem}".startswith(tuple(SOLO))]
ejs = [e for r in LECCIONES for e in yaml.safe_load(r.read_text(encoding="utf-8"))["ejercicios"]]
EXAMENES = {int(r.stem[6:]): yaml.safe_load(r.read_text(encoding="utf-8"))["ejercicios"] for r in sorted((RAIZ / "content/examenes").glob("etapa-*.yaml"))}
ejs += [e for x in EXAMENES.values() for e in x if not SOLO or e["id"].startswith(tuple(SOLO))]          # SOLO=examen, o examen-b10
DE_DELTA = bool(os.environ.get("DELTA"))          # Spark real va en dos tandas: con el conector de Delta y sin el
def codigo(r): l = yaml.safe_load(r.read_text(encoding="utf-8")); return "".join(re.findall(r"```python\n.*?```", l["teoria"], re.S) + [q.get("codigo", "") for q in l["quiz"]])
CONNECT = bool(os.environ.get("CONNECT"))          # y lo de Spark Connect, aparte: no convive con una sesión normal
def me_toca(texto): return SIM or (".remote(" in texto) == CONNECT and (CONNECT or bool(re.search(r"\bdelta\b|DeltaTable", texto, re.I)) == DE_DELTA)
def programa(x): return "".join(t for f, t in {**(x.get("proyecto") or {}), **(x.get("ficheros") or {})}.items() if f.endswith(".py"))          # un proyecto puede usar Delta en sus ficheros
ejs, TEORIAS = [e for e in ejs if me_toca(e["inicial"] + e["solucion"] + programa(e))], [r for r in LECCIONES if me_toca(codigo(r) + programa(yaml.safe_load(r.read_text(encoding="utf-8"))))]
sal, mal, toca, cerrar = {}, 0, False, corrector.cerrar


def sin_numeros(t):
    """El texto sin lo que cambia de una vez a otra en un plan: los números internos, las rutas y lo que ocupa un Parquet."""
    t = re.sub(r"DataFilters: \[(?:(?!, Format:).)*\.\.\., Format", "DataFilters: ..., Format", re.sub(r"Location: .*?, PartitionFilters", "PartitionFilters", t))          # Spark corta a los 100 caracteres
    t = re.sub(r"Location: InMemoryFileIndex.*", "Location", t)
    t = re.sub(r", \d+\), (ENSURE|REPARTITION_BY_COL)", r", n), \1", t)          # aquí Spark real mezcla en 4 particiones y la web, en 200
    t = re.sub(r"(applySchemaToPythonRDD at )[^,\s]+", r"\1X", t)          # quién lo llamó dentro de Java
    t = re.sub(r"\x1b\[\d+m| at 0x[0-9a-fA-F]+", "", re.sub(r"\b(in|setup|call|teardown) +\d+\.\d+s(?: \([\d:]+\))?|\b\d+\.\d+s (?=setup|call|teardown)", r"\1 T", t))          # pytest: tiempos, colores y direcciones de memoria
    t = re.sub(r"(?<=\w)\\(?=\w+\.py)", "/", re.sub(r"([=_-])\1\1+", r"\1\1\1", t))          # y las rutas y los adornos, que cambian con el ancho
    return re.sub(r"RDD\[\d+\]", "RDD", re.sub(r"plan_id=\d+", "plan_id", re.sub(r"#\d+", "#", t)))


def huecos(x, ruta):
    """Una coma sin comillas dentro de { } parte el texto y deja una clave vacía."""
    if x is None: yield ruta
    for k, v in (x.items() if isinstance(x, dict) else enumerate(x) if isinstance(x, list) else ()): 
        if not (ruta.endswith(("resalta", ".n", ".salida")) and v is None): yield from huecos(v, f"{ruta}.{k}")


for r in LECCIONES:
    for h in huecos(yaml.safe_load(r.read_text(encoding="utf-8")), r.stem): mal += 1; print("TEXTO CORTADO", r.parent.name, h)
    l = yaml.safe_load(r.read_text(encoding="utf-8"))                   # mínimos de docs/PLAN.md
    sim = "simulacro" in l          # el tamaño y los pesos del examen de certificación
    pasa = {"preguntas": len(l["quiz"]) == 45 if sim else 5 <= len(l["quiz"]) <= 8, "preguntas que no se repiten": len({q["p"] for q in l["quiz"]}) == len(l["quiz"]), "ejercicios": len(l["ejercicios"]) >= 5, "nivel 3": any(e["nivel"] == 3 for e in l["ejercicios"]),
            "opciones": all(len(q["o"]) == (4 if sim else 3) == len({str(o) for o in q["o"]}) and 0 <= q["c"] < len(q["o"]) for q in l["quiz"]),
            "el código de cada pregunta da la respuesta buena": all(("codigo" in q) == ("sale" in q) and ("codigo" not in q or str(q["o"][q["c"]]).strip("`") == str(q["sale"]).strip()) for q in l["quiz"]),
            "tema y lección de cada pregunta": not sim or all(q.get("tema") and (RAIZ / "content" / f"{q.get('repasa', '-').replace('-', '/')}.yaml").exists() for q in l["quiz"]),
            "de menor a mayor": [e["nivel"] for e in l["ejercicios"]] == sorted(e["nivel"] for e in l["ejercicios"])}
    a = RAIZ / "public/audio" / f"{l['id']}.json"
    if a.exists(): pasa["vídeo de 1:35 a 5 minutos"] = 95 <= json.loads(a.read_text(encoding="utf-8"))["total"] <= 300
    for k, si in pasa.items():
        if not si: mal += 1; print("NO CUMPLE", l["id"], k)
for k, etapa in enumerate(yaml.safe_load((RAIZ / "content/curso.yaml").read_text(encoding="utf-8"))["etapas"], 1):          # al terminar una etapa se crea su examen
    x, bs = EXAMENES.get(k), etapa["bloques"]
    pasa = {"está terminada y falta su examen, content/examenes/etapa-N.yaml": x is not None or any(b.get("previstas") or not b["lecciones"] for b in bs)}
    if x: pasa |= {"dos ejercicios de examen por bloque": all(sum(e["repasa"].startswith(b["id"]) for e in x) >= 2 for b in bs if b["lecciones"]),
                   "`repasa` es una lección de la etapa": all(e["repasa"] in {f"{b['id']}-{l}" for b in bs for l in b["lecciones"]} for e in x),
                   "sin pistas y con id de examen": all("pistas" not in e and e["id"].startswith("examen-") for e in x) and len({e["id"] for e in x}) == len(x)}
    for q, si in pasa.items():
        if not si: mal += 1; print("NO CUMPLE etapa", k, q)
for e in ejs[i::n]:
    def jobs(cod):
        corrector.cerrar()                           # cada código estrena sesión, como en la web
        if not SIM:
            if s := SparkSession.getActiveSession():          # la sesión se reutiliza: que no herede vistas del ejercicio anterior
                sin_tablas(s)
                s.catalog.clearCache()                      # otro ejercicio puede tener un fichero distinto con el mismo nombre
            return ejecutar(cod, e.get("ficheros", {}), e), None
        from pyspark.sql._nucleo import Registro
        Registro.reiniciar(); r = ejecutar(cod, e.get("ficheros", {}), e)
        return r, len(Registro.jobs)
    # Reiniciar Spark real es lento: solo se hace si el ejercicio, o el anterior, tocan la sesión.
    toca, antes = any(x in e["solucion"] + e["inicial"] for x in (".remote(", "local[1]", "local[2]", "local[2,", "local[3]", "appName(", "stop(", ".conf", "enableHiveSupport", "newSession", "addFile", "addPyFile")) or "dataSource.register" in e["solucion"] and "dataSource.register" not in e["inicial"], toca          # una fuente registrada valdría para el código inicial
    hubo_hive, hive = hubo_hive or hive, "enableHiveSupport" in e["solucion"]          # el siguiente también debe cerrar Java
    if not SIM: rapido.segun(e["solucion"] + str(e.get("pruebas")))
    if not SIM: corrector.cerrar = limpio if toca or antes else lambda: sin_tablas(SparkSession.getActiveSession()) if SparkSession.getActiveSession() else None
    for _ in range(3):          # con el ordenador saturado, el Python que ayuda a Spark puede tardar más de los 10 segundos que le da: se repite
        (ns, txt, err), j = jobs(e["solucion"])
        ok, msg = (False, err) if err else corregir(ns, e["solucion"], e, j)
        if ok or SIM or not re.search(r"calling o\d+\.getResult", str(msg)): break
    if not ok and SIN_WINDOWS.search(str(msg)): sal[e["id"]] = msg; continue
    if not ok: mal += 1; print("SOLUCIÓN FALLA", e["id"], msg)
    (ns, _, err), j = jobs(e["inicial"])
    if not err and corregir(ns, e["inicial"], e, j)[0] and ("max_jobs" not in e or SIM):
        mal += 1; print("EL INICIAL YA APRUEBA", e["id"])
    sal[e["id"]] = "\n".join(sorted(l for l in sin_numeros(txt).splitlines() if "QueryContextLogger" not in l))   # el orden de filas puede variar

# Teoría: un bloque ```python seguido de ```text se ejecuta y debe dar ese resultado. La lección comparte variables.
plano = lambda s: sorted(re.sub(r"  +|--+", " ", x).rstrip() for x in sin_numeros(s).splitlines() if x.strip())
for r in TEORIAS[i::n]:
    hubo_hive, hive = hubo_hive or hive, "enableHiveSupport" in r.read_text(encoding="utf-8"); limpio()
    l = yaml.safe_load(r.read_text(encoding="utf-8")); corrector.estrenar(); corrector.preparar({**(l.get("proyecto") or {}), **(l.get("ficheros") or {})})          # los de `proyecto` los enseña la web debajo de la teoría
    for f, t in (l.get("ficheros") or {}).items():
        if any(x.strip() not in l["teoria"] for x in t.splitlines()): mal += 1; print("LA TEORÍA NO ENSEÑA", r.parent.name, r.stem, f)
    if not SIM: rapido.segun(codigo(r)); l["teoria"] = kafka_real.con_puerto(l["teoria"])
    ns, ejemplos = {"__name__": "__main__", "spark": (SparkSession.builder.remote("local[2]") if ".remote(" in codigo(r) else SparkSession.builder.master("local[4]")).getOrCreate()}, 0
    preguntas = [("python", q["codigo"], str(q["sale"])) for q in l["quiz"] if "codigo" in q]          # el código de una pregunta también se ejecuta
    for tipo, cod, esp in re.findall(r"```(python|bash)\n((?:(?!```).)*)```\s*```text\n(.*?)```", l["teoria"], re.S) + preguntas:
        if tipo == "bash" and not cod.startswith("pytest"): continue          # una orden pytest también se comprueba
        b, ejemplos = io.StringIO(), ejemplos + 1
        try:
            if tipo == "bash": b.write(corrector.lanza_pytest(*shlex.split(cod)[1:])[1]); ns["spark"] = SparkSession.builder.master("local[4]").getOrCreate()          # las pruebas cierran la sesión al acabar
            else:
                with contextlib.redirect_stdout(b): exec(cod, ns)
        except Exception as e: b.write(f"{type(e).__name__}: {e}")
        if SIN_WINDOWS.search(b.getvalue()): sal[f"teoria.{r.parent.name}.{r.stem}"] = b.getvalue(); break          # lo que sigue depende de esto
        if not SIM: b, esp = io.StringIO(kafka_real.sin_puerto(b.getvalue())), kafka_real.sin_puerto(esp)
        if plano(b.getvalue()) != plano(esp): mal += 1; print("TEORÍA NO COINCIDE", r.parent.name, r.stem, ejemplos, "\n" + b.getvalue())
    else: sal[f"teoria.{r.parent.name}.{r.stem}"] = ejemplos
json.dump({k: str(v) for k, v in sal.items()}, open(SALIDA, "w", encoding="utf-8"), ensure_ascii=False)
if not SIM: kafka_real.cierra()
print(f"{len(sal)} ejercicios y teorías, {mal} fallos")
sys.exit(bool(mal))
