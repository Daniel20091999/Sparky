"""Ejecuta casos y escribe un JSON. Uso: ejecutar.py salida.json [--sim] [i/n]"""
import contextlib, io, json, os, pathlib, sys, tempfile
RAIZ = pathlib.Path(__file__).resolve().parent.parent
if "--sim" in sys.argv: sys.path.insert(0, str(RAIZ / "engine"))
sys.path.insert(0, str(RAIZ / "tests"))
from casos import BASE, CASOS, ERRORES
if "--sim" not in sys.argv: import rapido
trozo = next((a for a in sys.argv[2:] if "/" in a), "0/1")
i, n = map(int, trozo.split("/"))
SALIDA, AQUI = os.path.abspath(sys.argv[1]), os.path.realpath(tempfile.mkdtemp(prefix="sparky-casos-")); os.chdir(AQUI)       # los ficheros de los casos, fuera del proyecto
import re; RUTA = re.compile(r"(file:/+)?" + re.escape(AQUI.replace("\\", "/")), re.I)
ns, sal = {}, {}
if not os.environ.get("CONNECT"): exec(BASE, ns)
if "--sim" not in sys.argv and "spark" in ns: ns["spark"].conf.set("spark.sql.shuffle.partitions", 4); ns["sc"].setLogLevel("OFF"); ns["df"].cache(); ns["dec"].cache(); ns["cli"].cache()
import logging; logging.disable(logging.CRITICAL)
todo = [("ok", k, v) for k, v in CASOS.items()] + [("err", k, v) for k, v in ERRORES.items()]
solo = [x.split("-")[0] for x in os.environ.get("SOLO", "").split()]
if "--sim" not in sys.argv: todo = [x for x in todo if x[1].startswith(("b17", "b32_delta", "b39_archivo")) == bool(os.environ.get("DELTA"))]          # el conector de Delta cambia algunos mensajes: va en procesos aparte
CONNECT, DE_CONNECT = bool(os.environ.get("CONNECT")), lambda x: x[1].startswith("b36_connect")
if "--sim" not in sys.argv: todo = [x for x in todo if DE_CONNECT(x) == CONNECT]          # una sesión remota no convive con otra normal
def remota():
    """La base de los casos, con Spark Connect."""
    if s := ns["SparkSession"].getActiveSession(): s.stop()
    exec(BASE.replace('master("local[4]").appName("curso")', 'remote("local[2]")').replace("sc = spark.sparkContext", "sc = None"), ns)
if solo: todo = [x for x in todo if x[1].startswith(tuple(solo))]
todo = todo[i::n]
if sys.platform == "win32" and "--sim" not in sys.argv: todo.sort(key=lambda x: "addFile" in x[2] or "addPyFile" in x[2])          # allí fallan, y dejan la sesión sin poder ejecutar nada más
import kafka_real
todo.sort(key=DE_CONNECT); ns.setdefault("SparkSession", __import__("pyspark.sql").sql.SparkSession); en_remoto = False
for tipo, k, cod in todo:
    if "--sim" not in sys.argv: cod = kafka_real.con_puerto(cod, True)
    if k.startswith("b36_connect") and not en_remoto: remota(); en_remoto = True
    b = io.StringIO()
    try:
        with contextlib.redirect_stdout(b): exec(cod, ns)
        if re.search(r"calling o\d+\.getResult", b.getvalue()):          # con el ordenador saturado, el Python que ayuda a Spark puede tardar demasiado en arrancar
            b = io.StringIO()
            with contextlib.redirect_stdout(b): exec(cod, ns)
        r = b.getvalue()
        if tipo == "err": r = "SIN ERROR"
    except Exception as e:
        r = ("HADOOP_HOME " if sys.platform == "win32" and "HADOOP_HOME" in str(e) and "addFile" in cod else "") + b.getvalue() + (type(e).__name__ + ": " + str(e).split(" SQLSTATE")[0].strip().split("\n")[0])
    sal[f"{tipo}.{k}"] = RUTA.sub(lambda m: (m[1] or "") + "AQUI", r)
json.dump(sal, open(SALIDA, "w", encoding="utf-8"), ensure_ascii=False)
if "--sim" not in sys.argv and "spark" in ns: ns["spark"].stop(); kafka_real.cierra()
