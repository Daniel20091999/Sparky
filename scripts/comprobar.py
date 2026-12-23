"""Comprobaciones del proyecto, en procesos paralelos.

  python scripts/comprobar.py real    simulador y ejercicios contra PySpark real
                              real casos | real ejercicios | real b07 | real b07-l02    solo una parte, para ir rápido
  python scripts/comprobar.py web     compila y prueba la web en el navegador (capturas en .capturas/)
  python scripts/comprobar.py examenes    exámenes, preguntas de las lecciones, paso de etapa, medallas y certificado; el final, con un curso inventado completo

En local descarga Java y PySpark en .spark/ la primera vez. En CI usa los que ya haya en el entorno.
"""
import os, pathlib, platform, shutil, socket, subprocess, sys, tempfile, time, zipfile
RAIZ = pathlib.Path(__file__).resolve().parent.parent
SPARK, ENV = RAIZ / ".spark", {**os.environ, "PYTHONUTF8": "1", "PYTHONDONTWRITEBYTECODE": "1"}
if platform.system() != "Windows": ENV["TZ"] = "Europe/Madrid"      # la hora del ordenador, la misma que en el simulador
VERSION = "4.3.0"
sys.stdout.reconfigure(encoding="utf-8", errors="replace")       # al guardar la salida en un fichero, Windows usa otra codificación


def spark_real():
    """Devuelve el Python que tiene PySpark real."""
    if os.environ.get("CI"): return sys.executable
    if platform.system() != "Windows": sys.exit("Instala Java 21 y PySpark y ejecuta con CI=1.")
    py = SPARK / "venv" / "Scripts" / "python.exe"
    if not (SPARK / "listo").exists():
        print("Preparando Spark real en .spark/ (solo la primera vez)...")
        SPARK.mkdir(exist_ok=True)
        z = SPARK / "jre.zip"
        subprocess.run(["curl", "-fsSL", "-o", z, "https://api.adoptium.net/v3/binary/latest/21/ga/windows/x64/jre/hotspot/normal/eclipse"], check=True)
        zipfile.ZipFile(z).extractall(SPARK / "jre"); z.unlink()
        subprocess.run(["uv", "venv", "-q", "--clear", "--python", "3.12", SPARK / "venv"], check=True)
        subprocess.run(["uv", "pip", "install", "-q", "--python", py, f"pyspark=={VERSION}", "pyyaml"], check=True)
        (SPARK / "listo").touch()
    ENV["JAVA_HOME"] = str(next((SPARK / "jre").iterdir()))
    return str(py)


def real(*solo):
    py = spark_real()
    guiones = [g for g, n in (("ejecutar", "casos"), ("validar_ejercicios", "ejercicios")) if n in solo or not {"casos", "ejercicios"} & {*solo}]
    ENV["SOLO"] = " ".join(x for x in solo if x not in ("casos", "ejercicios"))
    ENV.update(PYSPARK_PYTHON=py, PYSPARK_SUBMIT_ARGS="--master local[4] --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=4 --conf spark.sql.inMemoryColumnarStorage.partitionPruning=false pyspark-shell")
    # Procesos con Spark real: pocos para los casos sueltos y más para los ejercicios, que son lo lento.
    n = {"ejecutar": 1 if os.environ.get("CI") else 4, "validar_ejercicios": 3 if os.environ.get("CI") else max(2, min(8, os.cpu_count() // 2))}
    mal = 0
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as d:
        if platform.system() == "Windows":          # las tablas van a spark-warehouse, en la carpeta de trabajo; en Windows, Spark no sabe crearla
            almacen = pathlib.Path(d, "almacen"); almacen.mkdir()
            ENV["PYSPARK_SUBMIT_ARGS"] = f"--conf spark.sql.warehouse.dir={almacen.as_uri()} " + ENV["PYSPARK_SUBMIT_ARGS"]
        ps = []
        for guion in guiones:
            g = RAIZ / "tests" / f"{guion}.py"
            ps.append((f"{guion} sim", subprocess.Popen([sys.executable, g, f"{d}/{guion}-sim.json", "--sim"], env=ENV)))
            for i in range(n[guion]):
                log = open(f"{d}/{guion}-{i}.log", "w+", encoding="utf-8", errors="replace")
                ps.append((f"{guion} {i}", subprocess.Popen([py, g, f"{d}/{guion}-{i}.json", f"{i}/{n[guion]}"], env=ENV, stdout=log, stderr=log)))
                log.close()
        for nom, p in ps:
            if p.wait():
                mal = 1; print("FALLA", nom)
                f = pathlib.Path(d, nom.replace(" ", "-") + ".log")
                if f.exists(): print(f.read_text(encoding="utf-8", errors="replace")[-2500:])
        for guion in guiones:
            fs = [f"{d}/{guion}-{x}.json" for x in ["sim", *range(n[guion])]]
            mal |= subprocess.run([sys.executable, RAIZ / "tests" / "comparar.py", *fs], env=ENV).returncode
    return mal


NODE, VITE = shutil.which("node"), str(RAIZ / "node_modules/vite/bin/vite.js")


def servir(carpeta, puerto):
    """Compila una copia de la web y la sirve en este ordenador."""
    subprocess.run([NODE, VITE, "build", "--logLevel", "warn"], cwd=carpeta, check=True)
    with socket.socket() as s:
        if s.connect_ex(("localhost", puerto)) == 0: sys.exit(f"El puerto {puerto} está ocupado por otro programa.")
    return subprocess.Popen([NODE, VITE, "preview", "--port", str(puerto), "--strictPort", "--logLevel", "warn"], cwd=carpeta)


def web(*solo):
    ENV["SOLO"] = " ".join(solo)
    subprocess.run([NODE, str(RAIZ / "node_modules/typescript/bin/tsc"), "--noEmit"], cwd=RAIZ, check=True)
    srv = servir(RAIZ, 4173)
    try:
        time.sleep(2)
        ps = [subprocess.Popen([sys.executable, RAIZ / "tests/navegador.py", q, RAIZ / ".capturas"], env=ENV) for q in (*(f"{q}-{i}" for q in ("recorrido", "escenas", "escenasmovil") for i in range(4)), "movil")]
        return max(p.wait() for p in ps)
    finally: srv.terminate()


def examenes(*solo):
    capturas, completo = RAIZ / ".capturas", RAIZ / ".capturas" / "completo"; guion = RAIZ / "tests/examenes.py"
    subprocess.run([sys.executable, guion, "completo", completo], env=ENV, check=True)
    ENV.update(COMPLETO=str(completo), SPARKY_URL="http://localhost:4173/", COMPLETO_URL="http://localhost:4174/")
    srv = []
    try:
        srv += [servir(RAIZ, 4173)]; srv += [servir(completo, 4174)]; time.sleep(2)
        ps = [subprocess.Popen([sys.executable, guion, q, capturas], env=ENV) for q in solo or ("nuevo", "etapa2", "salto", "movil", "todasmovil", "final", "finalmovil", "preguntas", "preguntasmovil")]
        return max(p.wait() for p in ps)
    finally: [s.terminate() for s in srv]


sys.exit({"real": real, "web": web, "examenes": examenes}[sys.argv[1]](*sys.argv[2:]))
