"""Comprobaciones del proyecto, en procesos paralelos.

  python scripts/comprobar.py real    simulador y ejercicios contra PySpark real
                              real casos | real ejercicios | real b07 | real b07-l02    solo una parte, para ir rápido
  python scripts/comprobar.py cuadernos   ejecuta los de cuadernos/ con Spark real y compara sus salidas; cuadernos b17-delta, solo uno; con --escribe, las guarda
  python scripts/comprobar.py web     compila y prueba la web en el navegador (capturas en .capturas/)
  python scripts/comprobar.py examenes    exámenes, preguntas de las lecciones, paso de etapa, medallas y certificado; el final, con un curso inventado completo

En local descarga Java y PySpark en .spark/ la primera vez. En CI usa los que ya haya en el entorno.
"""
import hashlib, json, os, pathlib, platform, shutil, socket, subprocess, sys, tempfile, time, urllib.request, zipfile
RAIZ = pathlib.Path(__file__).resolve().parent.parent
SPARK, ENV = RAIZ / ".spark", {**os.environ, "PYTHONUTF8": "1", "PYTHONDONTWRITEBYTECODE": "1"}
if platform.system() != "Windows": ENV["TZ"] = "Europe/Madrid"      # la hora del ordenador, la misma que en el simulador
VERSION = "4.3.0"
PANDAS = ["pandas==3.0.2", "numpy==2.4.6", "pyarrow==27.0.0", "pytest==9.0.2"]          # pandas, numpy y pytest, los mismos que lleva la web
sys.stdout.reconfigure(encoding="utf-8", errors="replace")       # al guardar la salida en un fichero, Windows usa otra codificación


MAVEN = "https://repo1.maven.org/maven2/"
CONECTORES = [("org/xerial/sqlite-jdbc/3.55.0.0/sqlite-jdbc-3.55.0.0.jar", "e3c658125a6faf6399baa84bb4418c739f4eab8266be9648c0c1a0df97ec2c0f")]          # el JDBC del bloque 16
DELTA, DELTA_JAR = "4.5.0", {"delta-spark_4.3_2.13": "2b764b00df8992ed9443aa7bd2a22c8de3ac09678ffa5b64875fa5f7fbbe8f14", "delta-storage": "995fb0ddb2b4bcbde287abe5094d75fb460df5b3e343e2a7bb2accd6b838a25e",          # el bloque 17
                             "delta-kernel-api": "d691474c217718b14bcfcbd9c9dea93fea5f42dff8b660db9a523dcff5c9488f", "delta-kernel-defaults": "bce0b1bd18f23084608814d0ad899abc1d8665a31e878796d12339a486c05514",
                             "delta-kernel-unitycatalog": "0ac854e2f09da48419b2852c56cd850fa70d8776fd45693b8174a95eb79f8044"}
CONECTORES += [(f"io/delta/{n}/{DELTA}/{n}-{DELTA}.jar", sha) for n, sha in DELTA_JAR.items()]
CON_DELTA = "--conf spark.databricks.delta.snapshotPartitions=2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
if platform.system() == "Windows": CON_DELTA += "--conf spark.delta.logStore.file.impl=io.delta.storage.LocalLogStore "
if platform.system() == "Windows":          # sin esto, Spark no escribe ni lista carpetas en Windows
    CONECTORES += [("com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/hadoop-bare-naked-local-fs-0.1.0.jar", "e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62")]


def conectores(py):
    """Deja en PySpark los .jar que no trae, comprobando que son los de siempre."""
    jars = pathlib.Path(subprocess.run([py, "-c", "import pyspark; print(pyspark.__path__[0])"], capture_output=True, text=True, check=True).stdout.strip(), "jars")
    for ruta, sha in CONECTORES:
        f = jars / ruta.rsplit("/", 1)[1]
        if f.exists() and hashlib.sha256(f.read_bytes()).hexdigest() == sha: continue
        b = urllib.request.urlopen(MAVEN + ruta, timeout=120).read()
        if hashlib.sha256(b).hexdigest() != sha: sys.exit(f"{f.name} no es el fichero esperado.")
        f.write_bytes(b)
    if subprocess.run([py, "-c", "import delta"], capture_output=True).returncode:          # la parte de Python de Delta
        subprocess.run([py, "-m", "pip", "install", "-q", "--no-deps", f"delta-spark=={DELTA}"] if os.environ.get("CI") else ["uv", "pip", "install", "-q", "--no-deps", "--python", py, f"delta-spark=={DELTA}"], check=True)
    return py


def spark_real():
    """Devuelve el Python que tiene PySpark real."""
    if os.environ.get("CI"): return conectores(sys.executable)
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
    if subprocess.run([py, "-c", "import pandas, pyarrow, pytest"], capture_output=True).returncode: subprocess.run(["uv", "pip", "install", "-q", "--python", py, *PANDAS], check=True)
    ENV["JAVA_HOME"] = str(next((SPARK / "jre").iterdir()))
    return conectores(str(py))


def real(*solo):
    py = spark_real()
    guiones = [g for g, n in (("ejecutar", "casos"), ("validar_ejercicios", "ejercicios")) if n in solo or not {"casos", "ejercicios"} & {*solo}]
    ENV["SOLO"] = " ".join(x for x in solo if x not in ("casos", "ejercicios"))
    ENV.update(PYSPARK_PYTHON=py, PYSPARK_SUBMIT_ARGS="--master local[4] --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false --conf spark.sql.shuffle.partitions=4 --conf spark.sql.inMemoryColumnarStorage.partitionPruning=false pyspark-shell")
    # Procesos con Spark real: pocos para los casos sueltos y más para los ejercicios, que son lo lento.
    n = {"ejecutar": 1 if os.environ.get("CI") else 4, "validar_ejercicios": 3 if os.environ.get("CI") else max(2, min(8, os.cpu_count() // 2))}
    partes = [x for x in solo if x not in ("casos", "ejercicios")]
    delta = (1 if os.environ.get("CI") else 3) if not partes or any(x.startswith(("b17", "b18", "b29", "b30", "examen")) for x in partes) else 0
    if partes and all(x.startswith("b17") for x in partes): n = dict.fromkeys(n, 1)          # sin Delta apenas queda nada
    mal, simula = 0, py if subprocess.run([sys.executable, "-c", "import pandas, pytest"], capture_output=True).returncode else sys.executable
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as d:
        if platform.system() == "Windows":
            ENV["PYSPARK_SUBMIT_ARGS"] = "--conf spark.hadoop.fs.file.impl=com.globalmentor.apache.hadoop.fs.BareLocalFileSystem " + ENV["PYSPARK_SUBMIT_ARGS"]
        ps = []
        for guion in guiones:
            g = RAIZ / "tests" / f"{guion}.py"
            ps.append((f"{guion} sim", subprocess.Popen([simula, g, f"{d}/{guion}-sim.json", "--sim"], env=ENV)))
            for i in range(n[guion]):
                log = open(f"{d}/{guion}-{i}.log", "w+", encoding="utf-8", errors="replace")
                ps.append((f"{guion} {i}", subprocess.Popen([py, g, f"{d}/{guion}-{i}.json", f"{i}/{n[guion]}"], env=ENV, stdout=log, stderr=log)))
                log.close()
            for i in range(delta):          # lo que usa Delta, aparte: su conector cambia algunos mensajes de Spark
                with open(f"{d}/{guion}-delta{i}.log", "w+", encoding="utf-8", errors="replace") as log:
                    ps.append((f"{guion} delta{i}", subprocess.Popen([py, g, f"{d}/{guion}-delta{i}.json", f"{i}/{delta}"], env={**ENV, "DELTA": "1", "PYSPARK_SUBMIT_ARGS": CON_DELTA + ENV["PYSPARK_SUBMIT_ARGS"]}, stdout=log, stderr=log)))
        for nom, p in ps:
            if p.wait():
                mal = 1; print("FALLA", nom)
                f = pathlib.Path(d, nom.replace(" ", "-") + ".log")
                if f.exists():
                    t = f.read_text(encoding="utf-8", errors="replace"); print(t[-2500:])
                    print(*[l[:600] for l in t.splitlines() if l.startswith(("SOLUCIÓN FALLA", "EL INICIAL", "TEORÍA NO", "NO CUMPLE", "LA TEORÍA", "TEXTO CORTADO"))], sep="\n")          # qué ha fallado, aunque quede lejos del final
        for guion in guiones:
            fs = [f"{d}/{guion}-{x}.json" for x in ["sim", *range(n[guion]), *(f"delta{i}" for i in range(delta))]]
            mal |= subprocess.run([sys.executable, RAIZ / "tests" / "comparar.py", *fs], env=ENV).returncode
    return mal


def cuadernos(*args):
    """Cada cuaderno, en un entorno aparte con lo que él mismo pide en su celda de instalación."""
    ci, ps = bool(os.environ.get("CI")), []
    if not ci: spark_real()          # para tener Java
    toca, entornos = [], {}
    for f in sorted((RAIZ / "cuadernos").glob("*.ipynb")):
        if [x for x in args if x != "--escribe"] and f.stem not in args: continue
        pide = next(l for x in json.loads(f.read_text(encoding="utf-8"))["cells"] for l in x["source"] if l.startswith("%pip install")).split()[2:]
        v = SPARK / ("venv" if f"pyspark=={VERSION}" in pide else "venv-" + f.stem.split("-")[1])
        toca.append((f, str(v / ("bin/python" if ci else "Scripts/python.exe")))); entornos.setdefault(v, {}).update(dict.fromkeys(pide))
    for v, pide in entornos.items():          # varios cuadernos comparten entorno: se crea con lo que piden entre todos
        if v.exists(): continue
        py = str(v / ("bin/python" if ci else "Scripts/python.exe"))
        subprocess.run([sys.executable, "-m", "venv", v] if ci else ["uv", "venv", "-q", "--python", "3.12", v], check=True)
        subprocess.run([py, "-m", "pip", "install", "-q", *pide] if ci else ["uv", "pip", "install", "-q", "--python", py, *pide], check=True)
    for f, py in toca:
        log = tempfile.TemporaryFile("w+", encoding="utf-8", errors="replace")
        ps.append((f.stem, log, subprocess.Popen([py, RAIZ / "scripts/cuadernos.py", f, *(["--escribe"] if "--escribe" in args else [])], env={**ENV, "PYSPARK_PYTHON": py}, stdout=log, stderr=log)))
        if ci: ps[-1][2].wait()          # de uno en uno: algunos comparan tiempos, y a la vez se estorban
    mal = 0
    for nom, log, p in ps:
        c = p.wait(); mal |= c; log.seek(0); t = log.read()
        print(nom, "FALLA\n" + "\n".join(l for l in t.splitlines() if not l.startswith("\tat "))[-4000:] if c else "correcto")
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
        ps = [subprocess.Popen([sys.executable, guion, q, capturas], env=ENV) for q in solo or ("nuevo", "etapa2", "salto", "movil", "todasmovil", "final", "finalmovil", "preguntas", "preguntasmovil", "notas", "notasmovil", "niveles", "nivelesmovil")]
        return max(p.wait() for p in ps)
    finally: [s.terminate() for s in srv]


sys.exit({"real": real, "web": web, "examenes": examenes, "cuadernos": cuadernos}[sys.argv[1]](*sys.argv[2:]))
