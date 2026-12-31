"""Ejecuta el código del alumno y lo compara con la solución. Sirve igual con PySpark real."""
import contextlib
import gc
import glob
import importlib
import io
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import traceback
import warnings
from decimal import Decimal

# La carpeta de trabajo del código: lo que lee y escribe con rutas como "movs.csv" está aquí, y en ningún otro sitio.
CARPETA = os.path.realpath(os.environ.get("SPARKY_CARPETA") or tempfile.mkdtemp(prefix="sparky-"))
os.makedirs(CARPETA, exist_ok=True)
os.chdir(CARPETA)
sys.path.append(CARPETA)          # un proyecto de varios ficheros: `import limpieza` encuentra limpieza.py
sys.dont_write_bytecode = True          # sin carpetas __pycache__ entre los ficheros del alumno


def preparar(ficheros):
    """Deja la carpeta de trabajo con estos ficheros ({ruta: contenido}) y nada más."""
    os.chdir(CARPETA)
    for k in set(os.environ) - ENTORNO:          # las variables de entorno que puso otro codigo; las de Spark, no
        if not k.startswith(("SPARK_", "PYSPARK_")): del os.environ[k]
    if any(n.endswith(".db") for n in os.listdir(CARPETA)): gc.collect()          # una conexion sin cerrar no deja borrar su base de datos en Windows
    for n in os.listdir(CARPETA):
        r = os.path.join(CARPETA, n)
        if os.path.isdir(r): shutil.rmtree(r, ignore_errors=True)
        else:
            with contextlib.suppress(OSError): os.remove(r)
    ya = time.time() - len(ficheros or {})
    for i, (ruta, texto) in enumerate((ficheros or {}).items()):
        if os.path.dirname(ruta): os.makedirs(os.path.dirname(ruta), exist_ok=True)
        if ruta.endswith(".db"): _base_de_datos(ruta, texto); continue
        with open(ruta, "w", encoding="utf-8", newline="") as f: f.write(texto)
        os.utime(ruta, (ya + i, ya + i))          # de segundo en segundo: un flujo los lee por orden de llegada
    if k := sys.modules.get("kafka._servidor"): k.vaciar()          # el Kafka de la web, sin temas; el auténtico no tiene ese módulo


def estrenar():
    """Lo que Python recuerda de un programa a otro y aqui no debe quedar: los modulos de la carpeta de trabajo, lo añadido a la ruta, los registros y sys.argv."""
    for n, m in list(sys.modules.items()):
        r = getattr(m, "__file__", None) or next(iter(getattr(m, "__path__", None) or []), "")
        if r and any(p in os.path.realpath(r) for p in (CARPETA, "userFiles-")): del sys.modules[n]
    sys.path[:] = [p for p in sys.path if p == CARPETA or CARPETA not in os.path.realpath(p or ".") and not (".zip" in p and "userFiles-" in p)]
    if CARPETA not in sys.path: sys.path.append(CARPETA)
    importlib.invalidate_caches(); sys.argv[:] = ["programa.py"]
    if f := _flujos(): f.parar_todo()
    for n, l in [("", logging.getLogger()), *logging.Logger.manager.loggerDict.items()]:
        if n.startswith("py4j") or not isinstance(l, logging.Logger): continue
        for h in l.handlers[:]:
            if type(h) is logging.NullHandler and n.split(".")[0] in sys.modules: continue          # el silenciador que trae de fábrica una librería, como kafka
            l.removeHandler(h); h.close()
        if n.startswith("pyspark"): continue
        l.setLevel(logging.NOTSET if n else logging.WARNING); l.disabled, l.propagate = False, True
        if type(l).__name__ == "PySparkLogger": del logging.Logger.manager.loggerDict[n]


def _flujos():
    """Los flujos del simulador, si se han usado. Con Spark real no existe ese módulo."""
    return sys.modules.get("pyspark.sql._flujos")


ENTORNO = set(os.environ)
BASES = {}          # las bases de datos recien preparadas, para saber si el codigo las cambia


def _base_de_datos(ruta, guion):
    """El contenido de un fichero .db son las ordenes SQL que crean sus tablas: aqui se convierte en una base de datos SQLite."""
    c = sqlite3.connect(ruta)
    try: c.executescript(guion); c.commit()
    finally: c.close()
    with open(ruta, "rb") as f: BASES[ruta] = f.read()


def _tablas(ruta):
    """Una base de datos no es texto: se cuentan sus tablas y las primeras filas."""
    c, sal = sqlite3.connect(ruta), ["Base de datos SQLite"]
    try:
        for t, que in c.execute("SELECT name, type FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' ORDER BY 1").fetchall():
            filas = c.execute(f'SELECT * FROM "{t}" LIMIT 10')
            sal += ["", f"{'Vista' if que == 'view' else 'Tabla'} {t} · {c.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0]} filas", " | ".join(d[0] for d in filas.description)]
            sal += [" | ".join("NULL" if v is None else str(v) for v in f) for f in filas]
    finally: c.close()
    return "\n".join(sal)


def _texto(n, b):
    """Lo que se enseña de un fichero. Un Parquet no es texto: se cuenta lo que lleva dentro."""
    if n.endswith((".parquet", ".orc")):
        from pyspark.sql._parquet import describir
        with contextlib.suppress(Exception): return describir(b, b"ORC" if n.endswith(".orc") else b"PAR1")
    return b[:4000].decode("utf-8", "replace")


def carpeta():
    """Los ficheros visibles que hay ahora: [ruta, bytes, principio del texto]."""
    sal = []
    for raiz, ds, fs in os.walk("."):
        ds[:] = sorted(d for d in ds if not d.startswith("."))
        for n in sorted(fs):
            if n.startswith("."): continue
            r = os.path.join(raiz, n)
            corta = os.path.relpath(r, ".").replace(os.sep, "/")
            with open(r, "rb") as f: b = f.read() if n.endswith((".parquet", ".orc", ".db")) else f.read(4000)
            if n.endswith(".db"):
                if BASES.get(corta) != b: sal.append([corta, len(b), _tablas(r) if b else ""])
                continue
            sal.append([corta, os.path.getsize(r), None if n.endswith((".gz", ".bz2", ".deflate", ".delta", ".snapshot")) else _texto(n, b)])
    return sal


def _valor(v, orden=False):
    """Forma comparable de un resultado. El orden de filas de un DataFrame solo cuenta si el ejercicio lleva `orden`."""
    if type(v).__name__ == "Column": return ("columna", repr(v))       # acepta cualquier atributo: hasattr no sirve
    if type(v).__module__.startswith("pyspark.pandas."):          # de la API de pandas sobre Spark cuentan también las columnas del índice, si tienen nombre
        if type(v).__name__ == "Index": return ("serie de pandas sobre Spark", str(v.dtype), sorted(map(repr, v.to_list())))
        p = v.to_pandas(); suelta = p.ndim == 1; con = [n for n in p.index.names if n is not None]
        p = p.to_frame(p.name if p.name is not None else 0) if suelta else p
        if con: p = p.reset_index()
        filas = [repr(tuple(map(_celda, f))) for f in p.itertuples(index=False, name=None)]
        if not orden: filas.sort()
        if suelta: return ("serie de pandas sobre Spark", list(map(str, p.dtypes)), filas)
        return ("tabla de pandas sobre Spark", list(map(str, p.columns)), list(map(str, p.dtypes)), filas)
    if type(v).__module__.startswith("pandas"):          # de una tabla de pandas cuentan las columnas y los valores, no el índice; cada tipo, con lo que guarda
        if type(v).__name__ == "Series": return ("serie", str(v.dtype), [_celda(x) for x in v])
        filas = [repr(tuple(map(_celda, f))) for f in v.itertuples(index=False, name=None)]
        if not orden: filas.sort()
        return ("tabla de pandas", list(map(str, v.columns)), list(map(str, v.dtypes)), filas)
    if hasattr(v, "schema") and hasattr(v, "collect"):
        filas = [repr(tuple(_num(x) for x in f)) for f in v.collect()]
        if not orden: filas.sort()
        return ("tabla", [c.lower() for c in v.columns], [t for _, t in v.dtypes], filas)
    if hasattr(v, "glom"): return ("rdd", sorted(map(repr, v.collect())))
    if isinstance(v, (list, tuple)): return ("lista", [_valor(x) for x in v])
    if isinstance(v, dict): return ("diccionario", {k: _valor(x) for k, x in v.items()})
    if isinstance(v, (set, frozenset)): return ("conjunto", v)
    if v is None: return ("nada", v)
    tipo = "lógico" if isinstance(v, bool) else "texto" if isinstance(v, str) else "número" if isinstance(v, (int, float)) else "decimal" if isinstance(v, Decimal) else "valor"
    return (tipo, _num(v))


def _celda(v):
    """Un valor de pandas o de numpy, como uno de Python. Vacío es vacío: None, NaN o NaT."""
    v = v.item() if hasattr(v, "item") else v
    return None if v is None or v != v else _num(v)


NOMBRES = {"tabla": "un DataFrame de Spark", "tabla de pandas sobre Spark": "un DataFrame de pandas sobre Spark", "serie de pandas sobre Spark": "una Serie de pandas sobre Spark", "tabla de pandas": "un DataFrame de pandas", "serie": "una Serie de pandas", "rdd": "un RDD", "columna": "una columna suelta", "lista": "una lista", "diccionario": "un diccionario", "conjunto": "un conjunto",
           "nada": "`None`", "lógico": "`True` o `False`", "texto": "un texto", "número": "un número", "decimal": "un `Decimal`", "valor": "otro tipo de valor"}


def inicial(t):
    """Ya ejecutado, Spark real enseña dos planes, el definitivo y el de salida, también dentro de lo guardado con cache(). Deja solo el de salida, que es el de la web."""
    sal, fuera, abre = [], None, None
    for l in t.split("\n"):
        if l.endswith("+- == Final Plan =="): fuera = l[:-len("+- == Final Plan ==")]; sal[-1] = sal[-1].replace("isFinalPlan=true", "isFinalPlan=false"); continue
        if fuera is not None:
            if l == fuera + "+- == Initial Plan ==": abre, fuera = fuera, None
            continue
        if abre is not None: l, abre = abre + "+- " + l[len(abre) + 3:], None
        sal.append(l)
    return "\n".join(sal)


def plan(df, modo="simple"):
    """El plan de explain() como texto, sin los numeros internos ni las rutas. `modo`, los de explain(mode=...)."""
    b = io.StringIO()
    with contextlib.redirect_stdout(b): df.explain(mode=modo)
    return re.sub(r"#\d+L?|, \[plan_id=\d+\]", "", re.sub(r"Location: .*?, PartitionFilters", "PartitionFilters", inicial(b.getvalue())))


def _probar(ns, ej):
    """Evalúa las `pruebas` (llamadas a funciones del alumno). Un error también es un resultado: ("error", tipo, texto)."""
    sal = {}
    for p in ej.get("pruebas", []):
        try:
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()): v = eval(p, {**ns, "glob": glob.glob, "os": os, "plan": plan})
            sal[p] = (_valor(v, ej.get("orden")), repr(v))
        except SystemExit as e: sal[p] = (("salida", codigo_salida(e)), f"el programa termina con el código {codigo_salida(e)}")
        except Exception as e: sal[p] = (("error", type(e).__name__), f"{type(e).__name__}: {e}")
    return sal


def _sesion():
    from pyspark.sql import SparkSession
    return SparkSession.getActiveSession()


def cerrar():
    if _sesion(): _sesion().stop()


def _num(x): return round(x, 6) if isinstance(x, float) else x


def codigo_salida(e): return 0 if e.code is None else 1 if isinstance(e.code, str) else e.code


PYTEST = ["-p", "no:cacheprovider", "-p", "no:faulthandler", "--capture=sys", "--color=no", "-W", "ignore::FutureWarning", "-W", "ignore::DeprecationWarning", "-W", "ignore::ResourceWarning"]


def lanza_pytest(*opciones):
    """`python -m pytest opciones`, en la carpeta de trabajo. Devuelve el código de salida y lo que escribe."""
    import pytest
    estrenar(); sal, gancho = io.StringIO(), sys.meta_path[:]
    os.environ["COLUMNS"] = "80"
    try:
        with warnings.catch_warnings(), contextlib.redirect_stdout(sal), contextlib.redirect_stderr(sal): c = int(pytest.main([*PYTEST, f"--rootdir={CARPETA}", *opciones]))
    finally: sys.meta_path[:] = gancho; os.chdir(CARPETA)
    return c, sal.getvalue()


def _escribe(ruta, texto):
    if os.path.dirname(ruta): os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", encoding="utf-8", newline="") as f: f.write(texto)


def _con_editor(codigo, ficheros, editor, opciones):
    """El código del alumno es un fichero del proyecto, y en vez de ejecutarlo se lanza pytest."""
    preparar(ficheros); _escribe(editor, codigo)
    try: compile(codigo, editor, "exec")
    except SyntaxError as e: return {}, "", f"SyntaxError: {e.msg} (línea {e.lineno})"
    c, sal = lanza_pytest(*opciones.split())
    return {"pytest": c}, sal, None


def _corregir_pytest(ns, ej):
    """Las pruebas deben pasar con el código bueno y con otras formas válidas de escribirlo (`validos`), y fallar con cada `fallos`: el mismo código, estropeado a propósito.
    Cada uno lleva `nombre` y `cambia: {fichero: [lo que hay, lo que se pone]}`."""
    de_pruebas, c = os.path.basename(ej["editor"]).startswith(("test_", "conftest")), ns.get("pytest")
    if c == 5: return False, "pytest no ha encontrado ninguna prueba. El nombre de cada función debe empezar por `test_`."
    if c: return False, "Alguna prueba no pasa, y el código que pruebas está bien. Lee el resultado y revisa lo que esperas." if de_pruebas else "Todavía hay pruebas que no pasan. Lee qué esperaban y qué ha salido."
    def con(cambio):
        antes = {}
        try:
            for f, (a, b) in cambio.items():
                with open(f, encoding="utf-8") as x: antes[f] = x.read()
                if antes[f].count(a) != 1: raise ValueError(f"{f} no contiene una vez: {a}")
                _escribe(f, antes[f].replace(a, b))
            return lanza_pytest("-q", "-x")[0]
        finally:
            for f, x in antes.items(): _escribe(f, x)
    for v in ej.get("validos", []):
        if con(v["cambia"]): return False, f"Tus pruebas fallan con un código que también está bien: {v['nombre']}. Comprueban algo que nadie ha pedido."
    for i, f in enumerate(ej.get("fallos", [])):
        if con(f["cambia"]) == 0: return False, f"Tus pruebas pasan, pero se les escapa un fallo. He cambiado el código para que {f['nombre']}, y siguen en verde." + (f" De los {len(ej['fallos'])} fallos que pruebo, detectan {i}." if i else "")
    n = len(ej.get("fallos", []))
    return True, "Resultado correcto." + (f" He estropeado el código de {n} formas, y tus pruebas las detectan todas." if n > 1 else " He estropeado el código, y tus pruebas lo detectan." if n else "")


def ejecutar(codigo, ficheros=None, ej=None):
    """Con `ficheros`, aunque sea {}, la carpeta de trabajo se vacía y empieza solo con ellos. Si el ejercicio lleva `editor`, el código es ese fichero y lo ejecuta pytest."""
    if ej and ej.get("editor"): return _con_editor(codigo, ficheros, ej["editor"], ej.get("opciones", "-q"))
    estrenar()
    if ficheros is not None: preparar(ficheros)
    ns, sal, error, linea = {"__name__": "__main__"}, io.StringIO(), None, None
    try:
        with warnings.catch_warnings(action="ignore"), contextlib.redirect_stdout(sal), contextlib.redirect_stderr(sal): exec(compile(codigo, "<tu código>", "exec"), ns)          # los registros de logging salen por stderr; los avisos de las librerías, no
        if f := _flujos(): sal.write(f.tras_el_programa())
    except SystemExit as e:          # sys.exit(): el programa ha acabado porque ha querido, y con que codigo
        if isinstance(e.code, str): sal.write(e.code + "\n")
        sal.write(f"El programa ha terminado con el código {codigo_salida(e)}.\n")
    except SyntaxError as e:
        error, linea = f"SyntaxError: {e.msg} (línea {e.lineno})", e.lineno
    except ModuleNotFoundError as e:
        linea = next((f.lineno for f in reversed(traceback.extract_tb(e.__traceback__)) if f.filename == "<tu código>"), None)
        error = f"ModuleNotFoundError: No module named '{e.name}'" + ("\nEsta página lleva Python, PySpark, Delta, pandas y lo básico de Airflow y de Kafka. Para otros paquetes, usa el cuaderno de la lección." if "yodide" in str(e) else "") + (f"\n(línea {linea} de tu código)" if linea else "")
    except Exception as e:
        linea = next((f.lineno for f in reversed(traceback.extract_tb(e.__traceback__)) if f.filename == "<tu código>"), None)
        error = f"{type(e).__name__}: {e}" + (f"\n(línea {linea} de tu código)" if linea else "")
    return ns, sal.getvalue(), error


def referencia(ej):
    """Resultados de la solución. Estrena sesión: si usara la del alumno, heredaría su nombre y su configuración."""
    cerrar()
    ns, _, err = ejecutar(ej["solucion"], ej.get("ficheros", {}))
    return ({} if err else {n: _valor(ns[n], ej.get("orden")) for n in ej["comprobar"]} | _probar(ns, ej)), err


def _diferencia(nombre, a, b):
    """En qué se distingue lo que sale de lo que se esperaba."""
    if a[0] != b[0]: return f"`{nombre}` debería ser {NOMBRES[b[0]]} y ahora es {NOMBRES[a[0]]}."
    if b[0] == "lista" and len(a[1]) != len(b[1]): return f"`{nombre}` tiene {len(a[1])} elementos y se esperaban {len(b[1])}."
    if b[0] == "diccionario" and a[1].keys() != b[1].keys(): return f"Las claves de `{nombre}` son {list(a[1])} y se esperaban {list(b[1])}."
    if b[0].startswith("tabla"):
        if a[1] != b[1]: return f"Las columnas de `{nombre}` son {a[1]} y se esperaban {b[1]}."
        if a[2] != b[2]: return f"Los tipos de `{nombre}` son {a[2]} y se esperaban {b[2]}."
        if len(a[3]) != len(b[3]): return f"`{nombre}` tiene {len(a[3])} filas y se esperaban {len(b[3])}."
        if sorted(a[3]) == sorted(b[3]): return f"`{nombre}` tiene las filas correctas, pero en otro orden."
    return f"`{nombre}` tiene la forma correcta, pero algún valor no coincide con lo esperado."


def _estilo(limpio, ej):
    """Lo que el ejercicio pide usar o evitar, si no se cumple."""
    def lleva(u): return u in limpio or u.isupper() and u in " ".join(limpio.upper().split())          # en SQL da igual GROUP BY que group by
    for u in ej.get("usa", []):
        if not lleva(u): return f"El resultado es correcto, pero el ejercicio pide usar `{u}`."
    for u in ej.get("evita", []):
        if lleva(u): return f"El resultado es correcto, pero el ejercicio pide hacerlo sin `{u}`."


def corregir(ns, codigo, ej, jobs=None):
    """Devuelve (correcto, mensaje)."""
    limpio, mios = re.sub(r"#.*", "", codigo), {}
    if ej.get("editor"):
        bien, mensaje = _corregir_pytest(ns, ej)
        falta = _estilo(limpio, ej) if bien else None
        return (False, falta) if falta else (bien, mensaje)
    for nombre in ej["comprobar"]:
        if nombre not in ns: return False, f"No encuentro la variable `{nombre}`. Créala con ese nombre exacto."
        try: mios[nombre] = _valor(ns[nombre], ej.get("orden"))
        except Exception as e:
            if _sesion() is None: return False, f"No puedo leer `{nombre}` porque has cerrado la sesión con `spark.stop()`. Quita esa línea y vuelve a probar."
            return False, f"Al calcular `{nombre}` aparece un error: {e}"
    probadas = _probar(ns, ej)
    ref, err = referencia(ej)
    if err: return False, "La solución de referencia ha fallado: " + err
    for nombre, a in mios.items():
        if a != ref[nombre]: return False, _diferencia(nombre, a, ref[nombre])
    for p, (a, txt) in probadas.items():
        if a != ref[p][0] and a[0] == ref[p][0][0] and a[0].startswith("tabla"): return False, "He probado tu código. " + _diferencia(p, a, ref[p][0])
        if a != ref[p][0]: return False, f"He probado `{p}`. Esperaba `{ref[p][1]}` y sale `{txt}`."
    if falta := _estilo(limpio, ej): return False, falta
    if jobs is not None and "max_jobs" in ej and jobs > ej["max_jobs"]:
        return False, f"El resultado es correcto, pero lanzas {jobs} trabajos y el objetivo es {ej['max_jobs']}."
    return True, "Resultado correcto."
