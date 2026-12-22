"""Ejecuta el código del alumno y lo compara con la solución. Sirve igual con PySpark real."""
import contextlib
import glob
import io
import os
import re
import shutil
import tempfile
import traceback
from decimal import Decimal

# La carpeta de trabajo del código: lo que lee y escribe con rutas como "movs.csv" está aquí, y en ningún otro sitio.
CARPETA = os.path.realpath(os.environ.get("SPARKY_CARPETA") or tempfile.mkdtemp(prefix="sparky-"))
os.makedirs(CARPETA, exist_ok=True)
os.chdir(CARPETA)


def preparar(ficheros):
    """Deja la carpeta de trabajo con estos ficheros ({ruta: contenido}) y nada más."""
    os.chdir(CARPETA)
    for n in os.listdir(CARPETA):
        r = os.path.join(CARPETA, n)
        if os.path.isdir(r): shutil.rmtree(r, ignore_errors=True)
        else:
            with contextlib.suppress(OSError): os.remove(r)
    for ruta, texto in (ficheros or {}).items():
        if os.path.dirname(ruta): os.makedirs(os.path.dirname(ruta), exist_ok=True)
        with open(ruta, "w", encoding="utf-8", newline="") as f: f.write(texto)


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
            with open(r, "rb") as f: b = f.read() if n.endswith((".parquet", ".orc")) else f.read(4000)
            sal.append([os.path.relpath(r, ".").replace(os.sep, "/"), os.path.getsize(r), None if n.endswith((".gz", ".bz2", ".deflate")) else _texto(n, b)])
    return sal


def _valor(v, orden=False):
    """Forma comparable de un resultado. El orden de filas de un DataFrame solo cuenta si el ejercicio lleva `orden`."""
    if type(v).__name__ == "Column": return ("columna", repr(v))       # acepta cualquier atributo: hasattr no sirve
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


NOMBRES = {"tabla": "un DataFrame", "rdd": "un RDD", "columna": "una columna suelta", "lista": "una lista", "diccionario": "un diccionario", "conjunto": "un conjunto",
           "nada": "`None`", "lógico": "`True` o `False`", "texto": "un texto", "número": "un número", "decimal": "un `Decimal`", "valor": "otro tipo de valor"}


def plan(df):
    """El plan de explain() como texto, sin los numeros internos de las columnas."""
    b = io.StringIO()
    with contextlib.redirect_stdout(b): df.explain()
    return re.sub(r"#\d+L?", "", b.getvalue())


def _probar(ns, ej):
    """Evalúa las `pruebas` (llamadas a funciones del alumno). Un error también es un resultado: ("error", tipo, texto)."""
    sal = {}
    for p in ej.get("pruebas", []):
        try:
            with contextlib.redirect_stdout(io.StringIO()): v = eval(p, {**ns, "glob": glob.glob, "os": os, "plan": plan})
            sal[p] = (_valor(v, ej.get("orden")), repr(v))
        except Exception as e: sal[p] = (("error", type(e).__name__), f"{type(e).__name__}: {e}")
    return sal


def _sesion():
    from pyspark.sql import SparkSession
    return SparkSession.getActiveSession()


def cerrar():
    if _sesion(): _sesion().stop()


def _num(x): return round(x, 6) if isinstance(x, float) else x


def ejecutar(codigo, ficheros=None):
    """Con `ficheros`, aunque sea {}, la carpeta de trabajo se vacía y empieza solo con ellos."""
    if ficheros is not None: preparar(ficheros)
    ns, sal, error, linea = {"__name__": "__main__"}, io.StringIO(), None, None
    try:
        with contextlib.redirect_stdout(sal): exec(compile(codigo, "<tu código>", "exec"), ns)
    except SyntaxError as e:
        error, linea = f"SyntaxError: {e.msg} (línea {e.lineno})", e.lineno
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
    if b[0] == "tabla":
        if a[1] != b[1]: return f"Las columnas de `{nombre}` son {a[1]} y se esperaban {b[1]}."
        if a[2] != b[2]: return f"Los tipos de `{nombre}` son {a[2]} y se esperaban {b[2]}."
        if len(a[3]) != len(b[3]): return f"`{nombre}` tiene {len(a[3])} filas y se esperaban {len(b[3])}."
        if sorted(a[3]) == sorted(b[3]): return f"`{nombre}` tiene las filas correctas, pero en otro orden."
    return f"`{nombre}` tiene la forma correcta, pero algún valor no coincide con lo esperado."


def corregir(ns, codigo, ej, jobs=None):
    """Devuelve (correcto, mensaje)."""
    limpio, mios = re.sub(r"#.*", "", codigo), {}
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
        if a != ref[p][0] and a[0] == ref[p][0][0] == "tabla": return False, "He probado tu código. " + _diferencia(p, a, ref[p][0])
        if a != ref[p][0]: return False, f"He probado `{p}`. Esperaba `{ref[p][1]}` y sale `{txt}`."
    def lleva(u): return u in limpio or u.isupper() and u in " ".join(limpio.upper().split())          # en SQL da igual GROUP BY que group by
    for u in ej.get("usa", []):
        if not lleva(u): return False, f"El resultado es correcto, pero el ejercicio pide usar `{u}`."
    for u in ej.get("evita", []):
        if lleva(u): return False, f"El resultado es correcto, pero el ejercicio pide hacerlo sin `{u}`."
    if jobs is not None and "max_jobs" in ej and jobs > ej["max_jobs"]:
        return False, f"El resultado es correcto, pero lanzas {jobs} trabajos y el objetivo es {ej['max_jobs']}."
    return True, "Resultado correcto."
