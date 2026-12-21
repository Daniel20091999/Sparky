"""Ejecuta el código del alumno y lo compara con la solución. Sirve igual con PySpark real."""
import contextlib
import io
import re
import traceback


def _valor(v):
    """Forma comparable de un resultado; el orden de filas de un DataFrame no cuenta."""
    if hasattr(v, "schema") and hasattr(v, "collect"):
        filas = sorted(repr(tuple(_num(x) for x in f)) for f in v.collect())
        return ("tabla", [c.lower() for c in v.columns], [t for _, t in v.dtypes], filas)
    if hasattr(v, "glom"): return ("rdd", sorted(map(repr, v.collect())))
    if isinstance(v, (list, tuple)): return ("lista", [_valor(x) for x in v])
    return ("valor", _num(v))


def _sesion():
    from pyspark.sql import SparkSession
    return SparkSession.getActiveSession()


def cerrar():
    if _sesion(): _sesion().stop()


def _num(x): return round(x, 6) if isinstance(x, float) else x


def ejecutar(codigo):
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
    ns, _, err = ejecutar(ej["solucion"])
    return ({} if err else {n: _valor(ns[n]) for n in ej["comprobar"]}), err


def corregir(ns, codigo, ej, jobs=None):
    """Devuelve (correcto, mensaje)."""
    limpio, mios = re.sub(r"#.*", "", codigo), {}
    for nombre in ej["comprobar"]:
        if nombre not in ns: return False, f"No encuentro la variable `{nombre}`. Créala con ese nombre exacto."
        try: mios[nombre] = _valor(ns[nombre])
        except Exception as e:
            if _sesion() is None: return False, f"No puedo leer `{nombre}` porque has cerrado la sesión con `spark.stop()`. Quita esa línea y vuelve a probar."
            return False, f"Al calcular `{nombre}` aparece un error: {e}"
    ref, err = referencia(ej)
    if err: return False, "La solución de referencia ha fallado: " + err
    for nombre, a in mios.items():
        b = ref[nombre]
        if a == b: continue
        if a[0] != b[0]:
            que = {"tabla": "un DataFrame", "rdd": "un RDD", "lista": "una lista", "valor": "un valor suelto"}
            return False, f"`{nombre}` debería ser {que[b[0]]} y ahora es {que[a[0]]}."
        if b[0] == "tabla":
            if a[1] != b[1]: return False, f"Las columnas de `{nombre}` son {a[1]} y se esperaban {b[1]}."
            if a[2] != b[2]: return False, f"Los tipos de `{nombre}` son {a[2]} y se esperaban {b[2]}."
            if len(a[3]) != len(b[3]): return False, f"`{nombre}` tiene {len(a[3])} filas y se esperaban {len(b[3])}."
        return False, f"`{nombre}` tiene la forma correcta, pero algún valor no coincide con lo esperado."
    for u in ej.get("usa", []):
        if u not in limpio: return False, f"El resultado es correcto, pero el ejercicio pide usar `{u}`."
    for u in ej.get("evita", []):
        if u in limpio: return False, f"El resultado es correcto, pero el ejercicio pide hacerlo sin `{u}`."
    if jobs is not None and "max_jobs" in ej and jobs > ej["max_jobs"]:
        return False, f"El resultado es correcto, pero lanzas {jobs} trabajos y el objetivo es {ej['max_jobs']}."
    return True, "Resultado correcto."
