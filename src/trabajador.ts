/// <reference lib="webworker" />
/** Ejecuta el código del alumno en un hilo aparte: si se cuelga, se cierra sin afectar a la página. */
const py = import.meta.glob<string>("../engine/**/*.py", { eager: true, query: "?raw", import: "default" });
let listo: Promise<any> | undefined, pandas: Promise<unknown> | undefined, pytest: Promise<unknown> | undefined;

async function cargar(base: string) {
  const { loadPyodide } = await import(/* @vite-ignore */ `${base}pyodide.mjs`);
  const p = await loadPyodide({ indexURL: base, packageBaseUrl: base });
  for (const [ruta, texto] of Object.entries(py)) {
    const f = "/motor/" + ruta.replace("../engine/", "");
    p.FS.mkdirTree(f.slice(0, f.lastIndexOf("/")));
    p.FS.writeFile(f, texto);
  }
  p.runPython(`
import sys, json, os
sys.path.insert(0, "/motor")
os.environ["SPARKY_CARPETA"] = "/datos"
from pyspark.sql import SparkSession, functions, types
from pyspark.sql._nucleo import Registro
from pyspark.sql._memoria import suelta_todo
import corrector
from corrector import ejecutar, corregir
os.makedirs("/libre", exist_ok=True)
def _tarea(txt):
    d = json.loads(txt)
    SparkSession._activa = SparkSession._remota = None
    suelta_todo()          # lo guardado se reconoce por la consulta: no puede pasar de un ejercicio a otro
    Registro.reiniciar()
    ej = d.get("ejercicio")
    pone = (ej or {}).get("ficheros") or {}
    if not ej: os.chdir("/libre")          # el editor libre conserva sus ficheros de una ejecución a otra
    ns, salida, error = ejecutar(d["codigo"], pone if ej else None, ej)
    r = {"salida": salida[:60000], "error": error, "jobs": list(Registro.jobs), "transformaciones": Registro.transformaciones, "leido": list(Registro.leido),
         "ficheros": [f for f in corrector.carpeta() if f[0] != (ej or {}).get("editor") and (len(pone.get(f[0], "-").encode()) != f[1] or f[0] not in pone)][:40]}
    if ej and not error:
        r["ok"], r["mensaje"] = corregir(ns, d["codigo"], ej, len(r["jobs"]))
    return json.dumps(r)
`);
  return { tarea: p.globals.get("_tarea"), conPandas: () => p.loadPackage("pandas", { messageCallback: () => {} }).then(() => p.runPython("import pandas")),
    conPytest: () => p.loadPackage(PYTEST.map((f) => base + f), { messageCallback: () => {} }).then(() => p.runPython("import pytest")) };
}

/** pandas_udf, applyInPandas, toPandas, import pandas... Son unos megas: solo se descargan si el código los usa, y no cuentan para los 15 segundos. */
const PANDAS = /pandas|numpy|toArray|clusterCenters|\.(values|indices)\b(?!\()/i;          // lo último, de MLlib: en Spark también es de numpy
/** Lo mismo con pytest (b28): el auténtico, algo más de un mega. */
const PYTEST: string[] = __PYTEST__;

addEventListener("message", async (m: MessageEvent) => {
  const { id, base, ...datos } = m.data;
  let cargado = false;
  try {
    listo ??= cargar(base);
    const { tarea, conPandas, conPytest } = await listo;
    if (PANDAS.test(`${datos.codigo} ${datos.ejercicio?.solucion}`)) await (pandas ??= conPandas().catch((e: unknown) => { pandas = undefined; throw e; }));
    if (datos.ejercicio?.editor || /pytest/.test(`${datos.codigo} ${datos.ejercicio?.solucion}`)) await (pytest ??= conPytest().catch((e: unknown) => { pytest = undefined; throw e; }));
    cargado = true;
    postMessage({ id, listo: true });
    if ("codigo" in datos) postMessage({ id, resultado: JSON.parse(tarea(JSON.stringify(datos))) });
  } catch (e) {
    if (!cargado) listo = undefined;
    postMessage({ id, cargado, fallo: String(e) });
  }
});
