/// <reference lib="webworker" />
/** Ejecuta el código del alumno en un hilo aparte: si se cuelga, se cierra sin afectar a la página. */
const py = import.meta.glob<string>("../engine/**/*.py", { eager: true, query: "?raw", import: "default" });
let listo: Promise<any> | undefined;

async function cargar(base: string) {
  const { loadPyodide } = await import(/* @vite-ignore */ `${base}pyodide.mjs`);
  const p = await loadPyodide({ indexURL: base });
  for (const [ruta, texto] of Object.entries(py)) {
    const f = "/motor/" + ruta.replace("../engine/", "");
    p.FS.mkdirTree(f.slice(0, f.lastIndexOf("/")));
    p.FS.writeFile(f, texto);
  }
  p.runPython(`
import sys, json
sys.path.insert(0, "/motor")
from pyspark.sql import SparkSession, functions, types
from pyspark.sql._nucleo import Registro
from corrector import ejecutar, corregir
def _tarea(txt):
    d = json.loads(txt)
    SparkSession._activa = None
    Registro.reiniciar()
    ns, salida, error = ejecutar(d["codigo"])
    r = {"salida": salida[:60000], "error": error, "jobs": list(Registro.jobs), "transformaciones": Registro.transformaciones}
    if d.get("ejercicio") and not error:
        r["ok"], r["mensaje"] = corregir(ns, d["codigo"], d["ejercicio"], len(r["jobs"]))
    return json.dumps(r)
`);
  return p.globals.get("_tarea");
}

addEventListener("message", async (m: MessageEvent) => {
  const { id, base, ...datos } = m.data;
  let cargado = false;
  try {
    listo ??= cargar(base);
    const tarea = await listo;
    cargado = true;
    postMessage({ id, listo: true });
    if ("codigo" in datos) postMessage({ id, resultado: JSON.parse(tarea(JSON.stringify(datos))) });
  } catch (e) {
    if (!cargado) listo = undefined;
    postMessage({ id, cargado, fallo: String(e) });
  }
});
