import react from "@vitejs/plugin-react";
import { load } from "js-yaml";
import { createHash } from "node:crypto";
import { copyFileSync, createReadStream, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { extname, join } from "node:path";
import { defineConfig, type Plugin } from "vite";
import { huella } from "./src/huella";

/** Las preguntas de examen de una etapa salen de sus lecciones, salvo de los simulacros, que son 45 de golpe. Las que llevan `examen: false` dependen de su lección y sueltas no se entienden. */
function preguntas(etapa: number, vigilar: (f: string) => void) {
  const leer = (r: string): any => { const f = join(import.meta.dirname, "content", r); vigilar(f); return load(readFileSync(f, "utf8")); };
  return leer("curso.yaml").etapas[etapa - 1].bloques.flatMap((b: any) => b.lecciones.flatMap((l: string) =>
    [leer(`${b.id}/${l}.yaml`)].flatMap((x) => (x.simulacro ? [] : x.quiz)).filter((q: any) => q.examen !== false).map(({ p, codigo, o, c }: any) =>
      ({ id: `${b.id}-${l}#${createHash("sha1").update(p).digest("hex").slice(0, 6)}`, leccion: `${b.id}-${l}`, p, codigo, o, c }))));
}

/** Importa los .yaml de content/ como objetos. Con ?ficha solo trae lo que el índice del curso necesita de una lección. */
const yaml = (): Plugin => ({
  name: "yaml",
  transform(texto, ruta) {
    const [id, modo] = ruta.split("?");
    if (!id.endsWith(".yaml")) return;
    let d: any = load(texto);
    const examen = /examenes\/etapa-(\d)\.yaml$/.exec(id.replaceAll("\\", "/"));
    if (examen && modo === "ficha") d = true;          // para el índice basta con saber que existe
    else if (examen) d.preguntas = preguntas(+examen[1], (f) => this.addWatchFile(f));
    else if (modo === "ficha") {
      const ejercicios = d.ejercicios.map((e: any) => ({ id: e.id, titulo: e.titulo, nivel: e.nivel }));
      d = { id: d.id, titulo: d.titulo, ejercicios, aciertos: Object.fromEntries(d.quiz.map((q: any) => [huella(q.p), huella(q.o[q.c])])) };
    }
    return { code: `export default ${JSON.stringify(d)}`, map: null };
  },
});

/** Sirve Python (Pyodide) desde la propia web, sin depender de un servidor externo. */
const PYODIDE = ["pyodide.mjs", "pyodide.asm.mjs", "pyodide.asm.wasm", "python_stdlib.zip", "pyodide-lock.json"];
/** Pandas, para las lecciones que lo usan (b25). El navegador solo lo descarga si el código lo pide. */
const PANDAS = ["pandas", "numpy", "python-dateutil", "pytz", "six"];
/** Pytest y lo que necesita (b28), con la misma idea. */
const PYTEST = ["pytest", "pluggy", "iniconfig", "packaging", "pygments"];
const ficheroDe = (p: string): string => JSON.parse(readFileSync(join(import.meta.dirname, "node_modules/pyodide/pyodide-lock.json"), "utf8")).packages[p].file_name;
const TIPOS: Record<string, string> = { ".whl": "application/zip", ".mjs": "text/javascript", ".wasm": "application/wasm", ".json": "application/json", ".zip": "application/zip" };
const pyodide = (): Plugin => {
  const origen = join(import.meta.dirname, "node_modules", "pyodide"), guardados = join(import.meta.dirname, "node_modules", ".cache", "sparky-pandas");
  const { version } = JSON.parse(readFileSync(join(origen, "package.json"), "utf8")), { packages } = JSON.parse(readFileSync(join(origen, "pyodide-lock.json"), "utf8"));
  const ruedas: { file_name: string; sha256: string }[] = [...PANDAS, ...PYTEST].map((p) => packages[p]);
  const sitio = (f: string) => join(ruedas.some((r) => r.file_name === f) ? guardados : origen, f);
  return {
    name: "pyodide",
    /** Los paquetes de pandas y de pytest no vienen con Pyodide: se bajan una vez, al compilar, y se comprueba que son los suyos. */
    async buildStart() {
      mkdirSync(guardados, { recursive: true });
      await Promise.all(ruedas.map(async ({ file_name: f, sha256 }) => {
        const suya = (b: Uint8Array) => createHash("sha256").update(b).digest("hex") === sha256;
        if (existsSync(sitio(f)) && suya(readFileSync(sitio(f)))) return;
        const r = await fetch(`https://cdn.jsdelivr.net/pyodide/v${version}/full/${f}`), b = new Uint8Array(await r.arrayBuffer());
        if (!r.ok || !suya(b)) throw new Error(`No se ha podido descargar ${f}`);
        writeFileSync(sitio(f), b);
      }));
    },
    configureServer(s) {
      s.middlewares.use((req, res, sig) => {
        const f = [...PYODIDE, ...ruedas.map((r) => r.file_name)].find((x) => req.url?.split("?")[0] === `/pyodide/${x}`);
        if (!f) return sig();
        res.setHeader("Content-Type", TIPOS[extname(f)]);
        createReadStream(sitio(f)).pipe(res);
      });
    },
    writeBundle(o) {
      const d = join(o.dir!, "pyodide");
      mkdirSync(d, { recursive: true });
      for (const f of [...PYODIDE, ...ruedas.map((r) => r.file_name)]) {
        if (!existsSync(sitio(f))) throw new Error(`Falta ${f} en el paquete pyodide`);
        copyFileSync(sitio(f), join(d, f));
      }
    },
  };
};

export default defineConfig({ base: "./", plugins: [react(), yaml(), pyodide()], worker: { format: "es" }, define: { __PYTEST__: JSON.stringify(PYTEST.map(ficheroDe)) } });
