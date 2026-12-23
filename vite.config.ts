import react from "@vitejs/plugin-react";
import { load } from "js-yaml";
import { createHash } from "node:crypto";
import { copyFileSync, createReadStream, existsSync, mkdirSync, readFileSync } from "node:fs";
import { extname, join } from "node:path";
import { defineConfig, type Plugin } from "vite";
import { huella } from "./src/huella";

/** Las preguntas de examen de una etapa salen de sus lecciones. Las que llevan `examen: false` dependen de su lección y sueltas no se entienden. */
function preguntas(etapa: number, vigilar: (f: string) => void) {
  const leer = (r: string): any => { const f = join(import.meta.dirname, "content", r); vigilar(f); return load(readFileSync(f, "utf8")); };
  return leer("curso.yaml").etapas[etapa - 1].bloques.flatMap((b: any) => b.lecciones.flatMap((l: string) =>
    leer(`${b.id}/${l}.yaml`).quiz.filter((q: any) => q.examen !== false).map(({ p, o, c }: any) =>
      ({ id: `${b.id}-${l}#${createHash("sha1").update(p).digest("hex").slice(0, 6)}`, leccion: `${b.id}-${l}`, p, o, c }))));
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
const TIPOS: Record<string, string> = { ".mjs": "text/javascript", ".wasm": "application/wasm", ".json": "application/json", ".zip": "application/zip" };
const pyodide = (): Plugin => {
  const origen = join(import.meta.dirname, "node_modules", "pyodide");
  return {
    name: "pyodide",
    configureServer(s) {
      s.middlewares.use((req, res, sig) => {
        const f = PYODIDE.find((x) => req.url?.split("?")[0] === `/pyodide/${x}`);
        if (!f) return sig();
        res.setHeader("Content-Type", TIPOS[extname(f)]);
        createReadStream(join(origen, f)).pipe(res);
      });
    },
    writeBundle(o) {
      const d = join(o.dir!, "pyodide");
      mkdirSync(d, { recursive: true });
      for (const f of PYODIDE) {
        if (!existsSync(join(origen, f))) throw new Error(`Falta ${f} en el paquete pyodide`);
        copyFileSync(join(origen, f), join(d, f));
      }
    },
  };
};

export default defineConfig({ base: "./", plugins: [react(), yaml(), pyodide()], worker: { format: "es" } });
