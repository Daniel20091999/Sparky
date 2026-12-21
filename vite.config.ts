import react from "@vitejs/plugin-react";
import { load } from "js-yaml";
import { copyFileSync, createReadStream, existsSync, mkdirSync } from "node:fs";
import { extname, join } from "node:path";
import { defineConfig, type Plugin } from "vite";

/** Importa los .yaml de content/ como objetos. Con ?ficha solo trae lo que el índice del curso necesita de una lección. */
const yaml = (): Plugin => ({
  name: "yaml",
  transform(texto, ruta) {
    const [id, modo] = ruta.split("?");
    if (!id.endsWith(".yaml")) return;
    let d: any = load(texto);
    if (modo === "ficha") {
      const ejercicios = d.ejercicios.map((e: any) => ({ id: e.id, titulo: e.titulo, nivel: e.nivel }));
      d = { id: d.id, titulo: d.titulo, ejercicios };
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
