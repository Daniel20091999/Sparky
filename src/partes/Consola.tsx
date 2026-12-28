import { useState } from "react";
import type { Ejercicio } from "../datos";
import { ejecutar, type Resultado } from "../motor";
import { Ficheros } from "./comunes";
import { Editor } from "./Editor";

/** Editor, botón de ejecutar y resultado. Con `ej`, además corrige. En un `examen` no se dice si está bien. */
export function Consola({ valor, alCambiar, ej, examen, alTerminar, children }: {
  valor: string; alCambiar: (v: string) => void; ej?: Omit<Ejercicio, "pistas">; examen?: boolean; alTerminar?: (r: Resultado) => void; children?: React.ReactNode;
}) {
  const [r, setR] = useState<Resultado | null>(null);
  const [marcha, setMarcha] = useState(false);
  const [fallo, setFallo] = useState("");
  async function lanzar() {
    if (marcha) return;
    setMarcha(true); setFallo("");
    try { const x = await ejecutar(valor, ej); setR(x); alTerminar?.(x); }
    catch (e) { setFallo((e as Error).message); }
    finally { setMarcha(false); }
  }
  const tareas = r?.jobs.reduce((s, j) => s + j.tareas, 0) ?? 0;
  const conEtapas = r?.jobs.filter((j) => j.detalle?.length) ?? [];
  return (
    <div className="consola">
      {ej?.editor && <p className="tenue editor-de">Este editor es el fichero <code>{ej.editor}</code>. Al ejecutar se lanza <code>pytest {ej.opciones ?? "-q"}</code>.</p>}
      <Editor valor={valor} alCambiar={alCambiar} alEjecutar={lanzar} />
      <div className="fila">
        <button className="boton" onClick={lanzar} disabled={marcha}>{marcha ? "Ejecutando..." : ej && !examen ? "Ejecutar y corregir" : "Ejecutar"}</button>
        <kbd>Ctrl + Intro</kbd>
        {children}
      </div>
      <div aria-live="polite">
        {marcha && !r && <p className="tenue">La primera vez hay que descargar Python{/pandas|numpy/i.test(valor) ? " y pandas" : ej?.editor || /pytest/.test(valor) ? " y pytest" : ""} y tarda unos segundos. Las siguientes son inmediatas.</p>}
        {fallo && <p className="aviso mal">{fallo}</p>}
        {r && <>
          {r.mensaje && !examen && <p className={`aviso ${r.ok ? "bien" : "casi"}`}>{r.mensaje.split("`").map((t, i) => (i % 2 ? <code key={i}>{t}</code> : t))}</p>}
          {(r.salida || !r.error) && <pre className="salida">{r.salida || "(tu código no ha mostrado nada en pantalla)"}</pre>}
          {r.error && <pre className="salida error">{r.error}</pre>}
          {!!r.ficheros?.length && <Ficheros titulo={ej ? "Ficheros que ha creado tu código" : "Ficheros guardados en tu navegador"} lista={r.ficheros} />}
          {(r.jobs.length > 0 || r.transformaciones > 0) && <p className="trabajos">
            <b>{r.jobs.length}</b> {r.jobs.length === 1 ? "trabajo lanzado" : "trabajos lanzados"}{r.jobs.length > 0 && <> ({r.jobs.map((j) => j.accion).join(", ")}), <b>{tareas}</b> tareas</>}
            {!!r.leido?.[0] && <> · ha leído <b>{r.leido[0]}</b> {r.leido[0] === 1 ? "fichero" : "ficheros"} y <b>{r.leido[1].toLocaleString("es")}</b> bytes</>}
            <span title="El simulador cuenta de forma simplificada. Spark real puede lanzar más trabajos internos."> · recuento simplificado</span></p>}
          {conEtapas.length > 0 && <details className="etapas-job">
            <summary>Ver las etapas de cada trabajo</summary>
            {conEtapas.slice(0, 20).map((j) => <div key={j.id}>
              <b>Trabajo {j.id + 1}: {j.accion}</b>
              <ol>{j.detalle!.map(([nombre, n, saltada], i) => <li key={i} className={saltada ? "saltada" : ""}>
                <code>{nombre}</code> {saltada ? "saltada: ya estaba hecha" : `${n} ${n === 1 ? "tarea" : "tareas"}`}</li>)}</ol>
            </div>)}
            {conEtapas.length > 20 && <p>Y {conEtapas.length - 20} trabajos más.</p>}
          </details>}
        </>}
      </div>
    </div>
  );
}
