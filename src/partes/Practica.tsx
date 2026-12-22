import { useState } from "react";
import { NIVELES, type Ejercicio } from "../datos";
import { acciones, useProgreso } from "../progreso";
import { Consola } from "./Consola";
import { Ficheros, Texto } from "./comunes";

export function Practica({ e }: { e: Ejercicio }) {
  const p = useProgreso(), est = p.ejercicios[e.id];
  const [pistas, setPistas] = useState(est?.hecho ? 0 : est?.pistas ?? 0);
  const [sol, setSol] = useState(false);
  const codigo = p.borradores[e.id] ?? e.inicial;
  return (
    <article className="practica" id={e.id}>
      <header><h3>{e.titulo}</h3><span className={`nivel n${e.nivel}`}>{NIVELES[e.nivel]}</span>{est?.hecho && <span className="hecho">Resuelto</span>}</header>
      <Texto md={e.enunciado} />
      {e.ficheros && <Ficheros titulo={Object.keys(e.ficheros).length > 1 ? "Ficheros que ya tienes" : "Fichero que ya tienes"}
        lista={Object.entries(e.ficheros).map(([r, t]) => [r, new TextEncoder().encode(t).length, t])} />}
      <Consola valor={codigo} ej={e} alCambiar={(v) => acciones.borrador(e.id, v === e.inicial ? null : v)}
        alTerminar={(r) => (r.ok ? acciones.acierto(e.id) : acciones.fallo(e.id))}>
        <span className="hueco" />
        {pistas < e.pistas.length && <button className="enlace" onClick={() => { setPistas(pistas + 1); acciones.pista(e.id, pistas + 1); }}>
          {pistas ? "Otra pista" : "Dame una pista"}</button>}
        <button className="enlace" onClick={() => { if (!sol) acciones.solucion(e.id); setSol(!sol); }}>{sol ? "Ocultar solución" : "Ver solución"}</button>
        {codigo !== e.inicial && <button className="enlace" onClick={() => acciones.borrador(e.id, null)}>Empezar de nuevo</button>}
      </Consola>
      {pistas > 0 && <ol className="pistas">{e.pistas.slice(0, pistas).map((t) => <li key={t}>{t}</li>)}</ol>}
      {sol && <pre className="salida solucion">{e.solucion}</pre>}
    </article>
  );
}
