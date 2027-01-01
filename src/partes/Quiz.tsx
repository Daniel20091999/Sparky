import { useState } from "react";
import type { Leccion } from "../datos";
import { huella } from "../huella";
import { acciones, useProgreso } from "../progreso";
import { Enunciado, Pico } from "./comunes";

const vacia = {};
/** Lo contestado se guarda al momento. Al volver a entrar salen marcadas las acertadas; las falladas, en blanco para intentarlas otra vez. */
export function Quiz({ l }: { l: Leccion }) {
  const p = useProgreso(), dadas = p.respuestas[l.id] ?? vacia, mejor = p.quiz[l.id];
  const qs = l.quiz.map((q) => ({ ...q, id: huella(q.p), buena: huella(q.o[q.c]) })), n = qs.length;
  const buenas = () => new Set(qs.filter((q) => dadas[q.id] === q.buena).map((q) => q.id));
  const [vistas, setVistas] = useState(buenas), [ronda, setRonda] = useState(0);          // las que se ven contestadas
  const bien = buenas().size, contestadas = qs.filter((q) => q.id in dadas).length, fin = contestadas === n, blancas = n - vistas.size;
  function responder(q: (typeof qs)[number], k: number) {
    const x = { ...dadas, [q.id]: huella(q.o[k]) };
    setVistas(new Set(vistas).add(q.id));
    acciones.responder(l.id, x, qs.every((y) => y.id in x) ? qs.filter((y) => x[y.id] === y.buena).length / n : undefined);
  }
  return (
    <div className="quiz" key={ronda}>
      {mejor !== undefined && (!fin || Math.round(mejor * n) > bien) && <p className="tenue">Tu mejor resultado: {Math.round(mejor * n)} de {n}.</p>}
      {qs.map((q, i) => {
        const ya = vistas.has(q.id);
        return <fieldset key={q.id} disabled={ya}>
          <Enunciado n={i + 1} q={q} />
          {q.o.map((o, k) => {
            const e = !ya ? "" : k === q.c ? "bien" : huella(o) === dadas[q.id] ? "mal" : "";
            return <button key={k} className={`opcion ${e}`} onClick={() => responder(q, k)}>
              <Pico t={o} />{e && <span>{e === "bien" ? "Correcta" : "Tu respuesta"}</span>}</button>;
          })}
          {ya && <p role="status"><Pico t={q.e} /></p>}
        </fieldset>;
      })}
      {contestadas > 0 && <div className={`aviso ${!fin ? "" : bien / n >= 0.6 ? "bien" : "casi"}`}>
        {!fin ? `Has contestado ${contestadas} de ${n}.` : `Has acertado ${bien} de ${n}. ${bien / n >= 0.6 ? "Parte superada." : (mejor ?? 0) >= 0.6 ? "Esta parte ya la tenías superada." : "Necesitas acertar más de la mitad."}`}{" "}
        {fin && bien < n && (blancas ? "Puedes volver a intentar las que has fallado." : <button className="enlace" onClick={() => setVistas(buenas())}>Volver a intentar las falladas</button>)}{" "}
        <button className="enlace" onClick={() => { acciones.responder(l.id, {}); setVistas(new Set()); setRonda(ronda + 1); }}>Repetir las preguntas</button></div>}
    </div>
  );
}
