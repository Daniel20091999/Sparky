import { useState } from "react";
import type { Leccion } from "../datos";
import { acciones, useProgreso } from "../progreso";

export function Quiz({ l }: { l: Leccion }) {
  const [r, setR] = useState<Record<number, number>>({});
  const [ronda, setRonda] = useState(0);
  const mejor = useProgreso().quiz[l.id];
  const n = l.quiz.length, bien = l.quiz.filter((q, i) => r[i] === q.c).length, fin = Object.keys(r).length === n;
  function responder(i: number, k: number) {
    const x = { ...r, [i]: k };
    setR(x);
    if (Object.keys(x).length === n) acciones.quiz(l.id, l.quiz.filter((q, j) => x[j] === q.c).length / n);
  }
  return (
    <div className="quiz" key={ronda}>
      {mejor !== undefined && !fin && <p className="tenue">Tu mejor resultado: {Math.round(mejor * n)} de {n}.</p>}
      {l.quiz.map((q, i) => (
        <fieldset key={i} disabled={i in r}>
          <legend>{i + 1}. {q.p}</legend>
          {q.o.map((o, k) => {
            const e = !(i in r) ? "" : k === q.c ? "bien" : k === r[i] ? "mal" : "";
            return <button key={k} className={`opcion ${e}`} onClick={() => responder(i, k)}>
              {o}{e && <span>{e === "bien" ? "Correcta" : "Tu respuesta"}</span>}</button>;
          })}
          {i in r && <p role="status">{q.e}</p>}
        </fieldset>))}
      {fin && <div className={`aviso ${bien / n >= 0.6 ? "bien" : "casi"}`}>
        Has acertado {bien} de {n}. {bien / n >= 0.6 ? "Parte superada." : "Necesitas acertar más de la mitad."}{" "}
        <button className="enlace" onClick={() => { setR({}); setRonda(ronda + 1); }}>Repetir las preguntas</button></div>}
    </div>
  );
}
