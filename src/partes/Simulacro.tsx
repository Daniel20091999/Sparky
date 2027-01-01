import { useEffect, useState } from "react";
import type { Leccion } from "../datos";
import { huella } from "../huella";
import { acciones, simulacros, useProgreso, type Hoja } from "../progreso";
import { Enunciado, Pico } from "./comunes";

const reloj = (ms: number) => { const s = Math.max(0, Math.ceil(ms / 1000)), dos = (n: number) => `${n}`.padStart(2, "0"); return `${Math.floor(s / 3600)}:${dos(Math.floor(s / 60) % 60)}:${dos(s % 60)}`; };

/** Las preguntas de una lección, como en un examen de certificación: con reloj, sin corregir hasta entregar y con el resultado por temas.
 *  El intento a medias se guarda aparte del progreso. Al entregar cuenta igual que las preguntas de cualquier lección. */
export function Simulacro({ l }: { l: Leccion }) {
  const p = useProgreso(), dadas = p.respuestas[l.id], mejor = p.quiz[l.id], minutos = l.simulacro!;
  const qs = l.quiz.map((q) => ({ ...q, id: huella(q.p), buena: huella(q.o[q.c]) })), n = qs.length;
  const [hoja, setHoja] = useState<Hoja | null>(() => simulacros.leer(l.id)), [ahora, setAhora] = useState(Date.now), [seguro, setSeguro] = useState(false), [tarde, setTarde] = useState(false);
  const poner = (h: Hoja | null) => { simulacros.guardar(l.id, h); setHoja(h); };
  const empezar = (conReloj: boolean) => { setAhora(Date.now()); setSeguro(false); setTarde(false); poner({ fin: conReloj ? Date.now() + minutos * 60000 : 0, r: {} }); scrollTo(0, 0); };
  function entregar(h: Hoja) {
    acciones.responder(l.id, h.r, qs.filter((q) => h.r[q.id] === q.buena).length / n);
    poner(null); scrollTo(0, 0);
  }
  useEffect(() => { if (hoja?.fin) { const t = setInterval(() => setAhora(Date.now()), 500); return () => clearInterval(t); } }, [hoja?.fin]);
  const queda = hoja?.fin ? hoja.fin - ahora : 1;
  useEffect(() => { if (hoja && queda <= 0) { setTarde(true); entregar(hoja); } }, [queda <= 0]);

  if (hoja) {
    const blancas = qs.filter((q) => !(q.id in hoja.r)).length;
    return (
      <div className="quiz">
        <p className="reloj"><span>{n - blancas} de {n} contestadas</span>{hoja.fin > 0 && <b role="timer" className={queda < 300000 ? "poco" : ""}>{reloj(queda)}</b>}</p>
        {qs.map((q, i) => <fieldset key={q.id}><Enunciado n={i + 1} q={q} />
          {q.o.map((o, k) => { const si = hoja.r[q.id] === huella(o); return <button key={k} type="button" className={`opcion ${si ? "elegida" : ""}`} aria-pressed={si} onClick={() => poner({ ...hoja, r: { ...hoja.r, [q.id]: huella(o) } })}>
            <Pico t={o} />{si && <span>Tu respuesta</span>}</button>; })}</fieldset>)}
        <footer className="entrega">
          {seguro ? <div className="aviso casi elige" role="alert"><b>{blancas ? `Te ${blancas === 1 ? "queda 1 pregunta" : `quedan ${blancas} preguntas`} sin responder` : "¿Entregar el simulacro?"}</b><p>{blancas ? "En blanco cuentan como fallo. Contesta siempre, aunque dudes." : "Después verás todas las respuestas."}</p>
            <div className="fila"><button className="boton" onClick={() => entregar(hoja)}>{blancas ? "Entregar igualmente" : "Sí, entregar"}</button><button className="boton suave" onClick={() => setSeguro(false)}>Seguir</button></div></div>
            : <button className="boton" onClick={() => setSeguro(true)}>Entregar el simulacro</button>}
        </footer>
      </div>
    );
  }
  const hecho = mejor !== undefined && !!dadas, bien = hecho ? qs.filter((q) => dadas[q.id] === q.buena) : [], temas = [...new Set(qs.map((q) => q.tema!))];
  return (
    <div className="quiz">
      {tarde && <p className="aviso casi" role="status">Se acabó el tiempo. Se ha entregado lo que tenías contestado.</p>}
      {hecho && <div className={`aviso ${bien.length / n >= 0.6 ? "bien" : "casi"}`} role="status">Has acertado {bien.length} de {n}, un {Math.floor((100 * bien.length) / n)} %. {bien.length / n >= 0.6 ? "Parte superada." : mejor >= 0.6 ? "Esta parte ya la tenías superada." : "Para superarla hace falta un 60 %."}</div>}
      {mejor !== undefined && Math.round(mejor * n) > bien.length && <p className="tenue">Tu mejor resultado: {Math.round(mejor * n)} de {n}.</p>}
      {hecho && <><h2>Por temas</h2><ul className="temas">{temas.map((t) => { const de = qs.filter((q) => q.tema === t), b = de.filter((q) => bien.includes(q)).length;
        return <li key={t}><span>{t}</span><meter min={0} max={de.length} value={b} aria-label={t} /><b>{b} de {de.length}</b></li>; })}</ul></>}
      <h2>{hecho ? "Repetirlo" : "Cómo es"}</h2>
      {!hecho && <ul className="reglas">
        <li><b>{n} preguntas en {minutos} minutos</b>, el tamaño del examen de certificación. Son preguntas nuestras: ninguna está sacada de un examen real.</li>
        <li>No se corrige nada hasta que entregas. Puedes cambiar cualquier respuesta antes.</li>
        <li>Lo que dejes en blanco cuenta como fallo. Si se acaba el tiempo, se entrega solo.</li>
        <li>En las preguntas con código, <code>spark</code>, <code>F</code> y <code>Window</code> ya están listos.</li>
        <li>Si cierras la página, tus respuestas se guardan, pero el reloj sigue corriendo.</li>
      </ul>}
      <div className="fila"><button className="boton" onClick={() => empezar(true)}>Empezar con reloj</button><button className="boton suave" onClick={() => empezar(false)}>Hacerlo sin reloj</button></div>
      {hecho && <><h2>Todas las respuestas</h2>{qs.map((q, i) => <fieldset key={q.id} disabled><Enunciado n={i + 1} q={q} />
        {q.o.map((o, k) => { const e = k === q.c ? "bien" : huella(o) === dadas[q.id] ? "mal" : ""; return <button key={k} className={`opcion ${e}`}><Pico t={o} />{e && <span>{e === "bien" ? "Correcta" : "Tu respuesta"}</span>}</button>; })}
        <p>{!(q.id in dadas) && "La dejaste en blanco. "}<Pico t={q.e} />{q.repasa && <> <a href={`#/leccion/${q.repasa}/teoria`}>Ver dónde se explica</a></>}</p></fieldset>)}</>}
    </div>
  );
}
