import { useState } from "react";
import { bloques, etapas, lecciones, totalLecciones } from "../datos";
import { Particiones } from "../partes/comunes";
import { Mascota } from "../partes/Mascota";
import { completa, logros, porcentaje, racha, useProgreso } from "../progreso";

const CLAVE = "sparky:bloques";
/** Bloques que la persona ha abierto o cerrado a mano. Los demás siguen la regla: solo el que toca está abierto. */
function useBloques(): [Record<string, boolean>, (id: string, abierto: boolean) => void] {
  const [b, setB] = useState<Record<string, boolean>>(() => { try { return JSON.parse(localStorage.getItem(CLAVE) ?? "{}") ?? {}; } catch { return {}; } });
  return [b, (id, abierto) => {
    const n = { ...b, [id]: abierto };
    setB(n);
    try { localStorage.setItem(CLAVE, JSON.stringify(n)); } catch { /* almacenamiento bloqueado */ }
  }];
}

export function Inicio() {
  const [abiertos, abrir] = useBloques();
  const p = useProgreso(), sig = lecciones.find((l) => !completa(p, l)), pct = porcentaje(p), dias = racha(p.dias);
  const empezada = sig && (p.videos[sig.id] || p.posicion[sig.id] || sig.id in p.quiz);
  return (
    <>
      <section className="saludo">
        <div>
          <h1>Hola, {p.nombre}</h1>
          {sig ? <>
            <p>{pct === 0 ? "Empezamos desde cero. Tu primera lección dura unos dos minutos de vídeo." : `Te toca la lección ${sig.numero}: ${sig.titulo}.`}</p>
            <a className="boton" href={`#/leccion/${sig.id}`}>{pct === 0 ? "Empezar el curso" : empezada ? "Continuar la lección" : "Empezar la lección"}</a>
          </> : <>
            <p>Has completado todas las lecciones publicadas. Repasa con los ejercicios mientras llegan más.</p>
            <a className="boton" href="#/ejercicios">Practicar</a></>}
        </div>
        <Mascota />
      </section>
      <dl className="cifras">
        <div><dt>De lo publicado</dt><dd>{pct}%</dd></div>
        <div><dt>Lecciones completas</dt><dd>{lecciones.filter((l) => completa(p, l)).length}<small> de {lecciones.length}</small></dd></div>
        <div><dt>Logros</dt><dd>{Object.keys(p.logros).length}<small> de {logros.length}</small></dd></div>
        <div><dt>Días seguidos</dt><dd>{dias}</dd></div>
      </dl>
      <h2>El curso</h2>
      <p className="tenue">{etapas.length} etapas, {bloques.length} bloques y {totalLecciones} lecciones previstas. Ya puedes hacer {lecciones.length}; el resto se irá publicando por orden.</p>
      {etapas.map((e, i) => (
        <section key={e.titulo} className="etapa">
          <h2>Etapa {i + 1}: {e.titulo}</h2>
          <p className="tenue">{e.resumen}</p>
          <ol className="temario">
            {e.bloques.map((b) => {
              const abierto = abiertos[b.id] ?? b === sig?.bloque;
              return <li key={b.id} className={b.lecciones.length ? "" : "pronto"}>
                <div className="num" aria-hidden>{b.numero}</div>
                <div>
                  {b.lecciones.length === 0 ? <><h3>{b.titulo}</h3><p>{b.resumen}</p></> : <details className="bloque" open={abierto}>
                    <summary onClick={(x) => { x.preventDefault(); abrir(b.id, !abierto); }}>
                      <span><h3>{b.titulo}</h3><p>{b.resumen}</p></span>
                      <small>{b.lecciones.filter((l) => completa(p, l)).length} de {b.lecciones.length}<span> lecciones</span></small>
                      <svg viewBox="0 0 20 20" aria-hidden><path d="M5 7.5l5 5 5-5" /></svg>
                    </summary>
                    <ul>{b.lecciones.map((l) => (
                    <li key={l.id}><a href={`#/leccion/${l.id}`}><span>{l.numero}. {l.titulo}</span><Particiones p={p} l={l} /></a></li>))}</ul></details>}
                  {b.previstas.length > 0 && <details><summary>{b.previstas.length} lecciones en preparación</summary>
                    <ul className="previstas">{b.previstas.map((t) => <li key={t}>{t}</li>)}</ul></details>}
                </div>
              </li>;
            })}
          </ol>
        </section>))}
    </>
  );
}
