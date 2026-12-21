import { bloques, lecciones } from "../datos";
import { Particiones } from "../partes/comunes";
import { Mascota } from "../partes/Mascota";
import { completa, logros, porcentaje, racha, useProgreso } from "../progreso";

export function Inicio() {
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
      <ol className="temario">
        {bloques.map((b) => (
          <li key={b.id} className={b.lecciones.length ? "" : "pronto"}>
            <div className="num" aria-hidden>{b.numero}</div>
            <div>
              <h3>{b.titulo}</h3>
              <p>{b.resumen}{!b.lecciones.length && <em> En preparación.</em>}</p>
              {b.lecciones.length > 0 && <ul>{b.lecciones.map((l) => (
                <li key={l.id}><a href={`#/leccion/${l.id}`}><span>{l.numero}. {l.titulo}</span><Particiones p={p} l={l} /></a></li>))}</ul>}
            </div>
          </li>))}
      </ol>
    </>
  );
}
