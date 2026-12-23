import { useState } from "react";
import { bloques, etapas, examenes, lecciones, totalLecciones } from "../datos";
import { queFalta } from "../examenes";
import { Particiones } from "../partes/comunes";
import { Mascota } from "../partes/Mascota";
import { Candado, FilaExamen } from "../partes/Falta";
import { aprobado, completa, conseguido, hastaEtapa, logros, porcentaje, racha, useProgreso } from "../progreso";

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
  const p = useProgreso(), hasta = hastaEtapa(p), pendientes = lecciones.filter((l) => l.bloque.etapa <= hasta && !completa(p, l));
  // Lo siguiente: un examen a medias; si no, una lección de una etapa sin aprobar; si no queda ninguna, su examen; después, el final; y si no, lo que se saltó con «Ya me lo sé».
  const medias = examenes.find((x) => x.listo && p.examenes[x.id]?.intento);
  const examen = medias ?? examenes.find((x) => x.listo && x.etapa > 0 && x.etapa <= hasta && !aprobado(p, x.id))
    ?? examenes.find((x) => !x.etapa && x.listo && !aprobado(p, x.id) && !queFalta(p, x).some((g) => g.cosas.length)), titulado = aprobado(p, "final");
  const nueva = pendientes.find((l) => !aprobado(p, `${l.bloque.etapa}`)), sig = medias ? undefined : nueva ?? (examen ? undefined : pendientes[0]), pct = porcentaje(p), dias = racha(p.dias);
  const cero = pct === 0 && sig === lecciones[0], empezada = sig && (p.videos[sig.id] || p.posicion[sig.id] || sig.id in p.quiz || sig.id in p.respuestas);
  return (
    <>
      <section className="saludo">
        <div>
          <h1>Hola, {p.nombre}</h1>
          {sig ? <>
            <p>{cero ? "Empezamos desde cero. Tu primera lección dura unos dos minutos de vídeo." : `Te toca la lección ${sig.numero}: ${sig.titulo}.`}</p>
            <a className="boton" href={`#/leccion/${sig.id}`}>{cero ? "Empezar el curso" : empezada ? "Continuar la lección" : "Empezar la lección"}</a>
          </> : examen ? <>
            <p>{medias ? `Tienes a medias ${examen.etapa ? `el examen de la etapa ${examen.etapa}` : "el examen final"}.` : !examen.etapa ? "Lo has completado todo. Solo te queda el examen final." : `Has terminado las lecciones de la etapa ${examen.etapa}. Te toca su examen${examen.etapa < etapas.length ? ", que abre la siguiente" : ""}.`}</p>
            <a className="boton" href={`#/examen/${examen.id}`}>{medias ? "Seguir con el examen" : "Ir al examen"}</a>
          </> : titulado ? <>
            <p>Has terminado el curso. ¡Enhorabuena!</p>
            <a className="boton" href="#/certificado">Ver mi certificado</a>
          </> : <>
            <p>Has completado todas las lecciones publicadas. Repasa con los ejercicios mientras llegan más.</p>
            <a className="boton" href="#/ejercicios">Practicar</a></>}
        </div>
        <Mascota />
      </section>
      <dl className="cifras">
        <div><dt>De lo publicado</dt><dd>{pct}%</dd></div>
        <div><dt>Lecciones completas</dt><dd>{lecciones.filter((l) => completa(p, l)).length}<small> de {lecciones.length}</small></dd></div>
        <div><dt>Logros</dt><dd>{logros.filter((l) => conseguido(p, l)).length}<small> de {logros.length}</small></dd></div>
        <div><dt>Días seguidos</dt><dd>{dias}</dd></div>
      </dl>
      <h2>El curso</h2>
      <p className="tenue">{etapas.length} etapas, {bloques.length} bloques y {totalLecciones} lecciones previstas. Ya puedes hacer {lecciones.length}; el resto se irá publicando por orden.</p>
      {etapas.map((e, i) => (
        <section key={e.titulo} className="etapa">
          <h2>Etapa {i + 1}: {e.titulo}</h2>
          <p className="tenue">{e.resumen}</p>
          {i + 1 > hasta && <a className="llave" href={`#/etapa/${i + 1}`}><Candado />Etapa cerrada. Ver qué me falta para entrar</a>}
          <ol className="temario">
            {e.bloques.map((b) => {
              const abierto = abiertos[b.id] ?? b === (sig ?? pendientes[0])?.bloque;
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
                    <li key={l.id}><a href={`#/leccion/${l.id}`}><span>{l.numero}. {l.titulo}</span>{i + 1 > hasta ? <Candado /> : <Particiones p={p} l={l} />}</a></li>))}</ul></details>}
                  {b.previstas.length > 0 && <details><summary>{b.previstas.length} lecciones en preparación</summary>
                    <ul className="previstas">{b.previstas.map((t) => <li key={t}>{t}</li>)}</ul></details>}
                </div>
              </li>;
            })}
          </ol>
          <FilaExamen x={examenes[i]} />
        </section>))}
      <section className="etapa"><h2>Al terminar el curso</h2><p className="tenue">Un examen con lo de las 8 etapas y, si lo apruebas, tu certificado en PDF.</p><FilaExamen x={examenes[etapas.length]} /></section>
    </>
  );
}
