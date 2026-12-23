import { etapas, type Examen } from "../datos";
import type { Falta as Grupo } from "../examenes";
import { aprobado, faltanPara, MATRICULA, situacion, useProgreso, type Progreso } from "../progreso";

export const Candado = () => <svg className="candado" viewBox="0 0 20 20" role="img" aria-label="Cerrado"><path d="M6 9V6.5a4 4 0 0 1 8 0V9" /><rect x="4" y="9" width="12" height="8.5" rx="1.5" /></svg>;

/** El dibujo de un examen según cómo vaya: pendiente, aprobado o matrícula. El trofeo final solo tiene un dibujo, y pendiente va en gris. */
export function Medalla({ p, x }: { p: Progreso; x: Examen }) {
  const bien = aprobado(p, x.id), sufijo = !x.etapa ? "" : !bien ? "-candado" : p.examenes[x.id].mejor >= MATRICULA ? "-matricula" : "";
  return <img className={`medalla ${bien || x.etapa ? "" : "gris"}`} src={`./medallas/${x.medalla}${sufijo}.svg`} alt="" width="52" height="52" />;
}
export const conNota = (n: number) => `${n >= MATRICULA ? "Matrícula" : "Aprobado"} con un ${n} %`;

export const DUDOSO = "Este resultado no se puede comprobar. Repite el examen para que cuente.";
export const DE_ANTES = "Conservas la medalla. Repite el examen para que cuente en tu nivel y en el certificado.";

/** Lo que queda por hacer, agrupado y con un enlace a cada cosa. */
export function Falta({ grupos }: { grupos: Grupo[] }) {
  const de = grupos.reduce((s, g) => s + g.de, 0), llevas = grupos.reduce((s, g) => s + g.llevas, 0), faltan = grupos.filter((g) => g.cosas.length);
  return (
    <div className="falta">
      <p>Llevas <b>{llevas}</b> de {de}, un {Math.floor((100 * llevas) / de)} %.</p>
      <div className="avance" aria-hidden><i style={{ width: `${(100 * llevas) / de}%` }} /></div>
      {faltan.map((g) => <details key={g.titulo} open={faltan.length === 1 || g.cosas.length < 4}>
        <summary>{g.titulo}<small>{g.cosas.length === 1 ? "falta 1" : `faltan ${g.cosas.length}`}</small><svg viewBox="0 0 20 20" aria-hidden><path d="M5 7.5l5 5 5-5" /></svg></summary>
        <ul>{g.cosas.map((c) => <li key={c.ir}><a href={c.ir}>{c.t}</a>{c.en && <small> {c.en}</small>}</li>)}</ul></details>)}
    </div>
  );
}

/** Lo que se ve al pulsar una etapa cerrada, o al entrar en ella por un enlace directo. */
export function EtapaCerrada({ n }: { n: number }) {
  const p = useProgreso(), e = etapas[n - 1], x = faltanPara(p, n);
  if (!e || !x.length) return <><h1>{e ? `La etapa ${n} está abierta` : "Esa etapa no existe"}</h1><p><a className="boton" href="#/">Ir al curso</a></p></>;
  return (
    <section className="cerrada">
      <Candado />
      <h1>La etapa {n} está cerrada</h1>
      <p>Para entrar en «{e.titulo}» te falta aprobar {x.length === 1 ? "un examen" : `${x.length} exámenes, por este orden`}:</p>
      <ul className="examenes">{x.map((y) => <li key={y.id}><FilaExamen x={y} /></li>)}</ul>
      <p>Si ya te sabes esa parte, puedes hacer el examen sin completar antes sus bloques.</p>
      <div className="fila"><a className="boton" href={`#/examen/${x[0].id}`}>Ir al examen de la etapa {x[0].etapa}</a><a href="#/">Volver al curso</a></div>
    </section>
  );
}

export function FilaExamen({ x }: { x: Examen }) {
  const p = useProgreso(), est = p.examenes[x.id], s = situacion(p, x.id), cerrado = !!x.etapa && !!faltanPara(p, x.etapa).length;
  const como = s === "vale" ? conNota(est.mejor) : s === "antes" ? `${conNota(est.mejor)}. ${DE_ANTES}` : s === "dudoso" ? DUDOSO : est?.intento ? "A medias. Sigue donde lo dejaste" : !x.listo ? "En preparación" : cerrado ? "Cerrado"
    : est?.informe ? `Tu mejor nota es un ${est.mejor} %. Hace falta un 70 %` : x.etapa ? "Sin hacer" : "Pendiente";
  return <a className={`examen ${aprobado(p, x.id) ? "si" : ""}`} href={`#/examen/${x.id}`}>
    <Medalla p={p} x={x} /><span><b>{x.titulo}</b><small>{como}</small></span>{(cerrado || (!x.listo && !est?.mejor) || (!x.etapa && !aprobado(p, x.id))) && <Candado />}</a>;
}
