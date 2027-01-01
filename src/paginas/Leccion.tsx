import { useEffect } from "react";
import { examenes, lecciones } from "../datos";
import { preparar } from "../motor";
import { Contenido, Ficheros, Particiones, Texto } from "../partes/comunes";
import { Practica } from "../partes/Practica";
import { Quiz } from "../partes/Quiz";
import { Simulacro } from "../partes/Simulacro";
import { Video } from "../partes/Video";
import { EtapaCerrada } from "../partes/Falta";
import { aprobado, completa, faltanPara, useProgreso } from "../progreso";

const PESTANAS = { video: "Vídeo", teoria: "Teoría", preguntas: "Preguntas", ejercicios: "Ejercicios" };
type Pestana = keyof typeof PESTANAS;

export function Leccion({ id, pestana }: { id: string; pestana?: string }) {
  const p = useProgreso(), i = lecciones.findIndex((x) => x.id === id), l = lecciones[i];
  const tab: Pestana = pestana && pestana in PESTANAS ? (pestana as Pestana) : "video";
  useEffect(() => { if (tab === "ejercicios" || tab === "preguntas") preparar(); }, [tab]);
  if (!l) return <p>Esa lección no existe. <a href="#/">Volver al curso</a></p>;
  if (faltanPara(p, l.bloque.etapa).length) return <EtapaCerrada n={l.bloque.etapa} />;
  const orden = Object.keys(PESTANAS) as Pestana[], sig = orden[orden.indexOf(tab) + 1], otra = lecciones[i + 1], examen = examenes[l.bloque.etapa - 1];
  const finEtapa = otra?.bloque.etapa !== l.bloque.etapa && examen.listo && !aprobado(p, examen.id);          // la última de la etapa lleva a su examen
  return (
    <>
      <header className="cabecera">
        <p><a href="#/">Bloque {l.bloque.numero}: {l.bloque.titulo}</a></p>
        <h1>{l.numero}. {l.titulo}</h1>
        <Particiones p={p} l={l} />
      </header>
      <nav className="pestanas" aria-label="Partes de la lección">
        {orden.map((k) => <a key={k} href={`#/leccion/${id}/${k}`} aria-current={k === tab ? "page" : undefined}>{PESTANAS[k]}</a>)}
      </nav>
      <Contenido ficha={l}>{(l) => <>
        {tab === "video" && <>
          <Video l={l} key={id} />
          <h2>Al terminar sabrás</h2>
          <ul className="objetivos">{l.objetivos.map((o) => <li key={o}>{o}</li>)}</ul>
          <details className="guion"><summary>Leer el guion del vídeo</summary>{l.video.flatMap((e) => e.pasos).map((t, k) => <p key={k}>{t}</p>)}</details>
        </>}
        {tab === "teoria" && <>
          <Texto md={l.teoria} className="larga" />
          {l.proyecto && <Ficheros titulo="El proyecto al acabar esta lección" lista={Object.entries(l.proyecto).map(([r, t]) => [r, new TextEncoder().encode(t).length, t])} />}
        </>}
        {tab === "preguntas" && (l.simulacro ? <Simulacro l={l} key={id} /> : <Quiz l={l} key={id} />)}
        {tab === "ejercicios" && l.ejercicios.map((e) => <Practica e={e} key={e.id} />)}
      </>}</Contenido>
      <footer className="pie-leccion">
        {sig ? <a className="boton" href={`#/leccion/${id}/${sig}`}>Seguir con {PESTANAS[sig].toLowerCase()}</a>
          : finEtapa ? <a className="boton" href={`#/examen/${examen.id}`}>Ir al examen de la etapa {examen.etapa}</a>
          : otra ? <a className={completa(p, l) ? "boton" : "boton suave"} href={`#/leccion/${otra.id}`}>Siguiente lección: {otra.titulo}</a>
            : <a className="boton" href="#/">Volver al curso</a>}
      </footer>
    </>
  );
}
