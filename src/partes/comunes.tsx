import { marked } from "marked";
import { useMemo } from "react";
import type { Leccion } from "../datos";
import { partes, type Progreso } from "../progreso";

/** El Markdown sale solo de content/, nunca de lo que escribe el usuario. */
export function Texto({ md, className = "" }: { md: string; className?: string }) {
  const html = useMemo(() => (marked.parse(md, { async: false }) as string)
    .replaceAll("<table>", '<div class="ancho"><table>').replaceAll("</table>", "</table></div>"), [md]);
  return <div className={`prosa ${className}`} dangerouslySetInnerHTML={{ __html: html }} />;
}

export function Particiones({ p, l }: { p: Progreso; l: Leccion }) {
  const x = partes(p, l), n = x.filter((y) => y.hecho).length;
  return <span className="particiones" role="img" aria-label={`${n} de ${x.length} partes completadas`}>
    {x.map((y, i) => <i key={i} className={y.hecho ? "si" : ""} title={y.t} />)}</span>;
}
