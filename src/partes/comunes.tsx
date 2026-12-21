import { marked } from "marked";
import { useEffect, useMemo, useState, type ReactNode } from "react";
import { cargar, type Ficha, type Leccion } from "../datos";
import { partes, type Progreso } from "../progreso";

/** El Markdown sale solo de content/, nunca de lo que escribe el usuario. */
export function Texto({ md, className = "" }: { md: string; className?: string }) {
  const html = useMemo(() => (marked.parse(md, { async: false }) as string)
    .replaceAll("<table>", '<div class="ancho"><table>').replaceAll("</table>", "</table></div>"), [md]);
  return <div className={`prosa ${className}`} dangerouslySetInnerHTML={{ __html: html }} />;
}

export function Particiones({ p, l }: { p: Progreso; l: Ficha }) {
  const x = partes(p, l), n = x.filter((y) => y.hecho).length;
  return <span className="particiones" role="img" aria-label={`${n} de ${x.length} partes completadas`}>
    {x.map((y, i) => <i key={i} className={y.hecho ? "si" : ""} title={y.t} />)}</span>;
}

/** Descarga el contenido de una lección y, cuando llega, lo pinta con la función que recibe. */
export function Contenido({ ficha, children }: { ficha: Ficha; children: (l: Leccion) => ReactNode }) {
  const [l, setL] = useState<Leccion | null>(null), [error, setError] = useState(false);
  useEffect(() => {
    let vigente = true;
    setError(false);
    cargar(ficha).then((x) => vigente && setL(x), () => vigente && setError(true));
    return () => { vigente = false; };
  }, [ficha]);
  if (error) return <p className="aviso mal" role="alert">No se ha podido descargar la lección. Comprueba la conexión y <button className="enlace" onClick={() => location.reload()}>recarga la página</button>.</p>;
  if (l?.id !== ficha.id) return <p className="tenue" role="status">Cargando la lección…</p>;
  return children(l);
}
