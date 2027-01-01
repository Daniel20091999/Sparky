import { marked } from "marked";
import { useEffect, useMemo, useState, type ReactNode } from "react";
import type { Fichero } from "../motor";
import { cargar, type Ficha, type Leccion } from "../datos";
import { partes, type Progreso } from "../progreso";

/** El Markdown sale solo de content/, nunca de lo que escribe el usuario. */
export function Texto({ md, className = "" }: { md: string; className?: string }) {
  const html = useMemo(() => (marked.parse(md, { async: false }) as string)
    .replaceAll("<table>", '<div class="ancho"><table>').replaceAll("</table>", "</table></div>")
    .replace(/<p>(<img src="([^"]+)" alt="([^"]*)"[^>]*>)<\/p>/g, '<figure><a href="$2" target="_blank" rel="noopener">$1</a><figcaption>$3</figcaption></figure>'), [md]);
  return <div className={`prosa ${className}`} dangerouslySetInnerHTML={{ __html: html }} />;
}

export function Particiones({ p, l }: { p: Progreso; l: Ficha }) {
  const x = partes(p, l), n = x.filter((y) => y.hecho).length;
  return <span className="particiones" role="img" aria-label={`${n} de ${x.length} partes completadas`}>
    {x.map((y, i) => <i key={i} className={y.hecho ? "si" : ""} title={y.t} />)}</span>;
}

/** Un texto corto con `código` entre acentos graves. */
export const Pico = ({ t }: { t: unknown }) => <span className="pico">{`${t}`.split(/(``.+?``(?!`)|`[^`]+`)/).map((x, i) => (i % 2 ? <code key={i}>{x.startsWith("``") ? x.slice(2, -2).trim() : x.slice(1, -1)}</code> : x))}</span>;
/** El texto de una pregunta y, si lo lleva, su código. */
export const Enunciado = ({ n, q }: { n: number; q: { p: string; codigo?: string } }) => <><legend>{n}. <Pico t={q.p} /></legend>{q.codigo && <pre className="salida">{q.codigo.trimEnd()}</pre>}</>;

/** Una lista de ficheros que se abren para ver lo que llevan dentro. */
export function Ficheros({ titulo, lista }: { titulo: string; lista: Fichero[] }) {
  return <div className="ficheros"><b>{titulo}</b>
    {lista.map(([ruta, tam, texto]) => <details key={ruta} open={lista.length === 1}>
      <summary><code>{ruta}</code> <span className="tenue">{ruta.endsWith(".db") ? "base de datos" : `${tam.toLocaleString("es")} bytes`}</span></summary>
      <pre className="salida">{texto === null ? "(fichero comprimido)" : texto === "" ? "(vacío)" : texto + (!ruta.endsWith(".db") && new TextEncoder().encode(texto).length < tam ? "\n…" : "")}</pre>
    </details>)}</div>;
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
