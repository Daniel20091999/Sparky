import type { CSSProperties, ReactNode } from "react";
import type { Visual } from "../datos";

/** Escenas de los vídeos. `p` es el paso actual: cada elemento aparece cuando le toca. */
type P = { v: Visual; p: number };
const ver = (si: boolean, extra = "") => `${extra} ap ${si ? "ap-si" : ""}`;
const Titulo = ({ children }: { children: ReactNode }) => <h3 className="es-titulo">{children}</h3>;

function Portada({ v }: P) {
  return (
    <div className="es-portada">
      <div className="es-bloques" aria-hidden>{Array.from({ length: 24 }, (_, i) => <i key={i} style={{ "--i": i } as CSSProperties} />)}</div>
      <h3>{v.texto}</h3>
      <p>{v.sub}</p>
    </div>
  );
}

function Cifra({ v, p }: P) {
  return (
    <div className="es-cifra">
      <strong>{v.valor}</strong><span>{v.unidad}</span>
      <p className={ver(p >= 1)}>{v.nota}</p>
    </div>
  );
}

function Lista({ v, p }: P) {
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <ul className="es-lista">{v.items.map((t: string, i: number) => <li key={t} className={ver(i <= p)}><i />{t}</li>)}</ul>
    </>
  );
}

function Flujo({ v, p }: P) {
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-flujo">
        {v.nodos.map((n: any, i: number) => (
          <div key={n.t} className={ver(i <= p, i === Math.min(p, v.nodos.length - 1) ? "foco" : "")}>
            {i > 0 && <svg viewBox="0 0 40 20" aria-hidden><path d="M0 10H34M26 3l8 7-8 7" /></svg>}
            <section><b>{n.t}</b><span>{n.s}</span></section>
          </div>
        ))}
      </div>
    </>
  );
}

function Comparar({ v, p }: P) {
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-comparar">
        {[v.a, v.b].map((l: any, i) => (
          <section key={l.t} className={ver(p >= i, p === i ? "foco" : "")}>
            <h4>{l.t}</h4>
            <ul>{l.items.map((t: string, k: number) => <li key={t} style={{ transitionDelay: `${0.3 + k * 0.25}s` }}>{t}</li>)}</ul>
          </section>
        ))}
      </div>
    </>
  );
}

/** Datos que se parten en bloques y viajan a las máquinas. */
function Reparto({ v, p }: P) {
  const n = v.bloques, m = v.maquinas, porM = n / m, AN = 180, HUECO = (1000 - m * AN) / (m + 1);
  const xm = (k: number) => HUECO + k * (AN + HUECO);
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <svg className="es-svg" viewBox="0 0 1000 400">
        {Array.from({ length: m }, (_, k) => (
          <g key={k} className={ver(p >= 2)}>
            <rect className="maquina" x={xm(k)} y={150} width={AN} height={130} rx="8" />
            <text x={xm(k) + AN / 2} y={272} textAnchor="middle">Máquina {k + 1}</text>
          </g>
        ))}
        {Array.from({ length: n }, (_, i) => {
          const k = Math.floor(i / porM), j = i % porM, sep = p === 0 ? 0 : 10;
          const x = p < 2 ? 500 - (n * (44 + sep)) / 2 + i * (44 + sep) : xm(k) + 14 + j * 54;
          return <rect key={i} className={`bloque ${p >= 3 ? "hecho" : ""}`} width="44" height="60" rx={p ? 4 : 0}
            style={{ transform: `translate(${x}px, ${p < 2 ? 40 : 172}px)`, transitionDelay: `${i * 0.05}s` }} />;
        })}
        <text x="500" y="135" textAnchor="middle" className={ver(p < 2)}>{p === 0 ? "Un solo bloque enorme" : `${n} particiones`}</text>
        <g className={ver(p >= 3)}>
          {Array.from({ length: m }, (_, k) => <path key={k} className="cable" d={`M${xm(k) + AN / 2} 282 Q${xm(k) + AN / 2} 335 500 345`} />)}
          <rect className="resultado" x="410" y="340" width="180" height="48" rx="8" />
          <text x="500" y="371" textAnchor="middle" className="oscuro">Resultado</text>
        </g>
      </svg>
    </>
  );
}

function Cluster({ v, p }: P) {
  const xs = [130, 410, 690];
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <svg className="es-svg" viewBox="0 0 1000 420">
        {xs.map((x, k) => (
          <g key={x} className={ver(p >= 2)}>
            <path className={`cable ${p === 4 ? "vuelve" : p === 3 ? "va" : ""}`} d={`M330 96 Q${x + 90} 130 ${x + 90} 230`} />
            <rect className="maquina" x={x} y={230} width={180} height={150} rx="8" />
            <text x={x + 90} y={260} textAnchor="middle">Executor {k + 1}</text>
          </g>
        ))}
        <g className={ver(p >= 0, p === 0 ? "foco" : "")}>
          <rect className="driver" x="210" y="20" width="240" height="76" rx="8" />
          <text x="330" y="53" textAnchor="middle" className="oscuro grande">Driver</text>
          <text x="330" y="78" textAnchor="middle" className="oscuro">Tu código y el plan</text>
        </g>
        <g className={ver(p >= 1, p === 1 ? "foco" : "")}>
          <path className="cable" d="M450 58H600" />
          <rect className="maquina" x="600" y="20" width="250" height="76" rx="8" />
          <text x="725" y="53" textAnchor="middle" className="grande">Gestor del clúster</text>
          <text x="725" y="78" textAnchor="middle">YARN, Kubernetes...</text>
        </g>
        {Array.from({ length: 6 }, (_, i) => {
          const k = i % 3, j = Math.floor(i / 3);
          const fuera = p < 3;
          return <g key={i} className={ver(p >= 3)} style={{ transform: fuera ? "translate(290px, 50px)" : `translate(${xs[k] + 20 + j * 76}px, 285px)`, transitionDelay: `${i * 0.12}s` }}>
            <rect className={`bloque ${p >= 4 ? "hecho" : ""}`} width="64" height="64" rx="4" />
            <text x="32" y="38" textAnchor="middle" className="oscuro">T{i + 1}</text>
          </g>;
        })}
        <text x="330" y="125" textAnchor="middle" className={ver(p >= 4, "acento")}>Resultado</text>
      </svg>
    </>
  );
}

function Linea({ v, p }: P) {
  const n = v.hitos.length;
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <ol className="es-linea" style={{ "--n": n, "--av": (p + 0.5) / n } as CSSProperties}>
        {v.hitos.map((h: any, i: number) => <li key={h.a} className={ver(i <= p, i === p ? "foco" : "")}><b>{h.a}</b><i /><span>{h.t}</span></li>)}
      </ol>
    </>
  );
}

const PALABRAS = /(#.*$|"[^"]*"|'[^']*'|\b(?:from|import|as|None|True|False|lambda|def|return|if|elif|else|for|in|while|break|continue|not|and|or|is|try|except|raise|with|pass)\b|\b\d+(?:\.\d+)?\b)/gm;
const clase = (t: string) => (t[0] === "#" ? "c" : /["']/.test(t[0]) ? "s" : /\d/.test(t[0]) ? "n" : "k");
function Lineas({ v, p }: P) {
  const [a, b] = v.foco?.[Math.min(p, v.foco.length - 1)] ?? [1, 99];
  return (
    <pre>{v.codigo.trimEnd().split("\n").map((l: string, i: number) => (
      <span key={i} className={i + 1 >= a && i + 1 <= b ? "si" : ""}>
        {l.split(PALABRAS).map((t, k) => (k % 2 ? <em key={k} className={clase(t)}>{t}</em> : t))}{"\n"}
      </span>))}
    </pre>
  );
}
function Codigo(props: P) {
  const { v } = props, lineas = `${v.codigo.trimEnd()}\n${v.salida?.trimEnd() ?? ""}`.split("\n").length;
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className={`es-codigo ${v.salida ? "doble" : ""} ${v.salida && lineas > 8 ? "prieta" : ""}`}>
        <Lineas {...props} />
        {v.salida && <pre className="salida">{v.salida}</pre>}
      </div>
    </>
  );
}

/** Código que avanza línea a línea con las variables al lado. `vars` y `salida` llevan un valor por paso. */
function Traza(props: P) {
  const { v, p } = props, k = Math.min(p, v.vars.length - 1), antes = v.vars[k - 1] ?? {}, sal = v.salida?.[k];
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-codigo es-traza">
        <Lineas {...props} />
        <section>
          <h4>Variables</h4>
          <dl>{Object.entries(v.vars[k]).map(([n, x]) => <div key={n} className={antes[n] === x ? "" : "foco"}><dt>{n}</dt><dd>{String(x)}</dd></div>)}</dl>
          {sal && <pre className="salida">{sal}</pre>}
        </section>
      </div>
    </>
  );
}

function Tabla({ v, p }: P) {
  const col = v.columnas.indexOf(v.resalta?.[p]);
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <table className="es-tabla">
        <thead><tr>{v.columnas.map((c: string, i: number) => <th key={c} className={i === col ? "foco" : ""}>{c}</th>)}</tr></thead>
        <tbody>{v.filas.map((f: string[], i: number) => (
          <tr key={i} style={{ "--i": i } as CSSProperties}>
            {f.map((x, k) => <td key={k} className={`${k === col ? "foco" : ""} ${x === "NULL" ? "nulo" : ""}`}>{x}</td>)}
          </tr>))}
        </tbody>
      </table>
    </>
  );
}

/** Filas que se quedan, se van o cambian de sitio. `pasos` lleva uno por paso: `orden` son las filas visibles, por su
 *  posición en `filas`; `nota`, la condición; y `marcas`, su resultado en cada fila. */
function Filas({ v, p }: P) {
  const x = v.pasos[Math.min(p, v.pasos.length - 1)], anchas = { "--c": v.columnas.length } as CSSProperties;
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-filas" style={anchas}>
        <pre className={x.nota ? "" : "vacia"}>{x.nota ?? " "}</pre>
        <div className="cab">{v.columnas.map((c: string) => <b key={c}>{c}</b>)}<b /></div>
        <div className="cuerpo" style={{ height: `${v.filas.length * 4.6}cqw` }}>
          {v.filas.map((f: string[], i: number) => {
            const k = x.orden.indexOf(i), m = x.marcas?.[i];
            return <div key={i} className={k < 0 ? "fuera" : ""} style={{ transform: `translateY(${(k < 0 ? i : k) * 4.6}cqw)` }}>
              {f.map((t, j) => <span key={j} className={t === "NULL" ? "nulo" : ""}>{t}</span>)}
              <span className={`marca ${m === "true" ? "si" : ""}`}>{m}</span>
            </div>;
          })}
        </div>
      </div>
    </>
  );
}

function Plan({ v, p }: P) {
  const accion = v.pasos[Math.min(p, v.pasos.length - 1)].k === "accion";
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className={`es-plan ${accion ? "marcha" : ""}`}>
        {v.pasos.map((x: any, i: number) => (
          <div key={x.t} className={ver(i <= p, x.k)} style={{ "--i": i } as CSSProperties}>
            <b>{x.t}</b><span>{x.k === "accion" ? "acción" : accion ? "ejecutando" : "apuntado"}</span>
          </div>))}
      </div>
      <p className="es-estado">{accion ? "Spark se pone a trabajar" : "Trabajos lanzados: 0"}</p>
    </>
  );
}

/** Pisos apilados, de arriba abajo. Cada fila aparece en su paso `p`. */
function Capas({ v, p }: P) {
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className={`es-capas ${v.filas.length > 3 ? "juntas" : ""}`}>
        {v.filas.map((f: any, i: number) => (
          <div key={i} className={ver(p >= f.p, p === f.p ? "foco" : "")}>
            {f.items.map((x: any) => <section key={x.t}><b>{x.t}</b>{x.s && <span>{x.s}</span>}</section>)}
          </div>))}
      </div>
    </>
  );
}

/** Celdas de un cuaderno. `n` y `salida` llevan un valor por paso: el número de ejecución y lo que se ve debajo. */
function Cuaderno({ v, p }: P) {
  const en = (x: any[] | undefined, k: number) => x?.[Math.min(k, x.length - 1)];
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-cuaderno">
        {v.celdas.map((c: any, i: number) => {
          const n = en(c.n, p), sal = en(c.salida, p);
          return (
            <section key={i} className={n && (p === 0 || n !== en(c.n, p - 1)) ? "foco" : ""}>
              <i>[{n ?? " "}]</i><div><pre>{c.codigo.trimEnd()}</pre>{sal && <pre className="salida">{sal}</pre>}</div>
            </section>);
        })}
      </div>
    </>
  );
}

/** Una expresión regular que cambia en cada paso y lo que encuentra en unos textos fijos. Si tiene grupos, se resaltan ellos.
 *  `pasos` lleva `patron` y, si hace falta, `nota` y `textos`. */
function Patron({ v, p }: P) {
  const x = v.pasos[Math.min(p, v.pasos.length - 1)], i = x.patron?.startsWith("(?i)");
  const trozos = (t: string) => {
    const sal: ReactNode[] = [];
    let k = 0;
    if (x.patron) for (const m of t.matchAll(new RegExp(i ? x.patron.slice(4) : x.patron, i ? "gi" : "g"))) {
      if (!m[0]) continue;
      const grupos = m.slice(1).filter(Boolean), dentro: ReactNode[] = [];
      let resto = m[0];
      grupos.forEach((g, n) => { const a = resto.indexOf(g); dentro.push(resto.slice(0, a), <b key={n}>{g}</b>); resto = resto.slice(a + g.length); });
      sal.push(t.slice(k, m.index), <mark key={m.index} className={grupos.length ? "suave" : ""}>{dentro}{resto}</mark>);
      k = m.index + m[0].length;
    }
    return [...sal, t.slice(k)];
  };
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-patron">
        <pre className={x.patron ? "" : "vacia"}>{x.patron ?? " "}</pre>
        <p>{x.nota ?? " "}</p>
        <ul>{(x.textos ?? v.textos).map((t: string) => <li key={t}>{trozos(t)}</li>)}</ul>
      </div>
    </>
  );
}

/** Un join paso a paso: arriba las dos tablas y abajo el resultado, que va creciendo. Cada paso puede marcar una fila
 *  de la izquierda (`i`) y sus parejas de la derecha (`d`), y añade sus filas al resultado (`sale`). `nota` explica el paso. */
function Cruce({ v, p }: P) {
  const hechos = v.pasos.slice(0, p + 1), x = hechos[hechos.length - 1];
  const filas: string[][] = hechos.flatMap((s: any) => s.sale ?? []), nuevas = filas.length - (x.sale ?? []).length;
  const tabla = (columnas: string[], fs: string[][], clase: (i: number) => string, extra = "") => (
    <table className={`es-tabla ${extra}`}>
      <thead><tr>{columnas.map((c, i) => <th key={i}>{c}</th>)}</tr></thead>
      <tbody>{fs.map((f, i) => (
        <tr key={i} className={clase(i)} style={{ "--i": extra ? 0 : i } as CSSProperties}>
          {f.map((t, k) => <td key={k} className={t === "NULL" ? "nulo" : ""}>{t}</td>)}
        </tr>))}
      </tbody>
    </table>);
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-cruce">
        <pre className={x.nota ? "" : "vacia"}>{x.nota ?? " "}</pre>
        <div className="lados">
          {tabla(v.izq.columnas, v.izq.filas, (i) => (i === x.i ? "foco" : ""))}
          {tabla(v.der.columnas, v.der.filas, (i) => (x.d?.includes(i) ? "foco" : ""))}
          <span className="flecha">→</span>
          {tabla(v.columnas, filas, (i) => (i >= nuevas ? "nueva" : ""), "res")}
        </div>
      </div>
    </>
  );
}

/** Una función de ventana paso a paso. Cada paso marca la fila actual (`i`), las filas que ve (`marco: [desde, hasta]`) y
 *  rellena valores de la columna `nueva` (`sale: {fila: valor}`). `cortes` son las filas en las que empieza otra partición. */
function Ventana({ v, p }: P) {
  const hechos = v.pasos.slice(0, p + 1), x = hechos[hechos.length - 1], [a, b] = x.marco ?? [-1, -2];
  const vals: Record<string, string> = Object.assign({}, ...hechos.map((s: any) => s.sale ?? {}));
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-cruce es-ventana">
        <pre className={x.nota ? "" : "vacia"}>{x.nota ?? " "}</pre>
        <table className="es-tabla">
          <thead><tr>{v.columnas.map((c: string) => <th key={c}>{c}</th>)}<th className="nueva">{v.nueva}</th></tr></thead>
          <tbody>{v.filas.map((f: string[], i: number) => (
            <tr key={i} className={`${i >= a && i <= b ? "marco" : ""} ${i === x.i ? "actual" : ""} ${v.cortes?.includes(i) ? "corte" : ""}`} style={{ "--i": i } as CSSProperties}>
              {f.map((t, k) => <td key={k} className={t === "NULL" ? "nulo" : ""}>{t}</td>)}
              <td className={`nueva ${x.sale && i in x.sale ? "recien" : ""}`}>{vals[i] ?? " "}</td>
            </tr>))}
          </tbody>
        </table>
      </div>
    </>
  );
}

const TIPOS: Record<string, (p: P) => ReactNode> = {
  titulo: Portada, cifra: Cifra, lista: Lista, flujo: Flujo, comparar: Comparar, reparto: Reparto,
  cluster: Cluster, linea: Linea, codigo: Codigo, traza: Traza, tabla: Tabla, plan: Plan,
  capas: Capas, cuaderno: Cuaderno, filas: Filas, patron: Patron, cruce: Cruce, ventana: Ventana,
};
export function Escena(props: P) {
  const T = TIPOS[props.v.tipo];
  return <T {...props} />;
}
