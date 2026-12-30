import { useEffect, useState, type CSSProperties, type ReactNode } from "react";
import type { Visual } from "../datos";

/** Escenas de los vídeos. `p` es el paso actual: cada elemento aparece cuando le toca. */
type P = { v: Visual; p: number; dura?: number };          // dura: segundos que está el paso en pantalla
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
      <ul className="es-lista">{v.items.map((t: string, i: number) => <li key={t} className={ver(i <= p, i === p ? "foco" : "")}><i />{t}</li>)}</ul>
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
            <ul>{l.items.map((t: string, k: number) => <li key={t} style={{ transitionDelay: `${0.4 + k * 1.1}s` }}>{t}</li>)}</ul>
          </section>
        ))}
      </div>
    </>
  );
}

/** Datos que se parten en bloques y viajan a las máquinas. */
function Reparto({ v, p }: P) {
  const n = v.bloques, m = v.maquinas, porM = n / m, AN = 225, HUECO = (1000 - m * AN) / (m + 1);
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
          const x = p < 2 ? 500 - (n * (44 + sep)) / 2 + i * (44 + sep) : xm(k) + 36.5 + j * 54;
          return <rect key={i} className={`bloque ${p >= 3 ? "hecho" : ""}`} width="44" height="60" rx={p ? 4 : 0}
            style={{ transform: `translate(${x}px, ${p < 2 ? 40 : 172}px)`, transitionDelay: `${i * 0.05}s` }} />;
        })}
        <text x="500" y="135" textAnchor="middle" className={ver(p < 2)}>{p === 0 ? "Un solo bloque enorme" : `${n} particiones`}</text>
        <g className={ver(p >= 3)}>
          {Array.from({ length: m }, (_, k) => <path key={k} className="cable" d={`M${xm(k) + AN / 2} 282 Q${xm(k) + AN / 2} 335 500 345`} />)}
          <rect className="resultado" x="385" y="338" width="230" height="52" rx="8" />
          <text x="500" y="376" textAnchor="middle" className="oscuro">Resultado</text>
        </g>
      </svg>
    </>
  );
}

function Cluster({ v, p }: P) {
  const xs = [30, 370, 710];
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <svg className="es-svg" viewBox="0 0 1000 420">
        {xs.map((x, k) => (
          <g key={x} className={ver(p >= 2)}>
            <path className={`cable ${p === 4 ? "vuelve" : p === 3 ? "va" : ""}`} d={`M230 106 Q${x + 130} 140 ${x + 130} 230`} />
            <rect className="maquina" x={x} y={230} width={260} height={160} rx="8" />
            <text x={x + 130} y={268} textAnchor="middle">Executor {k + 1}</text>
          </g>
        ))}
        <g className={ver(p >= 0, p === 0 ? "foco" : "")}>
          <rect className="driver" x="30" y="6" width="400" height="100" rx="8" />
          <text x="230" y="48" textAnchor="middle" className="oscuro grande">Driver</text>
          <text x="230" y="88" textAnchor="middle" className="oscuro">Tu código y el plan</text>
        </g>
        <g className={ver(p >= 1, p === 1 ? "foco" : "")}>
          <path className="cable" d="M430 56H550" />
          <rect className="maquina" x="550" y="6" width="420" height="100" rx="8" />
          <text x="760" y="48" textAnchor="middle" className="grande">Gestor del clúster</text>
          <text x="760" y="88" textAnchor="middle">YARN, Kubernetes...</text>
        </g>
        {Array.from({ length: 6 }, (_, i) => {
          const k = i % 3, j = Math.floor(i / 3);
          const fuera = p < 3;
          return <g key={i} className={ver(p >= 3)} style={{ transform: fuera ? "translate(200px, 60px)" : `translate(${xs[k] + 56 + j * 84}px, 296px)`, transitionDelay: `${i * 0.12}s` }}>
            <rect className={`bloque ${p >= 4 ? "hecho" : ""}`} width="64" height="72" rx="4" />
            <text x="32" y="48" textAnchor="middle" className="oscuro">T{i + 1}</text>
          </g>;
        })}
        <text x="970" y="175" textAnchor="end" className={ver(p >= 4, "acento")}>Resultado</text>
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

const PALABRAS = /(#.*$|--.*$|"[^"]*"|'[^']*'|\b(?:from|import|as|None|True|False|lambda|def|return|if|elif|else|for|in|while|break|continue|not|and|or|is|try|except|raise|with|pass|SELECT|DISTINCT|FROM|WHERE|GROUP|HAVING|ORDER|BY|LIMIT|CROSS|LEFT|SEMI|ANTI|JOIN|ON|USING|UNION|ALL|WITH|AS|AND|OR|NOT|IN|IS|NULL|LIKE|BETWEEN|EXISTS|CASE|WHEN|THEN|ELSE|END|DESC|OVER|PARTITION|ROWS|WINDOW|QUALIFY|CREATE|REPLACE|TEMP|VIEW|TABLE|TABLES|DATABASE|DATABASES|INSERT|INTO|OVERWRITE|VALUES|DROP|CASCADE|SHOW|DESCRIBE|EXTENDED|LOCATION|USE|MSCK|REPAIR|REFRESH|ALTER|ADD|UPDATE|SET|CONFLICT|DO|IF|PARTITIONED|PARTITIONS|LATERAL|OUTER|MERGE|MATCHED|DELETE|VERSION|TIMESTAMP|OF|RESTORE|TO|OPTIMIZE|VACUUM|ZORDER|HISTORY|CONSTRAINT|CHECK|COLUMN)\b|\b\d+(?:\.\d+)?\b)/gm;
/** Puntos donde una línea larga puede partirse en el móvil: tras un paréntesis o una coma y antes de un punto. */
const partible = (t: string) => t.replace(/^ +/, (x) => "\u00a0".repeat(x.length)).replace(/[(,]/g, "$&\u200b").replace(/\.(?=[a-zA-Z])/g, "\u200b.");
const clase = (t: string) => (t[0] === "#" || t.startsWith("--") ? "c" : /["']/.test(t[0]) ? "s" : /\d/.test(t[0]) ? "n" : "k");
function Lineas({ v, p }: P) {
  const [a, b] = v.foco?.[Math.min(p, v.foco.length - 1)] ?? [1, 99];
  const lineas = v.codigo.trimEnd().split("\n");
  return (
    <pre style={{ "--l": Math.max(...lineas.map((l: string) => l.length)) } as CSSProperties}>{lineas.map((l: string, i: number) => (
      <span key={i} className={i + 1 >= a && i + 1 <= b ? "si" : ""} style={{ "--s": l.search(/\S|$/) } as CSSProperties}>
        {l.split(PALABRAS).map((t, k) => (k % 2 ? <em key={k} className={clase(t)}>{t}</em> : partible(t)))}{"\n"}
      </span>))}
    </pre>
  );
}
function Codigo(props: P) {
  const { v } = props, ancho = Math.max(0, ...(v.salida ?? "").split("\n").map((l: string) => l.length)), lineas = `${v.codigo.trimEnd()}\n${v.salida?.trimEnd() ?? ""}`.split("\n").length;
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className={`es-codigo ${v.salida ? "doble" : ""} ${v.salida && lineas > 8 ? "prieta" : ""}`}>
        <Lineas {...props} />
        {v.salida && <pre className={`salida ${v.salida.startsWith("+") ? "" : "libre"}`} style={{ "--l": ancho } as CSSProperties}>{v.salida}</pre>}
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

/** `resalta` marca una columna por paso, con su nombre, y `foco`, unas filas: [desde, hasta], contando desde 0. */
function Tabla({ v, p }: P) {
  const col = v.columnas.indexOf(v.resalta?.[p]);
  // Letras que ocupa la fila más ancha: en el móvil, la tabla ajusta su letra para caber.
  const letras = v.columnas.reduce((s: number, c: string, k: number) => s + Math.max(c.length, ...v.filas.map((f: string[]) => f[k].length)), 0);
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <table className="es-tabla sola" style={{ "--l": letras, "--c": v.columnas.length } as CSSProperties}>
        <thead><tr>{v.columnas.map((c: string, i: number) => <th key={c} className={i === col ? "foco" : ""}>{c}</th>)}</tr></thead>
        <tbody>{v.filas.map((f: string[], i: number) => (
          <tr key={i} className={v.foco?.[p] && i >= v.foco[p][0] && i <= v.foco[p][1] ? "foco" : ""} style={{ "--i": i } as CSSProperties}>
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
  const x = v.pasos[Math.min(p, v.pasos.length - 1)], ancho = (k: number) => Math.max(v.columnas[k].length, ...v.filas.map((f: string[]) => f[k].length)) + 2,
    marca = Math.max(0, ...v.pasos.flatMap((q: any) => (q.marcas ?? []).map((m: string) => m.length))),
    cols = v.columnas.map((_: string, k: number) => ancho(k)), anchas = { "--c": v.columnas.length, "--cols": [...cols, marca ? marca + 2 : 0].map((c) => `${c}fr`).join(" "),
    "--l": cols.reduce((a: number, b: number) => a + b, 0) + (marca ? marca + 2 : 0), "--nf": v.filas.length } as CSSProperties;
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-filas" style={anchas}>
        <pre className={x.nota ? "" : "vacia"}>{x.nota ?? " "}</pre>
        <div className="cab">{v.columnas.map((c: string) => <b key={c}>{c}</b>)}<b /></div>
        <div className="cuerpo">
          {v.filas.map((f: string[], i: number) => {
            const k = x.orden.indexOf(i), m = x.marcas?.[i];
            return <div key={i} className={k < 0 ? "fuera" : ""} style={{ "--k": k < 0 ? i : k } as CSSProperties}>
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

/** Celdas de un cuaderno. `n` y `salida` llevan un valor por paso: el número de ejecución y lo que se ve debajo. `codigo` también puede llevar uno por paso. */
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
              <i>[{n ?? " "}]</i><div><pre>{(Array.isArray(c.codigo) ? en(c.codigo, p) : c.codigo).trimEnd()}</pre>{sal && <pre className="salida">{sal}</pre>}</div>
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
  const letras = v.columnas.reduce((s: number, c: string, k: number) => s + Math.max(c.length, ...v.filas.map((f: string[]) => f[k].length)), v.nueva.length);
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-cruce es-ventana">
        <pre className={x.nota ? "" : "vacia"}>{x.nota ?? " "}</pre>
        <table className="es-tabla" style={{ "--l": letras, "--c": v.columnas.length + 1 } as CSSProperties}>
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

/** El valor de este paso: una lista lleva uno por paso, y si se queda corta se repite el último. */
const en = (x: any, k: number) => (Array.isArray(x) ? x[Math.min(k, x.length - 1)] : x);
/** Con `entra`, la escena empieza en un estado previo y pasa sola al del primer paso. */
function useEstado(entra: boolean | undefined, p: number) {
  const [listo, setListo] = useState(!entra);
  useEffect(() => { const t = setTimeout(() => setListo(true), 80); return () => clearTimeout(t); }, []);
  return entra ? (listo ? p + 1 : 0) : p;
}

/** Fichas que viajan entre cajas: filas entre máquinas, tablas que se apilan, tareas que cambian de executor.
 *  `cajas` son sus nombres y `huecos`, las fichas que caben en cada una. Cada ficha lleva `b` (nombre), `s` (detalle), `v` (valor),
 *  `c` (color: 0 naranja, 1 claro, 2 gris, 3 verde, 4 apagada, 5 rojo) y `en`, su sitio en cada paso: "caja.hueco", o "xcaja.hueco" si no
 *  se ve. `alta` ocupa toda la caja. `notas`, `esperas` (segundos hasta el movimiento) y `apagadas` (cajas) van por paso. */
function Fichas({ v, p, dura = 99 }: P) {
  const k = useEstado(v.entra, p), n = v.cajas.length;
  const sitio = (f: any, q: number) => {
    const [, x, m, h] = /^(x?)(\d+)\.(\d+)$/.exec(en(f.en, q))!;
    return { oculta: !!x, m: +m, h: +h };
  };
  const movio = (f: any) => { const a = sitio(f, Math.max(0, k - 1)), b = sitio(f, k); return !b.oculta && (a.m !== b.m || a.h !== b.h); };
  const mueven = v.fichas.filter(movio), nacen = v.fichas.filter((f: any) => k > 0 && !movio(f) && !sitio(f, k).oculta && sitio(f, k - 1).oculta);
  const espera = k ? en(v.esperas, k) ?? 0.8 : 0, cabe = Math.max(0.15, (dura - espera - 1.5) / Math.max(1, mueven.length - 1));          // que acabe antes que el paso
  const ritmo = Math.min(cabe, en(v.ritmos, k) ?? Math.min(1.5, 5 / Math.max(1, mueven.length)));
  const [nota, setNota] = useState(k);          // los textos cambian cuando empieza el movimiento, no antes
  useEffect(() => { const t = setTimeout(() => setNota(k), espera * 1000); return () => clearTimeout(t); }, [k, espera]);
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className={`es-cruce es-fichas ${v.huecos > 2 ? "finas" : ""} ${v.huecos > 6 ? "muchas" : ""} ${n === 4 ? "cuatro" : ""}`} style={{ "--n": n, "--h": v.huecos } as CSSProperties}>
        <pre>{en(v.notas, nota)}</pre>
        <div className="pista">
          {v.cajas.map((c: any, m: number) => (
            <section key={m} className={en(v.apagadas, k)?.includes(m) ? "apagada" : ""} style={{ transitionDelay: `${espera}s`, "--m": m, "--mx": m % 2, "--my": m >> 1 } as CSSProperties}>{en(c, nota)}</section>))}
          {v.fichas.map((f: any, i: number) => {
            const { oculta, m, h } = sitio(f, k), a = mueven.indexOf(f), b = nacen.indexOf(f);
            const retraso = a >= 0 ? espera + a * ritmo : b >= 0 ? espera + 0.7 + b * 0.3 : espera;
            return (
              <div key={i} className={`ficha c${en(f.c, k) ?? 0} ${oculta ? "oculta" : ""} ${f.alta ? "alta" : ""}`}
                style={{ "--m": m, "--mx": m % 2, "--my": m >> 1, "--k": h, "--kx": h % 2, "--ky": h >> 1, transitionDelay: `${retraso}s`, zIndex: a >= 0 ? 50 - a : f.alta ? 9 : 0 } as CSSProperties}>
                <b>{en(f.b, nota)}</b>{en(f.s, nota) && <span>{en(f.s, nota)}</span>}{en(f.v, nota) && <em>{en(f.v, nota)}</em>}
              </div>);
          })}
        </div>
      </div>
    </>
  );
}

/** Tareas que esperan y ocupan los núcleos por rondas. Cada paso arranca una. `esperas` lleva los segundos hasta que arranca. */
function Tareas({ v, p }: P) {
  const k = useEstado(true, p), espera = en(v.esperas, k) ?? 0.5;
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className={v.tareas > v.nucleos * 2 ? "es-tareas tres" : "es-tareas"} style={{ "--n": v.nucleos } as CSSProperties}>
        <b className="fila" style={{ "--f": -1 } as CSSProperties}>En espera</b>
        {v.rondas.map((t: string, i: number) => <span key={t} className={`ronda ${k > i ? "si" : ""}`} style={{ "--r": i, transitionDelay: `${espera}s` } as CSSProperties}>{t}</span>)}
        {Array.from({ length: v.nucleos }, (_, i) => <b key={i} className="fila" style={{ "--f": i } as CSSProperties}>Núcleo {i + 1}</b>)}
        {Array.from({ length: v.tareas }, (_, i) => {
          const r = Math.floor(i / v.nucleos), estado = k <= r ? "cola" : k === r + 1 ? "corre" : "hecha";
          return <i key={i} className={estado} style={{ "--i": i, "--f": i % v.nucleos, "--r": r, "--d": `${espera + (i % v.nucleos) * 0.25}s` } as CSSProperties}>T{i + 1}</i>;
        })}
      </div>
    </>
  );
}

const PESTANAS_UI = ["Jobs", "Stages", "Storage", "Environment", "Executors", "SQL"];
/** Una pantalla de Spark UI, dibujada. Cada elemento de `pasos` lleva su pestaña (`tab`), `titulo`, `columnas`, `filas`, y lo que se resalta:
 *  `fila` y `col` (números). Lo que no se repite en un paso se queda como en el anterior. */
function Interfaz({ v, p }: P) {
  const x: any = Object.assign({}, ...v.pasos.slice(0, p + 1).map((q: any) => ({ fila: undefined, col: undefined, ...q })));
  const letras = x.columnas.reduce((s: number, c: string, k: number) => s + Math.max(c.length, ...x.filas.map((f: string[]) => f[k].length)), 0);
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-interfaz">
        {x.tab && <nav>{PESTANAS_UI.map((t) => <b key={t} className={t === x.tab ? "si" : ""}>{t}</b>)}</nav>}
        <h4>{x.titulo}</h4>
        <table style={{ "--l": letras, "--c": x.columnas.length } as CSSProperties} key={x.tab + x.titulo}>
          <thead><tr>{x.columnas.map((c: string, k: number) => <th key={k} className={k === x.col ? "foco" : ""}>{c}</th>)}</tr></thead>
          <tbody>{x.filas.map((f: string[], i: number) => (
            <tr key={i} className={i === x.fila ? "foco" : ""} style={{ "--i": i } as CSSProperties}>
              {f.map((t, k) => <td key={k} className={k === x.col && (x.fila === undefined || x.fila === i) ? "foco" : ""}>{t}</td>)}
            </tr>))}
          </tbody>
        </table>
      </div>
    </>
  );
}

/** Línea de tiempo: `filas` son los núcleos y cada barra lleva su fila `f`, principio `a` y final `b` (de 0 a 100), el paso `p` en que
 *  aparece, su texto `t` y su color `c`, uno o uno por paso (los mismos que en `Fichas`). `notas` va por paso. */
function Cronograma({ v, p }: P) {
  const k = useEstado(true, p) - 1;
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-cruce es-crono" style={{ "--n": v.filas.length } as CSSProperties}>
        <pre>{en(v.notas, p)}</pre>
        <div className="pista">
          {v.filas.map((f: string, i: number) => <b key={i} className="fila" style={{ "--f": i } as CSSProperties}>{f}</b>)}
          <div className="barras">{v.barras.map((x: any, i: number) => (
            <i key={i} className={`c${en(x.c, p) ?? 0} ${k >= (x.p ?? 0) ? "si" : ""}`}
              style={{ "--f": x.f, "--a": x.a, "--b": x.b, "--d": `${(x.a / 100) * 2.5}s` } as CSSProperties}><span>{en(x.t, p)}</span></i>))}
          </div>
        </div>
        <p>{v.eje ?? "tiempo →"}</p>
      </div>
    </>
  );
}

/** Puntos en un plano, de 0 a 100 en cada eje. `puntos`: [x, y, color], con un color o uno por paso. `lineas`, `zonas` y `textos` salen en el paso `p` y
 *  se van en el `q`: `a` y `b` son dos esquinas. `centros` se mueven: `en` lleva un [x, y] por paso, o nada si aún no está. */
function Puntos({ v, p }: P) {
  const esta = (x: any) => (p >= (x.p ?? 0) && p < (x.q ?? 99) ? "si" : "");
  const caja = ({ a, b }: any) => ({ left: `${a[0]}%`, bottom: `${a[1]}%`, width: `${b[0] - a[0]}%`, height: `${b[1] - a[1]}%` });
  return (
    <>
      <Titulo>{v.titulo}</Titulo>
      <div className="es-cruce es-puntos">
        <pre>{en(v.notas, p)}</pre>
        <p>{v.ejey} ↑</p>
        <div className="plano">
          {v.zonas?.map((x: any, i: number) => <i key={i} className={`zona c${x.c} ${esta(x)}`} style={caja(x)} />)}
          <svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden>
            {v.lineas?.map((x: any, i: number) => <line key={i} className={`l${x.c ?? 0} ${esta(x)}`} x1={x.a[0]} y1={100 - x.a[1]} x2={x.b[0]} y2={100 - x.b[1]} vectorEffect="non-scaling-stroke" />)}
          </svg>
          {v.puntos.map((x: any, i: number) => <i key={i} className={`punto c${en(x[2], p) ?? 1}`} style={{ left: `${x[0]}%`, bottom: `${x[1]}%`, transitionDelay: `${i * 0.03}s` }} />)}
          {v.centros?.map((x: any, i: number) => {
            const a = en(x.en, p), [cx, cy] = a ?? x.en.find(Boolean);
            return <i key={i} className={`centro c${x.c} ${a ? "si" : ""}`} style={{ left: `${cx}%`, bottom: `${cy}%` }} />;
          })}
          {v.textos?.map((x: any, i: number) => <b key={i} className={esta(x)} style={{ left: `${x.a[0]}%`, bottom: `${x.a[1]}%` }}>{x.t}</b>)}
        </div>
        <p className="ejex">{v.ejex} →</p>
      </div>
    </>
  );
}

const TIPOS: Record<string, (p: P) => ReactNode> = {
  titulo: Portada, cifra: Cifra, lista: Lista, flujo: Flujo, comparar: Comparar, reparto: Reparto,
  cluster: Cluster, linea: Linea, codigo: Codigo, traza: Traza, tabla: Tabla, plan: Plan,
  capas: Capas, cuaderno: Cuaderno, filas: Filas, patron: Patron, cruce: Cruce, ventana: Ventana, fichas: Fichas, tareas: Tareas, interfaz: Interfaz, cronograma: Cronograma, puntos: Puntos,
};
export function Escena(props: P) {
  const T = TIPOS[props.v.tipo];
  return <T {...props} />;
}
