import { useSyncExternalStore } from "react";
import { bloques, cerrado, ejercicios, etapas, examenes, lecciones, type Bloque, type Examen, type Ficha } from "./datos";
import { firmar } from "./firma";

/** Un examen a medias: qué ha tocado, en qué orden salen las respuestas y lo contestado hasta ahora. */
export type Intento = { preguntas: { id: string; orden: number[] }[]; r: Record<string, number>; ejercicios: string[]; codigo: Record<string, string> };
/** Lo que se enseña al entregar. `fallos`: pregunta y respuesta dada (-1 si se dejó en blanco). `malos`: ejercicios sin resolver. */
export type Informe = { nota: number; bien: number; de: number; fallos: [string, number][]; malos: string[]; ejercicios: number; firma?: string };
/** Lo que se entregó: cada pregunta con su respuesta (-1 en blanco) y cada ejercicio con su código. Con esto, un servidor podría volver a corregirlo. */
export type Entrega = { preguntas: [string, number][]; ejercicios: [string, string | null][] };
/** El mejor resultado, con su firma. `aprobado`: día del primer aprobado firmado. `antes`: lo que había cuando aún no se firmaba. */
export type Sello = { v: 1; examen: string; nota: number; fecha: string; aprobado?: string; entrega: Entrega; antes?: { mejor: number; aprobado?: string }; firma: string };
/** `mejor` y `aprobado` son lo que se enseña, y deben cuadrar con `sello`. `apartado`: datos con valores imposibles o que no cuadraban. No cuentan, pero no se borran. */
export type EstadoExamen = { mejor: number; aprobado?: string; vistas: string[]; intento?: Intento; informe?: Informe; sello?: Sello; apartado?: unknown[] };
export const APROBADO = 70, MATRICULA = 95;
export type Progreso = {
  version: 1; nombre: string;
  videos: Record<string, true>; quiz: Record<string, number>;            // aciertos sobre 1
  ejercicios: Record<string, { hecho?: true; fallos: number; pistas: number; solucion?: true }>;
  borradores: Record<string, string>; dias: string[]; logros: Record<string, string>; posicion: Record<string, number>;
  // Las dos siguientes no existen en las copias antiguas: leer() las completa.
  examenes: Record<string, EstadoExamen>;
  respuestas: Record<string, Record<string, string>>;          // última respuesta a cada pregunta de una lección, las dos por su huella
};
const CLAVE = "sparky:progreso";
const vacio = (): Progreso => ({ version: 1, nombre: "", videos: {}, quiz: {}, ejercicios: {}, borradores: {}, dias: [], logros: {}, posicion: {}, examenes: {}, respuestas: {} });
const esTexto = (x: unknown): x is string => typeof x === "string", esObjeto = (x: any) => !!x && typeof x === "object" && !Array.isArray(x);
const lista = (x: any, f: (y: any) => boolean) => Array.isArray(x) && x.every(f);
/** Deja un examen con la forma esperada. Lo que no la tiene no se borra: pasa a `apartado`. */
function examenValido(x: any): EstadoExamen {
  if (!esObjeto(x)) return { mejor: 0, vistas: [], apartado: [x] };
  const s = { ...x }, mal: Record<string, unknown> = {}, i = x.intento, f = x.informe;
  const mira = (k: string, ok: boolean) => { if (x[k] !== undefined && !ok) { mal[k] = x[k]; delete s[k]; } };
  mira("mejor", Number.isFinite(x.mejor) && x.mejor >= 0 && x.mejor <= 100);
  mira("aprobado", esTexto(x.aprobado) && /^\d{4}-\d\d-\d\d$/.test(x.aprobado));
  mira("sello", esObjeto(x.sello) && Number.isFinite(x.sello.nota));
  mira("vistas", lista(x.vistas, esTexto));
  mira("intento", esObjeto(i) && lista(i.preguntas, (q) => esTexto(q?.id) && lista(q.orden, Number.isInteger)) && lista(i.ejercicios, esTexto) && esObjeto(i.r) && esObjeto(i.codigo) && Object.values(i.codigo).every(esTexto));
  mira("informe", esObjeto(f) && [f.nota, f.bien, f.de, f.ejercicios].every(Number.isFinite) && lista(f.fallos, (q) => esTexto(q?.[0]) && Number.isInteger(q[1])) && lista(f.malos, esTexto));
  const antes = x.apartado === undefined ? [] : Array.isArray(x.apartado) ? x.apartado : [x.apartado], apartado = Object.keys(mal).length ? [...antes, mal] : antes;
  return { ...s, mejor: s.mejor ?? 0, vistas: s.vistas ?? [], ...(apartado.length ? { apartado } : {}) };
}

/** Último día en que un examen podía aprobarse sin firma: el de la publicación de este cambio. Después no se mueve. */
export const SIN_FIRMA_HASTA = "2026-12-23";
/** Cómo está un resultado. "vale": aprobado y cuadra con su firma. "antes": aprobado antes de que hubiera firmas; conserva la medalla y abre etapas,
 *  pero no cuenta para el nivel ni el certificado. "dudoso": se ha cambiado o le falta la firma; no cuenta hasta repetirlo. "nada": sin aprobar. */
export type Situacion = "vale" | "antes" | "dudoso" | "nada";
const miradas = new WeakMap<EstadoExamen, Situacion>();
export function situacion(p: Progreso, id: string): Situacion {
  const x = p.examenes[id];
  if (!x) return "nada";
  let s = miradas.get(x);
  if (!s) miradas.set(x, s = mirar(x, id));
  return s;
}
function mirar(x: EstadoExamen, id: string): Situacion {
  const s = x.sello;
  if (s) {
    const { firma, ...resto } = s, a = s.antes;
    if (s.examen !== id || firma !== firmar(resto) || x.mejor !== Math.max(s.nota, a?.mejor ?? 0) || x.aprobado !== (a?.aprobado ?? s.aprobado)) return "dudoso";
    return s.nota >= APROBADO ? "vale" : a?.aprobado ? "antes" : "nada";
  }
  if (x.apartado?.some((y: any) => !esObjeto(y) || ["mejor", "aprobado", "sello"].some((k) => k in y))) return "dudoso";
  if (x.mejor < APROBADO && !x.aprobado) return "nada";
  return x.mejor >= APROBADO && x.aprobado && x.aprobado <= SIN_FIRMA_HASTA ? "antes" : "dudoso";
}
const firmaInforme = (id: string, { firma: _, ...f }: Informe) => firmar({ v: 1, examen: id, informe: f });
/** El detalle del último intento solo se enseña si cuadra con su firma, o si es de antes de que las hubiera. */
export function informeDe(p: Progreso, id: string): Informe | undefined {
  const x = p.examenes[id], f = x?.informe;
  if (!f || situacion(p, id) === "dudoso") return undefined;
  return (f.firma ? f.firma === firmaInforme(id, f) : !x.sello && f.nota <= x.mejor) ? f : undefined;
}

/** Un simulacro a medias: cuándo se acaba el tiempo (0, sin reloj) y lo contestado, por su huella. Va fuera del progreso: no se exporta ni cuenta hasta que se entrega. */
export type Hoja = { fin: number; r: Record<string, string> };
const SIMULACRO = "sparky:simulacro:";
export const simulacros = {
  leer: (id: string): Hoja | null => {
    try { const h = JSON.parse(localStorage.getItem(SIMULACRO + id) ?? ""); return Number.isFinite(h?.fin) && esObjeto(h.r) && Object.values(h.r).every(esTexto) ? h : null; } catch { return null; }
  },
  guardar: (id: string, h: Hoja | null) => { try { h ? localStorage.setItem(SIMULACRO + id, JSON.stringify(h)) : localStorage.removeItem(SIMULACRO + id); } catch { /* sin espacio o bloqueado */ } },
};

const APARTE = "sparky:progreso:aparte";
/** Acepta solo datos con la forma esperada: el fichero importado puede venir de cualquier sitio. */
function leer(texto: string | null, alPerder?: () => void): Progreso | null {
  try {
    const d = JSON.parse(texto ?? "");
    if (d?.version !== 1 || typeof d.nombre !== "string") return null;
    const base = vacio() as any;
    for (const k of Object.keys(base)) {
      const ok = typeof d[k] === typeof base[k] && d[k] !== null && Array.isArray(d[k]) === Array.isArray(base[k]);
      if (ok) base[k] = d[k]; else if (d[k] !== undefined) alPerder?.();
    }
    base.examenes = Object.fromEntries(Object.entries(base.examenes).map(([k, x]) => [k, examenValido(x)]));
    const n = Object.keys(base.respuestas).length;
    base.respuestas = Object.fromEntries(Object.entries(base.respuestas).filter(([, x]) => esObjeto(x) && Object.values(x as object).every(esTexto)));
    if (Object.keys(base.respuestas).length < n) alPerder?.();
    // Un pleno de antes de guardar las respuestas: se acertaron todas. Con menos nota no se sabe cuáles.
    for (const l of lecciones) if (base.quiz[l.id] === 1 && !base.respuestas[l.id]) base.respuestas[l.id] = { ...l.aciertos };
    return base;
  } catch { return null; }
}

let estado = vacio();
try {
  // Si lo guardado no se entiende, entero o en parte, se deja una copia tal cual antes de escribir encima.
  const texto = localStorage.getItem(CLAVE), aparte = () => localStorage.setItem(APARTE, texto!), d = leer(texto, aparte);
  if (texto && !d) aparte();
  estado = d ?? estado; if (estado.nombre) localStorage.setItem(CLAVE, JSON.stringify(estado));
} catch { /* almacenamiento bloqueado */ }
const oyentes = new Set<() => void>();
const avisos = new Set<(l: Logro) => void>();
export const alLograr = (f: (l: Logro) => void) => { avisos.add(f); return () => { avisos.delete(f); }; };

const hoy = () => new Date().toLocaleDateString("sv");
function fijar(p: Progreso, actividad = false) {
  if (actividad && !p.dias.includes(hoy())) p = { ...p, dias: [...p.dias, hoy()] };
  const nuevos = p.nombre ? logros.filter((l) => !p.logros[l.id] && l.cumple(p)) : [];
  if (nuevos.length) p = { ...p, logros: { ...p.logros, ...Object.fromEntries(nuevos.map((l) => [l.id, hoy()])) } };
  estado = p;
  try { localStorage.setItem(CLAVE, JSON.stringify(p)); } catch { /* sin espacio o bloqueado */ }
  oyentes.forEach((f) => f());
  nuevos.forEach((l) => avisos.forEach((f) => f(l)));
}
export const useProgreso = () => useSyncExternalStore((f) => { oyentes.add(f); return () => oyentes.delete(f); }, () => estado);

const examen = (id: string): EstadoExamen => estado.examenes[id] ?? { mejor: 0, vistas: [] };
const cambiarExamen = (id: string, c: Partial<EstadoExamen>, act = false) => fijar({ ...estado, examenes: { ...estado.examenes, [id]: { ...examen(id), ...c } } }, act);
const ej = (id: string) => estado.ejercicios[id] ?? { fallos: 0, pistas: 0 };
const cambiarEj = (id: string, c: object, act = true) =>
  fijar({ ...estado, ejercicios: { ...estado.ejercicios, [id]: { ...ej(id), ...c } } }, act);
export const acciones = {
  nombre: (nombre: string) => fijar({ ...estado, nombre: nombre.trim().slice(0, 40) }),
  video: (id: string) => { if (!estado.videos[id]) fijar({ ...estado, videos: { ...estado.videos, [id]: true } }, true); },
  posicion: (id: string, s: number) => fijar({ ...estado, posicion: { ...estado.posicion, [id]: Math.floor(s) } }),
  /** Guarda lo contestado en una lección. La nota llega cuando ya se han contestado todas, y nunca baja. */
  responder: (id: string, r: Record<string, string>, nota?: number) => fijar({ ...estado, respuestas: { ...estado.respuestas, [id]: r },
    quiz: nota === undefined ? estado.quiz : { ...estado.quiz, [id]: Math.max(nota, estado.quiz[id] ?? 0) } }, true),
  acierto: (id: string) => cambiarEj(id, { hecho: true }),
  fallo: (id: string) => { if (!ej(id).hecho) cambiarEj(id, { fallos: ej(id).fallos + 1 }); },
  pista: (id: string, n: number) => { if (!ej(id).hecho) cambiarEj(id, { pistas: Math.max(n, ej(id).pistas) }, false); },
  solucion: (id: string) => { if (!ej(id).hecho) cambiarEj(id, { solucion: true }, false); },
  borrador: (id: string, codigo: string | null) => {
    const b = { ...estado.borradores };
    if (codigo === null) delete b[id]; else b[id] = codigo;
    fijar({ ...estado, borradores: b });
  },
  examenEmpezar: (id: string, intento: Intento) => {
    const nuevas = [...intento.preguntas.map((q) => q.id), ...intento.ejercicios];          // las vistas hace más tiempo, primero
    cambiarExamen(id, { intento, informe: undefined, vistas: [...examen(id).vistas.filter((v) => !nuevas.includes(v)), ...nuevas] }, true);
  },
  examenSeguir: (id: string, c: Partial<Intento>) => { const i = examen(id).intento; if (i) cambiarExamen(id, { intento: { ...i, ...c } }); },
  /** Guarda el resultado firmado. Si el anterior no se podía comprobar, se aparta y se empieza de nuevo con este. */
  examenEntregar: (id: string, informe: Informe) => {
    const x = examen(id), i = x.intento!, dudoso = situacion(estado, id) === "dudoso", previo = dudoso ? undefined : x.sello;
    const antes = dudoso ? undefined : previo ? previo.antes : x.mejor > 0 ? { mejor: x.mejor, ...(x.aprobado && { aprobado: x.aprobado }) } : undefined;
    let sello = previo;
    if (!previo || informe.nota > previo.nota) {
      const aprobado = previo?.aprobado ?? (informe.nota >= APROBADO ? hoy() : undefined);
      const s: Omit<Sello, "firma"> = { v: 1, examen: id, nota: informe.nota, fecha: hoy(), ...(aprobado && { aprobado }), ...(antes && { antes }),
        entrega: { preguntas: i.preguntas.map((q) => [q.id, i.r[q.id] ?? -1]), ejercicios: i.ejercicios.map((e) => [e, i.codigo[e] ?? null]) } };
      sello = { ...s, firma: firmar(s) };
    }
    const aparta = dudoso && (x.sello || x.mejor || x.aprobado) ? [{ mejor: x.mejor, aprobado: x.aprobado, sello: x.sello }] : [], apartado = [...(x.apartado ?? []), ...aparta];
    cambiarExamen(id, { intento: undefined, informe: { ...informe, firma: firmaInforme(id, informe) }, sello, mejor: Math.max(sello!.nota, antes?.mejor ?? 0),
      aprobado: antes?.aprobado ?? sello!.aprobado, ...(apartado.length && { apartado }) }, true);
  },
  exportar: () => JSON.stringify(estado, null, 2),
  importar: (t: string) => { const p = leer(t); if (p?.nombre) fijar(p); return !!p?.nombre; },
  borrar: () => { try { localStorage.removeItem(APARTE); Object.keys(localStorage).filter((k) => k.startsWith(SIMULACRO)).forEach((k) => localStorage.removeItem(k)); } catch { /* bloqueado */ } fijar(vacio()); },
};

/** Cada parte de una lección es una "partición" que se rellena. */
export function partes(p: Progreso, l: Pick<Ficha, "id" | "ejercicios">) {
  return [
    { t: "Vídeo", ir: `#/leccion/${l.id}`, hecho: !!p.videos[l.id] },
    { t: "Preguntas", ir: `#/leccion/${l.id}/preguntas`, hecho: (p.quiz[l.id] ?? 0) >= 0.6 },
    ...l.ejercicios.map((e) => ({ t: e.titulo, ir: `#/ejercicios/${e.id}`, hecho: !!p.ejercicios[e.id]?.hecho })),
  ];
}
export const completa = (p: Progreso, l: Ficha) => partes(p, l).every((x) => x.hecho);
export function porcentaje(p: Progreso) {
  const t = lecciones.flatMap((l) => partes(p, l));
  return Math.floor((100 * t.filter((x) => x.hecho).length) / t.length);
}
export function racha(dias: string[]) {
  const s = new Set(dias), d = new Date();
  if (!s.has(d.toLocaleDateString("sv"))) d.setDate(d.getDate() - 1);
  let n = 0;
  while (s.has(d.toLocaleDateString("sv"))) { n++; d.setDate(d.getDate() - 1); }
  return n;
}

export const aprobado = (p: Progreso, id: string) => ["vale", "antes"].includes(situacion(p, id));
const etapaDe = new Map(lecciones.flatMap((l) => [l.id, ...l.ejercicios.map((e) => e.id)].map((id) => [id, l.bloque.etapa])));
const abiertas = new WeakMap<Progreso, number>();
/** Hasta qué etapa se puede entrar. Manda la última que se haya empezado: así nadie pierde una etapa, aunque después se cree el examen
 *  de la anterior. A partir de ahí, cada examen aprobado abre la siguiente, y uno que aún no existe no la cierra. */
export function hastaEtapa(p: Progreso) {
  let n = abiertas.get(p);
  if (n) return n;
  n = Math.max(1, ...[p.videos, p.quiz, p.respuestas, p.posicion, p.ejercicios, p.borradores].flatMap((x) => Object.keys(x)).map((id) => etapaDe.get(id) ?? 1));
  while (n < etapas.length && (!examenes[n - 1].listo || aprobado(p, `${n}`))) n++;
  abiertas.set(p, n);
  return n;
}
/** Los exámenes que faltan para entrar en una etapa, en orden. Ninguno si ya está abierta. */
export const faltanPara = (p: Progreso, etapa: number): Examen[] => examenes.filter((x) => x.listo && x.etapa >= hastaEtapa(p) && x.etapa > 0 && x.etapa < etapa);

export type Logro = { id: string; titulo: string; texto: string; grupo: string; cumple: (p: Progreso) => boolean; pronto?: boolean; examen?: Examen };
/** Los logros que se enseñan. Uno de examen solo está si su resultado sigue contando. */
export const conseguido = (p: Progreso, l: Logro) => (l.examen ? aprobado(p, l.examen.id) : !!p.logros[l.id]);
const bloqueHecho = (p: Progreso, b: Bloque) => cerrado(b) && b.lecciones.every((l) => completa(p, l));
const hechos = (p: Progreso) => ejercicios.filter((e) => p.ejercicios[e.id]?.hecho);
const limpios = (p: Progreso) => hechos(p).filter((e) => { const x = p.ejercicios[e.id]; return !x.pistas && !x.solucion; });
export const logros: Logro[] = [
  ...examenes.map((x): Logro => ({
    id: `examen-${x.id}`, grupo: "Exámenes", titulo: x.etapa ? `Examen: ${x.corto}` : x.corto, texto: x.etapa ? `Aprueba el examen de la etapa ${x.etapa}.` : "Aprueba el examen final del curso.",
    pronto: !x.listo, cumple: (p) => aprobado(p, x.id), examen: x,
  })),
  { id: "bienvenida", grupo: "Primeros pasos", titulo: "Cuenta abierta", texto: "Entra por primera vez.", cumple: (p) => !!p.nombre },
  { id: "video1", grupo: "Primeros pasos", titulo: "Butaca reservada", texto: "Termina tu primer vídeo.", cumple: (p) => Object.keys(p.videos).length > 0 },
  { id: "ej1", grupo: "Primeros pasos", titulo: "Primera partición", texto: "Resuelve tu primer ejercicio.", cumple: (p) => hechos(p).length > 0 },
  { id: "leccion1", grupo: "Primeros pasos", titulo: "Primer trabajo completado", texto: "Completa todas las partes de una lección.", cumple: (p) => lecciones.some((l) => completa(p, l)) },
  { id: "pleno", grupo: "Destreza", titulo: "Pleno", texto: "Acierta todas las preguntas de una lección.", cumple: (p) => Object.values(p.quiz).some((n) => n === 1) },
  { id: "limpio5", grupo: "Destreza", titulo: "Sin red", texto: "Resuelve 5 ejercicios sin pistas ni solución.", cumple: (p) => limpios(p).length >= 5 },
  { id: "tenaz", grupo: "Destreza", titulo: "Tolerante a fallos", texto: "Resuelve un ejercicio tras fallarlo al menos 3 veces, sin ver la solución.", cumple: (p) => hechos(p).some((e) => p.ejercicios[e.id].fallos >= 3 && !p.ejercicios[e.id].solucion) },
  { id: "reto", grupo: "Destreza", titulo: "Reto aceptado", texto: "Resuelve un ejercicio de nivel Reto.", cumple: (p) => hechos(p).some((e) => e.nivel === 3) },
  { id: "ej10", grupo: "Constancia", titulo: "Diez de diez", texto: "Resuelve 10 ejercicios.", cumple: (p) => hechos(p).length >= 10 },
  { id: "ej50", grupo: "Constancia", titulo: "Medio centenar", texto: "Resuelve 50 ejercicios.", cumple: (p) => hechos(p).length >= 50 },
  { id: "ej100", grupo: "Constancia", titulo: "Centenario", texto: "Resuelve 100 ejercicios.", cumple: (p) => hechos(p).length >= 100 },
  { id: "ej250", grupo: "Constancia", titulo: "Mano experta", texto: "Resuelve 250 ejercicios.", cumple: (p) => hechos(p).length >= 250 },
  { id: "ej500", grupo: "Constancia", titulo: "Quinientas operaciones", texto: "Resuelve 500 ejercicios.", cumple: (p) => hechos(p).length >= 500 },
  { id: "ej1000", grupo: "Constancia", titulo: "Mil y contando", texto: "Resuelve 1000 ejercicios.", cumple: (p) => hechos(p).length >= 1000 },
  { id: "racha3", grupo: "Constancia", titulo: "Ingreso periódico", texto: "Practica 3 días seguidos.", cumple: (p) => racha(p.dias) >= 3 },
  { id: "racha30", grupo: "Constancia", titulo: "Plan de ahorro", texto: "Practica 30 días seguidos.", cumple: (p) => racha(p.dias) >= 30 },
  { id: "racha7", grupo: "Constancia", titulo: "Interés compuesto", texto: "Practica 7 días seguidos.", cumple: (p) => racha(p.dias) >= 7 },
  ...etapas.map((e, i): Logro => ({
    id: `etapa-${i + 1}`, grupo: "Etapas", titulo: `Etapa superada: ${e.titulo}`, texto: `Completa los ${e.bloques.length} bloques de la etapa.`,
    pronto: !e.bloques.every(cerrado), cumple: (p) => e.bloques.every((b) => bloqueHecho(p, b)),
  })),
  ...bloques.map((b): Logro => ({
    id: `bloque-${b.id}`, grupo: "Bloques", titulo: b.rango, texto: `Completa el bloque ${b.numero}: ${b.titulo}.`,
    pronto: !cerrado(b), cumple: (p) => bloqueHecho(p, b),
  })),
];
