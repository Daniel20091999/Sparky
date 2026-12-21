import { useSyncExternalStore } from "react";
import { bloques, ejercicios, etapas, lecciones, type Bloque, type Ficha } from "./datos";

export type Progreso = {
  version: 1; nombre: string;
  videos: Record<string, true>; quiz: Record<string, number>;            // aciertos sobre 1
  ejercicios: Record<string, { hecho?: true; fallos: number; pistas: number; solucion?: true }>;
  borradores: Record<string, string>; dias: string[]; logros: Record<string, string>; posicion: Record<string, number>;
};
const CLAVE = "sparky:progreso";
const vacio = (): Progreso => ({ version: 1, nombre: "", videos: {}, quiz: {}, ejercicios: {}, borradores: {}, dias: [], logros: {}, posicion: {} });

/** Acepta solo datos con la forma esperada: el fichero importado puede venir de cualquier sitio. */
function leer(texto: string | null): Progreso | null {
  try {
    const d = JSON.parse(texto ?? "");
    if (d?.version !== 1 || typeof d.nombre !== "string") return null;
    const base = vacio() as any;
    for (const k of Object.keys(base)) {
      const ok = typeof d[k] === typeof base[k] && d[k] !== null && Array.isArray(d[k]) === Array.isArray(base[k]);
      if (ok) base[k] = d[k];
    }
    return base;
  } catch { return null; }
}

let estado = vacio();
try { estado = leer(localStorage.getItem(CLAVE)) ?? estado; } catch { /* almacenamiento bloqueado */ }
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

const ej = (id: string) => estado.ejercicios[id] ?? { fallos: 0, pistas: 0 };
const cambiarEj = (id: string, c: object, act = true) =>
  fijar({ ...estado, ejercicios: { ...estado.ejercicios, [id]: { ...ej(id), ...c } } }, act);
export const acciones = {
  nombre: (nombre: string) => fijar({ ...estado, nombre: nombre.trim().slice(0, 40) }),
  video: (id: string) => { if (!estado.videos[id]) fijar({ ...estado, videos: { ...estado.videos, [id]: true } }, true); },
  posicion: (id: string, s: number) => fijar({ ...estado, posicion: { ...estado.posicion, [id]: Math.floor(s) } }),
  quiz: (id: string, nota: number) => fijar({ ...estado, quiz: { ...estado.quiz, [id]: Math.max(nota, estado.quiz[id] ?? 0) } }, true),
  acierto: (id: string) => cambiarEj(id, { hecho: true }),
  fallo: (id: string) => { if (!ej(id).hecho) cambiarEj(id, { fallos: ej(id).fallos + 1 }); },
  pista: (id: string, n: number) => { if (!ej(id).hecho) cambiarEj(id, { pistas: Math.max(n, ej(id).pistas) }, false); },
  solucion: (id: string) => { if (!ej(id).hecho) cambiarEj(id, { solucion: true }, false); },
  borrador: (id: string, codigo: string | null) => {
    const b = { ...estado.borradores };
    if (codigo === null) delete b[id]; else b[id] = codigo;
    fijar({ ...estado, borradores: b });
  },
  exportar: () => JSON.stringify(estado, null, 2),
  importar: (t: string) => { const p = leer(t); if (p?.nombre) fijar(p); return !!p?.nombre; },
  borrar: () => fijar(vacio()),
};

/** Cada parte de una lección es una "partición" que se rellena. */
export function partes(p: Progreso, l: Pick<Ficha, "id" | "ejercicios">) {
  return [
    { t: "Vídeo", hecho: !!p.videos[l.id] },
    { t: "Preguntas", hecho: (p.quiz[l.id] ?? 0) >= 0.6 },
    ...l.ejercicios.map((e) => ({ t: e.titulo, hecho: !!p.ejercicios[e.id]?.hecho })),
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

export type Logro = { id: string; titulo: string; texto: string; grupo: string; cumple: (p: Progreso) => boolean; pronto?: boolean };
const cerrado = (b: Bloque) => b.lecciones.length > 0 && !b.previstas.length;
const bloqueHecho = (p: Progreso, b: Bloque) => cerrado(b) && b.lecciones.every((l) => completa(p, l));
const hechos = (p: Progreso) => ejercicios.filter((e) => p.ejercicios[e.id]?.hecho);
const limpios = (p: Progreso) => hechos(p).filter((e) => { const x = p.ejercicios[e.id]; return !x.pistas && !x.solucion; });
export const logros: Logro[] = [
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
