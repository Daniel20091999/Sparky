import curso from "../content/curso.yaml";

export type Visual = { tipo: string; titulo?: string; [k: string]: any };
export type Escena = { visual: Visual; pasos: string[] };
export type Pregunta = { p: string; o: string[]; c: number; e: string };
export type Ejercicio = {
  id: string; titulo: string; nivel: 1 | 2 | 3; enunciado: string; inicial: string; solucion: string;
  pistas: string[]; comprobar: string[]; pruebas?: string[]; usa?: string[]; evita?: string[]; max_jobs?: number;
};
export type Leccion = {
  id: string; titulo: string; resumen: string; objetivos: string[]; video: Escena[]; teoria: string;
  quiz: Pregunta[]; ejercicios: Ejercicio[]; bloque: Bloque; numero: number;
};
export type Bloque = { id: string; numero: number; titulo: string; resumen: string; rango: string; lecciones: Leccion[]; previstas: string[] };
export type Etapa = { titulo: string; resumen: string; bloques: Bloque[] };

const ficheros = import.meta.glob<{ default: any }>("../content/b*/l*.yaml", { eager: true });
let n = 0, nb = 0;
function crear(b: any): Bloque {
  const bloque: Bloque = { ...b, previstas: b.previstas ?? [], numero: ++nb, lecciones: [] };
  bloque.lecciones = b.lecciones.map((l: string) => ({ ...ficheros[`../content/${b.id}/${l}.yaml`].default, bloque, numero: ++n }));
  return bloque;
}
export const etapas: Etapa[] = curso.etapas.map((e: any) => ({ ...e, bloques: e.bloques.map(crear) }));
export const bloques = etapas.flatMap((e) => e.bloques);
export const lecciones = bloques.flatMap((b) => b.lecciones);
export const totalLecciones = lecciones.length + bloques.reduce((s, b) => s + b.previstas.length, 0);
export const ejercicios = lecciones.flatMap((l) => l.ejercicios.map((e) => ({ ...e, leccion: l })));
export const NIVELES = { 1: "Inicial", 2: "Medio", 3: "Reto" } as const;
