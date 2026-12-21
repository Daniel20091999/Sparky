import curso from "../content/curso.yaml";

export type Visual = { tipo: string; titulo?: string; [k: string]: any };
export type Escena = { visual: Visual; pasos: string[] };
export type Pregunta = { p: string; o: string[]; c: number; e: string };
export type Ejercicio = {
  id: string; titulo: string; nivel: 1 | 2 | 3; enunciado: string; inicial: string; solucion: string;
  pistas: string[]; comprobar: string[]; usa?: string[]; max_jobs?: number;
};
export type Leccion = {
  id: string; titulo: string; resumen: string; objetivos: string[]; video: Escena[]; teoria: string;
  quiz: Pregunta[]; ejercicios: Ejercicio[]; bloque: Bloque; numero: number;
};
export type Bloque = { id: string; numero: number; titulo: string; resumen: string; lecciones: Leccion[] };

const ficheros = import.meta.glob<{ default: any }>("../content/b*/l*.yaml", { eager: true });
let n = 0;
export const bloques: Bloque[] = curso.bloques.map((b: any, i: number) => {
  const bloque: Bloque = { ...b, numero: i + 1, lecciones: [] };
  bloque.lecciones = b.lecciones.map((l: string) => ({ ...ficheros[`../content/${b.id}/${l}.yaml`].default, bloque, numero: ++n }));
  return bloque;
});
export const lecciones = bloques.flatMap((b) => b.lecciones);
export const ejercicios = lecciones.flatMap((l) => l.ejercicios.map((e) => ({ ...e, leccion: l })));
export const NIVELES = { 1: "Inicial", 2: "Medio", 3: "Reto" } as const;
