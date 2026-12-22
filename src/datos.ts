import curso from "../content/curso.yaml";

export type Visual = { tipo: string; titulo?: string; [k: string]: any };
export type Escena = { visual: Visual; pasos: string[] };
export type Pregunta = { p: string; o: string[]; c: number; e: string };
export type Ejercicio = {
  id: string; titulo: string; nivel: 1 | 2 | 3; enunciado: string; inicial: string; solucion: string;
  pistas: string[]; comprobar: string[]; pruebas?: string[]; usa?: string[]; evita?: string[]; max_jobs?: number; ficheros?: Record<string, string>;
};
/** Lo que se sabe de todas las lecciones al abrir la web: para el temario, el progreso y las listas. */
export type Ficha = { id: string; titulo: string; ejercicios: Pick<Ejercicio, "id" | "titulo" | "nivel">[]; bloque: Bloque; numero: number };
/** La lección entera, que se descarga al entrar en ella. */
export type Leccion = Omit<Ficha, "ejercicios"> & { objetivos: string[]; video: Escena[]; teoria: string; quiz: Pregunta[]; ejercicios: Ejercicio[] };
export type Bloque = { id: string; numero: number; titulo: string; resumen: string; rango: string; lecciones: Ficha[]; previstas: string[] };
export type Etapa = { titulo: string; resumen: string; bloques: Bloque[] };

const fichas = import.meta.glob<any>("../content/b*/l*.yaml", { eager: true, query: "?ficha", import: "default" });
const contenidos = import.meta.glob<any>("../content/b*/l*.yaml", { import: "default" });
let n = 0, nb = 0;
function crear(b: any): Bloque {
  const bloque: Bloque = { ...b, previstas: b.previstas ?? [], numero: ++nb, lecciones: [] };
  bloque.lecciones = b.lecciones.map((l: string) => ({ ...fichas[`../content/${b.id}/${l}.yaml`], bloque, numero: ++n }));
  return bloque;
}
export const etapas: Etapa[] = curso.etapas.map((e: any) => ({ ...e, bloques: e.bloques.map(crear) }));
export const bloques = etapas.flatMap((e) => e.bloques);
export const lecciones = bloques.flatMap((b) => b.lecciones);
export const totalLecciones = lecciones.length + bloques.reduce((s, b) => s + b.previstas.length, 0);
export const ejercicios = lecciones.flatMap((l) => l.ejercicios.map((e) => ({ ...e, leccion: l })));
export const cargar = async (f: Ficha): Promise<Leccion> => ({ ...f, ...(await contenidos[`../content/${f.id.replace("-", "/")}.yaml`]()) });
export const NIVELES = { 1: "Inicial", 2: "Medio", 3: "Reto" } as const;
