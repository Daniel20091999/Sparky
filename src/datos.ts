import curso from "../content/curso.yaml";

export type Visual = { tipo: string; titulo?: string; [k: string]: any };
export type Escena = { visual: Visual; pasos: string[] };
/** `codigo` sale debajo de la pregunta, y `sale` es lo que da al ejecutarlo: solo lo usan las pruebas. En un simulacro, `tema` agrupa el resultado y `repasa` es la lección donde se explica. */
export type Pregunta = { p: string; codigo?: string; sale?: string; o: string[]; c: number; e: string; tema?: string; repasa?: string };
export type Ejercicio = {
  id: string; titulo: string; nivel: 1 | 2 | 3; enunciado: string; inicial: string; solucion: string;
  pistas: string[]; comprobar: string[]; pruebas?: string[]; usa?: string[]; evita?: string[]; max_jobs?: number; ficheros?: Record<string, string>;
  /** El código del editor es este fichero, y lo ejecuta pytest con estas opciones. */ editor?: string; opciones?: string;
};
/** Lo que se sabe de todas las lecciones al abrir la web: para el temario, el progreso y las listas. */
export type Ficha = { id: string; titulo: string; ejercicios: Pick<Ejercicio, "id" | "titulo" | "nivel">[]; bloque: Bloque; numero: number;
  aciertos: Record<string, string> };          // huella de cada pregunta y de su respuesta buena
/** La lección entera, que se descarga al entrar en ella. */
export type Leccion = Omit<Ficha, "ejercicios"> & { objetivos: string[]; video: Escena[]; teoria: string; quiz: Pregunta[]; ejercicios: Ejercicio[]; /** Minutos. Sus preguntas se hacen como un examen: `Simulacro.tsx`. */ simulacro?: number;
  /** Los ficheros del proyecto al acabar la lección: se abren al final de la teoría. */ proyecto?: Record<string, string> };
export type Bloque = { id: string; numero: number; etapa: number; titulo: string; resumen: string; rango: string; lecciones: Ficha[]; previstas: string[] };
export type Etapa = { titulo: string; corto?: string; medalla: string; resumen: string; bloques: Bloque[] };
export type PreguntaExamen = Pick<Pregunta, "p" | "codigo" | "o" | "c"> & { id: string; leccion: string };
/** Sin pistas: `repasa` es la lección que conviene ver si se falla. */
export type EjercicioExamen = Omit<Ejercicio, "pistas"> & { repasa: string };
export type Temas = { preguntas: PreguntaExamen[]; ejercicios: EjercicioExamen[] };
/** `id` es el número de la etapa, o "final". `listo`: ya está creado, y su parte del curso, terminada. */
export type Examen = { id: string; etapa: number; titulo: string; corto: string; medalla: string; listo: boolean };

const fichas = import.meta.glob<any>("../content/b*/l*.yaml", { eager: true, query: "?ficha", import: "default" });
const contenidos = import.meta.glob<any>("../content/b*/l*.yaml", { import: "default" });
const conExamen = import.meta.glob<any>("../content/examenes/etapa-*.yaml", { eager: true, query: "?ficha", import: "default" });
const temas = import.meta.glob<any>("../content/examenes/etapa-*.yaml", { import: "default" });
let n = 0, nb = 0;
function crear(b: any, etapa: number): Bloque {
  const bloque: Bloque = { ...b, etapa, previstas: b.previstas ?? [], numero: ++nb, lecciones: [] };
  bloque.lecciones = b.lecciones.map((l: string) => ({ ...fichas[`../content/${b.id}/${l}.yaml`], bloque, numero: ++n }));
  return bloque;
}
export const etapas: Etapa[] = curso.etapas.map((e: any, i: number) => ({ ...e, bloques: e.bloques.map((b: any) => crear(b, i + 1)) }));
export const cerrado = (b: Bloque) => b.lecciones.length > 0 && !b.previstas.length;
export const examenes: Examen[] = etapas.map((e, i) => ({ id: `${i + 1}`, etapa: i + 1, titulo: `Examen de la etapa ${i + 1}: ${e.titulo}`, corto: e.corto ?? e.titulo, medalla: e.medalla,
  listo: e.bloques.every(cerrado) && `../content/examenes/etapa-${i + 1}.yaml` in conExamen }));
examenes.push({ id: "final", etapa: 0, titulo: "Examen final", corto: "Examen final", medalla: "curso-terminado", listo: examenes.every((x) => x.listo) });
/** Lo que puede salir en un examen. El final junta lo de todas las etapas. */
export const cargarTemas = async (x: Examen): Promise<Temas> => {
  const t: Temas[] = await Promise.all((x.etapa ? [x.etapa] : etapas.map((_, i) => i + 1)).map((k) => temas[`../content/examenes/etapa-${k}.yaml`]()));
  return { preguntas: t.flatMap((y) => y.preguntas), ejercicios: t.flatMap((y) => y.ejercicios) };
};
export const bloques = etapas.flatMap((e) => e.bloques);
export const lecciones = bloques.flatMap((b) => b.lecciones);
export const totalLecciones = lecciones.length + bloques.reduce((s, b) => s + b.previstas.length, 0);
export const ejercicios = lecciones.flatMap((l) => l.ejercicios.map((e) => ({ ...e, leccion: l })));
export const cargar = async (f: Ficha): Promise<Leccion> => ({ ...f, ...(await contenidos[`../content/${f.id.replace("-", "/")}.yaml`]()) });
export const NIVELES = { 1: "Inicial", 2: "Medio", 3: "Reto" } as const;
