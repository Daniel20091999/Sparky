import { examenes, type Examen } from "./datos";
import { situacion, type Progreso } from "./progreso";

/** Nivel alcanzado en el curso, según los exámenes aprobados con un resultado que cuadra con su firma. Cada frase se suma a las anteriores. */
export const NIVELES_CURSO = [
  { nombre: "Básico", pide: "los exámenes de las etapas 1 y 2", sabe: "Sabes limpiar, combinar y resumir tablas con PySpark y SQL.", vale: (x: Examen) => x.etapa > 0 && x.etapa <= 2 },
  { nombre: "Intermedio", pide: "los exámenes de las etapas 1 a 5", sabe: "Además, sabes guardar bien los datos, entender cómo reparte Spark el trabajo, hacer que un proceso vaya más rápido y pedir solo los recursos que necesita.", vale: (x: Examen) => x.etapa > 0 && x.etapa <= 5 },
  { nombre: "Avanzado", pide: "los exámenes de las 8 etapas y el examen final", sabe: "Además, sabes preparar un proceso para usarlo a diario, con pruebas y controles, y resolver un proyecto completo.", vale: () => true },
];
export function nivelDe(p: Progreso) {
  const faltan = NIVELES_CURSO.map((n) => examenes.filter((x) => n.vale(x) && situacion(p, x.id) !== "vale")), k = faltan.findIndex((f) => f.length);
  const llega = k < 0 ? NIVELES_CURSO.length : k;
  return { nivel: NIVELES_CURSO[llega - 1], sabe: NIVELES_CURSO.slice(0, llega).map((n) => n.sabe), siguiente: NIVELES_CURSO[llega], faltan: faltan[llega] ?? [] };
}
