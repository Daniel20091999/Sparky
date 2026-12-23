import { bloques, examenes, lecciones, type Examen, type Temas } from "./datos";
import { ejecutar } from "./motor";
import { aprobado, partes, type Informe, type Intento, type Progreso } from "./progreso";

/** Preguntas y ejercicios de cada examen, y lo que pesa cada parte en la nota. */
export const forma = (x: Examen) => (x.etapa ? { preguntas: 15, ejercicios: 2 } : { preguntas: 30, ejercicios: 4 });
const PESO = { preguntas: 60, ejercicios: 40 };

const barajar = <T,>(l: T[]) => {
  const r = [...l];
  for (let i = r.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [r[i], r[j]] = [r[j], r[i]]; }
  return r;
};
/** Elige n al azar, repartidas entre grupos. Dentro de cada grupo salen antes las que menos se han visto (`visto`: 0, nunca).
 *  Con `repartir`, el reparto manda sobre no repetir; sin él, un grupo agotado cede su sitio a otro que tenga nuevas. */
export function elegir<T>(todas: T[], n: number, grupo: (x: T) => string, visto: (x: T) => number, repartir: boolean): T[] {
  const g = new Map<string, T[]>(), puestas = new Map<string, number>(), sale: T[] = [];
  for (const x of barajar(todas)) g.set(grupo(x), [...(g.get(grupo(x)) ?? []), x]);
  g.forEach((l) => l.sort((a, b) => visto(a) - visto(b)));
  while (sale.length < Math.min(n, todas.length)) {
    const puntos = (k: string) => { const usada = visto(g.get(k)![0]) ? 1 : 0, c = puestas.get(k) ?? 0; return repartir ? [c, usada] : [usada, c]; };
    const [k] = barajar([...g.keys()].filter((k) => g.get(k)!.length)).sort((a, b) => { const x = puntos(a), y = puntos(b); return x[0] - y[0] || x[1] - y[1]; });
    sale.push(g.get(k)!.shift()!); puestas.set(k, (puestas.get(k) ?? 0) + 1);
  }
  return barajar(sale);
}

/** Prepara un examen. En el final cuentan como vistas las de los exámenes de etapa, y las que ya salieron en él van las últimas. */
export function sortear(x: Examen, t: Temas, p: Progreso, queda?: Intento): Intento {
  const mias = p.examenes[x.id]?.vistas ?? [], otras = new Set(x.etapa ? [] : examenes.filter((y) => y.etapa).flatMap((y) => p.examenes[y.id]?.vistas ?? []));
  const visto = (q: { id: string }) => (mias.includes(q.id) ? 2 + mias.indexOf(q.id) : otras.has(q.id) ? 1 : 0);
  const etapa = (id: string) => `${bloques.find((b) => id.startsWith(b.id))?.etapa}`, grupo = (id: string) => (x.etapa ? id.slice(0, 3) : etapa(id)), n = forma(x);
  const vivas = queda?.preguntas.filter((q) => t.preguntas.some((y) => y.id === q.id && y.o.length === q.orden.length)) ?? [];          // al seguir uno guardado, algo puede haber cambiado en el curso
  const vivos = queda?.ejercicios.filter((id) => t.ejercicios.some((y) => y.id === id)) ?? [];
  const nuevas = elegir(t.preguntas.filter((q) => !vivas.some((y) => y.id === q.id)), n.preguntas - vivas.length, (q) => grupo(q.leccion), visto, !x.etapa);
  const nuevos = elegir(t.ejercicios.filter((e) => !vivos.includes(e.id)), n.ejercicios - vivos.length, (e) => grupo(e.repasa), visto, true);
  return { r: queda?.r ?? {}, codigo: queda?.codigo ?? {}, preguntas: [...vivas, ...nuevas.map((q) => ({ id: q.id, orden: barajar(q.o.map((_, i) => i)) }))], ejercicios: [...vivos, ...nuevos.map((e) => e.id)] };
}
export const entero = (x: Examen, t: Temas, i: Intento) =>
  i.preguntas.length === forma(x).preguntas && i.ejercicios.length === forma(x).ejercicios && i.preguntas.every((q) => t.preguntas.some((y) => y.id === q.id && y.o.length === q.orden.length)) && i.ejercicios.every((id) => t.ejercicios.some((y) => y.id === id));

/** Nunca redondea hacia arriba. */
export const calcularNota = (bien: number, de: number, resueltos: number, ejercicios: number) =>
  Math.floor((PESO.preguntas * bien) / de + (PESO.ejercicios * resueltos) / ejercicios + 1e-9);

/** Corrige y puntúa. Si Python no arranca lanza un error, y el examen sigue abierto: no es culpa de quien se examina. */
export async function corregirExamen(t: Temas, i: Intento): Promise<Informe> {
  const fallos = i.preguntas.filter((q) => i.r[q.id] !== t.preguntas.find((y) => y.id === q.id)!.c).map((q): [string, number] => [q.id, i.r[q.id] ?? -1]);
  const malos: string[] = [];
  for (const id of i.ejercicios) {
    const e = t.ejercicios.find((y) => y.id === id)!, codigo = i.codigo[id];
    if (codigo === undefined || !(await ejecutar(codigo, e)).ok) malos.push(id);
  }
  const de = i.preguntas.length, bien = de - fallos.length, n = i.ejercicios.length;
  return { nota: calcularNota(bien, de, n - malos.length, n), bien, de, fallos, malos, ejercicios: n };
}

/** Lecciones de lo fallado, en el orden del curso, con los fallos de cada una. */
export function repasar(t: Temas, f: Informe) {
  const veces = new Map<string, number>();
  for (const id of [...f.fallos.map(([q]) => q.split("#")[0]), ...f.malos.map((e) => t.ejercicios.find((y) => y.id === e)?.repasa ?? "")]) veces.set(id, (veces.get(id) ?? 0) + 1);
  return lecciones.filter((l) => veces.has(l.id)).map((l) => ({ l, fallos: veces.get(l.id)! }));
}

export type Falta = { titulo: string; de: number; llevas: number; cosas: { t: string; ir: string; en?: string }[] };
/** Lo que queda por hacer, por bloques. El de etapa mira las lecciones enteras; el final, los ejercicios y los demás exámenes. */
export function queFalta(p: Progreso, x: Examen): Falta[] {
  const sal: Falta[] = bloques.filter((b) => b.lecciones.length && (!x.etapa || b.etapa === x.etapa)).map((b) => {
    const todo = b.lecciones.flatMap((l) => partes(p, l).slice(x.etapa ? 0 : 2).map((y) => ({ ...y, en: `Lección ${l.numero}` })));
    return { titulo: `Bloque ${b.numero}: ${b.titulo}`, de: todo.length, llevas: todo.filter((y) => y.hecho).length, cosas: todo.filter((y) => !y.hecho) };
  });
  if (!x.etapa) {
    const otros = examenes.filter((y) => y.etapa);
    sal.unshift({ titulo: "Exámenes de etapa", de: otros.length, llevas: otros.filter((y) => aprobado(p, y.id)).length,
      cosas: otros.filter((y) => !aprobado(p, y.id)).map((y) => ({ t: `${y.titulo}${y.listo ? "" : " (en preparación)"}`, ir: `#/examen/${y.id}` })) });
  }
  return sal;
}
