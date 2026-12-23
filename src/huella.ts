/** Un resumen corto de un texto (FNV-1a de 32 bits). Sirve para recordar una pregunta o una respuesta por lo que dice y no por su posición:
 *  si cambia el texto, deja de coincidir; si solo cambia el orden, sigue valiendo. No se cambia nunca: está en el progreso guardado. */
export function huella(t: unknown) {
  let h = 0x811c9dc5;
  for (const c of `${t}`) h = Math.imul(h ^ c.codePointAt(0)!, 0x01000193);
  return (h >>> 0).toString(36);
}
