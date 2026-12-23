import { etapas, examenes, lecciones } from "./datos";
import { nivelDe } from "./niveles";
import type { Progreso, Sello } from "./progreso";

/** Lo que dice el certificado, separado de cómo se dibuja. `resultados` no se dibuja: es lo que habrá que mandar a un servidor, el día que lo haya,
 *  para que compruebe las firmas y vuelva a corregir lo entregado. Hoy todo sale del navegador de quien estudia, así que no lleva ningún código ni sello: no podríamos garantizarlo. */
export type Datos = { version: 1; nombre: string; nivel: string; fecha: string; nota: number; lecciones: number; etapas: { titulo: string; nota: number; medalla: string; aprendido: string }[]; resultados: Sello[] };
export function datosCertificado(p: Progreso, nombre: string): Datos | null {
  // Hace falta que todos los resultados cuadren con su firma: es lo mismo que pide el último nivel.
  const { nivel, siguiente } = nivelDe(p), f = p.examenes.final?.sello;
  if (siguiente || !nivel || !f?.aprobado) return null;
  const minus = (t: string) => (/^[A-ZÁÉÍÓÚ][a-záéíóúñ]/.test(t) && !/^(Python|Spark|Parquet|Delta|Structured)\b/.test(t) ? t[0].toLowerCase() + t.slice(1) : t);
  return { version: 1, nombre, nivel: nivel.nombre, fecha: f.aprobado, nota: f.nota, resultados: examenes.map((x) => p.examenes[x.id].sello!), lecciones: lecciones.length, etapas: etapas.map((e, i) => {
    const nota = p.examenes[`${i + 1}`].sello!.nota;
    return { titulo: e.titulo, nota, medalla: `${examenes[i].medalla}${nota >= 95 ? "-matricula" : ""}`, aprendido: e.bloques.map((b, k) => (k ? minus(b.titulo) : b.titulo)).join("; ") + "." };
  }) };
}
export const fechaLarga = (f: string) => new Date(f + "T12:00").toLocaleDateString("es-ES", { day: "numeric", month: "long", year: "numeric" });

const W = 1754, H = 1240, ESCALA = 2;          // A4 apaisado, a unos 300 puntos por pulgada
const FUENTE = '"Archivo Variable", system-ui, sans-serif';
const imagen = (src: string) => new Promise<HTMLImageElement>((si, no) => { const i = new Image(); i.onload = () => si(i); i.onerror = no; i.src = src; });

export async function dibujar(c: HTMLCanvasElement, d: Datos) {
  await Promise.all([400, 650, 700].map((g) => document.fonts.load(`${g} 40px "Archivo Variable"`, d.nombre)));
  const [trofeo, ...medallas] = await Promise.all(["curso-terminado", ...d.etapas.map((e) => e.medalla)].map((m) => imagen(`./medallas/${m}.svg`)));
  c.width = W * ESCALA; c.height = H * ESCALA;
  const g = c.getContext("2d")!; g.scale(ESCALA, ESCALA);
  const letra = (t: string, x: number, y: number, px: number, peso = 400, color = "#26292d", al: CanvasTextAlign = "left") => { g.font = `${peso} ${px}px ${FUENTE}`; g.fillStyle = color; g.textAlign = al; g.fillText(t, x, y); };
  const lineas = (t: string, px: number, ancho: number) => { g.font = `400 ${px}px ${FUENTE}`; const r = [""]; for (const w of t.split(" ")) { const u = r[r.length - 1], n = u ? `${u} ${w}` : w; if (g.measureText(n).width > ancho && u) r.push(w); else r[r.length - 1] = n; } return r; };
  g.fillStyle = "#fbf8f3"; g.fillRect(0, 0, W, H);
  g.strokeStyle = "#e25a1c"; g.lineWidth = 6; g.strokeRect(38, 38, W - 76, H - 76);
  g.fillStyle = "#17191c"; g.beginPath(); g.roundRect(100, 96, 190, 190, 18); g.fill(); g.drawImage(trofeo, 115, 111, 160, 160);
  letra("Certificado de finalización", 340, 160, 58, 700, "#b8430f");
  letra("Curso de PySpark desde cero", 340, 212, 30, 650);
  letra(`${d.lecciones} lecciones, 8 exámenes de etapa y examen final`, 340, 256, 24, 400, "#5b5f64");
  letra(`Nivel alcanzado en el curso: ${d.nivel}`, 340, 298, 26, 700, "#b8430f");
  let px = 72; do { g.font = `700 ${px}px ${FUENTE}`; } while (g.measureText(d.nombre).width > W - 200 && --px > 24);
  letra(d.nombre, 100, 390, px, 700);
  letra(`ha completado el curso y ha aprobado el examen final con un ${d.nota} %, el ${fechaLarga(d.fecha)}.`, 100, 442, 29);
  g.fillStyle = "#e3dbcf"; g.fillRect(100, 480, W - 200, 2);
  letra("Lo aprendido en cada etapa", 100, 528, 28, 700);
  d.etapas.forEach((e, i) => {
    const x = 100 + (i % 2) * 790, y = 560 + (i >> 1) * 142;
    g.drawImage(medallas[i], x, y, 84, 84);
    letra(`${i + 1}. ${e.titulo}`, x + 106, y + 26, 25, 700); letra(`${e.nota} %`, x + 740, y + 26, 23, 650, "#b8430f", "right");
    lineas(e.aprendido, 20, 634).slice(0, 4).forEach((l, k) => letra(l, x + 106, y + 56 + k * 26, 20, 400, "#44484d"));
  });
  letra("Generado en el navegador a partir del progreso guardado en él. No está verificado.", 100, H - 74, 19, 400, "#6c7075");
  letra("Proyecto educativo independiente", W - 100, H - 74, 19, 400, "#6c7075", "right");
}

/** Un PDF de una página: el dibujo y, debajo y sin que se vea, el texto, para poder buscarlo, copiarlo o escucharlo con un lector de pantalla. */
export async function crearPdf(c: HTMLCanvasElement, d: Datos): Promise<Blob> {
  const jpg = new Uint8Array(await (await new Promise<Blob>((si, no) => c.toBlob((b) => (b ? si(b) : no(new Error("sin imagen"))), "image/jpeg", 0.93))).arrayBuffer());
  const byte = (t: string) => Uint8Array.from(t, (x) => (x.charCodeAt(0) < 256 ? x.charCodeAt(0) : 63));
  const plano = (t: string) => t.replace(/[\\()]/g, "\\$&"), w = 841.89, h = 595.28;
  const texto = ["Certificado de finalización", "Curso de PySpark desde cero", `Nivel alcanzado en el curso: ${d.nivel}`, d.nombre, `Examen final: ${d.nota} %. Fecha: ${fechaLarga(d.fecha)}.`, ...d.etapas.flatMap((e, i) => [`${i + 1}. ${e.titulo}: ${e.nota} %`, e.aprendido]), "Generado en el navegador a partir del progreso guardado en él. No está verificado."];
  const pinta = byte(`q ${w} 0 0 ${h} 0 0 cm /I Do Q\nBT 3 Tr /F 9 Tf 12 TL 48 ${h - 60} Td\n${texto.map((t) => `(${plano(t)}) Tj T*`).join("\n")}\nET`);
  const titulo = "FEFF" + [..."Certificado de finalización"].map((x) => x.charCodeAt(0).toString(16).padStart(4, "0")).join("");
  const objetos: (string | [string, Uint8Array])[] = ["<< /Type /Catalog /Pages 2 0 R /Lang (es-ES) >>", "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    `<< /Type /Page /Parent 2 0 R /MediaBox [0 0 ${w} ${h}] /Resources << /XObject << /I 5 0 R >> /Font << /F 6 0 R >> >> /Contents 4 0 R >>`,
    [`<< /Length ${pinta.length} >>`, pinta], [`<< /Type /XObject /Subtype /Image /Width ${c.width} /Height ${c.height} /ColorSpace /DeviceRGB /BitsPerComponent 8 /Filter /DCTDecode /Length ${jpg.length} >>`, jpg],
    "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>", `<< /Title <${titulo}> >>`];
  const trozos: Uint8Array[] = [], sitios: number[] = []; let n = 0;
  const pon = (x: string | Uint8Array) => { const b = typeof x === "string" ? byte(x) : x; trozos.push(b); n += b.length; };
  pon("%PDF-1.4\n%\u00e2\u00e3\u00cf\u00d3\n");
  objetos.forEach((o, i) => { sitios.push(n); pon(`${i + 1} 0 obj\n`); if (typeof o === "string") pon(o); else { pon(o[0] + "\nstream\n"); pon(o[1]); pon("\nendstream"); } pon("\nendobj\n"); });
  const x = n; pon(`xref\n0 ${objetos.length + 1}\n0000000000 65535 f \n${sitios.map((s) => `${`${s}`.padStart(10, "0")} 00000 n \n`).join("")}trailer\n<< /Size ${objetos.length + 1} /Root 1 0 R /Info 7 0 R >>\nstartxref\n${x}\n%%EOF`);
  return new Blob(trozos as BlobPart[], { type: "application/pdf" });
}
