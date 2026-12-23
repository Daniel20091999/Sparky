import { useEffect, useRef, useState } from "react";
import { crearPdf, datosCertificado, dibujar } from "../certificado";
import { nivelDe } from "../niveles";
import { FilaExamen } from "../partes/Falta";
import { aprobado, useProgreso } from "../progreso";

export function Certificado() {
  const p = useProgreso(), [nombre, setNombre] = useState(p.nombre), [error, setError] = useState(false), lienzo = useRef<HTMLCanvasElement>(null);
  const d = datosCertificado(p, nombre.trim() || p.nombre);
  useEffect(() => { if (!d) return; const t = setTimeout(() => dibujar(lienzo.current!, d).then(() => setError(false), () => setError(true)), 250); return () => clearTimeout(t); }, [nombre, p]);
  if (!d && aprobado(p, "final")) return <><h1>Tu certificado</h1><p>Has aprobado el examen final. Para descargar el certificado, repite estos exámenes: su resultado no cuenta todavía.</p>
    <ul className="examenes">{nivelDe(p).faltan.map((x) => <li key={x.id}><FilaExamen x={x} /></li>)}</ul></>;
  if (!d) return <><h1>Tu certificado</h1><p>Podrás descargarlo cuando apruebes el examen final.</p><p><a className="boton" href="#/examen/final">Ver qué me falta</a></p></>;
  async function bajar() {
    try {
      await dibujar(lienzo.current!, d!);
      const u = URL.createObjectURL(await crearPdf(lienzo.current!, d!));
      Object.assign(document.createElement("a"), { href: u, download: "certificado-sparky.pdf" }).click();
      setTimeout(() => URL.revokeObjectURL(u), 4000);
    } catch { setError(true); }
  }
  return (
    <>
      <h1>Tu certificado de finalización</h1>
      <form className="perfil" onSubmit={(e) => { e.preventDefault(); bajar(); }}>
        <label htmlFor="quien">Nombre que saldrá</label>
        <div><input id="quien" value={nombre} maxLength={60} autoComplete="name" onChange={(e) => setNombre(e.target.value)} /><button className="boton">Descargar en PDF</button></div>
      </form>
      {error && <p className="aviso mal" role="alert">No se ha podido crear el certificado. Recarga la página y vuelve a intentarlo.</p>}
      <canvas className="certificado" ref={lienzo} role="img" aria-label={`Certificado de finalización de ${d.nombre}, con un ${d.nota} %. Nivel alcanzado en el curso: ${d.nivel}`} />
      <p className="tenue">Se crea en tu navegador y no se envía a ningún sitio. Como el progreso también vive aquí, no podemos garantizar que sea auténtico, y así lo dice el propio certificado.</p>
    </>
  );
}
