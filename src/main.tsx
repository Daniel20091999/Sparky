import "@fontsource-variable/archivo/index.css";
import "@fontsource/ibm-plex-mono/400.css";
import "@fontsource/ibm-plex-mono/600.css";
import { StrictMode, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import "./estilos.css";
import { Inicio } from "./paginas/Inicio";
import { Certificado } from "./paginas/Certificado";
import { Examen } from "./paginas/Examen";
import { Leccion } from "./paginas/Leccion";
import { Bienvenida, Ejercicios, Logros, Perfil } from "./paginas/Otras";
import { EtapaCerrada, Medalla } from "./partes/Falta";
import { Mascota } from "./partes/Mascota";
import { alLograr, useProgreso, type Logro } from "./progreso";

const leerRuta = () => location.hash.replace(/^#\/?/, "").split("/");

function Avisos() {
  const p = useProgreso(), [cola, setCola] = useState<Logro[]>([]);
  useEffect(() => alLograr((l) => {
    setCola((c) => [...c, l]);
    setTimeout(() => setCola((c) => c.filter((x) => x !== l)), 6000);
  }), []);
  return <div className="avisos" aria-live="polite">{cola.map((l) => <a href="#/logros" key={l.id}>{l.examen ? <Medalla p={p} x={l.examen} /> : <Mascota />}<span>Logro conseguido<b>{l.titulo}</b></span></a>)}</div>;
}

function App() {
  const p = useProgreso();
  const [r, setR] = useState(leerRuta);
  useEffect(() => {
    const f = () => { setR(leerRuta()); scrollTo(0, 0); };
    addEventListener("hashchange", f);
    return () => removeEventListener("hashchange", f);
  }, []);
  if (!p.nombre) return <Bienvenida />;
  const [pag, a, b] = r, menu = [["", "Curso"], ["ejercicios", "Ejercicios"], ["logros", "Logros"], ["perfil", p.nombre]];
  return (
    <>
      <header className="tapa">
        <a href="#/" className="marca"><Mascota />Sparky</a>
        <nav aria-label="Principal">{menu.map(([k, t]) => <a key={k} href={`#/${k}`} aria-current={pag === k || (!k && ["leccion", "examen", "etapa", "certificado"].includes(pag)) ? "page" : undefined}>{t}</a>)}</nav>
      </header>
      <main>
        {pag === "leccion" ? <Leccion id={a} pestana={b} /> : pag === "examen" ? <Examen id={a} /> : pag === "etapa" ? <EtapaCerrada n={+a} /> : pag === "certificado" ? <Certificado /> : pag === "ejercicios" ? <Ejercicios id={a} /> : pag === "logros" ? <Logros /> : pag === "perfil" ? <Perfil /> : <Inicio />}
      </main>
      <footer className="pie">Proyecto educativo independiente, sin relación con la Apache Software Foundation. Apache Spark y PySpark son marcas de la Fundación. Todos los datos bancarios son inventados.</footer>
      <Avisos />
    </>
  );
}

createRoot(document.getElementById("raiz")!).render(<StrictMode><App /></StrictMode>);
