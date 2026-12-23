import { useEffect, useState } from "react";
import { NIVELES, bloques, ejercicios, examenes } from "../datos";
import { preparar } from "../motor";
import { nivelDe } from "../niveles";
import { Contenido } from "../partes/comunes";
import { Consola } from "../partes/Consola";
import { Mascota } from "../partes/Mascota";
import { Practica } from "../partes/Practica";
import { Candado, conNota, DUDOSO, EtapaCerrada, FilaExamen, Medalla } from "../partes/Falta";
import { acciones, aprobado, conseguido, faltanPara, hastaEtapa, logros, situacion, useProgreso } from "../progreso";

export function Bienvenida() {
  const [n, setN] = useState("");
  return (
    <main className="bienvenida">
      <Mascota habla={n.length > 0} />
      <h1>Aprende PySpark desde cero</h1>
      <p>Soy Sparky. Te acompaño con vídeos cortos, ejercicios que se corrigen solos y ejemplos de banca con datos inventados.</p>
      <form onSubmit={(e) => { e.preventDefault(); if (n.trim()) acciones.nombre(n); }}>
        <label htmlFor="nombre">¿Cómo te llamas?</label>
        <div><input id="nombre" value={n} onChange={(e) => setN(e.target.value)} maxLength={40} autoComplete="off" autoFocus />
          <button className="boton" disabled={!n.trim()}>Entrar</button></div>
        <small>Tu nombre y tu progreso se guardan solo en este navegador. No se envían a ningún sitio.</small>
      </form>
    </main>
  );
}

const LIBRE = `from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("laboratorio").getOrCreate()

movimientos = spark.createDataFrame(
    [(1, "ES", "tarjeta", 25.5), (2, "MX", "recibo", 120.0),
     (3, "ES", "recibo", 60.0), (4, "PE", "tarjeta", None)],
    ["id", "pais", "tipo", "importe"],
)

movimientos.filter(F.col("importe") > 50).show()
`;

export function Ejercicios({ id }: { id?: string }) {
  const p = useProgreso();
  const [estado, setEstado] = useState("todos"), [nivel, setNivel] = useState(0), [bloque, setBloque] = useState("");
  useEffect(preparar, []);
  useEffect(() => { scrollTo(0, 0); }, [id]);
  if (id === "libre") return (
    <><p><a href="#/ejercicios">Todos los ejercicios</a></p><h1>Laboratorio</h1>
      <p className="tenue">Prueba lo que quieras. Es un simulador: si algo existe en Spark real pero aquí no, te lo dirá. Los ficheros que guardes siguen ahí hasta que cierres la página.</p>
      <Consola valor={p.borradores.libre ?? LIBRE} alCambiar={(v) => acciones.borrador("libre", v === LIBRE ? null : v)}>
        {p.borradores.libre && <button className="enlace" onClick={() => acciones.borrador("libre", null)}>Empezar de nuevo</button>}</Consola></>);
  const uno = ejercicios.find((e) => e.id === id);
  if (uno && faltanPara(p, uno.leccion.bloque.etapa).length) return <EtapaCerrada n={uno.leccion.bloque.etapa} />;
  if (uno) return <><p><a href="#/ejercicios">Todos los ejercicios</a></p>
    <Contenido ficha={uno.leccion}>{(l) => <Practica e={l.ejercicios.find((e) => e.id === id)!} key={id} />}</Contenido></>;
  const lista = ejercicios.filter((e) => (!nivel || e.nivel === nivel) && (!bloque || e.leccion.bloque.id === bloque)
    && (estado === "todos" || !!p.ejercicios[e.id]?.hecho === (estado === "hechos")));
  return (
    <>
      <h1>Ejercicios</h1>
      <p>Llevas {ejercicios.filter((e) => p.ejercicios[e.id]?.hecho).length} de {ejercicios.length}. También tienes un <a href="#/ejercicios/libre">laboratorio</a> para probar código libremente.</p>
      <div className="filtros">
        <label>Estado<select value={estado} onChange={(e) => setEstado(e.target.value)}><option value="todos">Todos</option><option value="pendientes">Pendientes</option><option value="hechos">Resueltos</option></select></label>
        <label>Nivel<select value={nivel} onChange={(e) => setNivel(+e.target.value)}><option value={0}>Todos</option>{Object.entries(NIVELES).map(([k, t]) => <option key={k} value={k}>{t}</option>)}</select></label>
        <label>Bloque<select value={bloque} onChange={(e) => setBloque(e.target.value)}><option value="">Todos</option>{bloques.filter((b) => b.lecciones.length).map((b) => <option key={b.id} value={b.id}>{b.numero}. {b.titulo}</option>)}</select></label>
      </div>
      <ul className="lista-ej">{lista.map((e) => <li key={e.id}><a href={`#/ejercicios/${e.id}`}>
        <span><b>{e.titulo}</b><small>Lección {e.leccion.numero}: {e.leccion.titulo}</small></span>
        {p.ejercicios[e.id]?.hecho && <span className="hecho">Resuelto</span>}{e.leccion.bloque.etapa > hastaEtapa(p) && <Candado />}<span className={`nivel n${e.nivel}`}>{NIVELES[e.nivel]}</span></a></li>)}</ul>
      {!lista.length && <p className="tenue">Ningún ejercicio cumple esos filtros.</p>}
    </>
  );
}

export function Logros() {
  const p = useProgreso();
  return (
    <>
      <h1>Logros</h1>
      <p>Tienes {logros.filter((l) => conseguido(p, l)).length} de {logros.length}.</p>
      {[...new Set(logros.map((l) => l.grupo))].map((g) => (
        <section key={g}><h2>{g}</h2>
          <ul className="logros">{logros.filter((l) => l.grupo === g).map((l) => {
            const f = p.logros[l.id];
            return <li key={l.id} className={conseguido(p, l) ? "si" : ""}>{l.examen ? <Medalla p={p} x={l.examen} /> : <Mascota />}<div><b>{l.examen ? <a href={`#/examen/${l.examen.id}`}>{l.titulo}</a> : l.titulo}</b><p>{l.texto}</p>
              <small>{l.examen ? (aprobado(p, l.examen.id) ? conNota(p.examenes[l.examen.id].mejor) : situacion(p, l.examen.id) === "dudoso" ? DUDOSO : l.pronto ? "En preparación" : "Pendiente") : f ? `Conseguido el ${new Date(f + "T12:00").toLocaleDateString("es-ES", { day: "numeric", month: "short", year: "numeric" })}` : l.pronto ? "Bloque en preparación" : "Pendiente"}</small></div></li>;
          })}</ul></section>))}
    </>
  );
}

function Nivel() {
  const p = useProgreso(), { nivel, sabe, siguiente, faltan } = nivelDe(p), otros = examenes.filter((x) => situacion(p, x.id) === "dudoso" && !faltan.includes(x));
  const filas = (l: typeof examenes) => <ul className="examenes">{l.map((x) => <li key={x.id}><FilaExamen x={x} /></li>)}</ul>;
  return (
    <section className="nivel-curso">
      <h2>Nivel alcanzado en el curso</h2>
      {nivel ? <><p className="cual">{nivel.nombre}</p><p>{sabe.join(" ")}</p></> : <p>Aún no tienes nivel. El primero llega al aprobar los exámenes de las etapas 1 y 2.</p>}
      {siguiente && <><h3>Para el nivel {siguiente.nombre} {faltan.length === 1 ? "te falta un examen" : `te faltan ${faltan.length} exámenes`}</h3><p className="tenue">Se alcanza al aprobar {siguiente.pide}.</p>{filas(faltan)}</>}
      {otros.length > 0 && <><h3>Otros resultados por repetir</h3>{filas(otros)}</>}
    </section>
  );
}

export function Perfil() {
  const p = useProgreso();
  const [n, setN] = useState(p.nombre), [aviso, setAviso] = useState("");
  function bajar() {
    const u = URL.createObjectURL(new Blob([acciones.exportar()], { type: "application/json" }));
    Object.assign(document.createElement("a"), { href: u, download: "progreso-sparky.json" }).click();
    setTimeout(() => URL.revokeObjectURL(u), 1000);
  }
  async function subir(f?: File) {
    if (!f) return;
    const ok = acciones.importar(await f.text());
    setAviso(ok ? "Progreso recuperado." : "Ese archivo no es una copia de progreso de Sparky.");
  }
  return (
    <>
      <h1>Tu perfil</h1>
      <form className="perfil" onSubmit={(e) => { e.preventDefault(); if (n.trim()) { acciones.nombre(n); setAviso("Nombre guardado."); } }}>
        <label htmlFor="n">Nombre</label><div><input id="n" value={n} maxLength={40} onChange={(e) => setN(e.target.value)} /><button className="boton" disabled={!n.trim()}>Guardar nombre</button></div>
      </form>
      <Nivel />
      <h2>Copia de seguridad</h2>
      <p>Tu progreso vive solo en este navegador. Guarda una copia para llevarlo a otro ordenador o por si borras los datos de navegación.</p>
      <div className="fila"><button className="boton suave" onClick={bajar}>Descargar mi progreso</button>
        <label className="boton suave">Recuperar una copia<input type="file" accept="application/json,.json" onChange={(e) => subir(e.target.files?.[0])} /></label></div>
      <p role="status">{aviso}</p>
      <h2>Empezar de cero</h2>
      <p>Borra tu nombre, tu progreso, tu código y tus logros de este navegador. No se puede deshacer.</p>
      <button className="boton peligro" onClick={() => { if (confirm("¿Borrar todo tu progreso de este navegador? No se puede deshacer.")) acciones.borrar(); }}>Borrar mi progreso</button>
    </>
  );
}
