import { useEffect, useState } from "react";
import { cargarTemas, etapas, examenes, NIVELES, type Examen as Ex, type Temas } from "../datos";
import { corregirExamen, entero, forma, queFalta, repasar, sortear } from "../examenes";
import { preparar } from "../motor";
import { Enunciado, Ficheros, Pico, Texto } from "../partes/comunes";
import { Consola } from "../partes/Consola";
import { DE_ANTES, DUDOSO, EtapaCerrada, Falta, Medalla, conNota } from "../partes/Falta";
import { acciones, aprobado, faltanPara, informeDe, MATRICULA, situacion, useProgreso } from "../progreso";

export function Examen({ id }: { id: string }) {
  const x = examenes.find((y) => y.id === id);
  return x ? <Sala x={x} key={id} /> : <p>Ese examen no existe. <a href="#/">Volver al curso</a></p>;
}

function Sala({ x }: { x: Ex }) {
  const p = useProgreso(), est = p.examenes[x.id], [t, setT] = useState<Temas | null>(null), [error, setError] = useState(false);
  const hayTemas = x.listo && (!!est || !x.etapa || !faltanPara(p, x.etapa).length);
  useEffect(() => { if (hayTemas) cargarTemas(x).then(setT, () => setError(true)); }, [x, hayTemas]);
  // Un examen guardado puede apuntar a preguntas que ya no están en el curso: se cambian por otras.
  useEffect(() => { if (t && est?.intento && !entero(x, t, est.intento)) acciones.examenSeguir(x.id, sortear(x, t, p, est.intento)); }, [t]);
  if (x.etapa && !est && faltanPara(p, x.etapa).length) return <EtapaCerrada n={x.etapa} />;
  if (error) return <p className="aviso mal" role="alert">No se ha podido descargar el examen. Comprueba la conexión y <button className="enlace" onClick={() => location.reload()}>recarga la página</button>. No has perdido nada.</p>;
  if (hayTemas && (!t || (est?.intento && !entero(x, t, est.intento)))) return <p className="tenue" role="status">Cargando el examen…</p>;
  if (t && est?.intento) return <EnCurso x={x} t={t} />;
  return <Portada x={x} t={t} />;
}

function Portada({ x, t }: { x: Ex; t: Temas | null }) {
  const p = useProgreso(), est = p.examenes[x.id], f = forma(x), grupos = queFalta(p, x), falta = grupos.some((g) => g.cosas.length), bien = aprobado(p, x.id), s = situacion(p, x.id), informe = informeDe(p, x.id);
  const [aviso, setAviso] = useState(false), puede = !!t && (!!x.etapa || !falta || bien);
  const empezar = () => { acciones.examenEmpezar(x.id, sortear(x, t!, p)); scrollTo(0, 0); };
  const sig = x.etapa && bien ? etapas[x.etapa] : undefined;
  return (
    <>
      <header className="cabecera-examen"><Medalla p={p} x={x} /><div><p><a href="#/">Volver al curso</a></p><h1>{x.titulo}</h1>
        {!!est?.mejor && s !== "dudoso" && <p className="tenue">{bien ? `${conNota(est.mejor)}, tu mejor nota.` : `Tu mejor nota es un ${est.mejor} %.`}</p>}</div></header>
      {s === "dudoso" && <p className="aviso casi" role="status">{DUDOSO}</p>}
      {s === "antes" && <p className="aviso" role="status">{DE_ANTES}</p>}
      {est?.informe && !informe && s !== "dudoso" && <p className="aviso" role="status">El detalle de tu último intento no se puede comprobar y no se muestra. Tu mejor nota no cambia.</p>}
      {t && informe && <Resultado x={x} t={t} />}
      {bien && !x.etapa && <p><a className="boton" href="#/certificado">Ver mi certificado</a></p>}
      {sig && <p><a className="boton" href={sig.bloques[0].lecciones[0] ? `#/leccion/${sig.bloques[0].lecciones[0].id}` : "#/"}>{sig.bloques[0].lecciones[0] ? `Ir a la etapa ${x.etapa + 1}: ${sig.titulo}` : "Volver al curso"}</a></p>}
      {!x.listo ? <><p className="aviso">Este examen está <b>en preparación</b>. {x.etapa ? "Se abrirá cuando estén publicadas todas las lecciones de su etapa." : "Se abrirá cuando el curso esté completo, con sus 8 etapas."}</p>
        {(!x.etapa || grupos.length > 0) && <><h2>Lo que puedes ir haciendo</h2><Falta grupos={grupos} /></>}</>
      : <>
        <h2>{est?.informe ? "Hacerlo otra vez" : "Cómo es"}</h2>
        <ul className="reglas">
          <li><b>{f.preguntas} preguntas</b> al azar y <b>{f.ejercicios} ejercicios de código</b>{x.etapa ? " de toda la etapa." : ", repartidos entre las 8 etapas."}</li>
          <li>Las preguntas valen un 60 % de la nota y los ejercicios, un 40 %. Se aprueba con un <b>70 %</b>, así que hay que resolver al menos {x.etapa ? "un ejercicio" : "uno de los ejercicios"}.</li>
          <li>No hay pistas ni soluciones, y tampoco límite de tiempo. Puedes ejecutar tu código, pero no sabrás si está bien hasta que entregues.</li>
          <li>Si cierras la página, lo recuperas donde lo dejaste. Puedes repetirlo cuando quieras y cuenta tu mejor nota.</li>
        </ul>
        {!puede ? <><p className="aviso casi">Todavía está cerrado. Se abre cuando resuelvas todos los ejercicios del curso y apruebes los exámenes de las 8 etapas.</p><h2>Lo que te falta</h2><Falta grupos={grupos} /></>
          : falta && !aviso && !bien ? <button className="boton" onClick={() => setAviso(true)}>Hacer el examen</button>
            : falta && !bien ? <section className="aviso casi elige" role="alert"><b>Aún no has terminado esta etapa</b>
              <p>Puedes repasar lo que te falta o, si ya te lo sabes, hacer el examen ahora. Si apruebas, consigues la medalla y se abre la etapa siguiente.</p>
              <div className="fila"><button className="boton" onClick={empezar}>Ya me lo sé: hacer el examen</button><a className="boton suave" href={grupos.find((g) => g.cosas.length)!.cosas[0].ir}>Repasar lo que me falta</a></div></section>
              : <button className="boton" onClick={empezar}>{est?.informe ? "Repetir el examen" : "Empezar el examen"}</button>}
        {puede && falta && !!x.etapa && <><h2>Lo que te falta de la etapa</h2><Falta grupos={grupos} /></>}
      </>}
    </>
  );
}

function EnCurso({ x, t }: { x: Ex; t: Temas }) {
  const i = useProgreso().examenes[x.id].intento!, [seguro, setSeguro] = useState(false), [marcha, setMarcha] = useState(false), [fallo, setFallo] = useState("");
  useEffect(preparar, []);
  const blancas = i.preguntas.filter((q) => !(q.id in i.r)).length, tocados = i.ejercicios.filter((id) => i.codigo[id] !== undefined).length, intactos = i.ejercicios.length - tocados;
  async function entregar() {
    setMarcha(true); setFallo("");
    try { const f = await corregirExamen(t, i); acciones.examenEntregar(x.id, f); scrollTo(0, 0); }
    catch (e) { setFallo(`${(e as Error).message} Tu examen sigue guardado: vuelve a entregarlo dentro de un momento.`); setMarcha(false); }
  }
  const falta = [blancas && (blancas === 1 ? "1 pregunta sin responder" : `${blancas} preguntas sin responder`), intactos && (intactos === 1 ? "1 ejercicio sin tocar" : `${intactos} ejercicios sin tocar`)].filter(Boolean).join(" y ");
  return (
    <div className="en-curso">
      <h1>{x.titulo}</h1>
      <p className="tenue">Todo se guarda según lo haces. Puedes cambiar cualquier respuesta hasta que entregues.</p>
      <h2>Preguntas</h2>
      <div className="quiz">{i.preguntas.map((q, n) => {
        const d = t.preguntas.find((y) => y.id === q.id)!;
        return <fieldset key={q.id} disabled={marcha}><Enunciado n={n + 1} q={d} />
          {q.orden.map((k) => <button key={k} type="button" className={`opcion ${i.r[q.id] === k ? "elegida" : ""}`} aria-pressed={i.r[q.id] === k} onClick={() => acciones.examenSeguir(x.id, { r: { ...i.r, [q.id]: k } })}>
            <Pico t={d.o[k]} />{i.r[q.id] === k && <span>Tu respuesta</span>}</button>)}</fieldset>;
      })}</div>
      <h2>Ejercicios</h2>
      {i.ejercicios.map((id) => {
        const e = t.ejercicios.find((y) => y.id === id)!, codigo = i.codigo[id] ?? e.inicial;
        const poner = (v: string) => { const c = { ...i.codigo, [id]: v }; if (v === e.inicial) delete c[id]; acciones.examenSeguir(x.id, { codigo: c }); };
        return <article className="practica" key={id}>
          <header><h3>{e.titulo}</h3><span className={`nivel n${e.nivel}`}>{NIVELES[e.nivel]}</span></header>
          <Texto md={e.enunciado} />
          {e.ficheros && <Ficheros titulo="Ficheros que ya tienes" lista={Object.entries(e.ficheros).map(([r, y]) => [r, new TextEncoder().encode(y).length, y])} />}
          <Consola valor={codigo} ej={e} examen alCambiar={(v) => !marcha && poner(v)}>
            <span className="hueco" />{codigo !== e.inicial && <button className="enlace" onClick={() => poner(e.inicial)}>Empezar de nuevo</button>}</Consola>
        </article>;
      })}
      <footer className="entrega">
        <p aria-live="polite">{marcha ? "Corrigiendo tu examen…" : <>Llevas <b>{i.preguntas.length - blancas}</b> de {i.preguntas.length} preguntas y <b>{tocados}</b> de {i.ejercicios.length} ejercicios.</>}</p>
        {fallo && <p className="aviso mal" role="alert">{fallo}</p>}
        {seguro && !marcha ? <div className="aviso casi elige" role="alert"><b>{falta ? `Te quedan ${falta}` : "¿Entregar el examen?"}</b><p>{falta ? "Lo que dejes en blanco cuenta como fallo." : "Después ya no podrás cambiar nada."}</p>
          <div className="fila"><button className="boton" onClick={entregar}>{falta ? "Entregar igualmente" : "Sí, entregar"}</button><button className="boton suave" onClick={() => setSeguro(false)}>Seguir con el examen</button></div></div>
          : <button className="boton" disabled={marcha} onClick={() => setSeguro(true)}>Entregar el examen</button>}
      </footer>
    </div>
  );
}

function Resultado({ x, t }: { x: Ex; t: Temas }) {
  const f = informeDe(useProgreso(), x.id)!, lista = repasar(t, f);
  const clase = f.nota >= 70 ? "bien" : "casi";
  return (
    <section className="resultado">
      <div className={`aviso ${clase}`} role="status"><strong>{f.nota} %</strong><div><b>{f.nota >= MATRICULA ? "Matrícula. ¡Enhorabuena!" : f.nota >= 70 ? "Aprobado. ¡Enhorabuena!" : "Esta vez no ha salido"}</b>
        <p>{f.bien} de {f.de} preguntas y {f.ejercicios - f.malos.length} de {f.ejercicios} ejercicios.{f.nota < 70 && " Hace falta un 70 %. Repasa y vuelve a intentarlo cuando quieras."}</p></div></div>
      {lista.length > 0 && <><h2>Te conviene repasar</h2>
        <ul className="repaso">{lista.map(({ l, fallos }) => <li key={l.id}><a href={`#/leccion/${l.id}/teoria`}>{l.numero}. {l.titulo}</a>{fallos > 1 && <small> {fallos} fallos</small>}</li>)}</ul>
        <details><summary>Ver lo que has fallado</summary><ul className="fallos">
          {f.fallos.map(([id, r]) => { const q = t.preguntas.find((y) => y.id === id); return q && <li key={id}><b><Pico t={q.p} /></b>{q.codigo && <pre className="salida">{q.codigo.trimEnd()}</pre>}<p>{r < 0 ? "La dejaste en blanco." : <>Respondiste: <Pico t={q.o[r]} /></>}</p><Leccion id={q.leccion} /></li>; })}
          {f.malos.map((id) => { const e = t.ejercicios.find((y) => y.id === id); return e && <li key={id}><b>Ejercicio: {e.titulo}</b><Leccion id={e.repasa} /></li>; })}
        </ul></details></>}
    </section>
  );
}
const Leccion = ({ id }: { id: string }) => <a href={`#/leccion/${id}/teoria`}>Ver la lección donde se explica</a>;
