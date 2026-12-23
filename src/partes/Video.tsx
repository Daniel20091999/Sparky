import { useEffect, useRef, useState } from "react";
import type { Leccion } from "../datos";
import { acciones, useProgreso } from "../progreso";
import { Escena } from "./Escenas";
import { Mascota } from "./Mascota";

type Paso = { e: number; p: number; t: number; s: [number, string][] };
type Tiempos = { total: number; pasos: Paso[] };
const mm = (s: number) => `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
const VELOCIDADES = [0.75, 1, 1.25, 1.5, 2];

export function Video({ l }: { l: Leccion }) {
  const prog = useProgreso();
  const audio = useRef<HTMLAudioElement>(null), marco = useRef<HTMLDivElement>(null);
  const [tiempos, setTiempos] = useState<Tiempos | null>(null);
  const [error, setError] = useState(false);
  const [t, setT] = useState(0);
  const [suena, setSuena] = useState(false);
  const [vel, setVel] = useState(1);
  const [subs, setSubs] = useState(true);
  const inicio = useRef(prog.posicion[l.id] ?? 0);

  useEffect(() => {
    fetch(`./audio/${l.id}.json`).then((r) => (r.ok ? r.json() : Promise.reject())).then(setTiempos).catch(() => setError(true));
  }, [l.id]);

  // El reloj es el audio: la animación nunca se desincroniza de la voz.
  useEffect(() => {
    if (!suena) return;
    let id = 0;
    const paso = () => { setT(audio.current?.currentTime ?? 0); id = requestAnimationFrame(paso); };
    paso();
    return () => cancelAnimationFrame(id);
  }, [suena]);
  useEffect(() => {
    const a = audio.current;
    return () => { if (a && a.currentTime > 3) acciones.posicion(l.id, a.ended ? 0 : a.currentTime); };
  }, [l.id, tiempos]);

  if (error) return <p className="aviso mal">No se ha podido cargar el vídeo. Recarga la página para intentarlo de nuevo.</p>;
  if (!tiempos) return <div className="video cargando" />;

  const i = Math.max(0, tiempos.pasos.findLastIndex((x) => x.t <= t + 0.05)), paso = tiempos.pasos[i];
  const frase = paso.s.findLast(([s]) => s <= t + 0.05) ?? paso.s[0];
  const ir = (s: number) => {
    const a = audio.current!;
    a.currentTime = Math.min(Math.max(0, s), tiempos.total - 0.1);
    setT(a.currentTime);
  };
  const alternar = () => {
    const a = audio.current!;
    if (!a.paused) return a.pause();
    a.playbackRate = vel;
    a.play().catch(() => setError(true));
  };
  const tecla = (e: React.KeyboardEvent) => {
    const enBoton = (e.target as HTMLElement).closest("button, select");
    if (e.key === " " && !enBoton) alternar();
    else if (e.key === "ArrowRight") ir(t + 5);
    else if (e.key === "ArrowLeft") ir(t - 5);
    else return;
    e.preventDefault();
  };
  const terminado = t >= tiempos.total - 0.6;

  return (
    <div className="video" ref={marco} tabIndex={0} onKeyDown={tecla} aria-label={`Vídeo: ${l.titulo}`} role="group">
      <audio ref={audio} src={`./audio/${l.id}.mp3`} preload="metadata"
        onLoadedMetadata={() => { if (inicio.current && !t) ir(inicio.current); }}
        onPlay={() => setSuena(true)} onPause={() => setSuena(false)}
        onEnded={() => { setSuena(false); setT(tiempos.total); acciones.video(l.id); }} />
      <div className="escenario" onClick={alternar}>
        <div className="escena" key={paso.e}><Escena v={l.video[paso.e].visual} p={paso.p} dura={((tiempos.pasos[i + 1]?.t ?? tiempos.total) - paso.t) / vel} /></div>
        <Mascota habla={suena} className="presentador" />
        {subs && t > 0 && <p className="subtitulo">{frase[1]}</p>}
        {!suena && (
          <button className="gran-play" onClick={(e) => { e.stopPropagation(); if (terminado) ir(0); alternar(); }}>
            <svg viewBox="0 0 24 24" aria-hidden><path d="M8 5v14l11-7z" /></svg>
            {terminado ? "Ver otra vez" : t > 0 ? "Continuar" : "Reproducir"}
          </button>)}
      </div>
      <div className="mandos">
        <button onClick={alternar} aria-label={suena ? "Pausar" : "Reproducir"}>
          <svg viewBox="0 0 24 24" aria-hidden><path d={suena ? "M6 5h4v14H6zM14 5h4v14h-4z" : "M8 5v14l11-7z"} /></svg>
        </button>
        <div className="barra">
          {tiempos.pasos.filter((x) => x.p === 0 && x.t > 0).map((x) => <i key={x.t} style={{ left: `${(100 * x.t) / tiempos.total}%` }} />)}
          <input type="range" min={0} max={tiempos.total} step={0.1} value={t} onChange={(e) => ir(+e.target.value)}
            aria-label="Posición del vídeo" aria-valuetext={mm(t)} style={{ "--v": `${(100 * t) / tiempos.total}%` } as React.CSSProperties} />
        </div>
        <span className="tiempo">{mm(t)} / {mm(tiempos.total)}</span>
        <select value={vel} aria-label="Velocidad" onChange={(e) => { setVel(+e.target.value); audio.current!.playbackRate = +e.target.value; }}>
          {VELOCIDADES.map((v) => <option key={v} value={v}>{v}×</option>)}
        </select>
        <button onClick={() => setSubs(!subs)} aria-pressed={subs} className="texto">Subtítulos</button>
        <button aria-label="Pantalla completa" onClick={() => (document.fullscreenElement ? document.exitFullscreen() : marco.current?.requestFullscreen?.())}>
          <svg viewBox="0 0 24 24" aria-hidden><path d="M4 9V4h5v2H6v3zM15 4h5v5h-2V6h-3zM4 15h2v3h3v2H4zM18 15h2v5h-5v-2h3z" /></svg>
        </button>
      </div>
    </div>
  );
}
