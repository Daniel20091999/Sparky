import type { Ejercicio as Completo } from "./datos";

type Ejercicio = Omit<Completo, "pistas">;
export type Job = { id: number; accion: string; stages: number; tareas: number; /** Solo con RDD: nombre de cada etapa, sus tareas y si se ha saltado. */ detalle?: [string, number, boolean][] | null };
/** Ruta, bytes y principio del texto (nulo si está comprimido). */
export type Fichero = [string, number, string | null];
export type Resultado = { ficheros?: Fichero[]; salida: string; error: string | null; jobs: Job[]; transformaciones: number; leido?: [number, number]; ok?: boolean; mensaje?: string };
const LIMITE = 15_000;
let hilo: Worker | null = null, n = 0;
const base = new URL("./pyodide/", document.baseURI).href;

function abrir() {
  hilo ??= new Worker(new URL("./trabajador.ts", import.meta.url), { type: "module" });
  return hilo;
}
/** Descarga Python por adelantado para que la primera ejecución no haga esperar. */
export const preparar = () => abrir().postMessage({ id: 0, base });

export function ejecutar(codigo: string, ejercicio?: Ejercicio): Promise<Resultado> {
  const h = abrir(), id = ++n;
  return new Promise((si, no) => {
    let reloj = 0;
    const fin = () => { clearTimeout(reloj); h.removeEventListener("message", oir); h.removeEventListener("error", mal); };
    const mal = () => { fin(); hilo = null; no(new Error("No se ha podido arrancar Python en este navegador.")); };
    const oir = (m: MessageEvent) => {
      if (m.data.id !== id) return;
      if (m.data.listo) {
        reloj = window.setTimeout(() => {
          fin(); h.terminate(); hilo = null;
          si({ salida: "", error: "El código lleva más de 15 segundos en marcha y lo he detenido. ¿Hay un bucle que no termina?", jobs: [], transformaciones: 0 });
        }, LIMITE);
      } else if (m.data.resultado) { fin(); si(m.data.resultado); }
      else { fin(); no(new Error(m.data.cargado ? `Sparky ha fallado al ejecutar tu código. No es culpa tuya. Detalle: ${m.data.fallo}` : "No se ha podido cargar Python. Comprueba la conexión y vuelve a intentarlo.")); }
    };
    h.addEventListener("message", oir);
    h.addEventListener("error", mal);
    h.postMessage({ id, base, codigo, ejercicio });
  });
}
