/** Firma de los resultados de examen: HMAC-SHA256 sobre el contenido, para notar si alguien lo ha cambiado a mano.
 *  LÍMITE: el código es público y la clave también, así que quien sepa programar puede firmar lo que quiera. No demuestra quién hizo el examen.
 *  Un servidor podrá comprobarla con cualquier HMAC-SHA256 y, sobre todo, volver a corregir lo entregado, que va dentro de cada resultado.
 *  La clave y el formato no se cambian nunca: dejarían de valer los resultados ya guardados. Si hiciera falta, se añade otra versión (`v`). */
const CLAVE = "sparky:resultados:1";

/** El mismo texto para el mismo contenido, aunque un programa haya cambiado el orden de las claves del fichero. */
function canonico(x: any): string {
  if (Array.isArray(x)) return `[${x.map(canonico).join(",")}]`;
  if (x && typeof x === "object") return `{${Object.keys(x).filter((k) => x[k] !== undefined).sort().map((k) => `${JSON.stringify(k)}:${canonico(x[k])}`).join(",")}}`;
  return JSON.stringify(x) ?? "null";
}

const primos: number[] = [];
for (let n = 2; primos.length < 64; n++) if (primos.every((p) => n % p)) primos.push(n);
const raiz = (n: number, e: number) => { const r = n ** (1 / e); return ((r - Math.floor(r)) * 2 ** 32) >>> 0; };
const K = primos.map((p) => raiz(p, 3)), H = primos.slice(0, 8).map((p) => raiz(p, 2));
const gira = (x: number, n: number) => (x >>> n) | (x << (32 - n));

/** SHA-256. El navegador trae uno, pero solo asíncrono, y el progreso se lee antes de dibujar nada. */
function sha256(m: Uint8Array): Uint8Array {
  const b = new Uint8Array(((m.length + 8) >> 6 << 6) + 64), v = new DataView(b.buffer), h = [...H], w = new Int32Array(64);
  b.set(m); b[m.length] = 0x80; v.setUint32(b.length - 8, Math.floor(m.length / 2 ** 29)); v.setUint32(b.length - 4, (m.length << 3) >>> 0);
  for (let i = 0; i < b.length; i += 64) {
    for (let j = 0; j < 64; j++) {
      if (j < 16) { w[j] = v.getInt32(i + j * 4); continue; }
      const a = w[j - 15], z = w[j - 2];
      w[j] = w[j - 16] + (gira(a, 7) ^ gira(a, 18) ^ (a >>> 3)) + w[j - 7] + (gira(z, 17) ^ gira(z, 19) ^ (z >>> 10));
    }
    let [a, c, d, e, f, g, y, x] = h;
    for (let j = 0; j < 64; j++) {
      const s = (x + (gira(f, 6) ^ gira(f, 11) ^ gira(f, 25)) + ((f & g) ^ (~f & y)) + K[j] + w[j]) | 0;
      const t = (s + (gira(a, 2) ^ gira(a, 13) ^ gira(a, 22)) + ((a & c) ^ (a & d) ^ (c & d))) | 0;
      x = y; y = g; g = f; f = (e + s) | 0; e = d; d = c; c = a; a = t;
    }
    [a, c, d, e, f, g, y, x].forEach((n, j) => { h[j] = (h[j] + n) | 0; });
  }
  const r = new DataView(new ArrayBuffer(32)); h.forEach((n, i) => r.setInt32(i * 4, n));
  return new Uint8Array(r.buffer);
}
const junta = (a: Uint8Array, b: Uint8Array) => { const r = new Uint8Array(a.length + b.length); r.set(a); r.set(b, a.length); return r; };

export function firmar(x: unknown): string {
  const t = new TextEncoder(), k = new Uint8Array(64); k.set(t.encode(CLAVE));
  const dentro = sha256(junta(k.map((n) => n ^ 0x36), t.encode(canonico(x))));
  return [...sha256(junta(k.map((n) => n ^ 0x5c), dentro))].map((n) => n.toString(16).padStart(2, "0")).join("");
}
