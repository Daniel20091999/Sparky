"""Compara JSON del simulador con uno o varios de Spark real."""
import json, re, sys
c = lambda f: json.load(open(f, encoding="utf-8"))
sim, real = c(sys.argv[1]), {}
for f in sys.argv[2:]: real.update(c(f))


SIN_WINDOWS = re.compile(r"HADOOP_HOME|NativeIO\$Windows")


def normal(t):
    """Diferencias aceptadas: orden de las sugerencias y adornos de algunos errores."""
    t = re.sub(r"following\? \[(.*?)\]", lambda m: "following? " + ",".join(sorted(m[1].split(", "))), t or "")
    t = re.sub(r" in operator !\w+.*", "", t)            # el plan interno, con sus números
    t = re.sub(r"\b(\w+)#\d+", r"\1", t)                 # el número interno de una columna
    return "ParseException" if t.strip().lstrip().startswith("ParseException") else t


fuera = [k for k in real if SIN_WINDOWS.search(real[k] or "")]
if fuera: print(f"OJO: {len(fuera)} sin contrastar aquí, porque Spark no escribe ni lista carpetas en Windows. Lo hace GitHub: {', '.join(fuera)}")
for k in fuera: del real[k]
mal = [k for k in real if normal(real[k]) != normal(sim.get(k))]
for k in mal: print(f"##### {k}\n--- real\n{real[k]}\n--- simulador\n{sim.get(k)}")
print(f"{len(real) - len(mal)}/{len(real)} iguales")
sys.exit(bool(mal))
