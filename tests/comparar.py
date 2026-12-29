"""Compara JSON del simulador con uno o varios de Spark real."""
import json, os, re, sys
c = lambda f: json.load(open(f, encoding="utf-8"))
sim, real = c(sys.argv[1]), {}
faltan = [f for f in sys.argv[2:] if not os.path.exists(f)]          # un proceso que se cayó: el resto se compara igual
for f in sys.argv[2:]:
    if f not in faltan: real.update(c(f))


SIN_WINDOWS = re.compile(r"HADOOP_HOME|NativeIO\$Windows|mktime argument out of range")


def normal(t):
    """Diferencias aceptadas: orden de las sugerencias y adornos de algunos errores."""
    t = re.sub(r"following\? \[(.*?)\]", lambda m: "following? " + ",".join(sorted(m[1].split(", "))), t or "")
    t = re.sub(r" in operator !\w+.*", "", t)            # el plan interno, con sus números
    t = re.sub(r"\b(\w+)#\d+", r"\1", t)                 # el número interno de una columna
    t = re.sub(r"\bcalling o\d+\.\w+", "calling o", t)      # el objeto de Java que falla
    t = re.sub(r"SPARK_GEN_SUBQ_\d+", "SPARK_GEN_SUBQ", t)
    t = re.sub(r"('Owner', )'\w+'", r"\1YO", t)          # el usuario del ordenador
    t = re.sub(r"\b[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\b", "UUID", t)          # uuid() y lo cifrado salen distintos cada vez
    t = re.sub(r"\[[0-9A-F]{2}( [0-9A-F]{1,2}){3,}\.\.\.(?=\|)", "[CIFRADO", t)
    t = re.sub(r"(?<=\|)[A-Za-z0-9+/]{43}=(?=\|)", "CIFRADO", t)
    if sys.platform == "win32": t = t.replace("\\r\\n", "\\n").replace("\\r'", "'").replace("%20", " ")          # allí, Spark acaba así las líneas y no deja espacios en las carpetas
    return "ParseException" if t.strip().lstrip().startswith("ParseException") else t


CORTADO = "DataFilters: ..., Format"


def iguales(a, b):
    """Spark corta esa lista a los 100 caracteres, contando los números internos, que crecen con cada consulta: puede salir cortada en un solo lado."""
    a, b = normal(a), normal(b)
    if a == b or (CORTADO in a) == (CORTADO in b): return a == b
    pudo = lambda m: CORTADO if len(m[1]) + 7 * m[1].count("#") > 100 else m[0]          # cada número, de 7 cifras como mucho
    a, b = (sorted(re.sub(r"DataFilters: (\[(?:(?!, Format:).)*\]), Format", pudo, x).splitlines()) for x in (a, b))
    return a == b


fuera = [k for k in real if SIN_WINDOWS.search(real[k] or "")]
if fuera: print(f"OJO: {len(fuera)} sin contrastar aquí, porque en Windows no se puede. Lo hace GitHub: {', '.join(fuera)}")
for k in fuera: del real[k]
mal = [k for k in real if not iguales(real[k], sim.get(k))]
for k in mal: print(f"##### {k}\n--- real\n{real[k]}\n--- simulador\n{sim.get(k)}")
print(f"{len(real) - len(mal)}/{len(real)} iguales")
if faltan: print("SIN COMPARAR, porque su proceso se cayó:", *(os.path.basename(f) for f in faltan))
sys.exit(bool(mal or faltan))
