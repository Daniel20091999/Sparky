"""Cada solución debe aprobar, cada código inicial suspender, y la salida coincidir entre motores.

Uso: validar_ejercicios.py salida.json [--sim] [i/n]
"""
import json, pathlib, sys
import yaml
RAIZ = pathlib.Path(__file__).resolve().parent.parent
SIM = "--sim" in sys.argv
if SIM: sys.path.insert(0, str(RAIZ / "engine"))
else:
    import pyspark                                  # el real, antes de que engine/ entre en la ruta
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[4]").config("spark.sql.shuffle.partitions", 4).getOrCreate()
    s.sparkContext.setLogLevel("OFF")
    sys.path.append(str(RAIZ / "engine"))
from corrector import corregir, ejecutar
i, n = map(int, next((a for a in sys.argv[2:] if "/" in a), "0/1").split("/"))
ejs = [e for r in sorted((RAIZ / "content").glob("b*/l*.yaml")) for e in yaml.safe_load(r.read_text(encoding="utf-8"))["ejercicios"]]
sal, mal = {}, 0


def huecos(x, ruta):
    """Una coma sin comillas dentro de { } parte el texto y deja una clave vacía."""
    if x is None: yield ruta
    for k, v in (x.items() if isinstance(x, dict) else enumerate(x) if isinstance(x, list) else ()): 
        if not (ruta.endswith("resalta") and v is None): yield from huecos(v, f"{ruta}.{k}")


for r in sorted((RAIZ / "content").glob("b*/l*.yaml")):
    for h in huecos(yaml.safe_load(r.read_text(encoding="utf-8")), r.stem): mal += 1; print("TEXTO CORTADO", r.parent.name, h)
for e in ejs[i::n]:
    def jobs(cod):
        if not SIM: return ejecutar(cod), None
        from pyspark.sql._nucleo import Registro
        Registro.reiniciar(); r = ejecutar(cod)
        return r, len(Registro.jobs)
    (ns, txt, err), j = jobs(e["solucion"])
    ok, msg = (False, err) if err else corregir(ns, e["solucion"], e, j)
    if not ok: mal += 1; print("SOLUCIÓN FALLA", e["id"], msg)
    (ns, _, err), j = jobs(e["inicial"])
    if not err and corregir(ns, e["inicial"], e, j)[0] and ("max_jobs" not in e or SIM):
        mal += 1; print("EL INICIAL YA APRUEBA", e["id"])
    sal[e["id"]] = "\n".join(sorted(txt.splitlines()))   # el orden de filas puede variar
json.dump(sal, open(sys.argv[1], "w", encoding="utf-8"), ensure_ascii=False)
print(f"{len(sal)} ejercicios, {mal} fallos")
sys.exit(bool(mal))
