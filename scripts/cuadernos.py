"""Ejecuta un cuaderno con Spark real, celda a celda, y compara lo que sale con lo que lleva guardado.

cuadernos.py cuadernos/b17-delta.ipynb [--escribe]     Con --escribe, guarda las salidas nuevas en el cuaderno
Los números largos, las horas y los nombres de fichero cambian en cada ejecución: no se comparan.
"""
import contextlib, io, json, os, pathlib, re, sys, tempfile

sys.stdout.reconfigure(encoding="utf-8")
VARIA = [(r"[0-9a-f]{8}-[0-9a-f-]{27,}", "U"), (r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d[.\d]*", "H"), (r"#\d+", "#"), (r"\d{10,} *", "N"), (r"\bin \d+\.\d\ds( \([\d:]+\))?", "in T"), (r" *\d+,\d\d s\b", " T"), (r" *\d+,\d MB\b", " M"), (r"Gana: (Función de Spark|pandas UDF)", "Gana: la nativa o pandas"), (r"={2,}", "=="), (r"[ -]{2,}", " ")]


def igual(t):
    for a, b in VARIA: t = re.sub(a, b, t)
    return t.strip()


def main(ruta, escribe):
    f = pathlib.Path(ruta).resolve(); c = json.loads(f.read_text(encoding="utf-8")); ns, mal = {"__name__": "__main__"}, 0
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as d:
        os.chdir(d)
        for n, x in enumerate(x for x in c["cells"] if x["cell_type"] == "code"):
            cod, b = "".join(x["source"]), io.StringIO()
            if cod.startswith("%"): continue          # la instalación
            with contextlib.redirect_stdout(b): exec(compile(cod, f"celda {n}", "exec"), ns)
            antes = "".join("".join(o.get("text", [])) for o in x["outputs"])
            if igual(b.getvalue()) != igual(antes) and not escribe: mal = 1; print(f"DISTINTO {f.name}, celda {n}:\n{cod}\n--- guardado\n{antes}\n--- ahora\n{b.getvalue()}")
            x["outputs"] = [{"output_type": "stream", "name": "stdout", "text": b.getvalue().splitlines(True)}] if b.getvalue() else []
            x["execution_count"] = n + 1
        if "spark" in ns: ns["spark"].stop()
        os.chdir(f.parent)
    if escribe: f.write_text(json.dumps(c, ensure_ascii=False, indent=1) + "\n", encoding="utf-8", newline="\n")
    print(f.name, "distinto" if mal else "correcto")
    return mal


sys.exit(main(sys.argv[1], "--escribe" in sys.argv))
