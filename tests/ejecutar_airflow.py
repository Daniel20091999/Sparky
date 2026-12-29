"""Ejecuta los casos de Airflow y los ejercicios del curso que usan DAG, y guarda lo que sale.

Uso: ejecutar_airflow.py salida.json [--sim] [caso o ejercicio ...]
"""
import json, os, pathlib, re, runpy, subprocess, sys, tempfile
import yaml
RAIZ, SIM = pathlib.Path(__file__).resolve().parent.parent, "--sim" in sys.argv
sys.path.insert(0, str(RAIZ / "tests"))
from casos_airflow import BASE, CASOS
salida, quiero, sal = os.path.abspath(sys.argv[1]), [a for a in sys.argv[2:] if a[0] != "-"], {}
if SIM: sys.path.insert(0, str(RAIZ / "engine"))
else:
    C = pathlib.Path(tempfile.mkdtemp(prefix="sparky-airflow-")); (C / "dags").mkdir()
    os.environ |= {"AIRFLOW_HOME": str(C), "AIRFLOW__CORE__DAGS_FOLDER": str(C / "dags"), "AIRFLOW__CORE__LOAD_EXAMPLES": "False", "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{(C / 'a.db').as_posix()}", "AIRFLOW__LOGGING__LOGGING_LEVEL": "CRITICAL"}
    if os.name == "nt": import airflow_en_windows          # allí no funciona: se suple lo que le falta
    from airflow.utils.db import initdb
    initdb()
    # Sin clúster: el operador de Spark es el auténtico, pero la orden la ejecuta este mismo Python
    from airflow.exceptions import AirflowException
    from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook
    def lanza(self, application="", **k):
        orden = [application, *map(str, self._application_args or ())]; c = subprocess.run([sys.executable, *orden]).returncode
        if c: raise AirflowException(f"Cannot execute: spark-submit {' '.join(orden)}. Error code is: {c}.")
    SparkSubmitHook.submit = lanza


def ejercicios():
    """Los que usan Airflow, sin las esperas, y con lo que se comprueba en ellos escrito con `di`. Los que calculan con Spark van en `real`."""
    for r in sorted((RAIZ / "content").glob("b*/l*.yaml")) + sorted((RAIZ / "content/examenes").glob("*.yaml")):
        for e in yaml.safe_load(r.read_text(encoding="utf-8"))["ejercicios"]:
            cod = e["solucion"]
            if "airflow" not in cod or e.get("editor") or "pyspark" in cod + str(e.get("ficheros")): continue
            for a, b in ((r"poke_interval=[^,)]+", "poke_interval=0.01"), (r"timeout=[\d *]+", "timeout=0.05"), (r"retry_delay=timedelta\([^)]*\)", "retry_delay=timedelta(0)"), (r'"retry_delay": timedelta\([^)]*\)', '"retry_delay": timedelta(0)'),
                         (r'"retries": ', '"retry_delay": __import__("datetime").timedelta(0), "retries": ')): cod = re.sub(a, b, cod)
            prueba = "".join(f"    try: di({q!r}, {q})\n    except Exception as x: di({q!r}, type(x).__name__, x)\n" for q in [*e["comprobar"], *map(str, e.get("pruebas", []))])
            yield e["id"], cod + '\nif __name__ == "__main__":\n' + prueba, e.get("ficheros") or {}


for k, cod, ficheros in [(k, BASE + c, {}) for k, c in CASOS.items()] + list(ejercicios()):
    if quiero and k not in quiero: continue
    lineas, aqui = [], pathlib.Path(tempfile.mkdtemp(prefix="sparky-caso-")); os.chdir(aqui)
    for n, t in ficheros.items(): (aqui / n).parent.mkdir(parents=True, exist_ok=True); (aqui / n).write_text(t, encoding="utf-8")
    f = (aqui if SIM else C / "dags") / f"caso_{k.replace('-', '_')}.py"
    f.write_text(cod, encoding="utf-8")
    try: runpy.run_path(str(f), init_globals={"di": lambda *x: lineas.append(" ".join(map(str, x)))}, run_name="__main__")
    except Exception as e: lineas.append(f"{type(e).__name__}: {e}")
    if not SIM: f.unlink()
    sal[k] = "\n".join(lineas)
json.dump(sal, open(salida, "w", encoding="utf-8"), ensure_ascii=False, indent=0)
