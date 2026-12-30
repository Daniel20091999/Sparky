"""Casos del bloque 31: lo que la web imita de Airflow, contra el Airflow auténtico. Los lanza `python scripts/comprobar.py airflow`.

Cada caso es un fichero de DAG completo. `di` escribe en la salida del caso: lo que imprime una tarea acaba en los registros de Airflow, que no se comparan.
"""
BASE = r'''
import datetime as dt
from datetime import datetime, timedelta
from airflow.sdk import DAG, dag, task, chain, cross_downstream, get_current_context, TaskGroup, TriggerRule, Asset, Param
from airflow.sdk import ExceptionRetryPolicy, RetryRule, RetryAction, CronDataIntervalTimetable, CronTriggerTimetable
from airflow.sdk.exceptions import AirflowException, AirflowFailException, AirflowSkipException, AirflowSensorTimeout
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator, ShortCircuitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
CERO = timedelta(0)
DIA = datetime(2026, 1, 5, 6, tzinfo=dt.timezone.utc)
def lanza(d, **k):
    k.setdefault("logical_date", DIA)
    r = d.test(**k)
    di(d.dag_id, r.state, *(f"{t.task_id}={t.state}/{t.try_number}" for t in sorted(r.get_task_instances(), key=lambda t: t.task_id)))
    return r
def falla(f):
    try: di("BIEN", f())
    except Exception as e: di(type(e).__name__, "" if "{<DAG" in str(e) else str(e).split("\n")[0])
def nada(): pass
def rompe(): raise ValueError("cae")
'''
CASOS = {}
CASOS["orden"] = r'''
V = []
def dice(ti=None): V.append(ti.task_id)
with DAG("orden", schedule=None) as d:
    a, b, c, e, f = (PythonOperator(task_id=x, python_callable=dice) for x in "abcef")
    a >> [b, c] >> e
    f << e
with DAG("orden2", schedule=None) as d2:
    a2, b2, c2, e2 = (PythonOperator(task_id=x, python_callable=dice) for x in "abce")
    chain(e2, [c2, b2], a2)
with DAG("orden3", schedule=None) as d3:
    p = [PythonOperator(task_id=x, python_callable=dice) for x in "abce"]
    cross_downstream(p[:2], p[2:])
if __name__ == "__main__":
    for x in (d, d2, d3):
        di({t.task_id: (sorted(t.upstream_task_ids), sorted(t.downstream_task_ids)) for t in x.tasks})
        di([t.task_id for t in x.topological_sort()], x.task_ids, sorted(t.task_id for t in x.roots), sorted(t.task_id for t in x.leaves))
        V.clear(); lanza(x); di([(t.task_id, u) for t in x.tasks for u in sorted(t.upstream_task_ids) if V.index(u) > V.index(t.task_id)], len(V))
    di(d, a, d.schedule, d.catchup, d.max_active_runs, a.retries, a.retry_delay, a.trigger_rule, a.owner, a.execution_timeout, a.depends_on_past)
'''
CASOS["definir"] = r'''
def ciclo():
    with DAG("ciclo", schedule=None) as d:
        a, b = EmptyOperator(task_id="a"), EmptyOperator(task_id="b"); a >> b >> a
    return d.check_cycle()
def repetida():
    with DAG("rep", schedule=None): EmptyOperator(task_id="a"); EmptyOperator(task_id="a")
def sin_dag(): return EmptyOperator(task_id="a").dag
def malo():
    with DAG("m", schedule=None): EmptyOperator(task_id="con espacio")
def raro():
    with DAG("m", schedule=None): EmptyOperator(task_id="a", reintentos=3)
def sin_id():
    with DAG("m", schedule=None): EmptyOperator()
def sin_inicio(): return DAG("m", schedule="@daily", catchup=True)
def viejo(): return DAG("m", schedule_interval="@daily")
def cron(): return DAG("m", schedule="0 25 * * *")
def cron2(): return DAG("m", schedule="a las seis")
def otro():
    with DAG("m1", schedule=None): a = EmptyOperator(task_id="a")
    with DAG("m2", schedule=None): b = EmptyOperator(task_id="b"); a >> b
def consigo():
    with DAG("m", schedule=None): a = EmptyOperator(task_id="a"); a >> a
def regla():
    with DAG("m", schedule=None): EmptyOperator(task_id="a", trigger_rule="cuando_sea")
def no_funcion():
    with DAG("m", schedule=None): PythonOperator(task_id="a", python_callable=nada())
@dag(schedule="0 6 * * 1-5", start_date=datetime(2026, 1, 1), tags=["banca"], default_args={"retries": 2, "owner": "datos"}, max_active_runs=1)
def informe():
    """Lo que hace"""
    @task
    def uno(): return 1
    @task(task_id="el_dos", retries=0)
    def dos(x): return x
    dos(uno())
d = informe()
if __name__ == "__main__":
    for f in (ciclo, repetida, sin_dag, malo, raro, sin_id, sin_inicio, viejo, cron, cron2, otro, consigo, regla, no_funcion): di(f.__name__); falla(f)
    di(d.dag_id, d.schedule, d.start_date, d.catchup, sorted(d.tags), d.max_active_runs, d.task_ids, [(t.owner, t.retries, t.task_id) for t in d.tasks], type(d.timetable).__name__)
    falla(lambda: d.get_task("no_esta")); di(d.get_task("el_dos").upstream_task_ids, d.has_task("uno"), d.has_task("tres"))
    di([type(DAG("m", schedule=s).timetable).__name__ for s in (None, "@daily", "@once", timedelta(hours=1), "0 6 * * *")])
'''
CASOS["datos"] = r'''
@dag(schedule=None)
def datos():
    @task
    def lee(): return {"filas": 5, "ruta": "x/y"}
    @task(multiple_outputs=True)
    def varios(): return {"a": 1, "b": [1, 2]}
    @task
    def usa(d, a, b, fijo="z"): di(d, a, b, fijo); return d["filas"] * a
    @task
    def a_mano(ti=None): ti.xcom_push(key="extra", value=[1, 2]); di(ti.xcom_pull(task_ids="usa"), ti.xcom_pull(task_ids="varios", key="b"), ti.xcom_pull(task_ids="lee", key="nada"), ti.xcom_pull(task_ids=["lee", "usa"]))
    @task
    def fin(**contexto): di(contexto["ti"].xcom_pull(task_ids="a_mano", key="extra"), contexto["ti"].xcom_pull(task_ids="a_mano"), contexto["ds"], get_current_context()["ti"].task_id)
    @task
    def lista(xs): di(xs)
    l, v = lee(), varios()
    u = usa(l, v["a"], b=v["b"]); m = a_mano(); u >> m >> fin(); lista([u, l["ruta"], 3])
d = datos()
with DAG("datos2", schedule=None) as d2:
    p = PythonOperator(task_id="p", python_callable=lambda a, b: a + b, op_args=[1], op_kwargs={"b": 2})
    q = PythonOperator(task_id="q", python_callable=lambda n, t: di(n, t), op_kwargs={"n": p.output, "t": "{{ ti.xcom_pull(task_ids='p') }}"})
@dag(schedule=None)
def datos3():
    @task
    def igual(x): return x
    @task
    def objeto(): return object()
    igual(1); igual(2); igual.override(task_id="tres")(3); objeto()
d3 = datos3()
if __name__ == "__main__":
    di(sorted(d.task_dict["lista"].upstream_task_ids), sorted(d.task_dict["usa"].upstream_task_ids)); lanza(d); lanza(d2); di(d3.task_ids); lanza(d3)
'''
CASOS["reintentos"] = r'''
veces = []
def cae(n):
    def f(ti=None):
        veces.append(1); di("intento", ti.try_number, ti.max_tries)
        if ti.try_number <= n: raise ConnectionError("red")
    return f
def corta(): veces.append(1); raise AirflowFailException("datos malos")
def salta(): raise AirflowSkipException("hoy no toca")
A = dict(retries=2, retry_delay=CERO)
def uno(nombre, f, **k):
    with DAG(nombre, schedule=None) as d: PythonOperator(task_id="a", python_callable=f, **{**A, **k}) >> EmptyOperator(task_id="b")
    return d
ds = [uno("r1", cae(1)), uno("r2", cae(5)), uno("r3", corta), uno("r4", salta), uno("r5", cae(1), retries=0)]
pol = ExceptionRetryPolicy(rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL, reason="datos"), RetryRule(exception=ConnectionError, action=RetryAction.RETRY, retry_delay=CERO)])
ds += [uno("r6", rompe, retry_policy=pol), uno("r7", cae(1), retry_policy=pol, retry_delay=timedelta(hours=5)), uno("r8", lambda: {}["x"], retry_policy=pol), uno("r9", cae(9), retry_policy=pol)]
if __name__ == "__main__":
    for d in ds: veces.clear(); lanza(d); di(len(veces))
'''
CASOS["avisos"] = r'''
def avisa(que): return lambda c: di(que, c["ti"].task_id, c["ti"].try_number, c["ds"], repr(c.get("exception")))
def dag_avisa(que): return lambda c: di(que, c["dag"].dag_id, c.get("reason"))
def cae(ti=None):
    if ti.try_number < 2: raise ValueError("una vez")
K = dict(retry_delay=CERO, on_failure_callback=avisa("fallo"), on_retry_callback=avisa("repite"), on_success_callback=avisa("bien"), on_skipped_callback=avisa("salta"))
def salta(): raise AirflowSkipException("no")
with DAG("avisos", schedule=None, default_args=K, on_failure_callback=dag_avisa("dag mal"), on_success_callback=dag_avisa("dag bien")) as d:
    PythonOperator(task_id="a", python_callable=cae, retries=2) >> PythonOperator(task_id="b", python_callable=rompe, retries=1) >> EmptyOperator(task_id="c")
with DAG("avisos2", schedule=None, default_args=K, on_failure_callback=dag_avisa("dag mal"), on_success_callback=dag_avisa("dag bien")) as d2:
    PythonOperator(task_id="a", python_callable=nada) >> PythonOperator(task_id="b", python_callable=salta)
if __name__ == "__main__": lanza(d); lanza(d2)
'''
CASOS["reglas"] = r'''
def salta(): raise AirflowSkipException("no")
QUE = {"bien": nada, "mal": rompe, "no": salta}
REGLAS = ["all_success", "all_failed", "all_done", "one_success", "one_failed", "one_done", "none_failed", "none_skipped", "none_failed_min_one_success", "always", "all_skipped", "all_done_min_one_success"]
ds = []
for antes in (["bien"], ["mal"], ["no"], ["bien", "mal"], ["bien", "no"], ["mal", "no"], ["bien", "mal", "no"]):
    with DAG("reglas_" + "_".join(antes), schedule=None) as d:
        ps = [PythonOperator(task_id="p_" + x, python_callable=QUE[x]) for x in antes]
        for r in REGLAS: ps >> EmptyOperator(task_id=r, trigger_rule=r) if False else [p >> t for t in [EmptyOperator(task_id=r, trigger_rule=r)] for p in ps]
        with TaskGroup("g"): pass
    ds.append(d)
with DAG("limpia", schedule=None) as l:
    a = PythonOperator(task_id="a", python_callable=rompe); b = EmptyOperator(task_id="b"); z = EmptyOperator(task_id="z", trigger_rule="all_done")
    a >> b >> z
with DAG("limpia2", schedule=None) as l2:
    a = PythonOperator(task_id="a", python_callable=rompe); z = EmptyOperator(task_id="z", trigger_rule=TriggerRule.ALL_DONE); f = EmptyOperator(task_id="f"); a >> z; a >> f
if __name__ == "__main__":
    for d in ds + [l, l2]: lanza(d)
'''
CASOS["ramas"] = r'''
def rama(que):
    @dag(dag_id="rama_" + "_".join(que) if isinstance(que, list) else "rama_" + str(que), schedule=None)
    def f():
        @task.branch
        def elige(): return que
        a, b, c = (EmptyOperator(task_id=x) for x in "abc"); j = EmptyOperator(task_id="j"); k = EmptyOperator(task_id="k", trigger_rule="none_failed_min_one_success")
        elige() >> [a, b, c]; [a, b] >> j; [a, b] >> k; b >> EmptyOperator(task_id="b2")
    return f()
ds = [rama(x) for x in ("a", ["a", "b"], None, [], "zz")]
def corto(v):
    @dag(dag_id=f"corto_{v}", schedule=None)
    def f():
        @task.short_circuit
        def sigue(): return v
        a = EmptyOperator(task_id="a"); sigue() >> a >> EmptyOperator(task_id="b", trigger_rule="all_done"); 
    return f()
ds += [corto(True), corto(False), corto(0)]
if __name__ == "__main__":
    for d in ds: lanza(d)
'''
CASOS["fechas"] = r'''
T = "{{ ds }}|{{ ds_nodash }}|{{ ts }}|{{ ts_nodash }}|{{ macros.ds_add(ds, -1) }}|{{ logical_date }}|{{ data_interval_start }}|{{ data_interval_end | ds }}|{{ data_interval_start.strftime('%d/%m/%Y') }}|{{ dag.dag_id }}|{{ task.task_id }}|{{ params.k }}|{{ ti.try_number }}|{{ dag_run.conf.get('x', 'sin') }}|{{ macros.ds_format(ds, '%Y-%m-%d', '%d-%m-%y') }}|{{ (logical_date - macros.timedelta(days=2)) | ds }}|{{ ds[:7] }}"
def ve(t, ds, ds_nodash=None, logical_date=None, data_interval_start=None, data_interval_end=None, params=None): di(t); di(ds, ds_nodash, logical_date, data_interval_start, data_interval_end, dict(params))
def hace(i, s, **k):
    with DAG(f"fechas{i}", schedule=s, start_date=datetime(2025, 1, 1), params={"k": 7}, **k) as d: PythonOperator(task_id="t", python_callable=ve, op_kwargs={"t": T})
    return d
ds = [hace(i, s) for i, s in enumerate(["0 6 * * *", None, "@daily", "@monthly", CronDataIntervalTimetable("0 6 * * *", timezone="UTC"), CronDataIntervalTimetable("@monthly", timezone="UTC"), CronDataIntervalTimetable("0 6 * * 1", timezone="UTC"), timedelta(days=1)])]
if __name__ == "__main__":
    for d in ds: lanza(d)
    lanza(ds[0], logical_date=datetime(2026, 3, 1, 9, 30, 15, tzinfo=dt.timezone.utc), run_conf={"x": 3}); lanza(ds[4], logical_date=datetime(2026, 3, 1, 5, 30, tzinfo=dt.timezone.utc)); lanza(ds[0], logical_date=datetime(2026, 1, 5, 0, 30, tzinfo=dt.timezone(timedelta(hours=1))))
'''
CASOS["plantillas"] = r'''
def ve(a): di(repr(a))
def uno(i, t):
    with DAG(f"pl{i}", schedule=None, params={"k": "v"}) as d: PythonOperator(task_id="t", python_callable=ve, op_args=[t])
    return d
ds = [uno(i, t) for i, t in enumerate(["{{ no_existe }}", "{{ ds }", "{{ params.falta }}", ["{{ ds }}", {"x": "a{{ params.k }}b"}], 5, "{{ ds | upper }}", "{{ 'a' if ds > '2025' else 'b' }}", "sin nada"])]
if __name__ == "__main__":
    for d in ds: lanza(d)
'''
CASOS["espera"] = r'''
import os, tempfile
cuenta = []
@dag(schedule=None)
def espera():
    @task.sensor(poke_interval=0.01, timeout=5)
    def listo(): cuenta.append(1); return len(cuenta) >= 3
    @task
    def sigue(): di("pokes", len(cuenta))
    listo() >> sigue()
d = espera()
def nunca(nombre, **k):
    @dag(dag_id=nombre, schedule=None)
    def f():
        @task.sensor(poke_interval=0.01, timeout=0.05, **k)
        def listo(): return False
        listo() >> EmptyOperator(task_id="b")
    return f()
ds = [d, nunca("n1"), nunca("n2", soft_fail=True), nunca("n3", retries=2, retry_delay=CERO)]
if __name__ == "__main__":
    for x in ds: lanza(x)
    s = FileSensor(task_id="x", filepath="a.csv"); di(s.poke_interval, s.timeout, s.mode, s.soft_fail)
'''
CASOS["grupos"] = r'''
with DAG("grupos", schedule=None) as d:
    a = EmptyOperator(task_id="a"); z = EmptyOperator(task_id="z")
    with TaskGroup("cargas") as g:
        x = EmptyOperator(task_id="x"); y = EmptyOperator(task_id="y"); x >> y; w = EmptyOperator(task_id="w")
    a >> g >> z
if __name__ == "__main__":
    di(d.task_ids, sorted(a.downstream_task_ids), sorted(z.upstream_task_ids), x.task_id); lanza(d)
    s = Asset("saldos"); e = EmptyOperator(task_id="q", outlets=[s]); f = DAG("f", schedule=[s]); di(s.name, s.uri, e.outlets == [s], type(f.timetable).__name__)
'''
CASOS["carpeta"] = r'''
import os, tempfile, pathlib
from airflow.dag_processing.dagbag import DagBag
D = """
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
with DAG("%s", schedule=%s, start_date=None) as d: a = EmptyOperator(task_id="a"); b = EmptyOperator(task_id="b"); a >> b%s
"""
if __name__ == "__main__":
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as c:
        p = pathlib.Path(c)
        for n, t in {"bien": D % ("bien", "'@daily'", ""), "ciclo": D % ("ciclo", None, " >> a"), "falta": "import no_existe_esto\nfrom airflow.sdk import DAG\n", "cron": D % ("cron", "'0 99 * * *'", ""), "sintaxis": "from airflow.sdk import DAG\nx = (", "suelto": "x = 1", "util": "from airflow.sdk import DAG\n", "sin_llamar": "from airflow.sdk import dag\n@dag(schedule=None)\ndef olvidado(): pass\n", "llamado": "from airflow.sdk import dag\n@dag(schedule=None)\ndef llamado(): pass\nllamado()\n", "repe": D % ("bien", None, ""), "rota": "from airflow.sdk import DAG\nx = {}['no']\n", "ciclo2": "from airflow.sdk import dag, task\n@dag(schedule=None)\ndef c2():\n    @task\n    def a(): pass\n    @task\n    def b(): pass\n    x, y = a(), b(); x >> y >> x\nc2()\n"}.items(): (p / f"{n}.py").write_text(t)
        b = DagBag(c)
        di(sorted(b.dags), type(b.dags["bien"]).__name__, sorted(b.dag_ids), b.size())
        # «bien.py» y «repe.py» tienen el mismo DAG: Airflow rechaza el que lea segundo, y en Linux ese orden lo decide el disco
        for r, e in sorted((os.path.basename(r).replace("bien.py", "repe.py"), e) for r, e in b.import_errors.items()): di(r, "|", [l for l in e.strip().splitlines() if l.strip()][-1].split(" from ")[0])
'''
CASOS["cajon"] = r'''
from decimal import Decimal
def uno(i, v):
    @dag(dag_id=f"cajon{i}", schedule=None)
    def f():
        @task
        def da(): return v
        @task
        def ve(x): di(x if isinstance(x, datetime) else repr(x))
        ve(da())
    return f()
class Mia: pass
ds = [uno(i, v) for i, v in enumerate([(1, 2), {3}, dt.date(2026, 1, 5), Decimal("1.50"), {"a": (1,)}, {1: "x"}, Mia(), None, b"ab", datetime(2026, 1, 5, tzinfo=dt.timezone.utc), "ñ", 1.5])]
@dag(schedule=None)
def tipos():
    @task
    def d() -> dict: return {"a": 1}
    @task
    def p() -> tuple: return (1, 2)
    @task(multiple_outputs=True)
    def m(): return 5
    @task
    def u(x): di(x)
    u(d()["a"]); u(p()); u(d()); m()
ds.append(tipos())
if __name__ == "__main__":
    for d in ds: lanza(d)
'''
CASOS["variables"] = r'''
import os
from airflow.sdk import Variable
os.environ["AIRFLOW_VAR_RUTA"] = "s3a://x"; os.environ["AIRFLOW_VAR_CFG"] = '{"n": 3}'
def ve(t): di(t, Variable.get("ruta"), Variable.get("no", default="sin"), Variable.get("cfg", deserialize_json=True)["n"])
def falta(): Variable.get("no_existe")
with DAG("vars", schedule=None) as d: PythonOperator(task_id="a", python_callable=ve, op_args=["{{ var.value.ruta }}/{{ ds }} {{ var.json.cfg.n }}"]); PythonOperator(task_id="b", python_callable=falta)
if __name__ == "__main__": lanza(d)
'''
CASOS["heredar"] = r'''
with DAG("heredar", schedule=None, default_args={"retries": 3, "retry_delay": timedelta(minutes=1), "no_existe": 1, "execution_timeout": timedelta(hours=2)}, dagrun_timeout=timedelta(hours=5), description="algo", doc_md="# hola") as d:
    a = EmptyOperator(task_id="a"); b = EmptyOperator(task_id="b", retries=0); c = BashOperator(task_id="c", bash_command="echo {{ ds }}"); a >> b >> c
if __name__ == "__main__":
    di([(t.task_id, t.retries, t.retry_delay, t.execution_timeout, t.task_type) for t in d.tasks], c.bash_command, d.description, d.dagrun_timeout, d.default_args["retries"], c.skip_on_exit_code)
    di([t.task_id for t in a.downstream_list], a.get_direct_relative_ids(upstream=False), sorted(a.get_flat_relative_ids(upstream=False)))
'''
