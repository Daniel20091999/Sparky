"""Airflow, imitado para la web: definir un DAG y ejecutarlo una vez con `dag.test()`.

No hay planificador, ni web, ni base de datos. El tiempo es de mentira: las esperas entre reintentos y las de los sensores pasan en el acto.
Lo que se imita está contrastado con Airflow 3.4.1 (tests/casos_airflow.py). Lo demás lanza `NoSimulado`.
"""
import copy, datetime as _dt, enum, functools, glob as _glob, inspect, json, os, re, runpy, shlex, sys, traceback
try: from pyspark.errors import NoSimulado
except ImportError:          # al comprobar los ejercicios con Spark real, que no la tiene
    class NoSimulado(NotImplementedError): pass

UTC, CERO = _dt.timezone.utc, _dt.timedelta(0)


class AirflowException(Exception): pass
class AirflowFailException(AirflowException): pass
class AirflowSkipException(AirflowException): pass
class AirflowSensorTimeout(AirflowException): pass
class AirflowDagCycleException(AirflowException): pass
class AirflowTimetableInvalid(AirflowException): pass
class AirflowDagDuplicatedIdException(AirflowException): pass
class DuplicateTaskIdFound(AirflowException): pass
class TaskNotFound(AirflowException): pass
class XComNotFound(AirflowException): pass
class AirflowRuntimeError(Exception): pass


class Texto(str, enum.Enum):
    def __str__(self): return self.value


TaskInstanceState = Texto("TaskInstanceState", {x.upper(): x for x in "removed scheduled queued running success restarting failed up_for_retry up_for_reschedule upstream_failed skipped deferred".split()})
DagRunState = Texto("DagRunState", {x.upper(): x for x in "queued running success failed".split()})
REGLAS = "all_success all_failed all_done all_done_min_one_success all_done_setup_success one_success one_failed one_done none_failed none_skipped always none_failed_min_one_success all_skipped".split()
TriggerRule = enum.Enum("TriggerRule", {x.upper(): x for x in REGLAS}, type=str)
TriggerRule.__str__ = lambda s: f"TriggerRule.{s.name}"


# ---------- Fechas y horarios

class Fecha(_dt.datetime):
    """Una fecha con lo que más se usa de las de Airflow, que son de la librería pendulum."""
    @classmethod
    def de(cls, d): return cls(d.year, d.month, d.day, d.hour, d.minute, d.second, d.microsecond, d.tzinfo)
    def add(self, **k): return Fecha.de(self + _dt.timedelta(**k))
    def subtract(self, **k): return Fecha.de(self - _dt.timedelta(**k))
    def to_date_string(self): return self.strftime("%Y-%m-%d")
    def __repr__(self): return f"DateTime({self.year}, {self.month}, {self.day}, {self.hour}, {self.minute}, {self.second}, tzinfo=Timezone('UTC'))"


def a_utc(d):
    if d is None: return None
    if isinstance(d, str): d = _dt.datetime.fromisoformat(d)
    if not isinstance(d, _dt.datetime): d = _dt.datetime(d.year, d.month, d.day)
    return Fecha.de(d.replace(tzinfo=UTC) if d.tzinfo is None else d.astimezone(UTC))


ATAJOS = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@weekly": "0 0 * * 0", "@monthly": "0 0 1 * *", "@quarterly": "0 0 1 */3 *", "@yearly": "0 0 1 1 *"}
DIAS, MESES = "sun mon tue wed thu fri sat".split(), "jan feb mar apr may jun jul aug sep oct nov dec".split()


class Cron:
    """Una expresión de cron de cinco partes."""
    def __init__(self, texto):
        self.texto = ATAJOS.get(texto, texto); partes = self.texto.lower().split()
        if len(partes) != 5: raise AirflowTimetableInvalid("Exactly 5, 6 or 7 columns has to be specified for iterator expression.")
        self.campos = [self.lee(p, a, b, n) for p, a, b, n in zip(partes, (0, 0, 1, 1, 0), (59, 23, 31, 12, 7), (None, None, None, MESES, DIAS))]
        self.libres = partes[2] == "*", partes[4] == "*"
        self.campos[4] = {d % 7 for d in self.campos[4]}

    def lee(self, p, a, b, nombres):
        sal, num = set(), lambda x: nombres.index(x) + (nombres is MESES) if nombres and x in nombres else int(x)
        for t in p.split(","):
            t, _, paso = t.partition("/")
            try:
                if t == "*": x, y = a, b
                elif "-" in t: x, y = map(num, t.split("-"))
                else: x = num(t); y = b if paso else x
                paso = int(paso or 1)
            except ValueError: raise AirflowTimetableInvalid(f"[{self.texto}] is not acceptable") from None
            if not (a <= x <= b and a <= y <= b): raise AirflowTimetableInvalid(f"[{self.texto}] is not acceptable, out of range")
            sal |= set(range(x, y + 1, paso))
        return sal

    def dia(self, d):
        _, _, dm, mes, ds = self.campos; en_mes, en_semana = d.day in dm, (d.weekday() + 1) % 7 in ds
        return d.month in mes and (en_mes and en_semana if any(self.libres) else en_mes or en_semana)

    def busca(self, d, hacia, vale_este=False):
        """La vez más cercana a d, hacia atrás (-1) o hacia delante (1)."""
        x = d.replace(second=0, microsecond=0)
        if not (vale_este and x <= d if hacia < 0 else vale_este and x == d): x += _dt.timedelta(minutes=hacia) if hacia > 0 or x == d else CERO
        for _ in range(366 * 9):
            if self.dia(x):
                horas = [(h, m) for h in sorted(self.campos[1]) for m in sorted(self.campos[0])]
                buenas = [t for t in horas if (t <= (x.hour, x.minute) if hacia < 0 else t >= (x.hour, x.minute))]
                if buenas: h, m = buenas[-1 if hacia < 0 else 0]; return Fecha.de(x.replace(hour=h, minute=m))
            x = (x + _dt.timedelta(days=hacia)).replace(hour=23 if hacia < 0 else 0, minute=59 if hacia < 0 else 0)
        raise AirflowTimetableInvalid(f"[{self.texto}] never happens")


class Horario:
    def validate(self): pass
    def intervalo(self, d): return d, d
class NullTimetable(Horario): pass
class OnceTimetable(Horario): pass
class AssetTriggeredTimetable(Horario):
    def __init__(self, assets): self.assets = assets
class DeltaTriggerTimetable(Horario):
    def __init__(self, delta, **k): self.delta = delta
class CronTriggerTimetable(Horario):
    def __init__(self, cron, *, timezone="UTC", interval=CERO, **k): self.expression, self.timezone = ATAJOS.get(cron, cron), timezone
    def validate(self): Cron(self.expression)
class CronDataIntervalTimetable(CronTriggerTimetable):
    def __init__(self, cron, timezone): super().__init__(cron, timezone=timezone)
    def intervalo(self, d):
        if str(self.timezone) != "UTC": raise NoSimulado("La web solo calcula los intervalos de CronDataIntervalTimetable en UTC.")
        c = Cron(self.expression); fin = c.busca(d, -1, True)
        return c.busca(fin, -1), fin


def horario(s):
    if s is None: return NullTimetable()
    if isinstance(s, Horario): return s
    if isinstance(s, _dt.timedelta): return DeltaTriggerTimetable(s)
    if isinstance(s, Asset): return AssetTriggeredTimetable([s])
    if isinstance(s, (list, tuple, set)):
        if not all(isinstance(x, Asset) for x in s): raise ValueError("All elements in 'schedule' should be either assets, asset references, or asset aliases")
        return AssetTriggeredTimetable(list(s))
    if s == "@once": return OnceTimetable()
    if isinstance(s, str): return CronTriggerTimetable(s)
    raise ValueError(f"{s!r} is not a valid schedule.")


class Asset:
    """Un conjunto de datos: una tarea dice que lo produce y otro DAG arranca cuando cambia."""
    def __init__(self, name=None, uri=None, **k): self.name, self.uri = name or uri, uri or name
    def __eq__(self, o): return isinstance(o, Asset) and (self.name, self.uri) == (o.name, o.uri)
    def __hash__(self): return hash((self.name, self.uri))
    def __repr__(self): return f"Asset(name={self.name!r}, uri={self.uri!r})"


class Param:
    def __init__(self, default=None, description=None, **k): self.value, self.description, self.schema = default, description, k


# ---------- Plantillas

class macros:
    datetime, timedelta, time, json = _dt.datetime, _dt.timedelta, _dt, json
    @staticmethod
    def ds_add(ds, days): return (_dt.datetime.strptime(str(ds), "%Y-%m-%d") + _dt.timedelta(days)).strftime("%Y-%m-%d")
    @staticmethod
    def ds_format(ds, input_format, output_format): return _dt.datetime.strptime(str(ds), input_format).strftime(output_format)


FILTROS = {"ds": lambda d: d.strftime("%Y-%m-%d"), "ds_nodash": lambda d: d.strftime("%Y%m%d"), "ts": lambda d: d.isoformat(), "ts_nodash": lambda d: d.strftime("%Y%m%dT%H%M%S"),
           "upper": lambda t: str(t).upper(), "lower": lambda t: str(t).lower(), "int": int, "string": str, "length": len}


class TemplateError(Exception): pass


class Puntos(dict):
    """Un diccionario que también se lee con puntos, como en una plantilla."""
    def __getattr__(self, k):
        try: v = self[k]
        except KeyError: raise TemplateError(f"no existe '{k}'") from None
        return Puntos(v) if type(v) is dict else v


def rellena(v, ctx):
    """Sustituye lo que va entre {{ }} dentro de un texto, una lista o un diccionario."""
    if isinstance(v, XComArg): return v.valor(ctx)
    if isinstance(v, (list, tuple)): return type(v)(rellena(x, ctx) for x in v)
    if isinstance(v, dict): return {k: rellena(x, ctx) for k, x in v.items()}
    if not isinstance(v, str): return v
    if "{%" in v: raise NoSimulado("En la web, las plantillas solo admiten {{ }}: sin bucles ni condiciones con {% %}.")
    def una(m):
        partes = [p.strip() for p in re.split(r"(?<!\|)\|(?!\|)", m[1])]
        nombres = {**{k: Puntos(x) if type(x) is dict else x for k, x in ctx.items()}, "var": Puntos(value=Lee(False), json=Lee(True))}
        try: r = eval(partes[0], {"__builtins__": {"__import__": __import__}}, nombres)          # strftime lo necesita
        except NameError as e: raise TemplateError(f"'{e.name}' is undefined") from None
        for f in partes[1:]:
            if f not in FILTROS: raise NoSimulado(f"La web no imita el filtro de plantilla `{f}`.")
            r = FILTROS[f](r)
        return str(r)
    sal = re.sub(r"\{\{(.*?)\}\}", una, v, flags=re.S)
    if "{{" in sal: raise TemplateError("unexpected '}'")
    return sal


class Lee:
    def __init__(self, en_json): self._j = en_json
    def __getattr__(self, k):
        v = Variable.get(k, deserialize_json=self._j)
        return Puntos(v) if type(v) is dict else v


class Variable:
    """Las variables de Airflow, leídas del entorno: AIRFLOW_VAR_RUTA es la variable «ruta»."""
    @staticmethod
    def get(key, default=..., deserialize_json=False):
        v = os.environ.get("AIRFLOW_VAR_" + key.upper())
        if v is None:
            if default is ...: raise AirflowRuntimeError(f"VARIABLE_NOT_FOUND: {{'key': '{key}'}}")
            return default
        return json.loads(v) if deserialize_json else v
    @staticmethod
    def set(*a, **k): raise NoSimulado("En la web, las variables se leen del entorno: os.environ['AIRFLOW_VAR_NOMBRE'].")


# ---------- El DAG y sus tareas

ACTUAL, GRUPO, VISTOS = [], [], []          # el DAG y el grupo del `with` abierto, y los DAG que se han creado así


def nombre_valido(k):
    if not isinstance(k, str): raise TypeError(f"The key has to be a string and is {type(k)}:{k}")
    if not re.fullmatch(r"[\w.\-]+", k, re.A) and not re.fullmatch(r"[\w.\-]+", k): raise ValueError(f"The key {k!r} has to be made of alphanumeric characters, dashes, dots, and underscores exclusively")
    return k


class DAG:
    def __init__(self, dag_id, *, description=None, default_args=None, start_date=None, end_date=None, schedule=None, catchup=False, max_active_tasks=16, max_active_runs=16, max_consecutive_failed_dag_runs=0, dagrun_timeout=None,
                 on_success_callback=None, on_failure_callback=None, doc_md=None, params=None, is_paused_upon_creation=None, tags=None, owner_links=None, auto_register=True, fail_fast=False, dag_display_name=None,
                 template_searchpath=None, render_template_as_native_obj=False, user_defined_macros=None, user_defined_filters=None, deadline=None, access_control=None):
        self.dag_id, self.description, self.default_args, self.schedule = nombre_valido(dag_id), description, dict(default_args or {}), schedule
        self.start_date, self.end_date, self.catchup, self.max_active_tasks, self.max_active_runs = a_utc(start_date), a_utc(end_date), catchup, max_active_tasks, max_active_runs
        self.max_consecutive_failed_dag_runs, self.dagrun_timeout, self.doc_md, self.tags, self.fail_fast, self.auto_register = max_consecutive_failed_dag_runs, dagrun_timeout, doc_md, set([tags] if isinstance(tags, str) else tags or ()), fail_fast, auto_register
        self.on_success_callback, self.on_failure_callback, self.is_paused_upon_creation, self.dag_display_name = on_success_callback, on_failure_callback, is_paused_upon_creation, dag_display_name or dag_id
        if user_defined_macros or user_defined_filters or render_template_as_native_obj: raise NoSimulado("La web no imita las plantillas propias de un DAG.")
        self.params = {k: v.value if isinstance(v, Param) else v for k, v in (params or {}).items()}
        self.timetable, self.task_dict = horario(schedule), {}
        if catchup and not isinstance(self.timetable, NullTimetable) and not (self.start_date or self.default_args.get("start_date")): raise ValueError("start_date is required when catchup=True")

    def __repr__(self): return f"<DAG: {self.dag_id}>"
    def __enter__(self):
        ACTUAL.append(self); GRUPO.append(None)
        if self.auto_register: VISTOS.append(self)
        return self
    def __exit__(self, *a): ACTUAL.pop(); GRUPO.pop()
    @property
    def tasks(self): return list(self.task_dict.values())
    @property
    def task_ids(self): return list(self.task_dict)
    @property
    def roots(self): return [t for t in self.tasks if not t.upstream_task_ids]
    @property
    def leaves(self): return [t for t in self.tasks if not t.downstream_task_ids]
    def has_task(self, k): return k in self.task_dict
    def get_task(self, k):
        if k not in self.task_dict: raise TaskNotFound(f"Task {k} not found")
        return self.task_dict[k]

    def check_cycle(self):
        falta = {k: len(t.upstream_task_ids) for k, t in self.task_dict.items()}; listas = [k for k, n in falta.items() if not n]
        for k in listas:
            for h in self.task_dict[k].downstream_task_ids:
                falta[h] -= 1
                if not falta[h]: listas.append(h)
        dentro = [k for k in self.task_dict if k not in listas]
        if dentro:          # Airflow nombra la tarea que cierra la vuelta, recorriendo desde la primera
            hecho, camino = set(), []
            def baja(k):
                camino.append(k)
                for h in sorted(self.task_dict[k].downstream_task_ids):
                    if h in camino: return k
                    if h not in hecho and (r := baja(h)): return r
                hecho.add(camino.pop())
            raise AirflowDagCycleException(f"Cycle detected in Dag: {self.dag_id}. Faulty task: {next(r for k in self.task_dict if k not in hecho and (r := baja(k)))}")

    def topological_sort(self):
        self.check_cycle(); quedan, sal = list(self.task_dict), []
        while quedan:
            for k in list(quedan):
                if not any(a in quedan for a in self.task_dict[k].upstream_task_ids): sal.append(self.task_dict[k]); quedan.remove(k)
        return sal

    def validate(self): self.timetable.validate(); self.check_cycle()

    def test(self, run_after=None, logical_date=..., run_conf=None, conn_file_path=None, variable_file_path=None, use_executor=False, mark_success_pattern=None):
        """Ejecuta el DAG una vez, entero, aquí mismo."""
        self.validate()
        if conn_file_path or variable_file_path or use_executor: raise NoSimulado("En la web, `test` solo admite logical_date, run_conf y mark_success_pattern.")
        d = _dt.datetime.now(UTC) if logical_date is ... else logical_date
        if d is None: raise NoSimulado("En la web, `test` necesita una logical_date.")
        if d.tzinfo is None: raise ValueError("naive datetime is disallowed")
        return Ejecucion(self, a_utc(d), run_conf, mark_success_pattern).corre()


def dag(dag_id="", **k):
    if callable(dag_id): return dag()(dag_id)
    def deco(f):
        @functools.wraps(f)
        def crea(*a, **kk):
            firma = inspect.signature(f).bind(*a, **kk); firma.apply_defaults()
            with DAG(dag_id or f.__name__, **{"doc_md": inspect.getdoc(f), **k, "params": {**(k.get("params") or {}), **firma.arguments}}) as d: f(**{n: XParam(n) for n in firma.arguments})
            return d
        return crea
    return deco


class Relacion:
    """Lo que se puede encadenar con >> y <<."""
    def _entran(self): return [self]
    def _salen(self): return [self]
    def set_downstream(self, otras): une(self, otras)
    def set_upstream(self, otras): une(otras, self)
    def __rshift__(self, o): une(self, o); return o
    def __lshift__(self, o): une(o, self); return o
    def __rrshift__(self, o): une(o, self); return self
    def __rlshift__(self, o): une(self, o); return self


def _lista(x): return [y for z in x for y in _lista(z)] if isinstance(x, (list, tuple, set)) else [x]


def une(a, b):
    for x in _lista(a) + _lista(b):
        if not isinstance(x, Relacion): raise TypeError(f"Relationships can only be set between Operators; received {type(x).__name__}")
    for x in [t for y in _lista(a) for t in y._salen()]:
        for y in [t for z in _lista(b) for t in z._entran()]:
            if not x.dag and not y.dag: raise AirflowException(f"Tried to create relationships between tasks that don't have DAGs yet. Set the DAG for at least one task and try again: {[x, y]}")
            if x.dag is not y.dag: raise RuntimeError(f"Tried to set relationships between tasks in more than one Dag: {{{x.dag}, {y.dag}}}")
            x.downstream_task_ids.add(y.task_id); y.upstream_task_ids.add(x.task_id)


def chain(*pasos):
    for a, b in zip(pasos, pasos[1:]):
        if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
            if len(a) != len(b): raise AirflowException(f"Chain not supported for different length Iterable. Got {len(a)} and {len(b)}.")
            for x, y in zip(a, b): une(x, y)
        else: une(a, b)


def cross_downstream(a, b): une(a, b)


class TaskGroup(Relacion):
    def __init__(self, group_id, prefix_group_id=True, tooltip="", **k):
        if [x for x in k if x not in ("dag", "ui_color", "ui_fgcolor", "add_suffix_on_collision", "group_display_name")]: raise NoSimulado("La web solo imita el nombre de un TaskGroup.")
        padre = GRUPO[-1] if GRUPO else None
        self.group_id, self.prefijo, self.hijos, self.padre = f"{padre.group_id}.{group_id}" if padre else group_id, prefix_group_id, [], padre
    def __enter__(self): GRUPO.append(self); return self
    def __exit__(self, *a): GRUPO.pop()
    def _mete(self, t):
        self.hijos.append(t)
        if self.padre: self.padre._mete(t)
    @property
    def dag(self): return self.hijos[0].dag if self.hijos else None
    def _entran(self): d = {t.task_id for t in self.hijos}; return [t for t in self.hijos if not t.upstream_task_ids & d]
    def _salen(self): d = {t.task_id for t in self.hijos}; return [t for t in self.hijos if not t.downstream_task_ids & d]


BASE = dict(owner="airflow", retries=0, retry_delay=_dt.timedelta(minutes=5), retry_exponential_backoff=0, max_retry_delay=None, retry_policy=None, start_date=None, end_date=None, depends_on_past=False, wait_for_downstream=False,
            params=None, priority_weight=1, weight_rule="downstream", queue="default", pool="default_pool", pool_slots=1, execution_timeout=None, on_execute_callback=None, on_failure_callback=None, on_success_callback=None, on_retry_callback=None,
            on_skipped_callback=None, trigger_rule="all_success", do_xcom_push=True, multiple_outputs=False, inlets=None, outlets=None, doc=None, doc_md=None, task_display_name=None, email=None, email_on_retry=True, email_on_failure=True,
            max_active_tis_per_dag=None, max_active_tis_per_dagrun=None, resources=None, run_as_user=None, executor=None, executor_config=None)


class BaseOperator(Relacion):
    template_fields = ()
    SUYOS = {}          # sus argumentos propios y su valor de fábrica; ... si es obligatorio
    ACEPTA = ()          # argumentos que existen y la web no usa

    def __init__(self, *, dag=None, **k):
        if "task_id" not in k: raise TypeError("BaseOperator.__init__() missing 1 required keyword-only argument: 'task_id'")
        dag = dag or (ACTUAL[-1] if ACTUAL else None); grupo = GRUPO[-1] if GRUPO and ACTUAL else None
        nombre = nombre_valido(k.pop("task_id")); todos = {**BASE, **self.SUYOS}
        de_dag = {a: b for a, b in (dag.default_args if dag else {}).items() if a in todos}
        sobran = [a for a in k if a not in todos and a not in self.ACEPTA]
        if sobran: raise TypeError(f"Invalid arguments were passed to {type(self).__name__} (task_id: {nombre}). Invalid arguments were:\n**kwargs: { {a: k[a] for a in sobran} }")
        for a, b in {**todos, **de_dag, **k}.items():
            if b is ...: raise TypeError(f"missing keyword argument '{a}'")
            setattr(self, a, b)
        self.task_id, self._dag = f"{grupo.group_id}.{nombre}" if grupo and grupo.prefijo else nombre, dag
        self.upstream_task_ids, self.downstream_task_ids = set(), set()
        for a in ("retry_delay", "max_retry_delay"):
            if isinstance(getattr(self, a), (int, float)): setattr(self, a, _dt.timedelta(seconds=getattr(self, a)))
        if self.retries is None: self.retries = 0
        if not isinstance(self.retries, int): raise TypeError(f"'retries' has an invalid type {type(self.retries)} with value {self.retries}, expected type is <class 'int'>")
        if self.execution_timeout is not None and not isinstance(self.execution_timeout, _dt.timedelta): raise ValueError(f"execution_timeout must be timedelta object but passed as type: {type(self.execution_timeout)}")
        regla = self.trigger_rule.value if isinstance(self.trigger_rule, enum.Enum) else self.trigger_rule
        if regla not in REGLAS: raise ValueError(f"The trigger_rule must be one of {REGLAS},'{f'{dag.dag_id}.' if dag else ''}{self.task_id}'; received '{regla}'.")
        self.trigger_rule = TriggerRule(regla)
        if dag:
            if self.task_id in dag.task_dict: raise DuplicateTaskIdFound(f"Task id '{self.task_id}' has already been added to the Dag")
            dag.task_dict[self.task_id] = self
        if grupo: grupo._mete(self)
        for c in self.template_fields:
            for x in _xcoms(getattr(self, c, None)): une(x.operator, self)

    def __repr__(self): return f"<Task({self.task_type}): {self.task_id}>"
    @property
    def task_type(self): return type(self).__name__
    @property
    def dag(self):
        if not self._dag and sys._getframe(1).f_globals.get("__name__") != __name__: raise RuntimeError(f"Operator {self} has not been assigned to a Dag yet")
        return self._dag
    @property
    def output(self): return XComArg(self)
    @property
    def downstream_list(self): return [self._dag.task_dict[k] for k in sorted(self.downstream_task_ids)]
    @property
    def upstream_list(self): return [self._dag.task_dict[k] for k in sorted(self.upstream_task_ids)]
    def get_direct_relative_ids(self, upstream=False): return self.upstream_task_ids if upstream else self.downstream_task_ids
    def get_flat_relative_ids(self, *, upstream=False):
        sal, mira = set(), list(self.get_direct_relative_ids(upstream))
        while mira:
            k = mira.pop()
            if k not in sal: sal.add(k); mira += self._dag.task_dict[k].get_direct_relative_ids(upstream)
        return sal
    def execute(self, context): raise NotImplementedError()


def _xcoms(v):
    if isinstance(v, XComArg): yield v
    elif isinstance(v, (list, tuple, set)): yield from (y for x in v for y in _xcoms(x))
    elif isinstance(v, dict): yield from (y for x in v.values() for y in _xcoms(x))


class XComArg(Relacion):
    """Lo que devolverá una tarea. Todavía no existe: se rellena cuando le toca a quien lo usa."""
    def __init__(self, operator, key="return_value"): self.operator, self.key = operator, key
    def __getitem__(self, k):
        if not isinstance(k, str): raise ValueError(f"XComArg only supports str lookup, received {type(k).__name__}")
        return XComArg(self.operator, k)
    def __iter__(self): raise TypeError("'XComArg' object is not iterable")
    def __bool__(self): return True
    def __str__(self): return "{{ task_instance.xcom_pull(task_ids='" + self.operator.task_id + "'" + ("" if self.key == "return_value" else f", key='{self.key}'") + ") }}"
    def __repr__(self): return f"XComArg({self.operator})"
    @property
    def dag(self): return self.operator._dag
    def _entran(self): return [self.operator]
    def _salen(self): return [self.operator]
    def valor(self, ctx):
        c = ctx["ti"]._run.cajon.get(self.operator.task_id, {})
        if self.key not in c:
            if self.key == "return_value": return None
            raise XComNotFound(f"XComArg result from {self.operator.task_id} at {self.operator._dag.dag_id} with key=\"{self.key}\" is not found!")
        return copy.deepcopy(c[self.key])
    def __getattr__(self, k):
        if k in ("map", "zip", "concat"): raise NoSimulado("La web no imita las tareas que se multiplican solas (`expand`, `map`).")
        raise AttributeError(k)


class XParam:
    def __init__(self, n): self.n = n
    def __str__(self): return "{{ params." + self.n + " }}"


def guardable(v, donde="value"):
    """Un XCom se guarda en la base de datos de Airflow: solo textos, números, fechas y listas de eso."""
    import decimal
    if v is None or isinstance(v, (bool, int, float, str, _dt.date, _dt.timedelta, decimal.Decimal)): return v
    if isinstance(v, (list, tuple, set, frozenset)): return type(v)(guardable(x) for x in v) if type(v) in (list, tuple, set, frozenset) else [guardable(x) for x in v]
    if isinstance(v, dict): return {str(k): guardable(x) for k, x in v.items()}
    raise TypeError(f"cannot serialize object of type {type(v)}")


# ---------- Las clases de tarea

class EmptyOperator(BaseOperator):
    def execute(self, context): pass


class PythonOperator(BaseOperator):
    template_fields = ("templates_dict", "op_args", "op_kwargs")
    SUYOS = {"python_callable": ..., "op_args": None, "op_kwargs": None, "templates_dict": None, "show_return_value_in_logs": True}
    def __init__(self, **k):
        if "python_callable" in k and not callable(k["python_callable"]): raise AirflowException("`python_callable` param must be callable")
        super().__init__(**k)
    def execute(self, context):
        args, propios = list(self.op_args or ()), dict(self.op_kwargs or {})
        ps = inspect.signature(self.python_callable).parameters
        todos = any(p.kind is p.VAR_KEYWORD for p in ps.values()); puestos = list(ps)[:len(args)]
        extra = {k: v for k, v in context.items() if (todos or k in ps) and k not in puestos}
        return self.python_callable(*args, **{**extra, **propios})


class _Decorado(PythonOperator):
    @property
    def task_type(self): return "_PythonDecoratedOperator"


class BranchPythonOperator(PythonOperator):
    def execute(self, context):
        r = super().execute(context); ids = {r} if isinstance(r, str) else set(r or ()); d = self._dag
        if r is not None and not isinstance(r, (str, list, tuple, set)): raise AirflowException(f"'branch_task_ids' must be either None, a task ID, or an Iterable of IDs, but got {type(r).__name__!r}.")
        if mal := ids - set(d.task_ids): raise AirflowException(f"'branch_task_ids' must contain only valid task_ids. Invalid tasks found: {mal}.")
        siguen = ids.union(*(d.task_dict[k].get_flat_relative_ids() for k in ids))
        context["ti"]._run.salta(self.downstream_task_ids - siguen); return r


class ShortCircuitOperator(PythonOperator):
    SUYOS = {**PythonOperator.SUYOS, "ignore_downstream_trigger_rules": True}
    def execute(self, context):
        r = super().execute(context)
        if not r: context["ti"]._run.salta(self.get_flat_relative_ids() if self.ignore_downstream_trigger_rules else self.downstream_task_ids)
        return r


class BaseSensorOperator(BaseOperator):
    SUYOS = {"poke_interval": 60, "timeout": 604800, "soft_fail": False, "mode": "poke", "exponential_backoff": False, "max_wait": None, "silent_fail": False}
    def __init__(self, **k):
        super().__init__(**k)
        for a in ("poke_interval", "timeout"): v = getattr(self, a); setattr(self, a, float(v.total_seconds() if isinstance(v, _dt.timedelta) else v))
        if self.mode not in ("poke", "reschedule"): raise ValueError(f"The mode must be one of ['poke', 'reschedule'],'{self._dag.dag_id if self._dag else ''} .{self.task_id}'; received '{self.mode}'.")
    def execute(self, context):
        pasado, paso = 0.0, max(self.poke_interval, 0.001)
        while not (r := self.poke(context)):
            if pasado > self.timeout or pasado / paso > 20000:
                m = f"Sensor has timed out; run duration of {pasado} seconds exceeds the specified timeout of {self.timeout}."
                raise (AirflowSkipException if self.soft_fail else AirflowSensorTimeout)(m)
            pasado += paso
        return None


class FileSensor(BaseSensorOperator):
    template_fields = ("filepath", "fs_conn_id")
    SUYOS = {**BaseSensorOperator.SUYOS, "filepath": ..., "fs_conn_id": "fs_default", "recursive": False, "deferrable": False}
    def poke(self, context): return any(os.path.isfile(r) or any(fs for _, _, fs in os.walk(r)) for r in _glob.glob(self.filepath, recursive=self.recursive))


class PythonSensor(BaseSensorOperator):
    template_fields = ("op_args", "op_kwargs")
    SUYOS = {**BaseSensorOperator.SUYOS, **PythonOperator.SUYOS}
    poke = PythonOperator.execute


CON_VALOR = {"--master", "--deploy-mode", "--class", "--name", "--jars", "--packages", "--exclude-packages", "--repositories", "--py-files", "--files", "--archives", "--conf", "-c", "--properties-file", "--driver-memory", "--driver-java-options",
             "--driver-library-path", "--driver-class-path", "--executor-memory", "--proxy-user", "--driver-cores", "--total-executor-cores", "--executor-cores", "--num-executors", "--principal", "--keytab", "--queue"}


def lanza(orden):
    """Ejecuta el programa de Python de una orden `python x.py ...` o `spark-submit ... x.py ...`. Devuelve su código de salida."""
    i = 1
    if orden[0] == "spark-submit":
        while i < len(orden) and orden[i].startswith("-"): i += 1 if "=" in orden[i] and orden[i].startswith("--") and orden[i].split("=")[0] in CON_VALOR or orden[i] not in CON_VALOR else 2
    antes, sys.argv = sys.argv, orden[i:]
    carpeta = os.path.dirname(os.path.abspath(orden[i])); sys.path.insert(0, carpeta)
    try: runpy.run_path(orden[i], run_name="__main__"); return 0
    except SystemExit as e:
        if isinstance(e.code, str): print(e.code)
        return 0 if e.code is None else 1 if isinstance(e.code, str) else int(e.code)
    except FileNotFoundError as e:
        print(f"python: can't open file {orden[i]!r}" if e.filename == orden[i] else f"FileNotFoundError: {e}"); return 2 if e.filename == orden[i] else 1
    except Exception as e: print(f"{type(e).__name__}: {str(e).splitlines()[0] if str(e) else ''}"); return 1
    finally:
        sys.argv = antes
        if carpeta in sys.path: sys.path.remove(carpeta)


class BashOperator(BaseOperator):
    template_fields = ("bash_command", "env", "cwd")
    SUYOS = {"bash_command": ..., "env": None, "append_env": False, "skip_on_exit_code": 99, "cwd": None}
    ACEPTA = ("output_encoding", "output_processor")
    def __init__(self, **k):
        super().__init__(**k); s = self.skip_on_exit_code
        self.skip_on_exit_code = [] if s is None else [s] if isinstance(s, int) else s
    def execute(self, context):
        orden = shlex.split(self.bash_command)
        if not orden or orden[0] not in ("python", "python3", "spark-submit") or self.env or self.cwd or set(self.bash_command) & set("|;&>$"):
            raise NoSimulado("En la web no hay una consola: BashOperator solo sabe lanzar `python programa.py ...` o `spark-submit ... programa.py ...`.")
        c = lanza(orden)
        if c in self.skip_on_exit_code: raise AirflowSkipException(f"Bash command returned exit code {c}. Skipping.")
        if c: raise AirflowException(f"Bash command failed. The command returned a non-zero exit code {c}.")


class SparkSubmitOperator(BaseOperator):
    """Lanza spark-submit. En la web, el programa se ejecuta aquí mismo: los recursos se escriben en la orden, y no cambian nada."""
    template_fields = ("application", "conf", "files", "py_files", "jars", "packages", "application_args", "env_vars", "name", "properties_file")
    SUYOS = {"application": "", "conf": None, "conn_id": "spark_default", "files": None, "py_files": None, "archives": None, "jars": None, "packages": None, "total_executor_cores": None, "executor_cores": None, "executor_memory": None, "driver_memory": None,
             "name": "arrow-spark", "num_executors": None, "application_args": None, "env_vars": None, "verbose": False, "properties_file": None, "deploy_mode": None, "yarn_queue": None}
    ACEPTA = ("durable", "status_poll_interval", "spark_binary", "java_class", "use_krb5ccache", "keytab", "principal", "proxy_user", "exclude_packages", "repositories", "driver_class_path")
    def orden(self):
        sal = ["spark-submit", "--master", "yarn"]
        for k, v in (self.conf or {}).items(): sal += ["--conf", f"{k}={v}"]
        for op, v in (("--files", self.files), ("--py-files", self.py_files), ("--archives", self.archives), ("--jars", self.jars), ("--packages", self.packages), ("--num-executors", self.num_executors), ("--total-executor-cores", self.total_executor_cores),
                      ("--executor-cores", self.executor_cores), ("--executor-memory", self.executor_memory), ("--driver-memory", self.driver_memory), ("--name", self.name), ("--deploy-mode", self.deploy_mode), ("--queue", self.yarn_queue)):
            if v: sal += [op, str(v)]
        return sal + [self.application, *map(str, self.application_args or ())]
    def execute(self, context):
        for r in str(self.py_files or "").split(","):
            if r and os.path.abspath(r) not in sys.path: sys.path.insert(0, os.path.abspath(r) if r.endswith(".zip") else os.path.dirname(os.path.abspath(r)))
        antes = dict(os.environ); os.environ.update({k: str(v) for k, v in (self.env_vars or {}).items()})
        try: c = lanza(self.orden())
        finally:
            for k in self.env_vars or {}: os.environ.pop(k, None); os.environ.update({k: antes[k]} if k in antes else {})
        if c: raise AirflowException(f"Cannot execute: {' '.join(self.orden())}. Error code is: {c}.")


# ---------- @task

def _hace_deco(clase, suyos=None):
    def deco(f=None, **k):
        if f is None: return lambda g: deco(g, **k)
        nombre = k.pop("task_id", f.__name__)
        r = inspect.signature(f).return_annotation
        if clase is _Decorado and "multiple_outputs" not in k and (r is dict or getattr(r, "__origin__", None) is dict): k["multiple_outputs"] = True
        @functools.wraps(f)
        def crea(*a, **kk):
            d, grupo = ACTUAL[-1] if ACTUAL else None, GRUPO[-1] if GRUPO else None
            pre, usado = f"{grupo.group_id}." if grupo and grupo.prefijo else "", nombre
            n = 0
            while d and pre + usado in d.task_dict: n += 1; usado = f"{nombre}__{n}"
            firma = inspect.signature(f); firma.bind_partial(*a, **kk)
            sobra = {"soft_fail", "mode", "poke_interval", "timeout"} if clase is not PythonSensor else set()
            if sobra & set(k): raise TypeError(f"Invalid arguments were passed to {clase.__name__} (task_id: {usado}).")
            return XComArg(clase(task_id=usado, python_callable=f, op_args=a, op_kwargs=kk, **k))
        crea.override = lambda **o: deco(f, **{**k, "task_id": nombre, **o})
        crea.function = f
        def sin(*a, **o): raise NoSimulado("La web no imita las tareas que se multiplican solas (`expand` y `partial`).")
        crea.expand = crea.partial = crea.expand_kwargs = sin
        return crea
    return deco


task = _hace_deco(_Decorado)
task.branch, task.short_circuit, task.sensor = _hace_deco(BranchPythonOperator), _hace_deco(ShortCircuitOperator), _hace_deco(PythonSensor)


def _sin(nombre):
    def f(*a, **k): raise NoSimulado(f"La web no imita `task.{nombre}`.")
    return f


for _n in ("bash", "virtualenv", "external_python", "docker", "kubernetes", "pyspark", "branch_virtualenv", "sensor_async"): setattr(task, _n, _sin(_n))


# ---------- Qué hacer si falla

class RetryAction(enum.Enum): RETRY, FAIL, DEFAULT, RESCHEDULE = "retry", "fail", "default", "reschedule"


class RetryRule:
    def __init__(self, exception, action=RetryAction.RETRY, retry_delay=None, reason=None, match_subclasses=True, **k):
        if action is RetryAction.RESCHEDULE or k: raise NoSimulado("La web no imita RetryAction.RESCHEDULE.")
        self.exception, self.action, self.retry_delay, self.reason, self.match_subclasses = exception, action, retry_delay, reason, match_subclasses
    def matches(self, e):
        def clase(x):
            if not isinstance(x, str): return x
            m, _, n = x.rpartition("."); __import__(m); return getattr(sys.modules[m], n)
        cs = tuple(map(clase, self.exception if isinstance(self.exception, list) else [self.exception]))
        return isinstance(e, cs) if self.match_subclasses else type(e) in cs


class ExceptionRetryPolicy:
    def __init__(self, rules, default=RetryAction.DEFAULT): self.rules, self.default = rules, default
    def evaluate(self, exception, try_number, max_tries, context=None): return next(((r.action, r.retry_delay, r.reason) for r in self.rules if r.matches(exception)), (self.default, None, None))


# ---------- Una ejecución

class TaskInstance:
    def __init__(self, run, t): self._run, self.task, self.task_id, self.dag_id, self.run_id, self.state, self.try_number, self.max_tries = run, t, t.task_id, t._dag.dag_id, run.run_id, None, 0, t.retries
    def __repr__(self): return f"<TaskInstance: {self.dag_id}.{self.task_id} {self.run_id} [{self.state}]>"
    @property
    def logical_date(self): return self._run.logical_date
    def xcom_push(self, key, value): self._run.cajon.setdefault(self.task_id, {})[key] = guardable(value)
    def xcom_pull(self, task_ids=None, dag_id=None, key="return_value", default=None, **k):
        if dag_id and dag_id != self.dag_id: raise NoSimulado("La web no guarda lo de otros DAG.")
        def uno(x): return copy.deepcopy(self._run.cajon.get(x, {}).get(key, default))
        return uno(self.task_id if task_ids is None else task_ids) if task_ids is None or isinstance(task_ids, str) else [uno(x) for x in task_ids]


DENTRO = []


def get_current_context():
    if not DENTRO: raise RuntimeError("Current context was requested but no context was found! Are you running within an Airflow task?")
    return DENTRO[-1]


def dice(t):
    s = int(t.total_seconds()); d, h, m, s = s // 86400, s // 3600 % 24, s // 60 % 60, s % 60
    return " ".join(f"{n} {u}" for n, u in ((d, "d"), (h, "h"), (m, "min"), (s, "s")) if n) or "0 s"


class Ejecucion:
    """Lo que devuelve dag.test(): su estado y el de cada tarea."""
    def __init__(self, d, fecha, conf, marca):
        self.dag, self.dag_id, self.logical_date, self.conf, self.marca = d, d.dag_id, fecha, dict(conf or {}), marca
        self.run_id, self.run_type, self.state, self.cajon = f"manual__{fecha.isoformat()}", "manual", DagRunState.RUNNING, {}
        self.data_interval_start, self.data_interval_end = d.timetable.intervalo(fecha)
        self.tis = {k: TaskInstance(self, t) for k, t in d.task_dict.items()}
    def __repr__(self): return f"<DagRun {self.dag_id} @ {self.logical_date}: {self.run_id}, state:{self.state}>"
    def get_task_instances(self, state=None): return [t for _, t in sorted(self.tis.items()) if state is None or t.state == state or isinstance(state, (list, tuple, set)) and t.state in state]
    def get_task_instance(self, task_id): return self.tis.get(task_id)
    def get_state(self): return self.state
    def salta(self, ids):
        for k in ids:
            if self.tis[k].state != TaskInstanceState.SKIPPED: self.tis[k].state = TaskInstanceState.SKIPPED; print(f"  {k}: skipped")

    def contexto(self, ti, **mas):
        f = self.logical_date; ds = f.strftime("%Y-%m-%d")
        return {"dag": self.dag, "dag_run": self, "ti": ti, "task_instance": ti, "task": ti.task if ti else None, "run_id": self.run_id, "params": {**self.dag.params, **((ti and ti.task.params) or {}), **self.conf}, "macros": macros, "logical_date": f,
                "ds": ds, "ds_nodash": ds.replace("-", ""), "ts": f.isoformat(), "ts_nodash": f.strftime("%Y%m%dT%H%M%S"), "data_interval_start": self.data_interval_start, "data_interval_end": self.data_interval_end, **mas}

    def decide(self, ti):
        """Con lo que han hecho las anteriores: el estado que le toca sin ejecutarse, True si ya puede salir, o None si hay que esperar."""
        ids, S = ti.task.upstream_task_ids, TaskInstanceState; r = ti.task.trigger_rule.value
        if not ids or r == "always": return True
        e = [self.tis[k].state for k in ids]; n = len(e)
        bien, mal, no, nada = (e.count(x) for x in (S.SUCCESS, S.FAILED, S.SKIPPED, S.UPSTREAM_FAILED)); todas = bien + mal + no + nada >= n
        if r == "all_success": return S.UPSTREAM_FAILED if mal or nada else S.SKIPPED if no else bien == n or None
        if r == "all_failed": return S.SKIPPED if bien or no else mal + nada == n or None
        if r == "one_success": return S.SKIPPED if todas and no == n else S.UPSTREAM_FAILED if todas and not bien else bien > 0 or None
        if r == "one_failed": return S.SKIPPED if todas and not (mal or nada) else mal + nada > 0 or None
        if r == "one_done": return S.SKIPPED if todas and not (mal or bien) else mal + bien > 0 or None
        if r == "none_failed": return S.UPSTREAM_FAILED if mal or nada else todas or None
        if r == "none_failed_min_one_success": return S.UPSTREAM_FAILED if mal or nada else S.SKIPPED if no == n else todas or None
        if r == "none_skipped": return S.SKIPPED if no else todas or None
        if r == "all_skipped": return S.SKIPPED if bien or mal or nada else no == n or None
        if r == "all_done_min_one_success": return S.SKIPPED if no else S.UPSTREAM_FAILED if todas and not bien else todas or None
        return todas or None

    def avisa(self, fs, ctx):
        for f in fs if isinstance(fs, (list, tuple)) else [fs] if fs else []:
            try: f(ctx)
            except Exception as e: print(f"  (el aviso ha fallado: {type(e).__name__}: {e})")          # como en Airflow: no cambia el estado de la tarea

    def corre(self):
        S = TaskInstanceState; print(f"[{self.dag_id}] {self.logical_date:%Y-%m-%d %H:%M}")
        while True:
            cambia = True
            while cambia:          # lo que ya se sabe sin ejecutar nada
                cambia, salen = False, []
                for ti in self.tis.values():
                    if ti.state not in (None, S.UP_FOR_RETRY): continue
                    d = self.decide(ti)
                    if d is True: salen.append(ti)
                    elif d: ti.state, cambia = d, True; print(f"  {ti.task_id}: {d}")
            if not salen: break
            for ti in salen:
                if ti.state in (None, S.UP_FOR_RETRY): self.una(ti)
        finales = [self.tis[t.task_id].state for t in self.dag.leaves]
        mal = any(s in (S.FAILED, S.UPSTREAM_FAILED) for s in finales); self.state = DagRunState.FAILED if mal else DagRunState.SUCCESS
        print(f"[{self.dag_id}] {self.state}")
        self.avisa(self.dag.on_failure_callback if mal else self.dag.on_success_callback, self.contexto(None, reason="task_failure" if mal else "success"))
        return self

    def una(self, ti):
        S, t = TaskInstanceState, ti.task; ti.try_number += 1; ti.state = S.RUNNING; ctx = self.contexto(ti); otra = f" (intento {ti.try_number})" if ti.try_number > 1 else ""
        if self.marca and re.fullmatch(self.marca, ti.task_id): ti.state = S.SUCCESS; print(f"  {ti.task_id}: success, sin ejecutarla"); return
        self.cajon.pop(ti.task_id, None); DENTRO.append(ctx)
        try:
            self.avisa(t.on_execute_callback, ctx)
            listo = copy.copy(t)
            for c in t.template_fields: setattr(listo, c, rellena(getattr(t, c, None), ctx))
            ti.task = ctx["task"] = listo; r = listo.execute(ctx)
            if t.do_xcom_push and r is not None:
                if t.multiple_outputs:
                    if not isinstance(r, dict): raise TypeError(f"Returned output was type {type(r)} expected dictionary for multiple_outputs")
                    for k, v in r.items():
                        if not isinstance(k, str): raise TypeError(f"Returned dictionary keys must be strings when using multiple_outputs, found {k} ({type(k)}) instead")
                        ti.xcom_push(k, v)
                ti.xcom_push("return_value", r)
            ti.state = S.SUCCESS; print(f"  {ti.task_id}: success{otra}"); self.avisa(t.on_success_callback, ctx)
        except NoSimulado: raise
        except AirflowSkipException as e: ti.state = S.SKIPPED; print(f"  {ti.task_id}: skipped · {e}"); self.avisa(t.on_skipped_callback, ctx)
        except Exception as e:
            ctx["exception"], accion, espera, porque = e, RetryAction.DEFAULT, None, None; que = f"{type(e).__name__}: {str(e).splitlines()[0] if str(e) else ''}"
            if isinstance(e, (AirflowFailException, AirflowSensorTimeout)): accion = RetryAction.FAIL
            elif t.retry_policy: accion, espera, porque = t.retry_policy.evaluate(e, ti.try_number, ti.max_tries, ctx)
            if accion is not RetryAction.FAIL and ti.try_number <= t.retries:
                ti.state = S.UP_FOR_RETRY; print(f"  {ti.task_id}: up_for_retry{otra} · {que} · repite en {dice(espera if espera is not None else self.espera(ti))}"); self.avisa(t.on_retry_callback, ctx)
            else: ti.state = S.FAILED; print(f"  {ti.task_id}: failed{otra} · {que}"); self.avisa(t.on_failure_callback, ctx)
        finally: DENTRO.pop(); ti.task = t

    def espera(self, ti):
        """Lo que esperaría Airflow. Con la espera creciente suma además un trozo al azar, que aquí no se dice."""
        t = ti.task; m = float(t.retry_exponential_backoff or 1)
        d = min(t.retry_delay.total_seconds() * m ** (ti.try_number - 1), 86400) if m != 1 else t.retry_delay.total_seconds()
        return min(_dt.timedelta(seconds=d), t.max_retry_delay) if t.max_retry_delay and m != 1 else _dt.timedelta(seconds=d)


# ---------- Leer una carpeta de DAG

class DagBag:
    """Lee los ficheros de una carpeta y se queda con sus DAG. Lo que no se deja importar va a import_errors."""
    def __init__(self, dag_folder=None, safe_mode=True, collect_dags=True, **k):
        self.dag_folder, self.dags, self.import_errors = str(dag_folder or "dags"), {}, {}
        ruta = self.dag_folder; de = {}
        fs = [ruta] if os.path.isfile(ruta) else sorted(os.path.join(r, n) for r, ds, ns in os.walk(ruta) for n in ns if n.endswith(".py") and "__pycache__" not in r)
        for f in fs if collect_dags else ():
            with open(f, encoding="utf-8") as x: texto = x.read()
            if safe_mode and not ("dag" in texto.lower() and "airflow" in texto.lower()): continue
            antes = len(VISTOS); ns = {"__name__": "unusual_prefix_" + os.path.basename(f)[:-3], "__file__": f}
            try:
                exec(compile(texto, f, "exec"), ns)
                for d in dict.fromkeys([v for v in ns.values() if isinstance(v, DAG)] + VISTOS[antes:]):
                    d.validate(); d.fileloc = f
                    if d.dag_id in self.dags: raise AirflowDagDuplicatedIdException(f"Ignoring DAG {d.dag_id} from {f} - also found in {de[d.dag_id]}")
                    self.dags[d.dag_id], de[d.dag_id] = d, f
            except NoSimulado: raise
            except Exception as e: self.import_errors[f] = "Traceback (most recent call last):\n" + "".join(traceback.format_exception_only(e)).replace("airflow._motor.", "")
            finally: ACTUAL.clear(); GRUPO.clear(); del VISTOS[antes:]
    @property
    def dag_ids(self): return list(self.dags)
    def size(self): return len(self.dags)
    def get_dag(self, dag_id): return self.dags.get(dag_id)
DagBag.__module__ = "airflow.dag_processing.dagbag"          # pytest enseña el nombre completo
