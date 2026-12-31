"""El plan fisico: con que piezas se ejecuta el plan optimizado, y el texto de explain() en cada uno de sus modos."""
import re

from pyspark.errors import IllegalArgumentException, NoSimulado
from pyspark.sql import _expr as X, _regex
from pyspark.sql._arbol import (DOBLE, JOINS, LARGO, SI_NO, E, Raro, SinPlan, alias, col, con_with, dibuja, escribe, hojas, lista, logico, partes, propias, salida, suelta, sustituye, y)
from pyspark.sql._disco import resumen
from pyspark.sql._optimiza import estadisticas, optimiza, tamano
from pyspark.sql.types import (BinaryType, BooleanType, ByteType, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, StructField, StructType)

_NOMBRES = {"parquet": "Parquet", "orc": "ORC", "csv": "CSV", "json": "JSON", "text": "Text"}
_MODOS = ("simple", "extended", "codegen", "cost", "formatted")


class F:
    """Una pieza del plan fisico. `texto` es su linea; `campos`, lo que cuenta de ella explain("formatted"); `cod`, si entra en el codigo generado.
    `reparto` dice por que columnas estan juntas las filas y en cuantas particiones, y `orden`, como estan ordenadas dentro de cada una."""
    def __init__(self, nombre, h=(), sale=None, texto=None, campos=None, cod=False, reparto=(), orden=(), **d):
        self.nombre, self.h, self.cod, self.etapa = nombre, list(h), cod, None
        self.sale = self.h[0].sale if sale is None else sale
        self.texto, self.campos = nombre if texto is None else texto, campos or (lambda f: [])
        self.reparto, self.orden, self.titulo, self.final = list(reparto), list(orden), nombre, None
        self.subs = ()          # lo que hay que calcular antes de leer: la otra tabla, en la poda dinamica
        self.__dict__.update(d)

    def todas(self): return [x for h in self.h for x in h.todas()] + [self]


def _ids(cs): return [c.v[1] for c in cs]
def _asc(k): return E("orden", (k,), None, (True, True))
def _encadena(cs): return escribe(y(cs))
def _n(t, es): return f"{t} [{len(es)}]: {lista(es)}" if es else f"{t}: []"
def _entra(f): return _n("Input", f.h[0].sale)


# ---------------------------------------------------------------- Lecturas
def _corta(t):
    n = int(X._sesion().conf.get("spark.sql.maxMetadataStringLength", 100))
    return t if len(t) <= n else t[:n - 3] + "..."


def _empujado(e):
    """El filtro como se le manda a los ficheros, o None si ellos no lo entienden."""
    if e.op == "col" and isinstance(e.t, BooleanType): return f"EqualTo({e.v[0]},true)"
    def v(x): return "null" if x.v is None else X.texto(x.v) if not isinstance(x.v, bool) else str(x.v).lower()
    if e.op == "fn" and e.h and e.h[0].op == "col":
        n = e.h[0].v[0]
        if e.v in ("isnotnull", "isnull"): return f"{'IsNotNull' if e.v == 'isnotnull' else 'IsNull'}({n})"
        if e.v in ("StartsWith", "EndsWith", "Contains") and e.h[1].op == "lit": return f"String{e.v}({n},{v(e.h[1])})"
        return None
    if e.op == "bin" and e.v in ("AND", "OR"):
        a, b = map(_empujado, e.h)
        return f"{e.v.title()}({a},{b})" if a and b else None
    if e.op == "bin":
        a, b = e.h
        op = {"=": "EqualTo", "<=>": "EqualNullSafe", ">": "GreaterThan", ">=": "GreaterThanOrEqual", "<": "LessThan", "<=": "LessThanOrEqual"}
        if e.v not in op: return None
        if a.op == "col" and b.op == "lit": return f"{op[e.v]}({a.v[0]},{v(b)})"
        if b.op == "col" and a.op == "lit": return f"{op[{'>': '<', '<': '>', '>=': '<=', '<=': '>='}.get(e.v, e.v)]}({b.v[0]},{v(a)})"
    if e.op == "no": return (a := _empujado(e.h[0])) and f"Not({a})"
    if e.op == "en" and e.h[0].op == "col" and all(x.op == "lit" for x in e.h[1:]): return f"In({e.h[0].v[0]}, [{','.join(map(v, e.h[1:]))}])"
    if e.op == "enset" and e.h[0].op == "col": return f"In({e.h[0].v[0]}, [{','.join(e.v)}])"
    return None


def _une(ps):
    """Dos filtros que llegan juntos a los ficheros se escriben dentro de un And."""
    return [t for p in ps if (t := _empujado(p))]


def _lee_ficheros(p, cs, pide):
    """Un FileScan con las columnas que hacen falta, y encima el Filter con lo que no resuelven las carpetas."""
    d = p.fuente
    if not getattr(d, "_rutas", None): raise Raro("tabla sin ficheros")
    carpetas = {k.name for k in d._carpetas}
    de_carpeta = [c for c in cs if c.cols() and all(x.v[0] in carpetas for x in c.cols())]
    datos = [c for c in cs if c not in de_carpeta]
    ids = {c.v[1] for c in pide} | {x.v[1] for c in cs for x in c.cols()}
    sale = [c for c in p.cols if c.v[1] in ids or c.v[0] in carpetas]          # las de las carpetas salen siempre: no cuestan nada
    esq = StructType([StructField(c.v[0], c.t) for c in sale if c.v[0] not in carpetas]).simple
    solos = [c for c in datos if not any(x.v[0] in carpetas for x in c.cols())]          # a los ficheros solo se les manda lo que no habla de carpetas
    lotes, empuja, nom = p.fmt in ("parquet", "orc") and str(X._sesion().conf.get("spark.sql.codegen.wholeStage", True)).lower() == "true", _une(solos), f"Scan {p.fmt} {p.nombre or ''}"
    donde = f"InMemoryFileIndex({len(d._rutas)} path{'s'})[{', '.join(d._rutas)}]"
    r = F(nom, (), sale, "", lotes=lotes, hoja=True, en_cubos=bool(d._cubo), podas=[c for c in de_carpeta if c.op == "poda"])
    def poda(c): return "dynamicpruningexpression(" + (_dentro_de(c) if r.subs else "true") + ")"
    if d._cubo:
        n, suyas = d._cubo[1], [next((c for c in sale if c.v[0] == k), None) for k in d._cubo[0]]
        if None not in suyas: r.reparto = [(suyas, n)]
        else: r.en_cubos = False
        abre = _cubos_de(solos, d, n)
    def cubos(): return [("Bucketed", "true" if r.en_cubos else "false (disabled by query planner)" if None not in suyas else "false (bucket column(s) not read)")] if d._cubo else []
    def abiertos(): return [("SelectedBucketsCount", f"{abre} out of {n}")] if r.en_cubos else []
    m = lambda: [("Batched", str(lotes).lower()), *cubos(), ("DataFilters", lista(solos)), ("Format", _NOMBRES[p.fmt]), ("Location", donde), ("PartitionFilters", f"[{', '.join(poda(c) if c.op == 'poda' else escribe(c) for c in de_carpeta)}]"), ("PushedFilters", f"[{', '.join(empuja)}]"), ("ReadSchema", esq), *abiertos()]
    def campos(f):
        sal = [_n("Output", sale), f"Batched: {str(lotes).lower()}", *(f"{k}: {v}" for k, v in cubos()), f"Location: InMemoryFileIndex [{', '.join(d._rutas)}]"]
        return sal + [f"{k}: {v}" for k, v in m() if k in ("PartitionFilters", "PushedFilters") and v != "[]"] + [f"{k}: {v}" for k, v in (("ReadSchema", esq), *abiertos())]
    r.campos, r.escribe = campos, lambda: f"File{nom.rstrip()}{'' if p.nombre else ' '}[{','.join(map(escribe, sale))}] " + ", ".join(f"{k}: {_corta(v)}" for k, v in m())
    return _filtro(datos, r) if datos else r


def _dentro_de(c): return f"{escribe(c.h[0])} IN dynamicpruning#{c.v[1].n}"


_COMPARA = {"=": "=", ">": ">", ">=": ">=", "<": "<", "<=": "<="}


def _en_sql(e):
    """Un filtro, como se lo pide Spark a la base de datos."""
    def v(x): return "'" + x.v.replace("'", "''") + "'" if isinstance(x.v, str) else X.texto(x.v) if type(x.v) in (int, float) or isinstance(x.t, DecimalType) else _no_se()
    def _no_se(): raise Raro("filtro de JDBC")
    n = f'"{e.h[0].v[0]}"' if e.h and e.h[0].op == "col" else None
    if e.op == "fn" and e.v in ("isnotnull", "isnull"): return f"{n} IS {'NOT ' if e.v == 'isnotnull' else ''}NULL"
    if e.op == "bin" and e.v in ("AND", "OR"): return f" {e.v} ".join(f"({_en_sql(x)})" for x in e.h)
    if e.op == "bin" and e.v in _COMPARA and n and e.h[1].op == "lit": return f"{n} {e.v} {v(e.h[1])}"
    if e.op == "no": return f"NOT ({_en_sql(e.h[0])})"
    if e.op == "en" and n: return f"{n} IN ({', '.join(map(v, e.h[1:]))})"
    return _no_se()


def _lee_jdbc(p, cs, pide):
    """La consulta a una base de datos. Los filtros que entiende los hace ella, y sus columnas ya ni viajan."""
    manda = str(p.fuente._o.get("pushdownpredicate", "true")).lower() == "true"
    van = [c for c in cs if manda and _empujado(c)]
    quedan = [c for c in cs if c not in van]
    sale = list({c.v[1]: c for c in [*pide, *(x for c in quedan for x in c.cols())]}.values())          # en el orden en que se piden
    emp = f"[{', '.join('*' + _empujado(c) if c in van else t for c in cs if (t := _empujado(c)))}]"
    esq = StructType([StructField(c.v[0], c.t) for c in sale]).simple
    def campos(f):
        donde = "WHERE " + " AND ".join(f"({_en_sql(c)})" for c in van) if van else ""
        pide = ",".join(f'"{c.v[0]}"' for c in sale) or "1"
        return [_n("Output", sale), *([f"PushedFilters: {emp}"] if emp != "[]" else []), f"ReadSchema: {esq}", f"External engine query: SELECT {pide} FROM {p.fuente._rel}  {donde}    "]
    r = F(f"Scan {p.nombre} ", (), sale, f"Scan {p.nombre} [{','.join(map(escribe, sale))}] PushedFilters: {emp}, ReadSchema: {esq}", campos, True)
    return _filtro(quedan, r) if quedan else r


def _lee_propia(p, cs, pide):
    """Una fuente de datos escrita en Python. Trae siempre todas las columnas, y le quedan a Spark los filtros que ella devuelve."""
    from pyspark.sql.datasource import _del_plan
    dados = [(c, f) for c in cs if (f := _del_plan(c))]
    quedan = p.fuente._prepara([f for _, f in dados])
    hechos = [c for c, f in dados if not any(f is q or f == q for q in quedan)]
    emp, sigue = ", ".join(_empujado(c) for c in hechos), [c for c in cs if c not in hechos]
    esq = StructType([StructField(c.v[0], c.t) for c in p.cols]).simple
    t = f"BatchScan {p.nombre}"
    r = F(t, (), p.cols, f"{t}{lista(p.cols)} (Python) RuntimeFilters: []", lambda f: [_n("Output", p.cols), f"PushedFilters: [{emp}]", f"ReadSchema: {esq}"])
    if sigue: r = _filtro(sigue, r)
    return F("Project", [r], list(pide), f"Project {lista(pide)}" if pide else "Project", lambda f: [_n("Output", pide), _entra(f)], True, es=list(pide))


def _cubos_de(cs, d, n):
    """Cuantos cubos hay que abrir: si se busca un valor de la columna del reparto, solo el suyo."""
    if len(d._cubo[0]) > 1: return n
    sal = set(range(n))
    for e in cs:
        vs = None
        if e.op == "bin" and e.v == "=": vs = next(([b.v] for a, b in (e.h, e.h[::-1]) if a.op == "col" and a.v[0] == d._cubo[0][0] and b.op == "lit"), None)
        if e.op == "en" and e.h[0].op == "col" and e.h[0].v[0] == d._cubo[0][0] and all(x.op == "lit" for x in e.h[1:]): vs = [x.v for x in e.h[1:]]
        if vs is not None and None not in vs: t = d.schema[d._cubo[0][0]].dataType; sal &= {resumen([v], [t]) % n for v in vs}
    return len(sal)


def _hoja(p, cs, pide):
    """La lectura que hay debajo de un select y un filtro."""
    if p.op == "rel" and p.fmt == "jdbc": return _lee_jdbc(p, cs, pide)
    if p.op == "rel" and p.fmt == "python": return _lee_propia(p, cs, pide)
    if p.op == "rel": return _lee_ficheros(p, cs, pide)
    if p.op == "mem":
        titulo = f"Scan In-memory table {p.nombre}" if p.nombre else "InMemoryTableScan"
        solo = all(any(c == x for x in pide) for e in cs for c in e.cols())
        sale = list(pide) if solo else sorted({c.v[1]: c for c in [*pide, *(x for e in cs for x in e.cols())]}.values(), key=lambda c: (c.v[0], c.v[1].n))
        texto = f"{titulo} {lista(sale)}" + (f", {lista(cs)}" if cs else "")
        def campos(f): return [_n("Output", sale), f"Arguments: {lista(sale)}" + (f", {lista(cs)}" if cs else "")]
        r = F("InMemoryTableScan", (), sale, texto, campos, hoja=True, dentro=lambda: [p.rotulo(), *("         +- " + l if k == 0 else "            " + l for k, l in enumerate(p.dentro()))])
        return _filtro(cs, r) if cs else r
    if p.op == "rdd":
        r = F("Scan ExistingRDD", (), p.cols, f"Scan ExistingRDD[{','.join(map(escribe, p.cols))}]", lambda f: [_n("Output", p.cols), f"Arguments: {lista(p.cols)}, MapPartitionsRDD[4] at applySchemaToPythonRDD at <unknown>:0, ExistingRDD, UnknownPartitioning(0)"], True)
    elif p.op == "rango":
        t = f"Range ({p.a}, {p.b}, step={p.paso}, splits={p.n})"
        r = F("Range", (), p.cols, t, lambda f: [_n("Output", p.cols), f"Arguments: Range ({p.a}, {p.b}, step={p.paso}, splits=Some({p.n}))"], True, reparto=[([p.cols[0]], p.n)], orden=[_asc(p.cols[0])] if p.paso > 0 else [])
    elif p.op == "vacia": r = F("LocalTableScan", (), p.cols, f"LocalTableScan <empty>, {lista(p.cols)}", lambda f: [_n("Output", p.cols), f"Arguments: <empty>, {lista(p.cols)}"])
    elif p.op == "una": r = F("Scan OneRowRelation", (), [], "Scan OneRowRelation[]", lambda f: ["Output: []", "Arguments: ParallelCollectionRDD[0] at explain at <unknown>:0, OneRowRelation, UnknownPartitioning(0)"], True)
    else: raise Raro(p.op)
    return _filtro(cs, r) if cs else r


def _filtro(cs, h):
    """Tras un isnotnull, la columna ya no puede ser nula."""
    llenas = {c.h[0].v[1] for c in cs if c.op == "fn" and c.v == "isnotnull" and c.h[0].op == "col"}
    t = _encadena(cs)
    return F("Filter", [h], [col(*c.v, c.t, False) if c.v[1] in llenas else c for c in h.sale], f"Filter {t}" + (": boolean" if len(cs) == 1 and cs[0].op == "col" else ""), lambda f: [_entra(f), f"Condition : {t}"], True, h.reparto, h.orden)


def _select(es, h):
    if _ids(map(salida, es)) == _ids(h.sale) and all(e.op == "col" for e in es): return h
    m = {}
    for e in es:
        if suelta(e).op == "col": m.setdefault(suelta(e).v[1], salida(e))
    def pasa(k): return m.get(k.v[1]) if k.op == "col" else None
    rep = [(ks, n) for r, n in h.reparto if None not in (ks := [pasa(k) for k in r])]
    orden = []
    for o in h.orden:
        if pasa(o.h[0]) is None: break
        orden.append(E("orden", (pasa(o.h[0]),), None, o.v))
    return F("Project", [h], [salida(e) for e in es], f"Project {lista(es)}" if es else "Project", lambda f: [_n("Output", es), _entra(f)], True, rep, orden, es=es)


# ---------------------------------------------------------------- Mover filas
class Plan:
    def __init__(self, sesion):
        self.s, self.mezclas, self.conf = sesion, int(sesion.conf.get("spark.sql.shuffle.partitions", 200)), sesion.conf
        self.adaptativa = str(self.conf.get("spark.sql.adaptive.enabled", True)).lower() == "true"

    def _id(self):
        self.s._n_plan = getattr(self.s, "_n_plan", 0) + 1
        return self.s._n_plan

    def mueve(self, h, como, reparto, por="ENSURE_REQUIREMENTS"):
        t = f"{como}, {por}, [plan_id={self._id()}]"
        return F("Exchange", [h], None, "Exchange " + t, lambda f: [_entra(f), "Arguments: " + t], reparto=reparto, mueve=True)

    def copia(self, h, como):
        t = f"{como}, [plan_id={self._id()}]"
        return F("BroadcastExchange", [h], None, "BroadcastExchange " + t, lambda f: [_entra(f), "Arguments: " + t], mueve=True)

    def por_hash(self, h, ks, n=None, por="ENSURE_REQUIREMENTS"):
        n = n or self.mezclas
        return self.mueve(h, f"hashpartitioning({', '.join([*map(escribe, ks), str(n)])})", [(list(ks), n)], por)

    def una_sola(self, h): return h if self.es_una(h) else self.mueve(h, "SinglePartition", [([], 1)])
    def es_una(self, h): return any(n == 1 for _, n in h.reparto)
    def juntas(self, h, ks):
        """¿Estan ya en la misma particion las filas con las mismas claves?"""
        return self.es_una(h) or any(r and all(k in ks for k in r) for r, _ in h.reparto)
    def agrupado(self, h, ks): return self.una_sola(h) if not ks else h if self.juntas(h, ks) else self.por_hash(h, ks)

    def ordena(self, h, os, todo=False, siempre=False):
        if not siempre and h.orden[:len(os)] == list(os): return h
        if h.nombre == "Sort" and not todo and h.orden == list(os)[:len(h.orden)] and ", false, 0" in h.texto: h = h.h[0]          # ordenar por mas columnas deja sin sentido la de debajo
        if not siempre and not todo and h.orden and self._refuerza(h, list(os)): return h
        t = f"{lista(os)}, {str(todo).lower()}, 0"
        return F("Sort", [h], None, "Sort " + t, lambda f: [_entra(f), "Arguments: " + t], True, h.reparto, os)

    def _refuerza(self, h, os):
        """Si debajo de una ventana o de un select ya se ordena por el principio de lo que se pide, Spark no ordena dos veces: aquella ordenacion pasa a ser la completa."""
        paso = []
        while h.nombre in ("Window", "Project"):
            if h.nombre == "Project":
                m = {s.v[1]: suelta(e) for e, s in zip(h.es, h.sale) if suelta(e).op == "col"}
                if any(c.v[1] not in m for o in os for c in o.cols()): return False
            paso.append((h, os)); h = h.h[0]
            if paso[-1][0].nombre == "Project": os = [sustituye(o, m) for o in os]
            if any(c.v[1] not in _ids(h.sale) for o in os for c in o.cols()): return False
        if not paso or h.nombre != "Sort" or h.orden != os[:len(h.orden)]: return False
        paso[-1][0].h[0] = self.ordena(h.h[0], os)
        for f, o in paso: f.orden = o
        return True

    # ------------------------------------------------------------ Cada operacion
    def de(self, p): return getattr(self, "_" + p.op, _hoja_suelta)(p)

    def raiz(self, p):
        """La operacion de arriba. Un limit en lo alto no necesita juntar nada antes."""
        if p.op == "gl":
            if (r := self._primeras(p)) is not None: return r
            h = self.de(p.h[0].h[0])
            return F("CollectLimit", [h], None, f"CollectLimit {p.n}", lambda f: [_entra(f), f"Arguments: {p.n}"], reparto=[([], 1)], orden=h.orden)
        return self.de(p)

    def _primeras(self, p):
        """Ordenar y quedarse con unas pocas: cada tarea aparta las suyas."""
        d, es = p.h[0].h[0], None
        if d.op == "proy" and d.h[0].op == "sort": es, d = d.lista, d.h[0]
        if d.op != "sort" or not d.todo: return None
        h = self.de(d.h[0])
        es = es or h.sale
        sale = [salida(e) for e in es]
        return F("TakeOrderedAndProject", [h], sale, f"TakeOrderedAndProject(limit={p.n}, orderBy={lista(d.ords, ',')}, output={lista(sale, ',')})", lambda f: [_entra(f), f"Arguments: {p.n}, {lista(d.ords)}, {lista(es)}"],
                 reparto=[([], 1)], orden=[])

    def _proy(self, p):
        d, cs = p.h[0], []
        if d.op == "filtro": cs, d = partes(d.cond), d.h[0]
        if d.op in ("rel", "mem"):
            usa = {c.v[1]: c for e in p.lista for c in e.cols()}
            return _select(p.lista, _hoja(d, cs, [c for c in d.cols if c.v[1] in usa] if d.op == "rel" and d.fmt != "jdbc" else list(usa.values())))
        return _select(p.lista, self.de(p.h[0]))

    def _filtro(self, p):
        d, cs = p.h[0], partes(p.cond)
        return _hoja(d, cs, d.cols) if not d.h else _filtro(cs, self.de(d))

    def _sort(self, p):
        h = self.de(p.h[0])
        if h.nombre == "Range" and h.orden[:len(p.ords)] == p.ords: h.sin_mover = True; return h          # un range ya sale en orden
        if p.todo and not self.es_una(h): h = self.mueve(h, f"rangepartitioning({', '.join([*map(escribe, p.ords), str(self.mezclas)])})", [([o.h[0] for o in p.ords], self.mezclas)])
        return h if not p.todo and self._refuerza(h, p.ords) else self.ordena(h, p.ords, p.todo, True)

    def _gl(self, p):
        if (r := self._primeras(p)) is not None: return r
        h = self._ll(p.h[0])
        return F("GlobalLimit", [self.una_sola(h)], None, f"GlobalLimit {p.n}, 0", lambda f: [_entra(f), f"Arguments: {p.n}, 0"], True, [([], 1)], h.orden)

    def _ll(self, p):
        h = self.de(p.h[0])
        return F("LocalLimit", [h], None, f"LocalLimit {p.n}", lambda f: [_entra(f), f"Arguments: {p.n}"], True, h.reparto, h.orden)

    def _rep(self, p):
        h = self.de(p.h[0])
        if not p.mezcla: return F("Coalesce", [h], None, f"Coalesce {p.n}", lambda f: [_entra(f), f"Arguments: {p.n}"], reparto=[([], 1)] if p.n == 1 else [])
        return self.mueve(h, "SinglePartition" if p.n == 1 else f"RoundRobinPartitioning({p.n})", [([], p.n)] if p.n == 1 else [], "REPARTITION_BY_NUM")

    def _muestra(self, p):
        t = f"{p.a}, {p.b}, false, {p.semilla}"
        h = self.de(p.h[0])
        return F("Sample", [h], None, "Sample " + t, lambda f: [_entra(f), "Arguments: " + t], True, h.reparto, h.orden)

    def _repe(self, p):
        h, por, n = self.de(p.h[0]), "REPARTITION_BY_NUM" if p.n else "REPARTITION_BY_COL", p.n or self.mezclas
        if n == 1: return self.mueve(h, "SinglePartition", [([], 1)], por)
        if p.exs[0].op == "orden": return self.mueve(h, f"rangepartitioning({', '.join([*map(escribe, p.exs), str(n)])})", [([o.h[0] for o in p.exs], n)], por)
        return self.por_hash(h, p.exs, n, por)

    def _union(self, p):
        hs = [self.de(h) for h in p.h]
        return F("Union", hs, p.sale, cod=any(h.cod for h in hs), lotes=all(getattr(h, "lotes", False) for h in hs))

    def _vent(self, p):
        h = self.ordena(self.agrupado(self.de(p.h[0]), p.partes), [_asc(k) for k in p.partes] + p.ords)
        t = p.rotulo()
        if any(propias(e) for e in p.lista):
            t = t.removeprefix("Window ") + ", 203"
            return F("ArrowWindowPython", [h], h.sale + [salida(e) for e in p.lista], "ArrowWindowPython " + t, lambda f: [_entra(f), "Arguments: " + t], reparto=h.reparto, orden=h.orden)
        return F("Window", [h], h.sale + [salida(e) for e in p.lista], t, lambda f: [_entra(f), "Arguments: " + t.removeprefix("Window ")], reparto=h.reparto, orden=h.orden)

    def _eval(self, p):
        t = p.rotulo()
        h = self.de(p.h[0])
        return F(p.pieza, [h], p.sale, t, lambda f: [_entra(f), "Arguments: " + t.removeprefix(p.pieza + " ")], reparto=h.reparto, orden=h.orden)

    def _propia(self, p, hs):
        t = p.rotulo()
        nom, args = t.split(" ", 1)
        return F(nom, hs, p.cols, t, lambda f: [*([_entra(f)] if len(hs) == 1 else [_n(l + " output", h.sale) for l, h in zip(("Left", "Right"), hs)]), "Arguments: " + args])

    def _mapin(self, p): return self._propia(p, [self.de(p.h[0])])
    def _junto(self, h, ks): return self.ordena(self.agrupado(self.de(h), ks), [_asc(k) for k in ks])
    def _mapgr(self, p): return self._propia(p, [self._junto(p.h[0], p.claves)])
    def _mapco(self, p): return self._propia(p, [self._junto(h, ks) for h, ks in zip(p.h, (p.claves, p.claves2))])

    def _agr_pandas(self, p, fs):
        """Un resumen hecho con pandas necesita el grupo entero: no hay resumen parcial antes de mover las filas."""
        attrs = [col(escribe(f), X.Id(), f.t) for f in fs]
        m = dict(zip(fs, attrs))
        res = [e.cambia(lambda x: m.get(x, x) if x.op == "udf" else x) for e in p.lista]
        t = f"{lista(p.claves)}, {lista(fs)}, {lista(res)}, 202" if p.claves else f"{lista(fs)}, {lista(res)}, 202"
        return F("ArrowAggregatePython", [self._junto(p.h[0], p.claves)], [salida(e) for e in p.lista], "!ArrowAggregatePython " + t, lambda f: [_entra(f), "Arguments: " + t])

    def _tope(self, p):
        os = [_asc(k) for k in p.partes] + p.ords
        def pon(h, cual):
            t = f"{lista(p.partes)}, {lista(p.ords)}, {p.fun}, {p.n}, {cual}"
            h = self.ordena(h, os)
            return F("WindowGroupLimit", [h], None, "WindowGroupLimit " + t, lambda f: [_entra(f), "Arguments: " + t], reparto=h.reparto, orden=h.orden)
        h = self.de(p.h[0])
        return pon(h if p.partes and self.juntas(h, p.partes) else self.agrupado(pon(h, "Partial"), p.partes), "Final")

    # ------------------------------------------------------------ Agrupar
    def _agr(self, p):
        if pan := list(dict.fromkeys(x for e in p.lista for x in propias(e))): return self._agr_pandas(p, pan)
        h, ks, fs = self.de(p.h[0]), p.claves, []
        for e in p.lista:
            for a in e.arbol():
                if a.op == "agr" and a not in fs: fs.append(a)
        if any(k.op != "col" for k in ks): raise Raro("agrupar por un literal")
        distintas, normales = [f for f in fs if f.v[1]], [f for f in fs if not f.v[1]]
        huecos = {f: _huecos(f) for f in fs}
        def bufs(xs): return [b for f in xs for b in huecos[f]]
        def limpia(k): return E("alias", (E("fn", (E("fn", (k,), k.t, "normalizenanandzero"),), k.t, "knownfloatingpointnormalized"),), k.t, k.v, k.n) if isinstance(k.t, (DoubleType, FloatType)) else k
        def pieza(h, claves, grupos, sale, fin=False, primera=False, resultado=None):
            """Un paso: `grupos` son pares (prefijo, funciones)."""
            funs = [E(f.op, f.h, f.t, (f.v[0], f.v[1], pre, f.v[3]), f.n) for pre, xs in grupos for f in xs]
            crudas = [f for _, xs in grupos for f in xs]
            tipo = "ObjectHash" if any(f.v[0][:7] == "collect" for f in crudas) else "Sort" if any(isinstance(b.t, (StringType, BinaryType)) or not X.es_num(b.t) and not X.es_fecha(b.t) and not isinstance(b.t, BooleanType) for b in bufs(crudas)) else "Hash"
            por = [_asc(k) for k in claves]
            if tipo == "Hash" and claves and h.orden[:len(por)] == por: tipo = "Sort"          # si ya llegan ordenadas, no hace falta la tabla de cuentas
            if tipo == "Sort": h = self.ordena(h, por)
            vis = [limpia(k) for k in claves] if primera else claves
            attrs = [col(escribe(f), X.Id(), f.t) for f in crudas] if fin else [col(b.v[0], X.Id(), b.t) for b in bufs(crudas)]
            m = dict(zip(crudas, attrs))
            res = [e.cambia(lambda x: m.get(x, x) if x.op == "agr" else x) for e in resultado] if fin else sale
            def campos(f): return [_entra(f), _n(f"Keys", vis), _n("Functions", funs), _n("Aggregate Attributes", attrs), _n("Results", res)]
            rep = [r for r in h.reparto if all(any(k == c for c in sale) for k in r[0])]
            r = F(tipo + "Aggregate", [h], sale, f"{tipo}Aggregate({'key' if tipo == 'Sort' else 'keys'}={lista(vis)}, functions={lista(funs)})", campos, tipo == "Hash" or tipo == "Sort" and not claves, rep, h.orden if tipo == "Sort" else [])
            r.final = f", output={lista(sale)})"
            r.parcial = primera and not fin          # la primera vuelta trabaja con lo que haya en cada particion: no pide que las filas esten juntas
            return r
        fin = [salida(e) for e in p.lista]
        def ultimo(h, grupos, primera=False): return pieza(h, ks, grupos, fin, True, primera, p.lista)
        if distintas:
            ds = distintas[0].h
            if any(f.h != ds for f in distintas): raise Raro("varios distinct")
            ds = [d for d in ds if d not in ks]
            if any(d.op != "col" for d in ds): raise Raro("distinct de una expresion")
            h = pieza(h, ks + ds, [("partial_", normales)], ks + ds + bufs(normales), primera=True)
            h = pieza(self.agrupado(h, ks + ds), ks + ds, [("merge_", normales)], ks + ds + bufs(normales))
            h = pieza(h, ks, [("merge_", normales), ("partial_", distintas)], ks + bufs(normales + distintas))
            return ultimo(self.agrupado(h, ks), [("", normales + distintas)])
        if h.nombre == "Range" and ks and self.juntas(h, ks): h.sin_mover = True
        if self.es_una(h) or ks and self.juntas(h, ks): return ultimo(h, [("", fs)], True)
        h = pieza(h, ks, [("partial_", fs)], ks + bufs(fs), primera=True)
        return ultimo(self.agrupado(h, ks), [("", fs)])

    # ------------------------------------------------------------ Juntar dos tablas
    def _join(self, p):
        from pyspark.sql._unir import _tope
        ia, ib = ({c.v[1] for c in h.sale} for h in p.h)
        a, b, resto = [], [], []
        sin_nulos = p.tipo == "anti" and p.cond is not None and p.cond.op == "bin" and p.cond.v == "OR" and p.cond.h[1].op == "fn" and p.cond.h[1].v == "isnull" and p.cond.h[1].h[0] == p.cond.h[0]          # viene de un NOT IN
        for c in ([p.cond.h[0]] if sin_nulos else partes(p.cond)) if p.cond else []:
            if c.op == "bin" and c.v == "=" and c.h[0].cols() and c.h[1].cols():
                i, d = ({x.v[1] for x in s.cols()} for s in c.h)
                if i <= ia and d <= ib: a.append(c.h[0]); b.append(c.h[1]); continue
                if i <= ib and d <= ia: a.append(c.h[1]); b.append(c.h[0]); continue
            resto.append(c)
        tope, tams, t = _tope(self.conf), [tamano(h) for h in p.h], p.tipo
        vale = t in ("inner", "cross", "right"), t in ("inner", "cross", "left", "semi", "anti")
        def elige(quien): return None if not any(quien) else (1 if tams[1] <= tams[0] else 0) if all(quien) else 0 if quien[0] else 1
        pistas = p.pistas or (None, None)
        def dice(q): return [x == q for x in pistas]
        pide_todos = "shuffle_replicate_nl" in pistas and t in ("inner", "cross") and not (a and "merge" in pistas)
        hash_ = None
        if a:          # el orden en que mira Spark: las pistas (broadcast, merge, shuffle_hash y todas con todas) y, si ninguna vale, los tamanos
            vale_hash = t in ("inner", "cross", "left", "right", "full"), True
            lado = elige([v and q for v, q in zip(vale, dice("broadcast"))])
            if lado is None and "merge" not in pistas:
                hash_ = elige([v and q for v, q in zip(vale_hash, dice("shuffle_hash"))])
                if hash_ is None and not pide_todos:
                    lado = elige([v and s <= tope for v, s in zip(vale, tams)])
                    if lado is None and str(self.conf.get("spark.sql.join.preferSortMergeJoin", True)).lower() == "false":          # solo si cabe a trozos y es mucho menor que la otra
                        hash_ = elige([v and s < tope * self.mezclas and s * 3 <= o for v, s, o in zip(vale_hash, tams, tams[::-1])])
            if sin_nulos: lado, hash_ = 1, None          # un NOT IN copia siempre la lista, ocupe lo que ocupe
        else:
            mejor = (1 if tams[1] <= tams[0] else 0) if t in ("inner", "cross", "full") else 0 if t == "right" else 1
            def de_los(quien): return mejor if all(quien) else quien.index(True) if any(quien) else None
            lado = de_los(dice("broadcast"))
            if lado is None and not pide_todos:
                lado = de_los([s <= tope for s in tams])
                if lado is None and t not in ("inner", "cross"): lado = mejor
        izq, der = map(self.de, p.h)
        cond = _encadena(resto) if resto else None
        quita = {"left": 2, "full": 3, "right": 1}.get(t, 0)
        sale = p.sale
        def campos(f):
            return ([_n("Left keys", a), _n("Right keys", b)] if a else []) + [f"Join type: {JOINS[t]}", f"Join condition: {cond}"]
        if a and lado is not None:
            hs, ks = [izq, der], (a, b)[lado]
            hs[lado] = self.copia(hs[lado], f"HashedRelationBroadcastMode(List({self._llaves(ks, hs[lado].sale)}),{str(sin_nulos).lower()})")
            otro = hs[1 - lado]
            self._reaprovecha(p, hs, lado)
            r = F("BroadcastHashJoin", hs, sale, f"BroadcastHashJoin {lista(a)}, {lista(b)}, {JOINS[t]}, Build{('Left', 'Right')[lado]}, {cond + ', ' if cond else ''}{str(sin_nulos).lower()}, false", campos, True, otro.reparto, otro.orden)
            r.titulo = f"BroadcastHashJoin {JOINS[t]} Build{('Left', 'Right')[lado]}"
            return r
        if a and hash_ is not None:
            izq, der = self._emparejar(izq, der, a, b)
            rep = izq.reparto + der.reparto if t in ("inner", "cross") else izq.reparto if t in ("left", "semi", "anti") else der.reparto if t == "right" else []
            quieta = (der, izq)[hash_]          # la que no se guarda en la tabla de busqueda conserva su orden
            r = F("ShuffledHashJoin", [izq, der], sale, f"ShuffledHashJoin {lista(a)}, {lista(b)}, {JOINS[t]}, Build{('Left', 'Right')[hash_]}" + (f", {cond}" if cond else ""), campos, True, rep, [] if t == "full" or (t, hash_) in (("left", 0), ("right", 1)) else quieta.orden, aparte=True)
            r.titulo = f"ShuffledHashJoin {JOINS[t]} Build{('Left', 'Right')[hash_]}"
            return r
        if a and not pide_todos:
            izq, der = self._emparejar(izq, der, a, b)
            izq, der = self.ordena(izq, [_asc(k) for k in a]), self.ordena(der, [_asc(k) for k in b])
            rep = izq.reparto + der.reparto if t in ("inner", "cross") else izq.reparto if t in ("left", "semi", "anti") else der.reparto if t == "right" else []
            r = F("SortMergeJoin", [izq, der], sale, f"SortMergeJoin {lista(a)}, {lista(b)}, {JOINS[t]}" + (f", {cond}" if cond else ""), campos, True, rep, der.orden if t == "right" else [] if t == "full" else izq.orden, aparte=True)
            r.titulo = f"SortMergeJoin {JOINS[t]}"
            return r
        if lado is None:
            cond = _encadena(partes(p.cond)) if p.cond else None
            campos_ = lambda f: [f"Join type: {JOINS[t]}", f"Join condition: {cond}"]
            return F("CartesianProduct", [izq, der], sale, "CartesianProduct" + (f" {cond}" if cond else ""), campos_, titulo=f"CartesianProduct {JOINS[t]}")
        hs = [izq, der]
        hs[lado] = self.copia(hs[lado], "IdentityBroadcastMode")
        r = F("BroadcastNestedLoopJoin", hs, sale, f"BroadcastNestedLoopJoin Build{('Left', 'Right')[lado]}, {JOINS[t]}" + (f", {cond}" if cond else ""), campos, t in ("inner", "cross") or (t, lado) in (("left", 1), ("semi", 1), ("anti", 1), ("right", 0)), hs[1 - lado].reparto)
        r.titulo = f"BroadcastNestedLoopJoin {JOINS[t]} Build{('Left', 'Right')[lado]}"
        return r

    def _reaprovecha(self, p, hs, lado):
        """Sin ejecucion adaptativa, la copia que hace falta para podar se calcula primero, y el join la vuelve a usar."""
        if self.adaptativa: return
        for x in hs[1 - lado].todas():
            for c in getattr(x, "podas", ()):
                if c.v[0] is not p.h[lado] or x.subs: continue
                x.subs, x.poda = [F("SubqueryBroadcast", [hs[lado]], None, f"SubqueryBroadcast dynamicpruning#{c.v[1].n}, [{c.v[2]}], {lista(c.v[3])}, [id=#{X.Id().n}]")], c
                e = hs[lado]
                hs[lado] = F("ReusedExchange", (), e.sale, f"ReusedExchange {lista(e.sale)}, {e.texto}", lambda f: [_n("Output", f.sale)], reusa=e, mueve=True)

    def _antes(self, r):
        """Con ejecucion adaptativa, la otra tabla se dibuja entera debajo de la lectura que poda."""
        for x in r.todas():
            for c in getattr(x, "podas", ()):
                q = self.de(c.v[0]); _sin_cubos(q, False, False, True); self._antes(q)
                x.subs = [F("SubqueryAdaptiveBroadcast", [_abierto(q)], None, f"SubqueryAdaptiveBroadcast dynamicpruning#{c.v[1].n}, [{c.v[2]}], true, {c.v[0].rotulo()}, {lista(c.v[3])}")]; x.poda = c

    def _llaves(self, ks, sale):
        """La clave de la tabla que se copia: la posicion de cada columna, su tipo y si puede ser nula."""
        donde = {c.v[1]: (i, c) for i, c in enumerate(sale)}
        def una(k): return k.cambia(lambda x: E("fija", (), x.t, (f"input[{donde[x.v[1]][0]}, {x.t.simple}, {str(donde[x.v[1]][1].n).lower()}]", None)) if x.op == "col" else x)
        def txt(e): return _con_huecos(una(e))
        bits = {ByteType: 8, ShortType: 16, IntegerType: 32, LongType: 64}
        ts = [bits.get(type(k.t), 999) for k in ks]
        if sum(ts) > 64 or ts == [64]: return ", ".join(map(txt, ks))
        r = None
        for k, n in zip(ks, ts):
            c = f"cast({txt(k)} as bigint)"
            r = c if r is None else f"(shiftleft({r}, {n}) | ({c} & {(1 << n) - 1}))"
        return r

    def _emparejar(self, izq, der, a, b):
        """Los dos lados, repartidos igual. El que ya lo esta por su clave se queda quieto."""
        def suyo(h, ks):
            for r, n in h.reparto:
                sitio = [next((i for i, k in enumerate(ks) if k == x), None) for x in r]
                if r and None not in sitio and len(sitio) == len(ks): return sitio, n
            return None
        if self.es_una(izq) and self.es_una(der): return izq, der
        i, d = suyo(izq, a), suyo(der, b)
        if i and i == d: return izq, der
        quietas = [bool(x) and any(hasattr(z, "escribe") for z in h.todas()) and not any(hasattr(z, "mueve") for z in h.todas()) for x, h in ((i, izq), (d, der))]
        if any(quietas): i, d = (x if q else None for x, q in zip((i, d), quietas))          # una tabla ya guardada en cubos es la que se queda quieta
        elif (i or d) and max(x[1] for x in (i, d) if x) < self.mezclas: i = d = None
        if i and d: i, d = (i, None) if i[1] >= d[1] else (None, d)
        s, n = i or d or (range(len(a)), self.mezclas)
        return izq if i else self.por_hash(izq, [a[k] for k in s], n), der if d else self.por_hash(der, [b[k] for k in s], n)


def _con_huecos(e): return e.v[0] if e.op == "fija" and e.v[1] is None else escribe(E(e.op, [E("col", (), h.t, (_con_huecos(h), None)) for h in e.h], e.t, e.v, e.n)) if not e.h else _anida(e)
def _anida(e):
    if e.op == "cast": return f"cast({_con_huecos(e.h[0])} as {e.t.simple})"
    if e.op == "fn": return f"{e.v}({', '.join(map(_con_huecos, e.h))})"
    if e.op == "bin": return f"({_con_huecos(e.h[0])} {e.v} {_con_huecos(e.h[1])})"
    raise Raro("clave de un join")


def _hoja_suelta(p): return _hoja(p, [], p.cols)


def _huecos(f):
    """Lo que apunta cada tarea mientras agrupa: para una media, la suma y cuantas van."""
    nom, t = f.v[0], f.h[0].t
    def c(*xs): return [col(n, X.Id(), ty) for n, ty in xs]
    if nom == "count": return c(("count", LARGO))
    if nom == "sum": return c(("sum", f.t), ("isEmpty", SI_NO)) if isinstance(t, DecimalType) else c(("sum", f.t))
    if nom == "avg": return c(("sum", DecimalType(min(t.precision + 10, 38), t.scale) if isinstance(t, DecimalType) else DOBLE), ("count", LARGO))
    if nom in ("max_by", "min_by"): return c(("valueWithExtremumOrdering", t), ("extremumOrdering", f.h[1].t))
    if nom in ("max", "min"): return c((nom, t))
    if nom in ("first", "last"): return c((nom, t), ("valueSet", SI_NO))
    if nom in ("stddev", "variance"): return c(("n", DOBLE), ("avg", DOBLE), ("m2", DOBLE))
    if nom[:7] == "collect": return c(("buf", BinaryType()))
    raise Raro(nom)


# ---------------------------------------------------------------- El plan entero
def _abierto(r): return F("AdaptiveSparkPlan", [r], None, "AdaptiveSparkPlan isFinalPlan=false", lambda f: [_n("Output", f.sale), "Arguments: isFinalPlan=false"])


def fisico(p, sesion):
    """De un plan optimizado al que se ejecuta. Con la ejecucion adaptativa, si hay que mover filas el plan queda abierto (isFinalPlan=false)."""
    plan = Plan(sesion)
    r = plan.raiz(p)
    if plan.adaptativa: plan._antes(r)
    _sin_cubos(r, False, False, True)
    if any(hasattr(f, "mueve") or hasattr(f, "sin_mover") or f.nombre in _JUNTAN and any(getattr(x, "hoja", 0) and x.reparto for x in f.todas()) or f.nombre == "InMemoryTableScan" and "AdaptiveSparkPlan" in f.dentro()[1] for f in r.todas()) and plan.adaptativa:
        return _abierto(r)
    r = _a_filas(r, True)
    if str(sesion.conf.get("spark.sql.codegen.wholeStage", True)).lower() == "true": _etapas(r, None, [0])
    return r


_JUNTAN = ("HashAggregate", "SortAggregate", "ObjectHashAggregate", "SortMergeJoin", "ShuffledHashJoin", "Window")


def _sin_cubos(f, junta, movido, simple):
    """Leer por cubos solo compensa si la operacion de encima los aprovecha. Si no, los ficheros se leen como los de cualquier tabla."""
    for s in f.subs: _sin_cubos(s, False, False, True)
    if hasattr(f, "escribe"):
        if f.en_cubos and (not junta or movido and simple): f.en_cubos = False
        f.texto = f.escribe()
        return
    pide = f.nombre in _JUNTAN and not getattr(f, "parcial", False) or f.nombre in ("CartesianProduct", "GlobalLimit")
    if pide: junta, movido, simple = True, False, True
    elif hasattr(f, "mueve"): movido = True
    else: simple = simple and f.nombre in ("Sort", "Project", "Filter", *_JUNTAN)
    for h in f.h: _sin_cubos(h, junta, movido, simple)


def _a_filas(f, pide):
    """Parquet se lee por columnas; lo que viene detras trabaja por filas, asi que en medio hay una conversion."""
    lotes = getattr(f, "lotes", False)
    f.subs = [_a_filas(s, True) for s in f.subs]
    f.h = [_a_filas(h, not (lotes and f.nombre == "Union" or f.nombre == "ArrowEvalPython")) for h in f.h]
    if not lotes or not pide or f.nombre == "InMemoryTableScan" and pide == "arriba": return f
    return F("ColumnarToRow", [f], None, None, lambda g: [_entra(g)], True, f.reparto, f.orden)


def _etapas(f, dentro, cuenta):
    """Numera las etapas de codigo generado: las de abajo, antes. Las piezas seguidas que lo admiten comparten una sola funcion."""
    if not f.cod:
        for h in [*f.subs, *f.h]: _etapas(h, None, cuenta)
        return
    e = dentro or [None]
    for h in f.h: _etapas(h, None if hasattr(f, "aparte") else e, cuenta)
    if dentro is None: cuenta[0] += 1; e[0] = cuenta[0]
    f.etapa = e


def lineas(f, todo=False):
    """El plan en lineas. Con `todo`, tambien las columnas que salen de cada agregacion."""
    yo = (f"*({f.etapa[0]}) " if f.etapa else "") + (f.texto[:-1] + f.final if todo and f.final else f.texto)
    sal = [yo]
    if hasattr(f, "dentro"): sal += [("   +- " if k == 0 else "") + l for k, l in enumerate(f.dentro())]
    for s in f.subs: sal += [("   +- " if k == 0 else "      ") + l for k, l in enumerate(lineas(s, todo))]
    for i, h in enumerate(f.h):
        ls, ult = lineas(h, todo), i == len(f.h) - 1
        sal += [("+- " if ult else ":- ") + ls[0]] + [("   " if ult else ":  ") + l for l in ls[1:]]
    return sal


def con_formato(f):
    """explain("formatted"): el arbol con cada pieza numerada y, debajo, los detalles de cada una."""
    todas, subs = f.todas(), []
    for x in [*todas]:
        for s in x.subs: subs.append((x, s.h[0])); todas += s.h[0].todas()
    num = {id(x): k + 1 for k, x in enumerate(todas)}
    def arbol(x):
        sal = [f"{'* ' if x.etapa else ''}{x.titulo} ({num[id(x)]})"]
        for i, h in enumerate(x.h):
            ls, ult = arbol(h), i == len(x.h) - 1
            sal += [("+- " if ult else ":- ") + ls[0]] + [("   " if ult else ":  ") + l for l in ls[1:]]
        return sal
    calla = {id(y) for x in todas if x.nombre == "Union" and x.etapa for h in x.h[1:] for y in h.todas() if y.etapa is x.etapa}          # en una union, solo la primera rama dice su etapa
    fichas = ["\n".join([f"({num[id(x)]}) {x.nombre}" + (f" [Reuses operator id: {num[id(x.reusa)]}]" if x.nombre == "ReusedExchange" else "") + (f" [codegen id : {x.etapa[0]}]" if x.etapa and id(x) not in calla else ""), *x.campos(x)]) for x in todas]
    def parte(r): suyas = {num[id(x)] for x in r.todas()}; return "\n".join(arbol(r)) + "\n\n\n" + "\n\n".join(t for k, t in enumerate(fichas, 1) if k in suyas) + "\n\n"
    return parte(f) + ("===== Subqueries =====\n\n" + "".join(f"Subquery:{k} Hosting operator id = {num[id(x)]} Hosting Expression = {_dentro_de(x.poda)}\n{parte(s)}" for k, (x, s) in enumerate(subs, 1)) + "\n" if subs else "")


def explica(df, modo):
    """El plan, con lo que tape spark.sql.redaction.string.regex."""
    t, r = _explica(df, modo), df.sparkSession.conf.get("spark.sql.redaction.string.regex", None)
    if r is None or r.startswith("<value"): return t
    return re.sub(_regex.compilar(r), lambda m: "*********(redacted)", t)


def _explica(df, modo):
    m = modo.lower()
    if m not in _MODOS: raise IllegalArgumentException("", f"Unknown explain mode: {modo}. Accepted explain modes are 'simple', 'extended', 'codegen', 'cost', 'formatted'.")
    if m == "codegen": raise NoSimulado('explain("codegen")')
    def tramo(t, ls): return f"== {t} ==\n" + "\n".join(ls) + "\n"
    try:
        if not hasattr(df, "_opt"):          # el plan se hace una vez, la primera que se pide: lo que cambie despues en la configuracion ya no le llega
            o = optimiza(logico(df))
            df._opt = o, fisico(o, df.sparkSession)
        o, f = df._opt
        if m == "simple": return tramo("Physical Plan", lineas(f)) + "\n"
        if m == "formatted": return "== Physical Plan ==\n" + con_formato(f)
        fis = tramo("Physical Plan", lineas(f, True)).rstrip("\n")
        if m == "cost": return tramo("Optimized Logical Plan", dibuja(o, lambda p: f"{p.rotulo()}, {estadisticas(p)}")) + "\n" + fis + "\n\n"
        a = con_with(logico(df))
        ver = dibuja(a, lambda p: p.rotulo())
        esq = ", ".join(f"{f.name}: {f.dataType.simple}" for f in df.schema)
        return "\n".join([tramo("Parsed Logical Plan", df._crudo() if df._crudo else ver), tramo("Analyzed Logical Plan", [esq, *ver]), tramo("Optimized Logical Plan", dibuja(o, lambda p: p.rotulo())), fis]) + "\n"
    except SinPlan as e: raise NoSimulado(f"explain() con {e}") from None
    except Raro as e:
        if m == "simple": return "== Physical Plan ==\n" + "\n".join(df._dibujo_simple()) + "\n\n"
        raise NoSimulado(f'explain("{m}") con esta operación ({e})') from None
