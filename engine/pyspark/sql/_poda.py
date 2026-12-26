"""La poda dinámica de particiones: un join por la columna de una carpeta abre solo las carpetas que quedan en la otra tabla."""
import contextlib

from pyspark.sql import _arbol as T, _expr as X
from pyspark.sql._arbol import SI_NO, E, P, Raro, partes, suelta, y


def encendida(conf): return str(conf.get("spark.sql.optimizer.dynamicPartitionPruning.enabled", True)).lower() == "true"


def _escoge(e):
    """¿Es un filtro que suele quitar muchas filas? Una columna de sí o no, sola, no cuenta: tampoco en Spark."""
    if e.op == "bin" and e.v == "AND": return any(map(_escoge, e.h))
    if e.op == "bin" and e.v == "OR": return all(map(_escoge, e.h))
    if e.op == "no": return _escoge(e.h[0])
    return e.op in ("en", "enset", "like") or e.op == "bin" and e.v in ("=", "<", ">", "<=", ">=", "<=>") or e.op == "fn" and e.v in ("StartsWith", "EndsWith", "Contains")


def filtrada(p): return any(q.op == "filtro" and _escoge(q.cond) for q in [p, *p.rama()])


def carpeta(p, k):
    """La lectura y la columna de carpeta de la que sale la clave `k`, o None. Baja por lo que no cambia las filas de sitio."""
    if k.op == "cast": k = k.h[0]          # las carpetas de números, comparadas con otro tipo
    if k.op != "col": return None
    if p.op == "rel": return next(((p, c) for c in p.cols if c.v[1] == k.v[1] and c.v[0] in [x.name for x in getattr(p.fuente, "_carpetas", ())]), None)
    if p.op == "proy":
        e = next((e for e in p.lista if T.salida(e).v[1] == k.v[1]), None)
        return e and carpeta(p.h[0], suelta(e))
    if p.op in ("filtro", "alias", "vista", "cte", "pista", "sort", "rep", "repe") or p.op in ("agr", "vent") and any(c.op == "col" and c.v[1] == k.v[1] for c in (p.claves if p.op == "agr" else p.partes)): return carpeta(p.h[0], k)
    if p.op == "union" and carpeta(p.h[0], k): raise Raro("la poda dinámica debajo de una unión")
    if p.op == "join":
        for i, h in enumerate(p.h):
            if any(c.v[1] == k.v[1] for c in h.sale): return carpeta(h, k) if p.tipo in ("inner", "cross") or i == 0 and p.tipo in ("left", "semi", "anti") or i == 1 and p.tipo == "right" else None
    return None


def busca(tipo, hs, ks):
    """[(qué lado se poda, qué clave)] de un join: para cada clave, primero se prueba el lado izquierdo."""
    sal = []
    for i, par in enumerate(zip(*ks)):
        for lado, vale in ((0, ("inner", "semi", "right")), (1, ("inner", "semi", "left"))):
            if tipo in vale and carpeta(hs[lado], par[lado]) and filtrada(hs[1 - lado]): sal.append((lado, i)); break
    return sal


def pares(p):
    """Las claves de un join: las del lado izquierdo y las del derecho."""
    ia, ib = ({c.v[1] for c in h.sale} for h in p.h)
    a, b = [], []
    for c in partes(p.cond) if p.cond else []:
        if c.op == "bin" and c.v == "=" and c.h[0].cols() and c.h[1].cols():
            i, d = ({x.v[1] for x in s.cols()} for s in c.h)
            if i <= ia and d <= ib: a.append(c.h[0]); b.append(c.h[1])
            elif i <= ib and d <= ia: a.append(c.h[1]); b.append(c.h[0])
    return a, b


def pon(p, conf):
    """El plan optimizado con sus filtros de poda, puestos encima de la lectura de cada tabla que se puede podar."""
    if not encendida(conf): return p
    p = p.con([pon(h, conf) for h in p.h]) if p.h and any(q.op == "join" for q in p.rama()) else p
    if p.op != "join": return p
    ks, hs = pares(p), list(p.h)
    for lado, i in busca(p.tipo, p.h, ks):
        r, c = carpeta(p.h[lado], ks[lado][i])
        clave = ks[lado][i].cambia(lambda x: c if x.op == "col" else x)
        hs[lado] = _filtra(hs[lado], r, E("poda", (clave,), SI_NO, (p.h[1 - lado], X.Id(), i, ks[1 - lado])))
    return p.con(hs)


def _filtra(p, r, e):
    """El filtro `e`, justo encima de la lectura `r`, junto al que ya hubiera."""
    def es(q): return q.op == "rel" and q.cols[0].v[1] == r.cols[0].v[1] and q.fuente is r.fuente
    if es(p): return P("filtro", [p], cond=e)
    if p.op == "filtro" and es(p.h[0]): return p.con(cond=y([*partes(p.cond), e]))
    return p.con([_filtra(h, r, e) for h in p.h]) if p.h else p


@contextlib.contextmanager
def al_vuelo(conf, tipo, dfs, llaves, copiada, filas):
    """Mientras se lee la tabla grande, solo se abren las carpetas que están en `filas`, las de la tabla copiada."""
    puestas = []
    try:
        if encendida(conf) and any(getattr(f, "_carpetas", ()) for f in _lecturas(dfs[1 - copiada])):
            for d, nom, pasa in _que_abrir(tipo, dfs, llaves, copiada, filas): d._vivas = [*d._vivas, (nom, pasa)]; puestas.append(d)
        yield
    finally:
        for d in puestas: d._vivas = d._vivas[:-1]


def _lecturas(df):
    try:
        p = T.logico(df)
        return [q.fuente for q in [p, *p.rama()] if q.op == "rel"]
    except (Raro, AttributeError): return []


def _que_abrir(tipo, dfs, llaves, copiada, filas):
    from pyspark.sql._optimiza import prepara
    unen = [(k, a, b, t) for k, (a, b, t) in enumerate(llaves) if all(isinstance(x, X.Col) and not x.camino for x in (a, b))]
    try: hs = [prepara(T.logico(d)) for d in dfs]
    except Raro: return
    n = len(dfs[0].schema.fields)
    ks = [[next(c for c in hs[i].sale if c.v[1] is dfs[i].schema.ids[x.i - (n if i else 0)]) for _, *ab, _ in unen for x in [ab[i]]] for i in (0, 1)]
    grande = 1 - copiada
    todas = [q.fuente for q in [hs[grande], *hs[grande].rama()] if q.op == "rel"]
    try: podas = [(i, carpeta(hs[grande], ks[grande][i])) for lado, i in busca(tipo, hs, ks) if lado == grande]
    except Raro: return
    for i, (r, c) in podas:
        if sum(f is r.fuente for f in todas) > 1: continue          # la misma lectura sirve a dos ramas: no se toca
        _, a, b, t = unen[i]
        j = (a, b)[copiada].i - (n if copiada else 0)
        def dato(v, t=t): return v if t is None else X.convertir(v, t)
        hay = {X.igualar(dato(f[j])) for f in filas if f[j] is not None}
        yield r.fuente, c.v[0], lambda v, hay=hay, dato=dato: v is not None and X.igualar(dato(v)) in hay
