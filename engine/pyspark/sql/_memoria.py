"""cache(), persist() y unpersist(): lo que hay guardado y quien lo aprovecha.

Como Spark, se reconoce por el plan y no por el objeto: otra tabla que haga lo mismo tambien lee lo guardado, y si una de ellas
hace unpersist(), se pierde para todas. Una tabla cuyo plan no se sepa escribir solo se reconoce a si misma.
"""
import contextlib
import re

from pyspark.sql._arbol import PROPIAS, Raro, _HOJA, hojas, logico

GUARDADAS = []          # lo comparten todas las sesiones, como en Spark


class Guardada:
    def __init__(self, df, nivel, nombre):
        self.df, self.nivel, self.nombre, self.clave, self.datos = df, nivel, nombre, _clave_de(df), None
        self.antes = list(GUARDADAS)          # lo que ya habia: de ahi lee esta tabla cuando se llena


# ---------------------------------------------------------------- Cuando dos tablas son la misma
_EXTRAS = {"proy": (), "filtro": (), "agr": (), "dist": (), "union": (), "dedup": (), "sort": ("todo",), "gl": ("n",), "ll": ("n",), "join": ("tipo",), "rep": ("n", "mezcla"), "repe": ("n",), "vent": (),
           "muestra": ("a", "b", "semilla"), **{k: () for k in PROPIAS}}
_VUELTA = {">": "<", ">=": "<="}


def _expr(e, num):
    """Una expresion sin nombres: las columnas, por orden de aparicion, y lo que se puede escribir en cualquier orden, siempre en el mismo."""
    if e.op == "col": return "col", num.setdefault(e.v[1], len(num))
    if e.op == "alias": r = "alias", _expr(e.h[0], num); num.setdefault(e.v[1], len(num)); return r
    if e.op == "udf": return e.op, *map(repr, e.v[:4]), *(_expr(h, num) for h in e.h)
    if e.op == "consulta": raise Raro("subconsulta")
    if e.op == "bin":
        a, b = (_expr(h, num) for h in e.h)
        if e.v in ("AND", "OR"): return e.v, *sorted({x for h in (a, b) for x in (h[1:] if h[0] == e.v else [h])}, key=repr)
        if e.v in _VUELTA: return _VUELTA[e.v], b, a
        return e.v, *(sorted((a, b), key=repr) if e.v in ("=", "+", "*") else (a, b))
    return e.op, repr(e.v), e.t.simple if e.t is not None else "", *(_expr(h, num) for h in e.h)


def _plan(p, num):
    if p.op in ("alias", "vista", "cte", "pista"): return _plan(p.h[0], num)
    if p.op == "proy" and all(e.op == "col" for e in p.lista) and [e.v for e in p.lista] == [e.v for e in p.h[0].sale]: return _plan(p.h[0], num)          # no cambia nada
    if p.op in _HOJA:
        if p.op == "rel":
            f = p.fuente
            if p.fmt == "python": que = p.fmt, id(f)          # una fuente propia: solo vale la misma lectura, no otra igual
            else: que = p.fmt, tuple(getattr(f, "_rutas", None) or [p.nombre or id(f)]), repr(sorted(f._o.items(), key=str)), getattr(f, "_v", None)
        elif p.op == "rango": que = p.a, p.b, p.paso, p.n
        elif p.op == "rdd" and p.dfs: que = id(p.dfs[0])
        else: raise Raro(p.op)
        for c in p.cols: num.setdefault(c.v[1], len(num))
        return p.op, que, tuple((c.v[0], c.t.simple) for c in p.cols)
    if p.op not in _EXTRAS: raise Raro(p.op)
    hijos = tuple(_plan(h, num) for h in p.h)
    if p.op in PROPIAS:
        r = p.op, hijos, *(tuple(_expr(e, num) for e in p.__dict__.get(k) or ()) for k in ("claves", "claves2")), _expr(p.fun, num), tuple((c.v[0], c.t.simple) for c in p.cols)
        for c in p.cols: num.setdefault(c.v[1], len(num))
        return r
    return p.op, tuple(getattr(p, k) for k in _EXTRAS[p.op]), hijos, *(tuple(_expr(e, num) for e in p.__dict__.get(k) or ()) for k in ("claves", "lista", "partes", "ords", "exs")), p.__dict__.get("cond") and _expr(p.cond, num)


def _clave_de(df):
    if df._firma is False:
        try: df._firma = _plan(logico(df), {})
        except Raro: df._firma = None
    return df._firma


def busca(df):
    """Lo guardado que sirve para esta tabla, o None."""
    if not GUARDADAS: return None
    if g := next((g for g in GUARDADAS if g.df is df), None): return g
    k = _clave_de(df)
    return next((g for g in GUARDADAS if g.clave == k), None) if k is not None else None


# ---------------------------------------------------------------- Guardar y soltar
def guarda(df, nivel, nombre=None):
    """Si ya esta, se queda como estaba, tambien su nivel: Spark solo avisa en el registro."""
    if g := busca(df): return g
    g = Guardada(df, nivel, nombre)
    GUARDADAS.append(g)
    return g


def _fuera(g):
    if g in GUARDADAS: GUARDADAS.remove(g)
    for o in GUARDADAS:          # las que salian de ella y aun no se han llenado tendran que calcularlo todo
        if o.datos is None and g in o.antes: o.antes.remove(g)


def suelta(df):
    if g := busca(df): _fuera(g)


def suelta_todo(): GUARDADAS.clear()


@contextlib.contextmanager
def como_al_guardar(g):
    """Dentro solo existe lo que ya estaba guardado cuando se guardo esta."""
    ahora = GUARDADAS[:]
    GUARDADAS[:] = g.antes
    try: yield
    finally: GUARDADAS[:] = ahora


# ---------------------------------------------------------------- Cuando cambian los datos de debajo
def _lecturas(df):
    from pyspark.sql._ficheros import _origenes
    try: return [h.fuente for h in hojas(logico(df)) if h.op == "rel"]
    except Raro: return list(_origenes(df))


def _bajo(f, ruta):
    from pyspark.sql._ficheros import _con_file
    r = _con_file(ruta)
    return any(x == r or x.startswith(r + "/") or r.startswith(x + "/") for x in getattr(f, "_rutas", ()))


def cambia(ruta):
    """Spark acaba de escribir en esta carpeta: lo guardado que sale de ella se calcula otra vez, con la lista de ficheros al dia."""
    from pyspark.sql._ficheros import listar
    for g in GUARDADAS:
        for f in _lecturas(g.df):
            if not _bajo(f, ruta): continue
            g.datos = None
            if ficha := getattr(f, "_ficha", None): f._fs = ficha.ficheros()
            else: f._fs = listar([re.sub(r"^file:(/(?=\w:/))?", "", r) for r in f._rutas], f._o)


def cambia_delta(ruta):
    """Una version nueva de una tabla Delta. Lo que pedia una version concreta sigue valiendo."""
    for g in GUARDADAS:
        if any(getattr(f, "_v", 0) is None and f._diario.ruta == ruta for f in _lecturas(g.df)): g.datos = None


def borra(ruta):
    """La tabla de esta carpeta ya no existe."""
    for g in [g for g in GUARDADAS if any(_bajo(f, ruta) for f in _lecturas(g.df))]: _fuera(g)


def quita_vista(antes, nueva=None):
    """Al borrar una vista, o al cambiarla por otra distinta, se pierde lo que se habia guardado con ella."""
    if antes is not None and GUARDADAS and (nueva is None or _clave_de(antes) != _clave_de(nueva)): suelta(antes)
