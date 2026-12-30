"""Joins y operaciones de conjuntos (intersect, subtract, exceptAll), con las reglas de nombres de Spark.

Un join con nombres de columna (on="id" o on=["id", "fecha"]) deja una sola copia de cada clave, delante. La otra copia
sigue ahi, oculta: df_derecha.id la encuentra. Un join con una condicion (a.id == b.id) deja todas las columnas de los
dos lados, y las que se llaman igual quedan ambiguas si se piden por nombre.
"""
import copy
import functools

from pyspark.errors import AnalysisException, PySparkTypeError
from pyspark.sql import _arbol as T, _disco as D, _expr as X, _poda as V
from pyspark.sql.types import ArrayType, BooleanType, MapType, NullType, StructField, StructType, VariantType

_TIPOS = {"inner": "inner", "cross": "cross", "outer": "full", "full": "full", "fullouter": "full", "left": "left",
          "leftouter": "left", "right": "right", "rightouter": "right", "semi": "semi", "leftsemi": "semi",
          "anti": "anti", "leftanti": "anti"}
_PLAN = {"inner": "Inner", "cross": "Cross", "full": "FullOuter", "left": "LeftOuter", "right": "RightOuter",
         "semi": "LeftSemi", "anti": "LeftAnti"}


def _tipo(how):
    if not isinstance(how, str): raise AssertionError("how should be a string")
    t = _TIPOS.get(how.lower().replace("_", ""))
    if t is None:
        raise AnalysisException("UNSUPPORTED_JOIN_TYPE", f"Unsupported join type '{how}'. Supported join types include: 'inner', 'outer', "
                                "'full', 'fullouter', 'full_outer', 'leftouter', 'left', 'left_outer', 'rightouter', 'right', 'right_outer', "
                                "'leftsemi', 'left_semi', 'semi', 'leftanti', 'left_anti', 'anti', 'cross'.")
    return t


def _es_tabla(o):
    from pyspark.sql._nucleo import DataFrame
    if not isinstance(o, DataFrame): raise AttributeError(f"'{type(o).__name__}' object has no attribute '_jdf'")


def join(self, other, on=None, how=None):
    """Como en PySpark: on puede ser un nombre, una lista de nombres, una condicion o una lista de condiciones (se unen con &)."""
    from pyspark.sql._nucleo import Column
    _es_tabla(other)
    if on is not None and not isinstance(on, list): on = [on]
    claves = cond = None
    if on is not None:
        if isinstance(on[0], str):
            if not all(isinstance(c, str) for c in on): raise PySparkTypeError("NOT_ITERABLE", "Column is not iterable.")
            claves = on
        else:
            if not isinstance(on[0], Column): raise AssertionError("on should be Column or list of Column")
            cond = functools.reduce(lambda a, b: a & b, on)._e
    tipo = "inner" if on is None and how is None else _tipo("inner" if how is None else how)
    return _unir(self, other, tipo, claves or [], cond)


def crossJoin(self, other):
    _es_tabla(other)
    return _unir(self, other, "cross", [], None)


def _partes_y(e):
    if isinstance(e, X.Logica) and e.op == "AND": return _partes_y(e.hijos[0]) + _partes_y(e.hijos[1])
    return [e]


def _autojoin(izq, der, cond):
    """df.join(df, ...): las columnas repetidas de la derecha estrenan identidad. Como Spark, a.id == a.id se entiende
    como «la izquierda con la derecha»; cualquier otra referencia a esas columnas es ambigua."""
    vistos = set(izq.schema.ids)
    dobles = [x for x in der.schema.ids if x in vistos]
    if not dobles: return der, cond, frozenset()
    nuevos = {x: X.Id() for x in dobles}
    esq = StructType(der.schema.fields)
    esq.ids, esq.quals, esq.dobles = [nuevos.get(x, x) for x in der.schema.ids], der.schema.quals, der.schema.dobles
    d = der._derivado(esq, der._partes, "Project (columnas renombradas por el autojoin)")
    d._pista, d._pide = der._pista, lambda ids: der._podar(d._del_padre(ids))
    d._baja, d._tam = lambda cs: {der: cs}, der._tam
    if der._reparto: d._reparto = ([nuevos.get(x, x) for x in der._reparto[0]], der._reparto[1])
    d._es(lambda: T.renueva(T.logico(der), {**{i: i for i in der.schema.ids if i not in nuevos}, **nuevos}))
    dobles = frozenset(dobles)

    hechas = set()

    def por_nombre(c, t):
        k = X.indice(c.n, t.schema)
        c = X.Col(t.columns[k], True, t.schema.ids[k])
        hechas.add(id(c))
        return c

    def cambia(e):
        if isinstance(e, X.Comp) and e.op in ("=", "<=>") and all(isinstance(h, X.Col) and h.ident in dobles for h in e.hijos) \
                and e.hijos[0].ident is e.hijos[1].ident:
            c = copy.copy(e)
            c.hijos = (por_nombre(e.hijos[0], izq), por_nombre(e.hijos[1], d))
            return c
        if not e.hijos: return e
        c = copy.copy(e)
        c.hijos = tuple(map(cambia, e.hijos))
        return c
    if cond is not None:
        cond = cambia(cond)
        malas = [c.n for c in cond.cols() if c.ident in dobles and id(c) not in hechas]
        if malas: raise X.ambigua_propia(malas)
    return d, cond, dobles


def _juntas(izq, der, tipo):
    """Esquema de todas las columnas de los dos lados. En un join externo, el lado que puede faltar admite nulos."""
    def campos(d, nulo): return [StructField(f.name, f.dataType, f.nullable or nulo, f.metadata) for f in d.schema]
    esq = StructType(campos(izq, tipo in ("right", "full")) + campos(der, tipo in ("left", "full")))
    esq.ids = izq.schema.ids + der.schema.ids
    if izq.schema.quals or der.schema.quals:
        esq.quals = (izq.schema.quals or [None] * len(izq.columns)) + (der.schema.quals or [None] * len(der.columns))
    return esq


def _sin_usar(n, d, lado):
    raise AnalysisException("UNRESOLVED_USING_COLUMN_FOR_JOIN", f"USING column {X._sql(X._partir(n))} cannot be resolved on the {lado} side "
                            f"of the join. The {lado}-side columns: [{', '.join(f'`{c}`' for c in sorted(d.columns))}].", "42703")


def _unir(izq, der, tipo, claves, cond):
    from pyspark.sql import _flujos as Fl
    from pyspark.sql._nucleo import DataFrame, con_modo
    der, cond, dobles = _autojoin(izq, der, cond)
    nl, nr = len(izq.columns), len(der.columns)
    junta = _juntas(izq, der, tipo)
    pares = []
    if claves:          # USING: la primera columna de cada lado con ese nombre
        def busca(n, d): return next((k for k, c in enumerate(d.columns) if c.lower() == n.lower()), None)
        ki = [busca(n, izq) for n in claves]
        for n, k in zip(claves, ki):
            if k is None: _sin_usar(n, izq, "left")
        kd = [busca(n, der) for n in claves]
        for n, k in zip(claves, kd):
            if k is None: _sin_usar(n, der, "right")
        pares = list(zip(ki, kd))
        cond = functools.reduce(lambda a, b: X.Logica("AND", a, b), [X.Comp("=", X.Col(izq.columns[a], True, izq.schema.ids[a]),
                                X.Col(der.columns[b], True, der.schema.ids[b])) for a, b in pares])
    lig = None
    if cond is not None:
        if cond.agregada():
            raise AnalysisException("UNSUPPORTED_EXPR_FOR_OPERATOR", "The query operator Join contains one or more unsupported expressions.\n"
                                    "Consider to rewrite it to avoid window functions, aggregate functions, and generator functions in the WHERE clause.\n"
                                    f"Invalid expressions: [{', '.join(a.nombre() for a in cond.agregadas())}]", "42K0E")
        lig = cond.ligar(junta)
        if malas := lig.ventanas():
            raise AnalysisException("UNSUPPORTED_EXPR_FOR_OPERATOR", "The query operator Join contains one or more unsupported expressions.\n"
                                    "Consider to rewrite it to avoid window functions, aggregate functions, and generator functions in the WHERE clause.\n"
                                    f"Invalid expressions: [{', '.join(v.nombre() for v in malas)}]", "42K0E")
        if not isinstance(lig.t, (BooleanType, NullType)):
            raise AnalysisException("JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE", f'The join condition "{lig.nombre()}" has the invalid type '
                                    f'"{lig.t.sql}", expected "BOOLEAN".', "42K0E")
    # Las igualdades entre una expresion de cada lado sirven para buscar por clave en vez de probar todas las parejas
    llaves = []
    for e in _partes_y(lig) if lig is not None else []:
        if not isinstance(e, X.Comp) or e.op != "=": continue
        lados = [{c.i >= nl for c in h.cols()} for h in e.hijos]
        if lados[0] == {False} and lados[1] == {True}: a, b = e.hijos
        elif lados[0] == {True} and lados[1] == {False}: b, a = e.hijos
        else: continue
        ta, tb = a.t if hasattr(a, "t") else a.tipo(junta), b.t if hasattr(b, "t") else b.tipo(junta)
        if ta == tb or X.es_num(ta) and X.es_num(tb): llaves.append((a, b, None if ta == tb else X.comun(ta, tb)))
    hueco_i, hueco_d = (None,) * nl, (None,) * nr
    ansi = X.Modo.ansi

    def clave(f, cual):
        sal = []
        for a, b, t in llaves:
            v = (a if cual == 0 else b).ev(f)
            if v is None: return None
            sal.append(X.igualar(v if t is None else X.convertir(v, t)))
        return tuple(sal)

    def repartidas(d, cual):
        """Las filas de un lado, en la particion que les toca por su clave."""
        s, ts = [[] for _ in range(n)], [t or (a, b)[cual].t for a, b, t in llaves]
        for f in (f for p in d._partes() for f in p):
            x = hueco_i + f if cual else f + hueco_d
            vs = [(a, b)[cual].ev(x) for a, b, _ in llaves]
            s[D.resumen([v if t is None or v is None else X.convertir(v, t) for v, (_, _, t) in zip(vs, llaves)], ts) % n].append(f)
        return s

    def cruzar():
        todas = lambda d: [f for p in d._partes() for f in p]
        if difunde and lado == "Right" and tipo in ("inner", "left", "semi", "anti", "cross"):          # la otra tabla no se mueve
            R = todas(der)
            with V.al_vuelo(izq.sparkSession.conf, tipo, (izq, der), llaves, 1, R): return [cruza(p, R) for p in izq._partes()]
        if difunde and lado == "Left" and tipo in ("inner", "right", "cross"):
            L = todas(izq)
            with V.al_vuelo(izq.sparkSession.conf, tipo, (izq, der), llaves, 0, L): return [cruza(L, p) for p in der._partes()]
        if llaves and not difunde and (not izq._adaptativa() or mueve != (True, True)):
            ps = [repartidas(d, k) if mueve[k] else d._partes() for k, d in enumerate((izq, der))]
            if len(ps[0]) == len(ps[1]): return [cruza(*p) for p in zip(*ps)]
        return [cruza(todas(izq), todas(der))]

    def cruza(L, R):
        indice = None
        if llaves:
            indice = {}
            for j, r in enumerate(R):
                k = clave(hueco_i + r, 1)
                if k is not None: indice.setdefault(k, []).append(j)
        sal, usadas = [], set()
        for l in L:
            if indice is None: cands = range(len(R))
            else:
                k = clave(l + hueco_d, 0)
                cands = [] if k is None else indice.get(k, [])
            si = [j for j in cands if lig is None or lig.ev(l + R[j]) is True]
            if tipo == "semi":
                if si: sal.append(l)
                continue
            if tipo == "anti":
                if not si: sal.append(l)
                continue
            sal += [l + R[j] for j in si]
            usadas.update(si)
            if not si and tipo in ("left", "full"): sal.append(l + hueco_d)
        if tipo in ("right", "full"): sal += [hueco_i + r for j, r in enumerate(R) if j not in usadas]
        return sal

    def fn(): return con_modo(ansi, cruzar)
    nombres = lambda ks, d: ", ".join(d.columns[k] for k in ks)
    if pares: op = f"[{nombres([a for a, _ in pares], izq)}], [{nombres([b for _, b in pares], der)}], {_PLAN[tipo]}"
    else: op = f"{_PLAN[tipo]}" + (f", {cond.nombre()}" if cond is not None else "")
    copia_i, copia_d = izq._pista == "broadcast", der._pista == "broadcast"
    difunde = copia_d or copia_i and tipo not in ("left", "semi", "anti", "full")
    lado = "Right" if copia_d or not difunde else "Left"
    otra = {izq._pista, der._pista} & {"merge", "shuffle_hash", *(["shuffle_replicate_nl"] if tipo == "inner" else [])}
    if llaves and not difunde and not otra:          # sin pistas, se copia la mas pequeña si cabe: hasta 10 MB, salvo que se diga otra cosa
        tope = _tope(izq.sparkSession.conf)
        caben = [l for l, t, no in (("Right", der._tam, ("right", "full")), ("Left", izq._tam, ("left", "semi", "anti", "full"))) if t <= tope and tipo not in no]
        if caben: difunde, lado = True, min(caben, key={"Right": der._tam, "Left": izq._tam}.get)
    if llaves: nombre = ("BroadcastHashJoin " if difunde else "SortMergeJoin ") + op + (f", Build{lado}" if difunde else "")
    else: nombre = ("BroadcastNestedLoopJoin BuildRight, " + op) if difunde or tipo != "inner" and tipo != "cross" else "CartesianProduct" + (f" {cond.nombre()}" if cond is not None else "")

    cols = [[a.nombre() for a, _, _ in llaves], [b.nombre() for _, b, _ in llaves]]
    n, mueve = _sin_mover(izq, der, llaves, nl) if llaves and not difunde else (0, (False, False))

    def plan():
        lados = []
        for k, d in enumerate((izq, der)):
            p = d._con_cubos(bool(llaves) and not difunde and not mueve[k])
            if llaves and not difunde:
                if mueve[k]: p = _encima(f"Exchange hashpartitioning({', '.join(cols[k])}, {n})", p)
                p = _encima(f"Sort [{', '.join(c + ' ASC NULLS FIRST' for c in cols[k])}], false", p)
            elif difunde and lado == ("Left", "Right")[k]: p = _encima("BroadcastExchange HashedRelationBroadcastMode", p)
            lados.append(p)
        a, b = lados
        return [nombre, ":- " + a[0]] + [":  " + x for x in a[1:]] + ["+- " + b[0]] + ["   " + x for x in b[1:]]
    esq = izq.schema if tipo in ("semi", "anti") else junta
    r = Fl.junta(_de_dos(DataFrame(izq.sparkSession, esq if esq is junta else _copia(esq), fn, izq._stages + der._stages, plan, izq), izq, der), izq, der, ("join", tipo))
    if izq._fl and der._fl:
        from pyspark.sql import _cruces
        _cruces.unir(r, izq, der, tipo, lig, llaves, junta, ansi)
    r._es(lambda: T.cruce(izq, der, tipo, lig))
    usa = {junta.ids[c.i] for c in lig.cols()} if lig is not None else set()

    def pide(ids):           # de cada lado, lo que le pidan y lo que usa la condicion
        ids = None if ids is None else ids | usa
        izq._podar(None if ids is None else {k for k in izq.schema.ids if k in ids})
        der._podar(None if ids is None else {k for k in der.schema.ids if k in ids})
    r._pide = pide

    def baja(cs):          # los filtros que solo miran un lado, a ese lado; y ninguna clave nula puede encontrar pareja
        a, b = [], []
        for e in cs + (D.partes_y(lig) if lig is not None and tipo in ("inner", "cross") else []):
            si = {c.i >= nl for c in e.cols()}
            if si == {False} and tipo not in ("right", "full"): a.append(e)
            if si == {True} and tipo in ("inner", "cross", "right"): b.append(D.desplazar(e, nl))
        for x, y, _ in llaves:
            if isinstance(x, X.Col) and not x.camino and tipo in ("inner", "right", "semi"): a.append(_no_nula(x))
            if isinstance(y, X.Col) and not y.camino and tipo in ("inner", "left", "semi", "anti"): b.append(D.desplazar(_no_nula(y), nl))
        return {izq: a, der: b}
    r._baja, r._tam = baja, izq._tam * der._tam
    if llaves and not difunde and tipo in ("inner", "left", "semi", "anti") and all(isinstance(a, X.Col) and not a.camino for a, _, _ in llaves):
        r._reparto = ([izq.schema.ids[a.i] for a, _, _ in llaves], n)
    if pares and tipo in ("semi", "anti"):   # Spark pone tambien aqui la clave delante, sin copias ocultas
        usadas = [a for a, _ in pares]
        r = r._proyectar([X.Col(r.columns[k], True, r.schema.ids[k]) for k in usadas + [k for k in range(nl) if k not in usadas]])
    elif pares:
        r = _con_una_clave(r, izq, der, tipo, pares, nl)
    if pares: r._escrito(lambda: f"'Join UsingJoin({_PLAN[tipo]}, [{', '.join(claves)}])", izq, der)
    r.schema.dobles = r.schema.dobles | dobles | izq.schema.dobles | der.schema.dobles
    return r


def _encima(op, p): return [op, "+- " + p[0]] + ["   " + x for x in p[1:]]


def _no_nula(c):
    e = X.NoNulo(c)
    e.t = X.BOOL
    return e


def _tope(conf):
    """spark.sql.autoBroadcastJoinThreshold en bytes."""
    from pyspark.sql._nucleo import en_bytes
    n = en_bytes(conf.get("spark.sql.autoBroadcastJoinThreshold", 10 << 20))
    return n if n and n > 0 else -1


def _sin_mover(izq, der, llaves, nl):
    """En cuantas particiones se hace el join y que lados hay que mover. Si una tabla ya esta repartida por la clave, se queda quieta."""
    def suyo(d, k, resta):
        if d._reparto is None: return None
        ids = [d.schema.ids[l[k].i - resta] if isinstance(l[k], X.Col) and not l[k].camino else None for l in llaves]
        sitio = [next((i for i, y in enumerate(ids) if y is x), None) for x in d._reparto[0]]
        return (sitio, d._reparto[1]) if None not in sitio and len(sitio) == len(ids) and all(t is None for *_, t in llaves) else None
    a, b = suyo(izq, 0, 0), suyo(der, 1, nl)
    if (a or b) and max(x[1] for x in (a, b) if x) < izq._mezclas() and not any(d._reparto and len(d._reparto) > 2 for d in (izq, der)): return izq._mezclas(), (True, True)
    if a and b: return max(a[1], b[1]), (a != b and a[1] < b[1], a != b and a[1] >= b[1])
    if a or b: return (a or b)[1], (not a, not b)
    return izq._mezclas(), (True, True)


def _copia(esq):
    c = StructType(esq.fields)
    c.ids, c.quals, c.dobles = esq.ids, esq.quals, esq.dobles
    return c


def _con_una_clave(r, izq, der, tipo, pares, nl):
    """Join con nombres: la clave una sola vez y delante. Las dos copias originales quedan ocultas detras."""
    def col(k): return X.Col(r.columns[k], True, r.schema.ids[k])
    claves = []
    for a, b in pares:
        if tipo == "right": claves.append(col(nl + b))
        elif tipo == "full": claves.append(X.Alias(X.Union([col(a), col(nl + b)]), izq.columns[a]))
        else: claves.append(col(a))
    usadas_i, usadas_d = {a for a, _ in pares}, {b for _, b in pares}
    resto = [col(k) for k in range(nl) if k not in usadas_i] + [col(nl + k) for k in range(len(der.columns)) if k not in usadas_d]
    v = r._proyectar(claves + resto)
    v._usando, v._todas = True, r          # r tiene tambien las copias ocultas de la clave
    return v


# ---------------------------------------------------------------- Operaciones de conjuntos
_ORDINAL = ["first", "second", "third"]


def _comun(a, b):
    if a == b: return a
    if isinstance(a, ArrayType) and isinstance(b, ArrayType):
        t = _comun(a.elementType, b.elementType)
        return t and ArrayType(t, a.containsNull or b.containsNull)
    if isinstance(a, (ArrayType, MapType, StructType)) or isinstance(b, (ArrayType, MapType, StructType)):
        return a if isinstance(b, NullType) else b if isinstance(a, NullType) else None
    return X.comun(a, b)


def sin_mapas(campos):
    """Dos mapas no se pueden comparar, asi que no sirven para quitar repetidos."""
    for f in campos:
        for clase, n in ((MapType, "MAP"), (VariantType, "VARIANT")):
            if X.con_tipo(f.dataType, clase):
                raise AnalysisException(f"UNSUPPORTED_FEATURE.SET_OPERATION_ON_{n}_TYPE", f"The feature is not supported: Cannot have {n} type columns in a set operation (INTERSECT, EXCEPT, etc.), but "
                                        f'the type of column `{f.name}` is "{f.dataType.sql}".', "0A000")


def tipos_comunes(a, b, op):
    _es_tabla(b)
    if len(a.columns) != len(b.columns):
        raise AnalysisException("NUM_COLUMNS_MISMATCH", f"{op} can only be performed on inputs with the same number of columns, but the "
                                f"first input has {len(a.columns)} columns and the second input has {len(b.columns)} columns.", "42826")
    ts = []
    for k, (x, y) in enumerate(zip(a.schema, b.schema)):
        t = _comun(x.dataType, y.dataType)
        if t is None:
            n = _ORDINAL[k] if k < 3 else f"{k + 1}th"
            raise AnalysisException("INCOMPATIBLE_COLUMN_TYPE", f"{op} can only be performed on tables with compatible column types. The {n} "
                                    f'column of the second table is "{y.dataType.sql}" type which is not compatible with '
                                    f'"{x.dataType.sql}" at the same column of the first table..', "42825")
        ts.append(t)
    return ts


def _conjunto(a, b, op, quedan, ambos_nulos):
    """quedan(filas_a, cuenta_b) elige las filas de a. Los valores se comparan ya convertidos al tipo comun, y NaN es igual a NaN."""
    from pyspark.sql import _flujos as Fl
    from pyspark.sql._nucleo import DataFrame, con_modo
    ts = tipos_comunes(a, b, op)
    sin_mapas(a.schema)
    esq = StructType([StructField(x.name, t, x.nullable and (y.nullable or not ambos_nulos)) for x, y, t in zip(a.schema, b.schema, ts)])
    esq.ids = [i if x.dataType == t else X.Id() for i, x, t in zip(a.schema.ids, a.schema, ts)]
    esq.quals = a.schema.quals
    ansi = X.Modo.ansi

    def filas(d): return [tuple(X.igualar(X.convertir(v, t)) for v, t in zip(f, ts)) for p in d._partes() for f in p]

    def fn():
        def todo():
            cuenta = {}
            for f in filas(b): cuenta[f] = cuenta.get(f, 0) + 1
            return [quedan(filas(a), cuenta)]
        return con_modo(ansi, todo)

    def plan():
        x, y = a._plan(), b._plan()
        return [op.title().replace(" ", ""), ":- " + x[0]] + [":  " + z for z in x[1:]] + ["+- " + y[0]] + ["   " + z for z in y[1:]]
    return Fl.junta(_de_dos(DataFrame(a.sparkSession, esq, fn, a._stages + b._stages, plan, a), a, b), a, b, ("conjunto", op.title()))


def _de_dos(r, a, b):
    """Una tabla que sale de otras dos: necesita todas sus columnas, y sus filas ya no son de un fichero."""
    def pide(_): a._podar(); b._podar()
    r._pide, r._con_meta, r._mez, r._tam = pide, False, True, a._tam + b._tam
    return r


def _distintas(fs, si):
    vistas = {}
    for f in fs:
        if si(f): vistas.setdefault(f, f)
    return list(vistas)


def intersect(self, other):
    return _conjunto(self, other, "INTERSECT", lambda fs, c: _distintas(fs, lambda f: f in c), True)


def subtract(self, other):
    return _conjunto(self, other, "EXCEPT", lambda fs, c: _distintas(fs, lambda f: f not in c), False)


def _con_cuenta(fs, c, quedarse):
    """Filas repetidas: cada una de b «se come» una de a."""
    c, sal = dict(c), []
    for f in fs:
        hay = c.get(f, 0) > 0
        if hay: c[f] -= 1
        if hay == quedarse: sal.append(f)
    return sal


def intersectAll(self, other):
    return _conjunto(self, other, "INTERSECT ALL", lambda fs, c: _con_cuenta(fs, c, True), True)


def exceptAll(self, other):
    return _conjunto(self, other, "EXCEPT ALL", lambda fs, c: _con_cuenta(fs, c, False), False)
