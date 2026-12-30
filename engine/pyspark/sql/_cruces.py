"""Joins entre dos flujos: cada lado recuerda sus filas, por si la pareja llega más tarde.

Lo que se puede olvidar sale de la condición: si dice hasta cuándo puede llegar una pareja (`hc <= hp + INTERVAL 15 MINUTES`) y los dos lados
llevan marca de agua, pasado ese momento la fila se olvida. En un join externo, es entonces cuando sale sin pareja.
"""
import datetime as dt

from pyspark.sql import _expr as X, _fechas, _tiempo as T
from pyspark.sql._disco import partes_y
from pyspark.sql.types import TimestampNTZType, TimestampType

LARGO = {"inner": "Inner", "left": "LeftOuter", "right": "RightOuter", "full": "FullOuter", "semi": "LeftSemi", "anti": "LeftAnti", "cross": "Cross"}
_VUELTA = {"<": ">", "<=": ">=", ">": "<", ">=": "<="}


def _margenes(lig, nl, hi, hd, ancho):
    """De una condición como hc <= hp + 15 minutos: {0: (cuánto espera la fila de la izquierda, ¿justo?), 1: lo mismo para la derecha}. En milisegundos."""
    sal, base = {}, dt.datetime(2026, 1, 5, 12)
    for e in partes_y(lig):
        if not isinstance(e, X.Comp) or e.op not in _VUELTA: continue
        a, b = e.hijos
        lados = [{c.i for c in h.cols()} for h in (a, b)]
        if any(len(s) != 1 for s in lados): continue
        (i,), (j,) = lados
        op = e.op
        if i >= nl: a, b, i, j, op = b, a, j, i, _VUELTA[op]
        if i >= nl or j < nl: continue
        def suma(h, k):          # cuánto le añade la expresión a su columna: hp + INTERVAL 15 MINUTES son 15 minutos
            t = [h_.t for h_ in (h,)][0]
            if not isinstance(t, (TimestampType, TimestampNTZType)): return None
            f = [None] * ancho
            f[k] = base.replace(tzinfo=_fechas.UTC) if isinstance(t, TimestampType) else base
            try: return (T.numero(h.ev(tuple(f))) - T.numero(f[k])) // 1000
            except Exception: return None
        x, y = suma(a, i), suma(b, j)
        if x is None or y is None: continue
        # izquierda + x  op  derecha + y
        justo = op in ("<", ">")
        if op in (">", ">=") and j in hd: sal[0] = max(sal.get(0, (y - x, justo)), (y - x, justo))
        if op in ("<", "<=") and i in hi: sal[1] = max(sal.get(1, (x - y, justo)), (x - y, justo))
    return sal


def unir(r, izq, der, tipo, lig, llaves, junta, ansi):
    """El join de dos flujos: devuelve las filas nuevas que salen en cada lote."""
    from pyspark.sql import _flujos as Fl
    from pyspark.sql._nucleo import con_modo
    nl, nr = len(izq.columns), len(der.columns)
    hi, hd = T.de_la_marca(izq.schema), [nl + i for i in T.de_la_marca(der.schema)]
    margen = _margenes(lig, nl, hi, hd, nl + nr) if lig is not None else {}
    con_hora = next((k for k, (a, b, _) in enumerate(llaves) for c, hs in ((a, hi), (b, hd)) if isinstance(c, X.Col) and not c.camino and c.i in hs), None)          # ¿la hora con marca es una de las claves?
    olvidan = {0, 1} if con_hora is not None else set(margen) if hi and hd else set()

    class Cruce(Fl.Estado):
        def otro_lote(self, modo): return bool(olvidan)
        def sale(self, marca):
            return marca if con_hora is not None else min((marca + margen[k][0] for k in olvidan), default=marca)

    estado = Cruce([(f"field{k}", type(t or a.t).__name__) for k, (a, _, t) in enumerate(llaves)], [], "symmetricHashJoin")
    estado.previos = [m for d in (izq, der) for m in d._fl if isinstance(m, Fl.Estado)]
    nombre = LARGO[tipo]
    if tipo == "cross": estado.falla = "requirement failed: StreamingSymmetricHashJoinExec should not take Cross as the JoinType"
    elif not llaves: estado.falla = "Stream-stream join without equality predicate is not supported.;"
    for d, hs in ((izq, hi), (der, [i - nl for i in hd])):
        if len(hs) > 1 and not estado.falla: estado.falla = "[MULTIPLE_EVENT_TIME_COLUMNS] More than one event time columns are available. Please ensure there is at most one event time column per stream. event time columns: (" + ",".join(f"{d.columns[i]}#{d.schema.ids[i].n}-T{d.schema[i].metadata[T.RETRASO]}ms" for i in hs) + ") SQLSTATE: 42K09"
    malos = []
    if tipo == "anti": malos.append(Fl.No("LeftAnti joins with a streaming DataFrame/Dataset on the right are not supported;"))
    elif tipo in ("left", "right", "full", "semi"):
        if con_hora is None and not {"left": {0}, "semi": {0}, "right": {1}, "full": {0, 1}}[tipo] & set(margen):
            malos.append(Fl.No(f"Stream-stream {nombre} join between two streaming DataFrame/Datasets is not supported without a watermark in the join keys, or a watermark on the nullable side and an appropriate range condition;"))
        malos.append(Fl.No(f"{nombre} join between two streaming DataFrames/Datasets is not supported in Update output mode, only in Append output mode;", vale=lambda modo, agregada: modo != "update"))
    malos.append(Fl.No(f"{nombre} join between two streaming DataFrames/Datasets is not supported in Complete output mode, only in Append and Update output modes;", vale=lambda modo, agregada: modo != "complete"))

    propias = [[e for e in partes_y(lig) if {c.i >= nl for c in e.cols()} == {lado}] for lado in (False, True)] if lig is not None else [[], []]          # condiciones que solo miran un lado
    conserva = {0: tipo in ("left", "full"), 1: tipo in ("right", "full")}
    huecos = (None,) * nl, (None,) * nr

    def lote_():
        lote = Fl.Lote.actual
        if lote is None: Fl.no_se_puede(r)
        entero = [[f + huecos[1] for p in izq._partes() for f in p], [huecos[0] + f for p in der._partes() for f in p]]
        def juntas(a, b): return a[:nl] + b[nl:]
        (tarde, marca), antes = lote.marcas(estado), lote.historia(estado, lambda: [[], []])          # de cada lado, [fila, ¿ha tenido pareja?]
        sal, tiradas, puestas, quitadas = [], 0, 0, 0
        def clave(f, k):
            vs = [((a, b)[k].ev(f), t) for a, b, t in llaves]
            return None if any(v is None for v, _ in vs) else tuple(X.igualar(v if t is None else X.convertir(v, t)) for v, t in vs)
        nuevas = [[], []]
        for k, hs in enumerate((hi, hd)):
            for f in entero[k]:
                if hs and Fl.vencida(f[hs[0]], tarde): tiradas += 1; continue
                if clave(f, k) is None and not conserva[k] or any(e.ev(f) is not True for e in propias[k]):          # nunca tendrá pareja
                    if conserva[k]: sal.append(f)
                    continue
                nuevas[k].append([f, False])
        def busca(filas, k):
            d = {}
            for x in filas:
                if (c := clave(x[0], k)) is not None: d.setdefault(c, []).append(x)
            return d
        viejas, recien = [busca(antes[k], k) for k in (0, 1)], busca(nuevas[0], 0)
        def cruza(x, otras, k):
            for y in otras.get(clave(x[0], k), ()):
                a, b = (x, y) if k == 0 else (y, x)
                j = juntas(a[0], b[0])
                if lig.ev(j) is True and not (tipo == "semi" and a[1]): x[1] = y[1] = True; sal.append(j if tipo != "semi" else a[0])
        for x in nuevas[0]: cruza(x, viejas[1], 0)
        for x in nuevas[1]: cruza(x, recien, 1); cruza(x, viejas[0], 1)
        if tipo == "semi":          # la fila que ya ha encontrado pareja no hace falta recordarla
            quitadas += sum(x[1] for x in antes[0]); antes[0], nuevas[0] = ([x for x in xs if not x[1]] for xs in (antes[0], nuevas[0]))
        puestas = len(nuevas[0]) + len(nuevas[1])
        todas = [antes[k] + nuevas[k] for k in (0, 1)]
        def olvida(f, k):
            if con_hora is not None: return Fl.vencida(llaves[con_hora][k].ev(f), marca)
            v = f[(hi, hd)[k][0]]
            if v is None: return False
            hasta, justo = margen[k]
            return T.ms(T.fin_de(v)) <= marca + hasta if justo else T.ms(T.fin_de(v)) < marca + hasta
        for k in olvidan:
            quedan = []
            for x in todas[k]:
                if not olvida(x[0], k): quedan.append(x); continue
                quitadas += 1
                if conserva[k] and not x[1]: sal.append(x[0])
            todas[k] = quedan
        lote.guarda(estado, todas, True)
        lote.cuenta(estado, len(todas[0]) + len(todas[1]), puestas, quitadas, tiradas)
        return [[f[:nl] for f in sal] if tipo == "semi" else sal]
    r._fn = lambda: con_modo(ansi, lote_)
    r._stages = 1
    return Fl.marca(r, estado, *malos)
