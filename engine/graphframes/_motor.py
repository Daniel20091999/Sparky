"""El grafo y sus algoritmos. Contrastado con GraphFrames 0.12.3 y Spark 4.3.

Los vértices y los enlaces son DataFrames normales. Aquí los algoritmos dan sus vueltas en Python, con todo en la memoria: el resultado es el mismo,
pero no los trabajos que lanza Spark real, que son muchos.
"""
import itertools
import re

from pyspark.errors import IllegalArgumentException, NoSimulado, Py4JJavaError
from pyspark.sql import DataFrame, functions as F
from pyspark.sql._nucleo import Row
from pyspark.sql.types import DoubleType, IntegerType, LongType, MapType, StructField, StructType

PIEZA = re.compile(r"(!?)\s*\((\w*)\)\s*(?:(<?-)\s*\[(\w*)(?:\*([\d.]*))?\]\s*(->?)\s*\((\w*)\))?\s*", re.A)


def _java(que, mensaje): return Py4JJavaError("Py4JJavaError", f"An error occurred while calling o65.{que}.\n: {mensaje}")


def _mal(m): return _java("find", "org.graphframes.InvalidParseException: " + m)


def _piezas(patron):
    """Cada trozo del patrón: (negado, origen, enlace, destino). Un vértice suelto lleva enlace None."""
    sal, libres = [], (f"_{k}" for k in itertools.count())
    for t in patron.split(";"):
        if not t.strip(): continue
        m = PIEZA.fullmatch(t.strip())
        if not m:
            c = t.strip()[0]
            raise _mal(f"Failed to parse bad motif string: '{patron}'.  Returned message: " + (f"'!' expected but '{c}' found" if c not in "(!" else "the pattern is not valid"))
        no, a, ida, e, veces, vuelta, b = m.groups()
        if ida is None:
            if no: raise _mal(f"Failed to parse bad motif string: '{patron}'.  Returned message: '-' expected but end of source found")
            sal.append((False, a, None, None)); continue
        if (ida, vuelta) == ("-", "-") or (ida, vuelta) == ("<-", "->"): raise NoSimulado("Un patrón de find() sin dirección, o con las dos")
        if ida == "<-": a, b = b, a
        if veces is not None and not re.fullmatch(r"[1-9]\d*", veces): raise NoSimulado("Un patrón de find() con un número variable de pasos, como [e*1..3]")
        if no and e: raise _mal(f"Motif finding does not support negated named edges, but the given pattern contained: !(NamedVertex({a}))-[{e}]->(NamedVertex({b}))")
        if not (a or b or e): raise _mal("Motif finding does not support completely anonymous edges ()-[]->().  Users can check for the existence of edges in the graph using the edges DataFrame.")
        if no and not (a and b): raise _mal(f"Motif finding does not support negated edges with anonymous vertices, but the given pattern contained: {t.strip()}")
        a, b = a or next(libres) + "v", b or next(libres) + "v"
        n = int(veces or 1)
        if n == 1: sal.append((bool(no), a, e or next(libres), b)); continue
        pasos = [a, *(f"_{a}{b}{k}" for k in range(1, n)), b]          # (a)-[e*2]->(b): dos enlaces seguidos, con nombres que pone GraphFrames
        sal += [(False, pasos[k], f"_{e}{k + 1}", pasos[k + 1]) for k in range(n)]
    vs, es = {x for p in sal for x in (p[1], p[3]) if x}, {p[2] for p in sal if p[2]}
    if len(es) < sum(bool(p[2]) for p in sal): raise _mal(f"Motif reused name '{next(p[2] for i, p in enumerate(sal) if p[2] and p[2] in {q[2] for q in sal[:i]})}' for multiple edges, which is not allowed.")
    if vs & es: raise _mal(f"Motif reused name '{min(vs & es)}' for both a vertex and an edge, which is not allowed.")
    return sal


def _oculto(n): return bool(re.fullmatch(r"_\d+v?", n))


class GraphFrame:
    ID, SRC, DST, EDGE, WEIGHT = "id", "src", "dst", "edge", "weight"

    def __init__(self, v, e):
        for n, que, d, donde in ((self.ID, "Vertex ID", v, "vertex"), (self.SRC, "Source vertex ID", e, "edge"), (self.DST, "Destination vertex ID", e, "edge")):
            if n not in d.columns: raise ValueError(f"{que} column {n} missing from {donde} DataFrame, which has columns: {','.join(d.columns)}")
        self._v, self._e, self._s = v, e, v.sparkSession

    vertices = nodes = property(lambda self: self._v)
    edges = property(lambda self: self._e)
    def __repr__(self): return f"GraphFrame(v:{self._v!r}, e:{self._e!r})"

    def cache(self): return self.persist()
    def persist(self, storageLevel=None): return GraphFrame(self._v.cache(), self._e.cache())
    def unpersist(self, blocking=False): return GraphFrame(self._v.unpersist(), self._e.unpersist())

    def __getattr__(self, n):
        if n[:1] == "_" or n not in PENDIENTES: raise AttributeError(f"'GraphFrame' object has no attribute '{n}'")
        raise NoSimulado(f"GraphFrame.{n}")

    # ------------------------------------------------------------ Contar enlaces
    def _cuenta(self, puntas, nombre): return self._e.select(F.explode(F.array(*puntas)).alias("id")).groupBy("id").agg(F.count("*").alias(nombre))
    degrees = property(lambda self: self._cuenta(["src", "dst"], "degree"))
    inDegrees = property(lambda self: self._cuenta(["dst"], "inDegree"))
    outDegrees = property(lambda self: self._cuenta(["src"], "outDegree"))

    # ------------------------------------------------------------ Otro grafo a partir de este
    def filterVertices(self, condition):
        v = self._v.filter(condition); ids = v.select("id")
        return GraphFrame(v, self._e.join(ids.withColumnRenamed("id", "src"), "src", "left_semi").join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi").select(*self._e.columns))

    def filterEdges(self, condition): return GraphFrame(self._v, self._e.filter(condition))

    def dropIsolatedVertices(self):
        return GraphFrame(self._v.join(self._cuenta(["src", "dst"], "n").select("id"), "id", "left_semi"), self._e)

    def _del_reves(self): return self._e.select(*[F.col({"src": "dst", "dst": "src"}.get(c, c)).alias(c) for c in self._e.columns])
    def as_reversed(self): return GraphFrame(self._v, self._del_reves())
    def as_undirected(self): return GraphFrame(self._v, self._e.union(self._del_reves()))

    def validate(self, check_vertices=True, intermediate_storage_level=None):
        n, d = self._v.count(), self._v.select(F.count_distinct(F.col("id"))).first()[0]
        if n != d: raise ValueError(f"Graph contains ({n - d}) duplicate vertices.")
        if not check_vertices: return
        de = self._e.select(F.col("src").alias("id")).union(self._e.select(F.col("dst").alias("id"))).distinct()
        k = de.count()
        if k > d: raise ValueError(f"Graph is inconsistent: edges has {k} vertices, but vertices has {d} vertices.")
        if mal := de.join(self._v, "id", "left_anti").count():
            raise ValueError(f"Vertices DataFrame does not contain all edges src/dst. Found {mal} edges src/dst that are not in the vertices DataFrame.")

    # ------------------------------------------------------------ Buscar formas
    def _tabla(self, esq, filas, que):
        """Una tabla que se calcula cuando se pide, con los vértices y los enlaces como estén entonces."""
        def fn():
            vs, es = ([f for p in d._partes() for f in p] for d in (self._v, self._e))
            return [filas([Row._de(self._v.columns, f) for f in vs], [Row._de(self._e.columns, f) for f in es])]
        r = DataFrame(self._s, esq, fn, 3, lambda: [f"GraphFrame {que}"])
        r._pide = lambda ids: (self._v._podar(), self._e._podar())
        return r

    def _campo(self, n, enlace): return StructField(n, StructType(list((self._e if enlace else self._v).schema.fields)), False)

    def find(self, pattern):
        ps, vistos = _piezas(pattern), []
        for no, a, e, b in ps:
            for n in ((a,) if e is None else (a, b) if no else (a, e, b)):
                if n and n not in vistos: vistos.append(n)
        enlaces = {p[2] for p in ps if p[2]}; salen = [n for n in vistos if not _oculto(n)]

        def filas(vs, es):
            i, j = self._e.columns.index("src"), self._e.columns.index("dst"); k = self._v.columns.index("id")
            de, por, hay = {}, {}, set()
            for v in vs: de.setdefault(v[k], []).append(v)
            for e in es: por.setdefault(e[i], []).append(e); hay.add((e[i], e[j]))

            def pon(fs, n):          # el vértice n, si aún no está: cualquiera de la tabla
                return fs if n in (fs[0] if fs else {}) else [{**f, n: v} for f in fs for v in vs]
            fs = [{}]

            def vertice(f, n, ident):          # ¿puede ser n este vértice? Si no está en la tabla de vértices, solo vale sin nombre
                if n in f: return [f] if f[n][k] == ident else []
                if _oculto(n) and not usado[n] > 1: return [f]
                return [{**f, n: v} for v in de.get(ident, [])]
            usado = {n: sum((p[1] == n) + (p[3] == n) for p in ps) for n in vistos}
            for no, a, e, b in ps:
                if e is None: fs = pon(fs, a); continue
                if no: continue
                fs = [h for f in fs for x in (por.get(f[a][k], []) if a in f else es) for g in vertice(f, a, x[i]) for h in vertice({**g, e: x}, b, x[j])]
            for no, a, e, b in ps:          # lo que no debe existir se quita al final
                if no: fs = pon(pon(fs, a), b); fs = [f for f in fs if (f[a][k], f[b][k]) not in hay]
            sal = [tuple(f[n] for n in salen) for f in fs]
            return list(dict.fromkeys(sal)) if any(p[0] for p in ps) else sal          # con una negación, Spark resta tablas, y eso quita las repetidas
        return self._tabla(StructType([self._campo(n, n in enlaces) for n in salen]), filas, f"find {pattern}")

    @property
    def triplets(self):
        d = self.find("(src)-[edge]->(dst)")
        return d.select("src", "edge", "dst")

    # ------------------------------------------------------------ Caminos
    def bfs(self, fromExpr, toExpr, edgeFilter=None, maxPathLength=10):
        for x in (fromExpr, toExpr): iter(x)          # solo textos: con una columna, el mismo error que en Spark
        k = self._v.columns.index("id"); e = self._e.filter(edgeFilter) if edgeFilter else self._e
        desde, hasta = self._v.filter(fromExpr).collect(), self._v.filter(toExpr).collect()
        metas, todos = {v[k] for v in hasta}, {v[k]: v for v in self._v.collect()} if desde and hasta else {}
        if ya := [v for v in desde if v[k] in metas]:
            return self._s.createDataFrame([(v, v) for v in ya], StructType([self._campo("from", False), self._campo("to", False)]))
        if desde and hasta:
            i, j, por = e.columns.index("src"), e.columns.index("dst"), {}
            for x in e.collect(): por.setdefault(x[i], []).append(x)
            caminos = [[v] for v in desde]
            for n in range(1, maxPathLength + 1):
                caminos = [c + [x, todos[x[j]]] for c in caminos for x in por.get(c[-1][k], []) if x[j] in todos and x[j] not in {v[k] for v in c[::2]}]
                if ya := [tuple(c) for c in caminos if c[-1][k] in metas]:
                    ns = ["from", *(x for m in range(1, n) for x in (f"e{m - 1}", f"v{m}")), f"e{n - 1}", "to"]
                    return self._s.createDataFrame(ya, StructType([self._campo(x, x[0] == "e") for x in ns]))
        return self._v.limit(0)

    def shortestPaths(self, landmarks, algorithm="graphx", *, is_directed=True, **otros):
        vs, es, ids = self._leido()
        for x in landmarks:
            if x not in ids: raise _java("run", f"org.graphframes.NoSuchVertexException: GraphFrame algorithm given vertex ID which does not exist in Graph. Vertex ID {x} not contained in {self!r}")
        entra, dist = {}, {x: {} for x in ids}
        for a, b in es:
            entra.setdefault(b, []).append(a)
            if not is_directed: entra.setdefault(a, []).append(b)
        for m in landmarks:
            capa, n = {m}, 0
            while capa:
                for x in capa: dist[x][m] = n
                n += 1; capa = {a for x in capa for a in entra.get(x, []) if a in dist and m not in dist[a]}
        return self._con_columna("distances", MapType(self._v.schema["id"].dataType, IntegerType(), False), dist)

    # ------------------------------------------------------------ Algoritmos
    def _leido(self):
        k = self._v.columns.index("id"); vs = self._v.collect(); ids = dict.fromkeys(v[k] for v in vs)
        return vs, [(a, b) for a, b in self._e.select("src", "dst").collect() if a in ids and b in ids], ids

    def _con_columna(self, nombre, tipo, valores, vs=None):
        k = self._v.columns.index("id")
        return self._s.createDataFrame([(*v, valores[v[k]]) for v in (vs or self._v.collect())], StructType([*self._v.schema.fields, StructField(nombre, tipo)]))

    def _numero(self, ids):
        """Con textos de nombre, GraphFrames trabaja con un número por vértice, que depende de cómo estén repartidos. Con números, el suyo."""
        if all(isinstance(x, int) for x in ids): return {x: x for x in ids}
        n = max(1, -(-len(ids) // 4))
        return {x: (i // n << 33) + i % n for i, x in enumerate(ids)}

    def connectedComponents(self, algorithm="graphframes", checkpointInterval=2, broadcastThreshold=1000000, useLabelsAsComponents=False, use_local_checkpoints=False, max_iter=2**31 - 2, storage_level=None):
        if algorithm not in ("graphframes", "graphx", "two_phase", "randomized_contraction"):
            raise IllegalArgumentException("", f"Unsupported algorithm: '{algorithm}'. Supported values are: graphx, two_phase, randomized_contraction, graphframes (deprecated).")
        if algorithm != "graphx" and not use_local_checkpoints and checkpointInterval > 0 and not self._s.sparkContext.getCheckpointDir():
            raise _java("run", "java.io.IOException: Checkpoint directory is not set. Please set it first using sc.setCheckpointDir()or by specifying the conf 'spark.checkpoint.dir'.")
        vs, es, ids = self._leido(); jefe = {x: x for x in ids}

        def busca(x):
            while jefe[x] != x: jefe[x] = jefe[jefe[x]]; x = jefe[x]
            return x
        for a, b in es:
            a, b = busca(a), busca(b)
            if a != b: jefe[max(a, b)] = min(a, b)
        etiqueta = useLabelsAsComponents and algorithm != "graphx"; num = self._numero(ids)
        return self._con_columna("component", self._v.schema["id"].dataType if etiqueta else LongType(), {x: busca(x) if etiqueta else num[busca(x)] for x in ids}, vs)

    def stronglyConnectedComponents(self, maxIter):
        vs, es, ids = self._leido(); sale, entra, num = {}, {}, self._numero(ids)
        for a, b in es: sale.setdefault(a, set()).add(b); entra.setdefault(b, set()).add(a)

        def llega(x, por):
            visto, cola = {x}, [x]
            while cola:
                for y in por.get(cola.pop(), ()):
                    if y not in visto: visto.add(y); cola.append(y)
            return visto
        sal = {}
        for x in sorted(ids, key=num.get):
            if x not in sal: sal.update(dict.fromkeys((llega(x, sale) & llega(x, entra)) - sal.keys(), num[x]))
        return self._con_columna("component", LongType(), sal, vs)

    def triangleCount(self, storage_level, algorithm="exact", lg_nom_entries=12):
        if algorithm != "exact": raise NoSimulado("triangleCount con algorithm='approx'")
        vs, es, ids = self._leido(); cerca = {x: set() for x in ids}
        for a, b in es:
            if a != b: cerca[a].add(b); cerca[b].add(a)
        lado = lambda x, menor: sum(len(cerca[x] & cerca[y]) for y in cerca[x] if (x < y) == menor) or None          # Spark deja a la vista estas cuentas intermedias
        k, t = self._v.columns.index("id"), self._v.schema["id"].dataType
        esq = StructType([*self._v.schema.fields, StructField("src", t), StructField("src_triplets", LongType()), StructField("dst", t), StructField("dst_triplets", LongType()), StructField("count", LongType())])
        return self._s.createDataFrame([(*v, a and v[k], a, b and v[k], b, ((a or 0) + (b or 0)) // 2) for v in vs for a, b in [(lado(v[k], True), lado(v[k], False))]], esq)

    def pageRank(self, resetProbability=0.15, sourceId=None, maxIter=None, tol=None):
        if (maxIter is None) == (tol is None): raise AssertionError("Exactly one of maxIter or tol should be set.")
        vs, es, ids = self._leido(); salen, r = {}, resetProbability
        for a, _ in es: salen[a] = salen.get(a, 0) + 1
        peso = [(a, b, 1.0 / salen[a]) for a, b in es]
        if sourceId is not None and sourceId not in ids: raise _java("run", f"org.graphframes.NoSuchVertexException: GraphFrame algorithm given vertex ID which does not exist in Graph. Vertex ID {sourceId} not contained in {self!r}")

        def suma(de):
            s = {}
            for a, b, w in peso:
                if (x := de(a)) is not None: s[b] = s.get(b, 0.0) + x * w
            return s
        if tol is None:
            base = {x: r if sourceId in (None, x) else 0.0 for x in ids}; pr = {x: 1.0 if sourceId in (None, x) else 0.0 for x in ids}
            for _ in range(maxIter): s = suma(pr.get); pr = {x: base[x] + (1 - r) * s.get(x, 0.0) for x in ids}
        elif sourceId is not None: raise NoSimulado("pageRank con sourceId y tol a la vez")
        else:          # solo siguen mandando los que aún cambian más que la tolerancia
            pr = dict.fromkeys(ids, 0.0); s = dict.fromkeys(ids, r / (1 - r))
            while s:
                cambia = {x: (1 - r) * v for x, v in s.items()}
                for x, c in cambia.items(): pr[x] += c
                s = suma(lambda x: c if (c := cambia.get(x, 0.0)) > tol else None)
        total = sum(pr.values()); k = (len(ids) if sourceId is None else 1.0) / total
        g = GraphFrame(self._con_columna("pagerank", DoubleType(), {x: v * k for x, v in pr.items()}, vs), self._e.join(self._s.createDataFrame(peso, StructType([*self._e.select("src", "dst").schema.fields, StructField("weight", DoubleType())])), ["src", "dst"])
                       .select(*self._e.columns, "weight"))          # dos enlaces entre los mismos vértices salen repetidos: también en Spark
        return g

    def aggregateMessages(self, aggCol, *, sendToSrc=None, sendToDst=None, **otros):
        if sendToSrc is None and sendToDst is None: raise ValueError("At least one of `sendToSrc` or `sendToDst` is required")
        if any(isinstance(x, (list, tuple)) for x in (aggCol, sendToSrc, sendToDst)): raise NoSimulado("aggregateMessages con varias columnas a la vez")
        como = lambda x: F.expr(x) if isinstance(x, str) else x
        ts = [self.triplets.select(F.col(f"{p}.id").alias("id"), como(m).alias("MSG")) for p, m in (("src", sendToSrc), ("dst", sendToDst)) if m is not None]
        d = ts[0] if len(ts) == 1 else ts[0].union(ts[1])
        return d.filter("MSG IS NOT NULL").groupBy("id").agg(como(aggCol))


PENDIENTES = {"labelPropagation", "detectingCycles", "all_paths", "maximal_independent_set", "k_core", "hyper_anf", "neighborhood_aware_cdlp", "parallelPersonalizedPageRank", "svdPlusPlus", "powerIterationClustering",
              "aggregate_neighbors", "pregel", "type_degree", "type_in_degree", "type_out_degree"}
