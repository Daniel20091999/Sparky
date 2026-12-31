"""Bloque 36: la API de pandas, Spark Connect, los grafos y las fuentes de datos propias. Los que empiezan por b36_connect van en una sesión remota."""
_PRUEBA = '''
def T(f):
    try:
        r = f()
        print(type(r).__name__, r if not hasattr(r, "collect") else sorted(map(repr, r.collect())))
    except Exception as e: print(type(e).__name__, str(e).split(" SQLSTATE")[0].strip().split("\\n")[0][:300], getattr(e, "getCondition", lambda: None)())
'''
_PS = _PRUEBA + '''
import warnings; warnings.simplefilter("ignore")
import pyspark.pandas as ps
d = ps.DataFrame({"id": [1, 2, 3, 4, 5, 6], "cliente": ["C1", "C2", "C1", "C3", "C2", "C4"], "fecha": ["2026-01-05", "2026-01-06", "2026-02-07", "2026-02-08", "2026-02-09", "2026-03-10"], "importe": [42.5, 31.0, 60.0, 18.2, None, 420.0]})
o = ps.DataFrame({"cliente": ["C1", "C2"], "oficina": ["Norte", "Sur"]})
def S(f):
    """Lo mismo, sin mirar el orden de las filas: en Spark no está garantizado."""
    try: r = f(); print(type(r).__name__, *sorted(str(r).split("\\n")), sep="\\n")
    except Exception as e: print(type(e).__name__, str(e).split("\\n")[0][:300])
'''
_G = _PRUEBA + '''
from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
v = spark.createDataFrame([("C1", "Ana", 30), ("C2", "Luis", 45), ("C3", "Eva", 22), ("C4", "Iker", 51), ("C5", "Zoe", 38), ("C6", "Leo", 60)], "id STRING, nombre STRING, edad INT")
e = spark.createDataFrame([("C1", "C2", 100.0), ("C2", "C3", 90.0), ("C3", "C1", 80.0), ("C1", "C3", 10.0), ("C4", "C5", 500.0), ("C5", "C4", 5.0)], "src STRING, dst STRING, importe DOUBLE")
g = GraphFrame(v, e)
spark.sparkContext.setCheckpointDir("puntos")
'''
_F = _PRUEBA + '''
from pyspark.sql.datasource import *
class Lee(DataSourceReader):
    def __init__(self, o): self.o, self.tope = o, None
    def pushFilters(self, filtros):
        for f in filtros:
            if isinstance(f, GreaterThan) and f.attribute == ("id",): self.tope = f.value
            else: yield f
    def partitions(self): return [InputPartition(k) for k in range(int(self.o.get("partes", 2)))]
    def read(self, p):
        for i in range(int(self.o.get("filas", 3))):
            n = p.value * 10 + i
            if self.tope is None or n > self.tope: yield n, f"t{n}", n * 1.5
class Movs(DataSource):
    @classmethod
    def name(cls): return "movs"
    def schema(self): return "id INT, texto STRING, importe DOUBLE"
    def reader(self, schema): return Lee(self.options)
spark.conf.set("spark.sql.python.filterPushdown.enabled", "true")
spark.dataSource.register(Movs)
def fuente(nombre, esquema, da, partes=None):
    class L(DataSourceReader):
        def read(self, p): return da(p)
    if partes: L.partitions = lambda self: partes()
    spark.dataSource.register(type("F", (DataSource,), {"name": classmethod(lambda c: nombre), "schema": lambda s: esquema, "reader": lambda s, schema: L()}))
    return spark.read.format(nombre)
'''
_W = _PRUEBA + '''
import os, json, shutil
from pyspark.sql.datasource import *
class Aviso(WriterCommitMessage):
    def __init__(self, n, filas): self.n, self.filas = n, filas
class Guarda(DataSourceWriter):
    def __init__(self, ruta, encima): self.ruta, self.encima = ruta, encima
    def write(self, filas):
        from pyspark import TaskContext
        n, fs = TaskContext.get().partitionId(), [f.asDict() for f in filas]
        if any(f["id"] < 0 for f in fs): raise ValueError("id negativo")
        with open(f"{self.ruta}/{n}.tmp", "w") as f: json.dump(fs, f)
        return Aviso(n, len(fs))
    def commit(self, avisos):
        for a in avisos: os.replace(f"{self.ruta}/{a.n}.tmp", f"{self.ruta}/{a.n}.json")
        with open(f"{self.ruta}/_total", "w") as f: f.write(str(sum(a.filas for a in avisos)))
    def abort(self, avisos):
        for n in os.listdir(self.ruta):
            if n.endswith(".tmp"): os.remove(f"{self.ruta}/{n}")
class Sale(DataSource):
    @classmethod
    def name(cls): return "sale"
    def writer(self, schema, overwrite): return Guarda(self.options["path"], overwrite)
spark.dataSource.register(Sale)
shutil.rmtree("salida", ignore_errors=True); os.makedirs("salida")
t = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], "id INT, t STRING").coalesce(1)
def ve(): print({n: open(f"salida/{n}").read() for n in sorted(os.listdir("salida"))})
'''
_C = _PRUEBA + '''
o = spark.createDataFrame([("ES", "España"), ("MX", "México")], "pais STRING, nombre STRING")
'''


def _varios(base, casos): return {k: base + "\n".join(v if isinstance(v, str) else f"T(lambda: {x})" for v in vs for x in (v if isinstance(v, tuple) else (v,))) for k, vs in casos.items()}
def _t(*xs): return tuple(xs)


CASOS_MASALLA = _varios(_PS, {
    "b36_pandas_mirar": ["for f in (lambda: d, lambda: d.head(2), lambda: d.dtypes, lambda: d.shape, lambda: d.describe(), lambda: d['importe'], lambda: d.columns, lambda: len(d), lambda: d.info(), lambda: d.isna().sum()): S(f)"],
    "b36_pandas_elegir": ["for f in (lambda: d[d.importe > 40], lambda: d[(d.importe > 40) & (d.cliente == 'C1')], lambda: d.query('importe > 40'), lambda: d.loc[2:3, ['id', 'importe']], lambda: d.iloc[:2, :2], lambda: d.loc[1], lambda: d.loc[99], lambda: d['zz'], lambda: d.zz, lambda: d.nlargest(2, 'importe'), lambda: d[d.cliente.isin(['C1'])]): S(f)"],
    "b36_pandas_grupos": ["for f in (lambda: d.groupby('cliente')['importe'].sum(), lambda: d.groupby('cliente')['importe'].sum().sort_index(), lambda: d.groupby('cliente', as_index=False).agg({'importe': 'max', 'id': 'count'}), lambda: d.groupby('cliente').agg(total=('importe', 'sum'), n=('id', 'count')).sort_index(), lambda: d.groupby('cliente')['importe'].agg(['sum']), lambda: d.groupby('cliente')['importe'].transform('sum'), lambda: d.cliente.value_counts(), lambda: d.cliente.unique(), lambda: d.cliente.nunique(), lambda: d.drop_duplicates('cliente')): S(f)"],
    "b36_pandas_columnas": ["d['mes'] = d['fecha'].str.slice(0, 7); d['iva'] = d.importe * 0.21", "for f in (lambda: d, lambda: d.importe.round(0), lambda: d.fillna({'importe': 0.0}), lambda: d.dropna(), lambda: d.rename(columns={'id': 'k'}), lambda: d.drop(columns=['fecha']), lambda: d.sort_values('importe', ascending=False), lambda: ps.to_datetime(d.fecha).dt.month, lambda: d.importe.apply(lambda x: x * 2), lambda: d.importe.cumsum(), lambda: d.importe.median(), lambda: d.importe.quantile(0.5), lambda: d.astype({'id': 'float'}).dtypes): S(f)"],
    "b36_pandas_juntar": ["for f in (lambda: d.merge(o, on='cliente', how='left'), lambda: d.merge(o, on='cliente'), lambda: ps.concat([o, o]), lambda: d.importe + ps.Series([1, 2, 3, 4, 5, 6]), lambda: d.pivot_table(index=['cliente'], columns='fecha', values='importe', aggfunc='sum'), lambda: d.pivot_table(index='cliente', columns='fecha', values='importe', aggfunc='sum')): S(f)"],
    "b36_pandas_cambio": ["d.to_spark().printSchema(); d.to_spark(index_col='k').orderBy('k').show(); t = d.to_spark().where('id > 2')", "for f in (lambda: t.pandas_api(), lambda: t.pandas_api(index_col='id'), lambda: ps.sql('SELECT cliente, count(*) AS n FROM {x} GROUP BY cliente ORDER BY cliente', x=d), lambda: type(d.to_pandas()).__name__, lambda: ps.range(3), lambda: ps.from_pandas(d.to_pandas()).shape): S(f)"],
    "b36_pandas_no": ["for f in (lambda: d.memory_usage(), lambda: list(d.importe), lambda: d.to_xml(), lambda: ps.cut(d.importe, 2), lambda: ps.crosstab(d.cliente, d.id), lambda: ps.get_option('compute.ops_on_diff_frames'), lambda: ps.get_option('compute.default_index_type'), lambda: ps.get_option('nada'), lambda: ps.set_option('compute.ops_on_diff_frames', 'si'), lambda: bool(d.importe > 3), lambda: d.groupby('nada')): S(f)",
                      "with ps.option_context('compute.ops_on_diff_frames', False): S(lambda: d.importe + ps.Series([1.0])); S(lambda: d.importe + d.id)", "with ps.option_context('display.max_rows', 2): print(d); print(d.importe)"],
}) | _varios(_G, {
    "b36_grafos_grados": ["for x in (g.degrees, g.inDegrees, g.outDegrees, g.vertices, g.edges, g.triplets.select('src.id', 'edge.importe', 'dst.nombre'), g.filterVertices('edad > 40').edges, g.filterEdges('importe > 50').vertices, g.filterEdges('importe > 50').dropIsolatedVertices().vertices): T(lambda: x)", "T(lambda: GraphFrame(e, e)); T(lambda: GraphFrame(v, v)); print(g)"],
    "b36_grafos_find": ["for p in ('(a)-[e]->(b)', '(a)-[]->(b); (b)-[]->(a)', '(a)-[x]->(b); (b)-[y]->(c); (c)-[z]->(a)', '(a)-[]->(b); !(b)-[]->(a)', '(a)-[]->(b); (b)-[]->(c)', '(a)->(b)'): T(lambda: g.find(p))", "T(lambda: g.find('(a)-[x]->(b); (b)-[y]->(c); (c)-[z]->(a)').where('a.id < b.id AND a.id < c.id AND x.importe > y.importe').select('a.id', 'z.importe'))"],
    "b36_grafos_componentes": ["T(lambda: g.connectedComponents(useLabelsAsComponents=True)); T(lambda: g.connectedComponents(useLabelsAsComponents=True).groupBy('component').count()); T(lambda: g.stronglyConnectedComponents(maxIter=5).groupBy('component').count().select('count'))"],
    "b36_grafos_caminos": ["T(lambda: g.shortestPaths(['C3'])); T(lambda: g.bfs(\"id = 'C1'\", \"id = 'C3'\", maxPathLength=2)); T(lambda: g.bfs(\"id = 'C1'\", \"id = 'C5'\", maxPathLength=2).count())"],
    "b36_grafos_rank": ["r = g.pageRank(resetProbability=0.15, maxIter=5)", "T(lambda: r.vertices.selectExpr('id', 'round(pagerank, 4) AS p')); T(lambda: r.edges.selectExpr('src', 'dst', 'round(weight, 4) AS w')); T(lambda: g.pageRank()); T(lambda: g.pageRank(maxIter=1, tol=0.1))",
                        "from pyspark import StorageLevel", "T(lambda: g.triangleCount(StorageLevel.MEMORY_AND_DISK).select('id', 'count')); T(lambda: g.aggregateMessages(F.sum(AM.msg).alias('entra'), sendToDst=AM.edge['importe']))"],
}) | _varios(_F, {
    "b36_fuente_leer": ["r = spark.read.format('movs')", "T(lambda: r.load()); T(lambda: r.option('PARTES', 1).option('filas', 2).load()); T(lambda: r.load().rdd.getNumPartitions()); r.load().printSchema(); T(lambda: spark.read.format('movs').schema('id BIGINT, texto STRING, importe STRING').load()); T(lambda: spark.read.format('MOVS').load().groupBy().sum('importe')); T(lambda: spark.read.format('nada').load() and 1 if False else 0)"],
    "b36_fuente_filtros": ["r = spark.read.format('movs')", "for w in ('id > 10', 'id > 10 AND texto = \"t12\"', 'id < 2', 'id > 1 AND id > 0', 'id IS NULL', 'texto LIKE \"%2\"'): T(lambda: r.load().where(w))", "r.load().where('id > 10 AND importe < 17').explain(); r.load().where('id > 10').explain('formatted'); r.load().explain(); r.load().where('id > 10').select('texto').explain()", "x = r.load(); print(x.count(), x.where('id > 10').count(), x.count())"],
    "b36_fuente_guardada": ["def en(x):\n    b = io.StringIO()\n    with contextlib.redirect_stdout(b): x.explain()\n    return 'InMemory' in b.getvalue()",
                            "import io, contextlib", "g = spark.createDataFrame([(1,)], 'a INT').cache(); g.count(); r = spark.read.format('movs'); d = r.load(); print(d.count(), d.where('id > 10').count())",
                            "c = d.where('id > 1').cache(); print(c.count(), en(c), en(d.where('id > 1')), en(d.where('id > 2')), en(r.load().where('id > 1')))", "d.cache(); print(d.count(), en(d.select('texto')), en(r.load()), r.load().count()); d.unpersist(); c.unpersist(); g.unpersist(); print(en(d.select('texto')), d.count())"],
    "b36_fuente_errores": ["T(lambda: fuente('x1', 'a INT', lambda p: iter([(1, 2)])).load()); T(lambda: fuente('x2', 'a INT', lambda p: iter([('hola',)])).load()); T(lambda: fuente('x3', 'a INT', lambda p: [(1,)]).load()); T(lambda: fuente('x4', 'a INT', lambda p: iter([1])).load()); T(lambda: fuente('x5', 'a INT', lambda p: iter([(1,)]), lambda: 5).load()); T(lambda: fuente('x6', 'a INT', lambda p: iter([(p.value,)])).load()); T(lambda: fuente('x7', 'a STRING, b DOUBLE', lambda p: iter([(5, 3), [None, None], Row(b=1.5, a='z')])).load())",
                           "class Sin(DataSource): pass", "spark.dataSource.register(Sin); T(lambda: spark.read.format('Sin').load()); T(lambda: spark.read.format('Sin').schema('a INT').load()); T(lambda: spark.dataSource.register(type('X', (DataSource,), {'name': classmethod(lambda c: 'csv')})))", "spark.conf.set('spark.sql.python.filterPushdown.enabled', 'false'); T(lambda: spark.read.format('movs').load()); spark.conf.unset('spark.sql.python.filterPushdown.enabled')"],
}) | _varios(_W, {
    "b36_fuente_escribir": ["T(lambda: t.write.format('sale').mode('append').save('salida')); ve(); T(lambda: t.write.format('sale').save('salida')); T(lambda: t.write.format('sale').mode('ignore').save('salida')); T(lambda: t.write.format('sale').mode('overwrite').save('salida')); ve()",
                            "T(lambda: t.selectExpr('id - 2 AS id', 't').write.format('sale').mode('append').save('salida')); ve(); T(lambda: spark.read.format('sale').load())"],
}) | _varios(_C, {
    "b36_connect_tarde": ["T(lambda: type(df.select('nada')).__name__); T(lambda: df.select('nada').columns); T(lambda: df.select('nada').count()); T(lambda: df.nada); T(lambda: df.select(df.nada).count()); T(lambda: type(spark.table('nohay')).__name__); T(lambda: spark.table('nohay').count()); T(lambda: spark.sql('SELECT nada FROM range(3)').count()); T(lambda: type(df.where('nada > 1')).__name__); T(lambda: type(df.groupBy('nada').count()).__name__); T(lambda: df.groupBy('nada').count().count()); T(lambda: df.select(o.nombre).count())",
                          "for q in ('SELEC 1', 'SELECT FROM WHERE'):\n    try: spark.sql(q); print('sigue')\n    except Exception as x: print(type(x).__name__, x.getCondition())"],
    "b36_connect_sin_jvm": ["T(lambda: spark.sparkContext); T(lambda: df.rdd); T(lambda: df._jdf); T(lambda: spark._jvm); T(lambda: spark.sparkContext.parallelize([1])); T(lambda: spark.nada)", "from pyspark.sql.utils import is_remote", "from pyspark.sql import DataFrame", "print(is_remote(), isinstance(df, DataFrame), type(df).__module__, type(spark).__module__, len(spark.session_id))"],
    "b36_connect_vistas": ["df.createOrReplaceTempView('v'); x = spark.table('v'); y = spark.sql('SELECT * FROM v'); print(x.count()); df.limit(2).createOrReplaceTempView('v'); print(x.count(), y.count()); spark.catalog.dropTempView('v'); T(lambda: x.count())"],
    "b36_connect_udf": ["k = 1", "@F.udf('int')\ndef suma(n): return n + k", "s = df.select(suma('id').alias('s')); k = 100; T(lambda: s); k = 5; T(lambda: s); T(lambda: spark.range(2).select(F.udf(lambda n: n * k, 'long')('id').alias('z')))", "lista = []; df.foreach(lambda f: lista.append(f)); print(lista)"],
    "b36_connect_normal": ["T(lambda: df.join(o, 'pais').groupBy('nombre').agg(F.sum('importe').alias('s'))); T(lambda: df.join(o, df.pais == o.pais, 'left').select(df.id, o.nombre)); T(lambda: df.where((df.importe > 50) & (df.pais == 'ES')).select('id')); T(lambda: df.na.fill(0.0).agg(F.sum('importe').alias('s'))); T(lambda: df.drop(df.fecha).dtypes); T(lambda: df.groupBy('pais').pivot('pais').count().columns); T(lambda: df.withColumn('n', F.row_number().over(Window.partitionBy('pais').orderBy('id'))).where('n = 1').select('id')) if False else None",
                           "df.orderBy('id').show(2); df.printSchema(); print(df, df.first(), df.isEmpty()); df.where('id > 4').explain() if False else None; T(lambda: spark.conf.set('spark.executor.memory', '2g')); T(lambda: spark.conf.get('spark.nada')); T(lambda: df.transform(lambda d: d.limit(1)).count()); T(lambda: spark.createDataFrame([Row(a=1, b='x')]))"],
})
CASOS_MASALLA = {k: v for k, v in CASOS_MASALLA.items()}
