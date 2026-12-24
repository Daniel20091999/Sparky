"""DeltaTable: la tabla como objeto, para cambiar filas desde Python. El trabajo esta en pyspark/sql/_delta.py."""
from types import SimpleNamespace as Nodo

from pyspark.errors import NoSimulado
from pyspark.sql import _delta as _D, _expr as _X
from pyspark.sql._ficheros import _absoluta
from pyspark.sql._nucleo import Column, DataFrame


def _expresion(v): return v._e if isinstance(v, Column) else _X.analizar(v)


def _condicion(c, nombre="'condition'"):
    if c is None: return None
    if isinstance(c, Column) or type(c) is str: return _expresion(c)
    raise TypeError(f"{nombre} must be a Spark SQL Column or a string (expression in SQL syntax), found to be of type {type(c)}")


def _cambios(d, nombre):
    if d is None: raise ValueError(f"{nombre} cannot be None")
    if type(d) is not dict: raise TypeError(f"{nombre} must be a dict, found to be {type(d)}")
    for k, v in d.items():
        if type(k) is not str: raise TypeError(f"Keys of dict in {nombre} must contain only strings with column names, found '{k}' of type '{type(k)}")
        if not isinstance(v, Column) and type(v) is not str:
            raise TypeError(f"Values of dict in {nombre} must contain only Spark SQL Columns or strings (expressions in SQL syntax) as values, found '{v}' of type '{type(v)}'")
    return [(k, _expresion(v)) for k, v in d.items()]


class DeltaTable:
    def __init__(self, spark, diario, nombre=None, alias=None): self._spark, self._d, self._n, self._a, self._esq = spark, diario, nombre, alias, diario.foto().esq

    @classmethod
    def forPath(cls, sparkSession, path, hadoopConf=None):
        d = _D.Diario(_absoluta(path))
        if not d.existe(): _D.mal("DELTA_MISSING_DELTA_TABLE", f"`{path}` is not a Delta table.")
        return cls(sparkSession, d)

    @classmethod
    def forName(cls, sparkSession, tableOrViewName):
        partes = _X._partir(tableOrViewName)
        if _D.de_ruta(partes): return cls.forPath(sparkSession, partes[1])
        t = sparkSession._alm.tablas.get(_D.K.nombre_de(sparkSession, partes))
        if not isinstance(t, _D.TablaDelta): _D.mal("DELTA_MISSING_DELTA_TABLE", f"`{tableOrViewName}` is not a Delta table.")
        return cls(sparkSession, t.diario, t.punto)

    @classmethod
    def isDeltaTable(cls, sparkSession, identifier): return _D.Diario(_absoluta(identifier)).existe()

    @classmethod
    def convertToDelta(cls, *a, **k): raise NoSimulado("DeltaTable.convertToDelta()")
    create = createIfNotExists = replace = createOrReplace = classmethod(lambda cls, *a, **k: (_ for _ in ()).throw(NoSimulado("Crear una tabla con DeltaTable.create()")))

    def _al_dia(self):
        """El objeto recuerda las columnas que habia al crearlo. Si han cambiado, hay que pedirlo otra vez."""
        hoy = self._d.foto().esq
        if hoy.names == self._esq.names: return
        mas = [n for n in hoy.names if n not in self._esq.names]
        _D.mal("DELTA_SCHEMA_CHANGE_SINCE_ANALYSIS", "The schema of your Delta table has changed in an incompatible way since your DataFrame\nor DeltaTable object was created. Please redefine your DataFrame or DeltaTable object.\nChanges:\n"
               + (f"Latest schema has additional field(s): {', '.join(mas)}" if mas else "Latest schema is missing field(s)"))

    def toDF(self):
        d = _D.abierta(self._spark, self._d)
        if d.columns != self._esq.names: d = d.select(*[f"`{n}`" for n in self._esq.names if n in d.columns])
        return _D.con_alias(d, self._a or self._n and self._n.split(".")[-1])

    def alias(self, aliasName):
        t = DeltaTable(self._spark, self._d, self._n, aliasName); t._esq = self._esq
        return t

    def delete(self, condition=None):
        c = _condicion(condition)
        _D.borrar(self._spark, self._d, c, self._a or self._n and self._n.split(".")[-1], self._n)

    def update(self, condition=None, set=None):
        s, c = _cambios(set, "'set'"), _condicion(condition)
        _D.cambiar(self._spark, self._d, c, s, self._a or self._n and self._n.split(".")[-1], self._n)

    def merge(self, source, condition):
        if source is None: raise ValueError("'source' in merge cannot be None")
        if not isinstance(source, DataFrame): raise TypeError("Type of 'source' in merge must be DataFrame.")
        if condition is None: raise ValueError("'condition' in merge cannot be None")
        return DeltaMergeBuilder(self, source, _condicion(condition))

    def vacuum(self, retentionHours=None): return _D.limpiar(self._spark, self._d, None if retentionHours is None else float(retentionHours))
    def history(self, limit=None): return _D.historial(self._spark, self._d, limit)
    def detail(self): return _D.detalle(self._spark, self._d, self._n)

    def restoreToVersion(self, version):
        if type(version) is not int: raise ValueError(f"version needs to be an int but got '{type(version)}'.")
        return _D.volver(self._spark, self._d, version)

    def restoreToTimestamp(self, timestamp):
        if type(timestamp) is not str: raise ValueError(f"timestamp needs to be a string but got '{type(timestamp)}'.")
        return _D.volver(self._spark, self._d, None, timestamp)

    def optimize(self): return DeltaOptimizeBuilder(self)

    def __getattr__(self, n):
        if n in ("generate", "clone", "cloneAtVersion", "cloneAtTimestamp", "upgradeTableProtocol", "addFeatureSupport", "dropFeatureSupport"): raise NoSimulado(f"DeltaTable.{n}()")
        raise AttributeError(f"'DeltaTable' object has no attribute '{n}'")


class DeltaMergeBuilder:
    def __init__(self, tabla, origen, cond, clausulas=(), evoluciona=False): self._t, self._o, self._c, self._cs, self._ev = tabla, origen, cond, list(clausulas), evoluciona
    def _mas(self, tipo, que, condition, cambios=None): return DeltaMergeBuilder(self._t, self._o, self._c, [*self._cs, Nodo(tipo=tipo, que=que, cond=_condicion(condition), cambios=cambios)], self._ev)

    def whenMatchedUpdate(self, condition=None, set=None): return self._mas("matched", "update", condition, _cambios(set, "'set' in whenMatchedUpdate"))
    def whenMatchedUpdateAll(self, condition=None): return self._mas("matched", "update", condition, "*")
    def whenMatchedDelete(self, condition=None): return self._mas("matched", "delete", condition)
    def whenNotMatchedInsert(self, condition=None, values=None): return self._mas("not_matched", "insert", condition, _cambios(values, "'values' in whenNotMatchedInsert"))
    def whenNotMatchedInsertAll(self, condition=None): return self._mas("not_matched", "insert", condition, "*")
    def whenNotMatchedBySourceUpdate(self, condition=None, set=None): return self._mas("not_matched_by_source", "update", condition, _cambios(set, "'set' in whenNotMatchedBySourceUpdate"))
    def whenNotMatchedBySourceDelete(self, condition=None): return self._mas("not_matched_by_source", "delete", condition)
    def withSchemaEvolution(self): return DeltaMergeBuilder(self._t, self._o, self._c, self._cs, True)

    def execute(self):
        t = self._t
        t._al_dia()
        ev = self._ev or str(t._spark.conf.get("spark.databricks.delta.schema.autoMerge.enabled", "false")).lower() == "true"
        return _D._mezcladas(t._spark, _D.mezclar(t._spark, t._d, t._a or t._n and t._n.split(".")[-1], self._o, self._c, self._cs, ev))


class DeltaOptimizeBuilder:
    def __init__(self, tabla, donde=None): self._t, self._w = tabla, donde
    def where(self, partitionFilter): return DeltaOptimizeBuilder(self._t, partitionFilter)
    def executeCompaction(self): return _D.compactar(self._t._spark, self._t._d, self._w)

    def executeZOrderBy(self, *cols):
        cs = list(cols[0]) if len(cols) == 1 and isinstance(cols[0], (list, tuple)) else list(cols)
        for c in cs:
            if type(c) is not str: raise TypeError(f"Z-order column must be str, found {type(c)}")
        return _D.compactar(self._t._spark, self._t._d, self._w, cs)
