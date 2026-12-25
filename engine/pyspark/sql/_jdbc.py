"""spark.read.jdbc y df.write.jdbc, contra una base de datos SQLite de verdad: un fichero que tambien abre el sqlite3 de Python.

Hace lo que Spark con el conector de SQLite: un tipo por cada columna segun como se declaro, una consulta por particion y, al
escribir, una transaccion por particion.
"""
import datetime as dt
import re
import sqlite3
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal, InvalidOperation

from pyspark.errors import AnalysisException, IllegalArgumentException, NumberFormatException, Py4JJavaError
from pyspark.sql import _arbol as T, _disco as D, _fechas
from pyspark.sql._nucleo import DataFrame, Poda
from pyspark.sql.types import (BinaryType, BooleanType, ByteType, DateType, DecimalType, DoubleType, FloatType, Flotante, IntegerType, LongType, NumericType, ShortType, StringType, StructField,
                               StructType, TimestampType, a_escala, esquema_ddl)

_TEXTOS = {"SQLITE_ERROR": "SQL error or missing database", "SQLITE_CONSTRAINT_PRIMARYKEY": "A PRIMARY KEY constraint failed", "SQLITE_CONSTRAINT_NOTNULL": "A NOT NULL constraint failed",
           "SQLITE_CONSTRAINT_CHECK": "A CHECK constraint failed", "SQLITE_CONSTRAINT_UNIQUE": "A UNIQUE constraint failed", "SQLITE_CONSTRAINT_FOREIGNKEY": "A foreign key constraint failed"}
_REPARTO = ("partitioncolumn", "lowerbound", "upperbound", "numpartitions")


def _java(causa, metodo): return Py4JJavaError("", f"An error occurred while calling o99.{metodo}.\n: {causa}")


def _abrir(url, o, metodo):
    if not url.startswith("jdbc:"): raise _java("java.sql.SQLException: No suitable driver", metodo)
    if (d := o.get("driver", "org.sqlite.JDBC")) != "org.sqlite.JDBC": raise _java(f"java.lang.ClassNotFoundException: {d}", metodo)
    m = re.fullmatch(r"jdbc:sqlite:([^?]*)(?:\?(.*))?", url)
    if not m: raise _java("java.sql.SQLException: No suitable driver", metodo)          # como en Spark: falta el conector de esa base de datos
    return sqlite3.connect(m[1], isolation_level=None), dict(p.partition("=")[::2] for p in (m[2] or "").split("&") if p)


def _pide(c, consulta, metodo, datos=()):
    try: return c.execute(consulta, datos)
    except sqlite3.Error as e: raise _queja(e, metodo) from None


def _queja(e, metodo):
    n = getattr(e, "sqlite_errorname", None) or "SQLITE_ERROR"
    return _java(f"org.sqlite.SQLiteException: [{n}] {_TEXTOS.get(n, 'SQL error or missing database')} ({e})", metodo)


# ---------------------------------------------------------------- Tipos
def _tipo(decl):
    """El tipo de Spark de una columna, segun como se declaro en la base de datos. Una columna calculada no tiene tipo."""
    m = re.match(r"\s*(\w*)[^(]*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?", decl or "")
    n, a, b = m[1].upper(), m[2], m[3]
    if n in ("INTEGER", "SMALLINT", "TINYINT", "MEDIUMINT"): return IntegerType()
    if n in ("INT", "INT8"): return LongType()
    if n == "BIGINT": return DecimalType(20, 0)
    if n in ("REAL", "DOUBLE"): return DoubleType()
    if n == "FLOAT": return FloatType()
    if n in ("TEXT", "VARCHAR", "CHAR", "CLOB", "NVARCHAR", "CHARACTER"): return StringType()
    if n in ("BOOLEAN", "BIT"): return BooleanType()
    if n == "DATE": return DateType()
    if n in ("TIMESTAMP", "DATETIME"): return TimestampType()
    if n in ("BLOB", "BINARY"): return BinaryType()
    if n == "DECIMAL" and a: return DecimalType(int(a), int(b or 0))
    return DecimalType(38, 18)


def _declarado(c, rel, metodo):
    """[(columna, tipo declarado)] de una tabla o de una consulta."""
    nombres = [d[0] for d in _pide(c, f"SELECT * FROM {rel} WHERE 1=0", metodo).description]
    c.execute(f"CREATE TEMP VIEW _spark AS SELECT * FROM {rel}")
    tipos = [f[2] or "" for f in c.execute("PRAGMA temp.table_info(_spark)")]
    c.execute("DROP VIEW temp._spark")
    if any(t in ("TEXT", "INT", "NUM", "REAL", "BLOB") for t in tipos): tipos = _solo_declarados(c, rel, nombres, tipos)
    return list(zip(nombres, tipos))


def _solo_declarados(c, rel, nombres, tipos):
    """Desde la 3.41, SQLite tambien pone un tipo a las columnas calculadas. Un conversor solo salta con las que de verdad lo declaran."""
    lista = c.execute("PRAGMA database_list").fetchone()[2]
    otra = sqlite3.connect(lista, detect_types=sqlite3.PARSE_DECLTYPES)
    class Si(bytes): ...
    antes = dict(sqlite3.converters)
    try:
        for t in ("TEXT", "INT", "NUM", "REAL", "BLOB"): sqlite3.register_converter(t, Si)
        def cierto(n, t):
            if t not in ("TEXT", "INT", "NUM", "REAL", "BLOB"): return t
            f = otra.execute(f'SELECT "{n}" FROM {rel} WHERE "{n}" IS NOT NULL LIMIT 1').fetchone()
            return t if f is None or isinstance(f[0], Si) else ""
        return [cierto(n, t) for n, t in zip(nombres, tipos)]
    finally: otra.close(); sqlite3.converters.clear(); sqlite3.converters.update(antes)


def _milis(ms): return _fechas.EPOCA + dt.timedelta(milliseconds=ms)


def _llega(v, t, decl, extra, metodo):
    """Un dato de la base, convertido como lo hace el conector."""
    if v is None: return None
    if isinstance(t, StringType):
        v = v.decode("utf-8", "replace") if isinstance(v, bytes) else str(v)
        m = re.match(r"\s*CHAR\((\d+)\)", decl or "", re.I)
        return v.ljust(int(m[1])) if m else v
    if isinstance(t, BinaryType): return v if isinstance(v, bytes) else str(v).encode()
    try:
        if isinstance(t, DecimalType): return a_escala(Decimal(str(v)), t.scale)
        if isinstance(t, BooleanType): return bool(int(v))
        if isinstance(t, (DoubleType, FloatType)): return (Flotante if isinstance(t, FloatType) else float)(v)
        if isinstance(t, NumericType): return int(float(v))
    except (ValueError, InvalidOperation):
        raise _java(f"java.sql.SQLException: Bad value for type {'BigDecimal' if isinstance(t, DecimalType) else t.simple} : {v}", metodo) from None
    if isinstance(v, (int, float)): v = _milis(v); return _fechas.salir(v).date() if isinstance(t, DateType) else v
    fmt = extra.get("date_string_format", "yyyy-MM-dd HH:mm:ss.SSS")
    try:
        if fmt == "yyyy-MM-dd": dt.date.fromisoformat(v)
        elif not re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(\.\d+)?", v): raise ValueError
        v = _fechas.leer_instante(v)
    except ValueError: raise _java(f"java.sql.SQLException: Error parsing {'date' if isinstance(t, DateType) else 'time stamp'}", metodo) from None
    return _fechas.salir(v).date() if isinstance(t, DateType) else v


# ---------------------------------------------------------------- Leer
def _tabla(o, escribe=False):
    """Lo que se pone detras del FROM."""
    if "url" not in o: raise IllegalArgumentException("", "requirement failed: Option 'url' is required.")
    if escribe and "query" in o: raise IllegalArgumentException("", "requirement failed: Option 'dbtable' is required. Option 'query' is not applicable while writing.")
    if "dbtable" in o and "query" in o: raise IllegalArgumentException("", "Both 'dbtable' and 'query' can not be specified at the same time.")
    if "dbtable" not in o and "query" not in o: raise IllegalArgumentException("", "Option 'dbtable' or 'query' is required.")
    k = "dbtable" if "dbtable" in o else "query"
    if not o[k].strip(): raise IllegalArgumentException("", f"Option `{k}` can not be empty.")
    if k == "dbtable": return o[k].partition(";")[0]          # de varias ordenes, el conector solo hace la primera
    _tabla.n += 1
    return f"({o[k]}) SPARK_GEN_SUBQ_{_tabla.n}"
_tabla.n = -1


def _entero(v):
    try: return int(v)
    except ValueError: raise NumberFormatException("", f'For input string: "{v}"') from None


def _cortes(o, esq):
    """Las condiciones que separan cada particion, con las mismas cuentas que Spark. Los limites reparten: no filtran."""
    dado = [k for k in _REPARTO if k in o]
    if [k for k in dado if k != "numpartitions"] and "query" in o and "partitioncolumn" in o:
        raise IllegalArgumentException("", "requirement failed: \nOptions 'query' and 'partitionColumn' can not be specified together.\nPlease define the query using `dbtable` option instead and make sure to qualify\n"
                                       "the partition columns using the supplied subquery alias to resolve any ambiguity.\nExample :\nspark.read.format(\"jdbc\")\n  .option(\"url\", jdbcUrl)\n  .option(\"dbtable\", \"(select c1, c2 from t1) as "
                                       "subq\")\n  .option(\"partitionColumn\", \"c1\")\n  .option(\"lowerBound\", \"1\")\n  .option(\"upperBound\", \"100\")\n  .option(\"numPartitions\", \"3\")\n  .load()")
    if dado and len(dado) < 4 and dado != ["numpartitions"]:
        raise IllegalArgumentException("", "requirement failed: When reading JDBC data sources, users need to specify all or none for the following options: 'partitionColumn', 'lowerBound', 'upperBound', and "
                                       "'numPartitions'")
    if len(dado) < 4: return [None]
    n = o["partitioncolumn"].strip('"`')
    f = next((f for f in esq if f.name.lower() == n.lower()), None)
    if f is None: raise AnalysisException("", f"User-defined partition column {n} not found in the JDBC relation: {esq.simple}.")
    if isinstance(f.dataType, DateType):
        def lee(v): return _fechas.leer_fecha(v).toordinal()
        def pon(v): return f"'{dt.date.fromordinal(v)}'"
    elif isinstance(f.dataType, TimestampType):
        def lee(v): return (_fechas.leer_instante(v) - _fechas.EPOCA) // _fechas.MICRO
        def pon(v): return f"'{_fechas.escribir(_fechas.EPOCA + v * _fechas.MICRO)}'"
    elif isinstance(f.dataType, NumericType): lee, pon = _entero, str
    else: raise AnalysisException("", f"Partition column type should be numeric, date, or timestamp, but {f.dataType.simple} found.")
    a, b, k = lee(o["lowerbound"]), lee(o["upperbound"]), _entero(o["numpartitions"])
    if a > b:
        raise IllegalArgumentException("", "requirement failed: Operation not allowed: the lower bound of partitioning column is larger than the upper bound. "
                                       f"Lower bound: {o['lowerbound']}; Upper bound: {o['upperbound']}")
    if b - a < k: k = b - a
    if k <= 1: return [None]
    def parte(x): return (Decimal(x) / k).quantize(Decimal(1).scaleb(-18), ROUND_HALF_EVEN)
    justo = parte(b) - parte(a)
    paso = int(justo)
    corte = a + int((Decimal(str((justo - paso) * k / paso)) / 2 * paso).quantize(Decimal(1), ROUND_HALF_UP))
    sal, col = [], f'"{f.name}"'
    for i in range(k):
        abajo = f"{col} >= {pon(corte)}" if i else None
        corte += paso
        arriba = f"{col} < {pon(corte)}" if i < k - 1 else None
        sal.append(abajo if arriba is None else f"{arriba} or {col} is null" if abajo is None else f"{abajo} AND {arriba}")
    return sal


class LecturaJdbc(DataFrame):
    """Una tabla de la base de datos. Cada particion es una consulta, y solo pide las columnas que hacen falta."""
    def __init__(self, sesion, o, rel, columnas, esq, cortes):
        self._o, self._rel, self._decl, self._cortes = o, rel, dict(columnas), cortes
        super().__init__(sesion, esq, self._leer, 1, self._dibujo)
        self._pide = self._apuntar
        if o.get("pushdownpredicate", "true") == "true": self._bd = self, set(), set()
        self._es(lambda: T.P("rel", cols=T.columnas(self.schema), fmt="jdbc", nombre=f"JDBCRelation({rel}) [numPartitions={len(cortes)}]", fuente=self, tam=2**63 - 1))
        self._crudo = lambda: ["UnresolvedDataSource format: jdbc, isStreaming: false, paths: 0 provided"]

    def _apuntar(self, ids, sin_filtros=False):
        """Las columnas que hacen falta y, aparte, las que se piden a la base de datos: las de los filtros que hace ella no viajan."""
        for k, v in ((self, ids), ((self, "viaja"), ids if sin_filtros is False else sin_filtros)):
            antes = Poda.pedidas.get(k, set())
            Poda.pedidas[k] = None if v is None or antes is None else antes | set(v)

    def _hacen_falta(self, k=None):
        ids = Poda.pedidas.get(k or self)
        return [f for f, i in zip(self.schema, self.schema.ids) if ids is None or any(i is x for x in ids)]

    @property
    def rdd(self):
        r = super().rdd
        r.getNumPartitions = lambda: len(self._cortes)          # se sabe sin leer nada
        return r

    def _dibujo(self):
        q = D.Filtros(getattr(self, "_conds", []), len(self.schema)).txt_datos()
        if q and self._o.get("pushdownpredicate", "true") == "true": q = "*" + re.sub(r"(?<=\)), (?=[A-Z][A-Za-z]+\()", ", *", q)
        fs = self._hacen_falta((self, "viaja"))
        return [f"Scan JDBCRelation({self._rel}) [numPartitions={len(self._cortes)}] [{','.join(f.name for f in fs)}] PushedFilters: [{q}], ReadSchema: {StructType(fs).simple}"]

    def _leer(self):
        if (n := _entero(self._o.get("fetchsize", 0))) < 0: raise _java(f"java.lang.IllegalArgumentException: requirement failed: Invalid value `{n}` for parameter `fetchsize`. The minimum value is 0.", "collect")
        c, extra = _abrir(self._o["url"], self._o, "collect")
        try:
            pedidas = [f.name for f in self._hacen_falta()]
            cols, sal = ", ".join(f'"{n}"' for n in pedidas) or "1", []
            for corte in self._cortes:
                filas = _pide(c, f"SELECT {cols} FROM {self._rel}" + (f" WHERE {corte}" if corte else ""), "collectToPython").fetchall()
                def fila(f):
                    m = dict(zip(pedidas, f))
                    return tuple(_llega(m.get(x.name), x.dataType, self._decl.get(x.name), extra, "collectToPython") for x in self.schema)
                sal.append([fila(f) for f in filas])
            return sal
        finally: c.close()


def leer(sesion, o, esq, predicados=None):
    rel = _tabla(o)
    if predicados is None and ("query" in o or 0 < len([k for k in _REPARTO if k in o]) < 4): _cortes(o, StructType([]))          # antes de abrir nada
    c, _ = _abrir(o["url"], o, "load")
    try: columnas = _declarado(c, rel, "load")
    finally: c.close()
    suyo = StructType([StructField(n, _tipo(t)) for n, t in columnas])
    if "customschema" in o:
        dado = {f.name.lower(): f.dataType for f in esquema_ddl(o["customschema"])}
        suyo = StructType([StructField(f.name, dado.get(f.name.lower(), f.dataType)) for f in suyo])
    if esq is not None and [(f.name, f.dataType) for f in esq] != [(f.name, f.dataType) for f in suyo]:
        raise AnalysisException("USER_SPECIFIED_AND_ACTUAL_SCHEMA_MISMATCH", f"The user-specified schema doesn't match the actual schema:\nuser-specified: {esq.toDDL()}, actual: {suyo.toDDL()}. If you're using\n"
                                "DataFrameReader.schema API or creating a table, please do not specify the schema.\nOr if you're scanning an existed table, please drop it and re-create it.", "42K03")
    return LecturaJdbc(sesion, o, rel, columnas, suyo, predicados if predicados is not None else _cortes(o, suyo))


# ---------------------------------------------------------------- Escribir
_SQL = {IntegerType: "INTEGER", ShortType: "INTEGER", ByteType: "BYTE", LongType: "BIGINT", DoubleType: "DOUBLE PRECISION", FloatType: "REAL", BooleanType: "BIT(1)", StringType: "TEXT", BinaryType: "BLOB",
        TimestampType: "TIMESTAMP", DateType: "DATE"}


def _en_sql(t):
    if isinstance(t, DecimalType): return f"DECIMAL({t.precision},{t.scale})"
    if type(t) not in _SQL: raise IllegalArgumentException("", f"Can't get JDBC type for {t.simple}.")
    return _SQL[type(t)]


def _sale(v):
    if isinstance(v, Decimal): return f"{v:f}"
    if isinstance(v, bool): return int(v)
    if isinstance(v, dt.datetime): return (_fechas.instante(v) - _fechas.EPOCA) // dt.timedelta(milliseconds=1)
    if isinstance(v, dt.date): return (_fechas.instante(dt.datetime(v.year, v.month, v.day)) - _fechas.EPOCA) // dt.timedelta(milliseconds=1)
    return float(v) if isinstance(v, float) else v


def escribir(w):
    """`w` es df.write, ya con sus opciones."""
    d, o = w._d, w._o
    if w._por: raise AnalysisException("", "'jdbc' does not support partitioning.")
    t, esq = _tabla(o, True), d.schema
    c, _ = _abrir(o["url"], o, "jdbc")
    try:
        try: hay = [x[0] for x in c.execute(f"SELECT * FROM {t} WHERE 1=0").description]
        except sqlite3.Error: hay = None
        if hay is not None and w._m == "ignore": return
        if hay is not None and w._m == "error": raise AnalysisException("", f"Table or view '{t}' already exists. SaveMode: ErrorIfExists.")
        nombres = d.columns
        if hay is not None and w._m == "append":
            suyas = {n.lower(): n for n in hay}
            for f in esq:
                if f.name.lower() not in suyas:
                    raise AnalysisException("COLUMN_NOT_DEFINED_IN_TABLE", f'"{f.dataType.sql}" column `{f.name}` is not defined in table `{t}`, defined table columns are: {", ".join(f"`{n}`" for n in [*hay, f.name])}.', "42703")
            nombres = [suyas[n.lower()] for n in d.columns]
        tipos = [_en_sql(f.dataType) for f in esq]
        if hay is None: _pide(c, f"SELECT * FROM {t} WHERE 1=0", "jdbc")          # el conector no llega a crear una tabla nueva: falla, sea cual sea el modo
        if w._m == "overwrite":
            otros = {f.name.lower(): p for f, p in ((f, re.search(rf"\b{re.escape(f.name)}\s+(\w+(?:\([^)]*\))?)", o.get("createtablecolumntypes", ""), re.I)) for f in esq) if p}
            _pide(c, f"DROP TABLE {t}", "jdbc")
            cols = ", ".join(f'"{f.name}" {otros[f.name.lower()][1] if f.name.lower() in otros else x} {"" if f.nullable else "NOT NULL"}' for f, x in zip(esq, tipos))
            _pide(c, f"CREATE TABLE {t} ({cols})", "jdbc")
    finally: c.close()
    if (k := _entero(o.get("numpartitions", 0))) and d.rdd.getNumPartitions() > k: d = d.coalesce(k)
    meter = f"INSERT INTO {t} ({', '.join(f'{chr(34)}{n}{chr(34)}' for n in nombres)}) VALUES ({', '.join('?' * len(nombres))})"
    partes = d._ejecutar("write")
    c, _ = _abrir(o["url"], o, "jdbc")
    try:
        for p in partes:          # cada particion es una transaccion: o entra entera o no entra nada de ella
            c.execute("BEGIN")
            try: c.executemany(meter, [tuple(map(_sale, f)) for f in p]); c.execute("COMMIT")
            except sqlite3.Error as e: c.execute("ROLLBACK"); raise _queja(e, "jdbc") from None
    finally: c.close()
