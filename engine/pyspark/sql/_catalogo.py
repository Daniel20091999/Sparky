"""El catalogo: bases de datos, tablas con nombre y las ordenes de SQL que las crean, las llenan y las borran.

Una tabla son dos cosas: unos ficheros en una carpeta y una ficha que dice como se llama, que columnas tiene y donde estan.
Las fichas viven en un `Almacen`. Sin Hive, el almacen se pierde al cerrar la sesion y los ficheros se quedan.
"""
import copy
import functools
import os
import re
import shutil
import time
import uuid
from collections import namedtuple
from types import SimpleNamespace as Nodo

from pyspark.errors import AnalysisException, ArithmeticException, IllegalArgumentException, NoSimulado, ParseException, Py4JJavaError, SparkNoSuchElementException, SparkRuntimeException
from pyspark.sql import _disco as D, _expr as X, _memoria as M
from pyspark.storagelevel import StorageLevel
from pyspark.sql.types import (_DDL_, ArrayType, BinaryType, BooleanType, DateType, MapType, NullType, NumericType, StringType, StructField, StructType,
                               TimestampNTZType, TimestampType, esquema_ddl)

STR, BOOL = StringType(), BooleanType()
_NO_ADMITE = "The feature is not supported: "
MALOS = {
    "SCHEMA_ALREADY_EXISTS": ("42P06", "Cannot create schema `{0}` because it already exists.\nChoose a different name, drop the existing schema, or add the IF NOT EXISTS clause to tolerate pre-existing schema."),
    "SCHEMA_NOT_FOUND": ("42704", "The schema `spark_catalog`.`{0}` cannot be found. Verify the spelling and correctness of the schema and catalog.\nIf you did not qualify the name with a catalog, verify the current_schema() "
                         "output, or qualify the name with the correct catalog.\nTo tolerate the error on drop use DROP SCHEMA IF EXISTS."),
    "SCHEMA_NOT_EMPTY": ("2BP01", "Cannot drop a schema `{0}` because it contains objects.\nUse DROP SCHEMA ... CASCADE to drop the schema and all its objects."),
    "REQUIRES_SINGLE_PART_NAMESPACE": ("42K05", "spark_catalog requires a single-part namespace, but got identifier {0}."),
    "UNSUPPORTED_FEATURE.DROP_DATABASE": ("0A000", _NO_ADMITE + "Drop the default database `spark_catalog`.`default`."),
    "UNSUPPORTED_FEATURE.TABLE_OPERATION": ("0A000", _NO_ADMITE + "Table {0} does not support {1}. Please check the current catalog and namespace to make sure the qualified table name is expected, and also check the "
                                            'catalog implementation which is configured by "spark.sql.catalog".'),
    "INVALID_SCHEMA_OR_RELATION_NAME": ("42602", "`{0}` is not a valid name for tables/schemas. Valid names only contain alphabet characters, numbers and _."),
    "WRONG_COMMAND_FOR_OBJECT_TYPE": ("42809", "The operation {0} requires a {1}. But {2} is a {3}. Use {4} instead."),
    "TABLE_OR_VIEW_ALREADY_EXISTS": ("42P07", "Cannot create table or view {0} because it already exists.\nChoose a different name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate pre-existing objects."),
    "CREATE_EXTERNAL_TABLE_WITHOUT_LOCATION": ("42601", "CREATE EXTERNAL TABLE must be accompanied by LOCATION."),
    "CANNOT_TRUNCATE_EXTERNAL_TABLE": ("0A000", "Operation not allowed: TRUNCATE TABLE on external tables: {0}."),
    "COLUMN_ALREADY_EXISTS": ("42711", "The column `{0}` already exists. Choose another name or rename the existing column."),
    "COLUMN_NOT_FOUND": ("42703", 'The column `{0}` cannot be found. Verify the spelling and correctness of the column name according to the SQL config "spark.sql.caseSensitive".'),
    "INVALID_TEMP_OBJ_REFERENCE": ("42K0F", "Cannot create the persistent object {0} of the type VIEW because it references to the temporary object `{1}` of the type VIEW. Please make the temporary object `{1}` "
                                   "persistent, or make the persistent object {0} temporary."),
    "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST": ("KD000", 'Cannot write incompatible data for the table {0}: Cannot safely cast `{1}` "{2}" to "{3}".'),
    "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS": ("KD000", "Cannot write incompatible data for the table {0}: Cannot write extra columns {1}."),
    "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS": ("21S01", "Cannot write to {0}, the reason is not enough data columns:\nTable columns: {1}.\nData columns: {2}."),
    "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS": ("21S01", "Cannot write to {0}, the reason is too many data columns:\nTable columns: {1}.\nData columns: {2}."),
    "PARTITIONS_NOT_FOUND": ("428FT", "The partition(s) {0} cannot be found in table {1}.\nVerify the partition specification and table name.\nTo tolerate the error on drop use ALTER TABLE … DROP IF EXISTS PARTITION."),
    "PARTITIONS_ALREADY_EXIST": ("428FT", "Cannot ADD or RENAME TO partition(s) {0} in table {1} because they already exist.\nChoose a different name, drop the existing partition, or add the IF NOT EXISTS clause to "
                                 "tolerate a pre-existing partition."),
    "NOT_A_PARTITIONED_TABLE": ("42809", "Operation {0} is not allowed for {1} because it is not a partitioned table."),
    "INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY": ("42601", "The partition command is invalid. Table {0} is not partitioned."),
    "PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO": ("42601", "partitionBy() cannot be used with insertInto(). Partition columns for table {0} are determined by the table definition."),
    "UNABLE_TO_INFER_SCHEMA": ("42KD9", "Unable to infer schema for {0}. It must be specified manually."),
    "UNSUPPORTED_OVERWRITE.TABLE": ("42902", "Can't overwrite the target that is also being read from. The target table is {0}."),
    "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE": ("42809", "'{0}' expects a table but {1} is a view."),
}

# Los niveles que entiende SQL son los de Java: se llaman casi igual que los de Python, pero sin _SER guardan sin empaquetar.
_NIVELES_SQL = {"NONE": (False, False, False, False), "OFF_HEAP": (True, True, True, False), "DISK_ONLY": (True, False, False, False), "DISK_ONLY_2": (True, False, False, False, 2), "DISK_ONLY_3": (True, False, False, False, 3)}
_NIVELES_SQL |= {f"MEMORY_{d}{s}{r}": (d != "ONLY", True, False, not s, 2 if r else 1) for d in ("ONLY", "AND_DISK") for s in ("", "_SER") for r in ("", "_2")}


def malo(cond, *datos):
    estado, texto = MALOS[cond]
    raise AnalysisException(cond, texto.format(*datos), estado)


def cita(partes): return ".".join(f"`{p}`" for p in partes)
def _lista(ns): return ", ".join(f"`{n}`" for n in ns)
def _casa(patron, n): return patron is None or any(re.fullmatch(p.strip().replace("*", ".*"), n, re.I) for p in patron.split("|"))


# ---------------------------------------------------------------- Las fichas
class Base:
    """Una base de datos: un nombre y una carpeta donde nacen sus tablas."""
    def __init__(self, nombre, nota="", ruta=None): self.nombre, self.nota, self._ruta = nombre, nota, ruta


class Tabla:
    """La ficha de una tabla o de una vista permanente."""
    def __init__(self, base, nombre, fmt, o, esq, ruta, tipo="MANAGED", por=(), cubo=None, orden=()):
        self.base, self.nombre, self.fmt, self.o, self.ruta, self.tipo = base, nombre, fmt, o, ruta, tipo
        self.por, self.cubo, self.orden = list(por), cubo, list(orden)          # cubo: (columnas, n)
        mias = [p.lower() for p in self.por]
        suelta = {f.name.lower(): f for f in esq}
        fs = [f for f in esq if f.name.lower() not in mias] + [suelta[p] for p in mias]          # las de particion, al final
        self.esq = StructType([StructField(f.name, f.dataType, metadata=f.metadata) for f in fs])
        self.partes = set() if self.por else None          # las particiones apuntadas en el catalogo: "dia=2025-01-05"
        self.notas, self.defectos, self.nota, self.props, self.cuenta = {}, {}, None, {}, None
        self.filas, self.datos = None, {}          # lo que apunta ANALYZE TABLE
        self.fs, self.nacio, self.de_sql = None, time.strftime("%a %b %d %H:%M:%S %Z %Y"), False
        self.texto = self.cols = None          # de una vista: su consulta

    @property
    def clave(self): return self.base, self.nombre
    @property
    def largo(self): return cita(["spark_catalog", self.base, self.nombre])
    @property
    def punto(self): return f"spark_catalog.{self.base}.{self.nombre}"

    def renombrada(self, k): self.o = {c: v for c, v in self.o.items() if c != k}; return self

    def ficheros(self):
        """La lista de ficheros se mira una vez y se recuerda. Lo que llegue despues por otro camino no se ve hasta REFRESH TABLE."""
        from pyspark.sql._ficheros import listar
        if self.fs is None:
            fs = listar([self.ruta], {}) if os.path.exists(self.ruta) else []
            if self.partes is not None: fs = [f for f in fs if f.ruta[len(self.ruta) + 1:].rpartition("/")[0] in self.partes]
            self.fs = fs
        return self.fs

    def leer(self, sesion):
        from pyspark.sql._ficheros import DataFrameReader
        if self.texto is not None: return self._mirar_vista(sesion)
        r = DataFrameReader(sesion).format(self.fmt)
        r._o = {k.lower(): v for k, v in self.o.items() if k.lower() not in ("compression", "mode")}
        if self.fmt == "jdbc": return r.load()
        d = r.schema(self.esq)._abrir([self.ruta], cubo=self.cubo and ([next(f.name for f in self.esq if f.name.lower() == c.lower()) for c in self.cubo[0]], self.cubo[1]), tabla=self)
        d._nombre, d._ficha = self.clave, self
        d._es(lambda p=d._log: p().con(nombre=".".join(("spark_catalog", *self.clave))))
        return d

    def _mirar_vista(self, sesion):
        """Una vista permanente se calcula cada vez, en la base donde se creo y sin ver las vistas temporales."""
        from pyspark.sql._consulta import Lector, Plan
        antes = sesion._bd, sesion._vistas
        sesion._bd, sesion._vistas = self.base, {}
        try: return Plan(sesion).renombrar(Plan(sesion).consulta(Lector(self.texto).sentencia()), self.cols)
        finally: sesion._bd, sesion._vistas = antes

    def tocada(self):
        self.fs = self.cuenta = self.filas = None; self.datos = {}
        if self.ruta: M.cambia(self.ruta)

    def borrar(self):
        if self.tipo == "MANAGED": shutil.rmtree(self.ruta, ignore_errors=True)

    def encontrar(self):
        """Las carpetas de particion que hay en el disco, estan apuntadas o no."""
        def baja(d, resto):
            if not resto: yield ""; return
            for n in sorted(os.listdir(d)) if os.path.isdir(d) else ():
                if n.lower().startswith(resto[0].lower() + "="):
                    for x in baja(f"{d}/{n}", resto[1:]): yield n + ("/" + x if x else "")
        return set(baja(self.ruta, self.por))

    def bytes(self): return sum(os.path.getsize(os.path.join(r, n)) for r, _, ns in os.walk(self.ruta) for n in ns if n[0] not in "._") if self.ruta else 0


def _sin_vista(vistas, nombre):
    """Borra una vista temporal, y con ella lo que tuviera guardado."""
    v = vistas.pop(nombre.lower(), None)
    M.quita_vista(v)
    return v is not None


class Almacen:
    """Las bases y las tablas que conoce una sesion."""
    def __init__(self, sesion): self.conf, self.bases, self.tablas = sesion.conf, {"default": Base("default", "default database")}, {}

    def ruta_de(self, base):
        b = self.bases[base]
        if b._ruta: return b._ruta
        from pyspark.sql._ficheros import _absoluta
        raiz = _absoluta(self.conf.get("spark.sql.warehouse.dir"))
        return raiz if base == "default" else f"{raiz}/{base}.db"

    def base(self, n):
        n = n.lower()
        return self.bases.get(n) or malo("SCHEMA_NOT_FOUND", n)

    def poner(self, t): self.tablas[t.clave] = t
    def quitar(self, t):
        if t.ruta: M.borra(t.ruta)
        t.borrar(); self.tablas.pop(t.clave, None)


_HIVE = {}          # los metastores abiertos: carpeta -> (su marca, el almacen)


def abrir_metastore(sesion):
    """Con enableHiveSupport() las fichas se guardan en la carpeta metastore_db, y otra sesion las vuelve a encontrar."""
    d = os.path.abspath("metastore_db")
    marca = f"{d}/service.properties"
    sello = open(marca, encoding="utf-8").read() if os.path.exists(marca) else None
    if sello is None or _HIVE.get(d, (None,))[0] != sello:
        os.makedirs(d, exist_ok=True); sello = uuid.uuid4().hex
        with open(marca, "w", encoding="utf-8") as f: f.write(sello)
        open("derby.log", "w").close()
        _HIVE[d] = sello, Almacen(sesion)
    a = _HIVE[d][1]
    a.conf = sesion.conf
    return a


def nombre_de(sesion, partes, base=None):
    """(base, tabla) de un nombre escrito como movs, riesgos.movs o spark_catalog.riesgos.movs."""
    p = [x.lower() for x in partes]
    if len(p) == 3 and p[0] == "spark_catalog": p = p[1:]
    if len(p) > 3: raise AnalysisException("", f"Couldn't find a catalog to handle the identifier {'.'.join(partes)}.")
    if len(p) > 2: malo("REQUIRES_SINGLE_PART_NAMESPACE", cita(partes))
    return ((base or sesion._bd).lower(), p[0]) if len(p) == 1 else (p[0], p[1])


def buscar(sesion, partes, largo=False):
    """La ficha de una tabla, o el error de que no esta. Con `largo`, el error lleva el nombre completo."""
    from pyspark.sql._consulta import no_esta
    k = nombre_de(sesion, partes)
    return sesion._alm.tablas.get(k) or no_esta(["spark_catalog", *k] if largo else partes, sesion)


def solo_tabla(sesion, partes, orden):
    t = buscar(sesion, partes)
    return malo("EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE", orden, t.largo) if t.tipo == "VIEW" else t


def _valido(n):
    if not re.fullmatch(r"\w+", n, re.A): malo("INVALID_SCHEMA_OR_RELATION_NAME", n)


# ---------------------------------------------------------------- Meter filas
class Asigna(X.Conversion):
    """El dato, del tipo de la columna donde se guarda. Si no cabe, falla: nunca se recorta."""
    def __init__(self, h, t, col): super().__init__(h, t); self.col = col
    def nulo(self, esq): return True

    def ev(self, f):
        try: return super().ev(f)
        except ArithmeticException:
            raise ArithmeticException("CAST_OVERFLOW_IN_TABLE_INSERT", f'Fail to assign a value of "{self.de.sql}" type to the "{self._t.sql}" type column or variable `{self.col}` due to an overflow. '
                                      "Use `try_cast` on the input value to tolerate overflow and return NULL instead.", "22003") from None


def asignable(a, b):
    """¿Deja Spark guardar un dato de tipo a en una columna de tipo b? De texto a numero o a fecha, nunca."""
    if a == b or isinstance(a, NullType) or isinstance(a, NumericType) and isinstance(b, NumericType): return True
    if isinstance(a, ArrayType) and isinstance(b, ArrayType): return asignable(a.elementType, b.elementType)
    if isinstance(a, MapType) and isinstance(b, MapType): return asignable(a.keyType, b.keyType) and asignable(a.valueType, b.valueType)
    if isinstance(a, StructType) and isinstance(b, StructType): return len(a) == len(b) and all(asignable(x.dataType, y.dataType) for x, y in zip(a, b))
    fechas = (DateType, TimestampType, TimestampNTZType)
    return isinstance(b, StringType) and not isinstance(a, (ArrayType, MapType, StructType, BinaryType)) or isinstance(a, fechas) and isinstance(b, fechas)


def acoplar(d, t, fuentes):
    """d con las columnas y los tipos de la tabla. `fuentes` dice de donde sale cada una."""
    esq = d.schema
    for f, e in zip(t.esq, fuentes):
        a = e.ligar(esq).t
        if not asignable(a, f.dataType): malo("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST", t.largo, f.name, a.sql, f.dataType.sql)
    return d._proyectar([X.Alias(Asigna(e, f.dataType, f.name), f.name) for f, e in zip(t.esq, fuentes)])


def meter(sesion, t, d, pisa=False, por_nombre=False, cols=None, fijas=None):
    """INSERT INTO, INSERT OVERWRITE e insertInto(). Por posicion, salvo que se pida por nombre."""
    if t.tipo == "VIEW" or t.fmt == "jdbc": raise NoSimulado("Insertar en una vista o en una tabla JDBC")
    fijas = {k.lower(): v for k, v in (fijas or {}).items()}
    if sobra := [k for k in fijas if k not in map(str.lower, t.por)]: malo("PARTITIONS_NOT_FOUND", _lista(sobra), t.largo)
    dadas = {k: v for k, v in fijas.items() if v is not None}
    libres, suyas = [f.name for f in t.esq if f.name.lower() not in dadas], d._propias()
    falta = {f.name.lower(): t.defectos[f.name.lower()][1] if f.name.lower() in t.defectos else X.Lit(None) for f in t.esq}
    if por_nombre: cols = d.columns
    if cols:
        vistas = set()
        for c in cols:
            if c.lower() in vistas: malo("COLUMN_ALREADY_EXISTS", c.lower())
            vistas.add(c.lower())
        if raras := [c for c in cols if c.lower() not in map(str.lower, libres)]:
            if por_nombre: malo("INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS", t.largo, _lista(raras))
            X.no_resuelta([raras[0]], t.esq)
    esperadas = cols or libres
    if t.fmt == "delta" and len(suyas) < len(esperadas):
        raise AnalysisException("DELTA_INSERT_COLUMN_ARITY_MISMATCH", f"Cannot write to '{t.punto}', not enough data columns; target table has {len(esperadas)} column(s) but the inserted data has {len(suyas)} column(s)")
    if len(suyas) != len(esperadas):
        pocas = len(suyas) < len(esperadas)
        x = "INSERT_COLUMN_ARITY_MISMATCH." + ("NOT_ENOUGH" if pocas else "TOO_MANY") + "_DATA_COLUMNS"
        try: malo(x, t.largo, _lista(f.name for f in t.esq) if not cols else _lista(cols), _lista(d.columns))
        except AnalysisException as e:
            if dadas: e._clase = "INSERT_PARTITION_COLUMN_ARITY_MISMATCH"
            raise
    de = dict(zip(map(str.lower, esperadas), suyas))
    dinamico = pisa and t.por and sesion.conf.get("spark.sql.sources.partitionOverwriteMode", "static").lower() == "dynamic"
    if pisa and not dinamico and t.fmt != "delta" and lee_de(d, t): malo("UNSUPPORTED_OVERWRITE.TABLE", t.largo)
    es = [X.Cast(X.Lit(dadas[f.name.lower()]), f.dataType) if f.name.lower() in dadas else de.get(f.name.lower()) or falta[f.name.lower()] for f in t.esq]
    d = d._proyectar([X.Alias(X.Cast(e, f.dataType), f.name) for e, f in zip(es, t.esq)]) if t.fmt == "delta" else acoplar(d, t, es)          # Delta convierte los tipos sin protestar
    grabar(t, d, pisa, bool(dinamico or pisa and dadas))
    if pisa and dadas and not dinamico and len(dadas) == len(t.por) and d.isEmpty():          # sin filas nuevas, la particion se queda vacia
        for p in _de_spec(t, dadas): shutil.rmtree(f"{t.ruta}/{p}", ignore_errors=True)


def lee_de(d, t):
    from pyspark.sql._ficheros import _origenes
    return any(getattr(x, "_nombre", None) == t.clave for x in _origenes(d))


def grabar(t, d, pisa, por_partes=False):
    from pyspark.sql._ficheros import DataFrameWriter
    if t.fmt == "delta":
        from pyspark.sql import _delta
        return _delta.grabar(t, d, pisa, por_partes)
    w = DataFrameWriter(d).format(t.fmt).mode("overwrite" if pisa else "append")
    w._o = {k.lower(): v for k, v in t.o.items()} | ({"partitionoverwritemode": "dynamic"} if por_partes else {"partitionoverwritemode": "static"})
    w._por, w._cubo, w._orden = t.por, t.cubo and (t.cubo[1], t.cubo[0]), t.orden
    nuevas = w._guardar(t.ruta, t.nombre)
    if t.por: t.partes = nuevas | (t.partes if por_partes or not pisa else set())
    t.tocada()


# ---------------------------------------------------------------- saveAsTable, insertInto y CREATE TABLE ... AS
def crear_con_datos(w, partes):
    """La tabla que nace de un DataFrame. `w` es su df.write, con el formato, el modo y el reparto."""
    from pyspark.sql._ficheros import _absoluta, _con_file, _uri
    d = w._d
    s, esq = d.sparkSession, d.schema
    s._viva()
    base, n = nombre_de(s, partes)
    s._alm.base(base)
    _valido(n)
    largo, hay = cita(["spark_catalog", base, partes[-1]]), s._alm.tablas.get((base, n))
    fmt = w._f.lower()
    if hay and w._m == "error": malo("TABLE_OR_VIEW_ALREADY_EXISTS", cita([base, n]) if fmt == "delta" else largo)
    if hay and w._m == "ignore": return None
    if hay and hay.tipo == "VIEW": raise NoSimulado("Guardar una tabla con el nombre de una vista")
    if w._orden and not w._cubo: raise AnalysisException("SORT_BY_WITHOUT_BUCKETING", "sortBy must be used together with bucketBy.", "42601")
    if w._cubo:
        if not 0 < w._cubo[0] <= 100000:
            raise AnalysisException("INVALID_BUCKET_COUNT", f"Number of buckets should be greater than 0 but less than or equal to bucketing.maxBuckets (`100000`). Got `{w._cubo[0]}`.", "22003")
        for q, ns in (("bucket", w._cubo[1]), ("sort", w._orden)):
            for x in ns:
                if x.lower() not in map(str.lower, esq.names):
                    raise AnalysisException("COLUMN_NOT_DEFINED_IN_TABLE", f"{q} column `{x}` is not defined in table {largo}, defined table columns are: {_lista(esq.names)}.", "42703")
                if x.lower() in map(str.lower, w._por):
                    raise AnalysisException("", f"{'Bucketing' if q == 'bucket' else 'Bucket sorting'} column '{x}' should not be part of partition columns '{', '.join(w._por)}'.")
    if hay and w._m == "append": anadir(w, hay); return hay
    if fmt == "delta":
        from pyspark.sql import _delta
        return _delta.guardar_tabla(w, base, n, hay)
    opc = {w._c.get(k, k): v for k, v in w._o.items() if k not in ("path", "partitionoverwritemode")}
    raiz = s._alm.ruta_de(base)
    if "path" in w._o:
        ruta, tipo = en_almacen(w._o["path"], raiz), "EXTERNAL"
        if not hay and w._m in ("error", "ignore") and os.path.isdir(ruta) and os.listdir(ruta):
            raise AnalysisException("", f"CREATE-TABLE-AS-SELECT cannot create table with location to a non-empty directory {_uri(ruta)}. To allow overwriting the existing non-empty directory, set "
                                    "'spark.sql.legacy.allowNonEmptyLocationInCTAS' to true.")
    else:
        ruta, tipo = f"{raiz}/{n}", "MANAGED"
        if not (hay and hay.ruta == ruta) and os.path.isdir(ruta) and os.listdir(ruta): _ocupada(largo, ruta)
    t = Tabla(base, n, fmt, opc, esq, ruta, tipo, w._por, w._cubo and (w._cubo[1], w._cubo[0]), w._orden)
    if hay and lee_de(d, t): malo("UNSUPPORTED_OVERWRITE.TABLE", largo)
    w2 = copy.copy(w)
    w2._m = "append" if w._m == "append" else "overwrite"
    w2._o = {k: v for k, v in w._o.items() if k != "partitionoverwritemode"} | {"partitionoverwritemode": "static"}
    if hay and hay.ruta != ruta: hay.borrar()
    if hay: s._alm.tablas.pop(hay.clave, None)          # Spark la borra antes de calcular: si algo falla ahora, ya no hay tabla
    nuevas = w2._guardar(ruta, n)
    if t.por: t.partes = nuevas
    s._alm.poner(t)
    return t


def _ocupada(largo, ruta):
    from pyspark.sql._ficheros import _con_file
    raise SparkRuntimeException("LOCATION_ALREADY_EXISTS", f"Cannot name the managed table as {largo}, as its associated location '{_con_file(ruta)}' already exists. Please pick a different table name, or remove the existing location first.", "42710")


def en_almacen(ruta, raiz):
    """Una ruta relativa se cuenta desde la carpeta de la base de datos, no desde donde estas."""
    from pyspark.sql._ficheros import _absoluta
    return _absoluta(ruta if re.match(r"[A-Za-z][A-Za-z0-9+.\-]*:|[/\\]", ruta) else f"{raiz}/{ruta}")


def anadir(w, t):
    """saveAsTable en modo append: las columnas se buscan por su nombre."""
    d, clase = w._d, {"csv": "CSV", "json": "Json", "text": "Text", "parquet": "Parquet", "orc": "Orc"}
    esq, fmt = d.schema, w._f.lower()
    def suyo(f): return "DeltaDataSource" if f == "delta" else f"{clase.get(f, f)}DataSourceV2"
    if fmt != t.fmt: raise AnalysisException("", f"The format of the existing table {t.punto} is `{suyo(t.fmt)}`. It doesn't match the specified format `{suyo(fmt)}`.")
    if fmt == "delta":
        from pyspark.sql import _delta
        return _delta.anadir(w, t)
    if len(t.esq) != len(esq): raise AnalysisException("", f"The column number of the existing table {t.punto} ({t.esq.simple}) doesn't match the data schema ({esq.simple}).")
    suyas = {c.lower(): e for c, e in zip(d.columns, d._propias())}
    for f in t.esq:
        if f.name.lower() not in suyas: raise AnalysisException("", f"Cannot resolve '{f.name}' given input columns: [{', '.join(d.columns)}].")
    if list(map(str.lower, w._por)) != list(map(str.lower, t.por)):
        raise AnalysisException("", f"Specified partitioning does not match that of the existing table {t.punto}.\nSpecified partition columns: [{', '.join(w._por)}]\nExisting partition columns: [{', '.join(t.por)}]")
    grabar(t, acoplar(d, t, [suyas[f.name.lower()] for f in t.esq]), False)


def insertar(w, nombre, overwrite):
    """df.write.insertInto()"""
    s = w._d.sparkSession
    s._viva()
    partes = X._partir(nombre)
    if w._cubo: raise AnalysisException("", "'insertInto' does not support bucketBy right now.")
    t = buscar(s, partes)
    if w._por: malo("PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO", t.largo)
    meter(s, t, w._d, overwrite if overwrite is not None else w._m == "overwrite")


def crear(sesion, n):
    """CREATE TABLE"""
    from pyspark.sql import _consulta
    from pyspark.sql._ficheros import DataFrameReader, DataFrameWriter, NOMBRES
    base, nom = nombre_de(sesion, n.partes)
    sesion._alm.base(base); _valido(nom)
    largo, raiz = cita(["spark_catalog", base, nom]), sesion._alm.ruta_de(base)
    hay = sesion._alm.tablas.get((base, nom))
    if (n.fmt or "").lower() == "delta" and not n.como:
        from pyspark.sql import _delta
        return _delta.crear(sesion, n, base, nom, hay)
    if n.cambia: malo("UNSUPPORTED_FEATURE.TABLE_OPERATION", largo, "REPLACE TABLE AS SELECT" if n.q else "REPLACE TABLE")
    fmt = (n.fmt or "parquet").lower()
    if fmt != "jdbc" and fmt not in NOMBRES: raise Py4JJavaError("", f"An error occurred while calling o99.sql.\n: org.apache.spark.SparkClassNotFoundException: [DATA_SOURCE_NOT_FOUND] Failed to find the data source: {n.fmt}. Make sure the provider name is correct and the package is properly registered and compatible with your Spark version. SQLSTATE: 42K02")
    if n.como:
        o = buscar(sesion, n.como)
        n.esq, n.notas, n.por, fmt = o.esq, dict(o.notas), list(o.por), o.fmt
    ruta = n.ruta or next((v for k, v in n.opc.items() if k.lower() == "path"), None)
    opc = {k: v for k, v in n.opc.items() if k.lower() != "path"}
    if n.externa and not ruta: malo("CREATE_EXTERNAL_TABLE_WITHOUT_LOCATION")
    if hay and n.calla: return
    if hay: malo("TABLE_OR_VIEW_ALREADY_EXISTS", largo)
    if n.q:
        w = DataFrameWriter(_consulta.Plan(sesion).consulta(n.q)).format(fmt).options(**opc)
        if ruta: w.option("path", ruta)
        w._por, w._cubo, w._orden = n.por, n.cubo, n.orden
        t = crear_con_datos(w, n.partes)
    else:
        if fmt == "jdbc": t = Tabla(base, nom, fmt, opc, DataFrameReader(sesion).format("jdbc").options(**opc).load().schema, None, "EXTERNAL")
        else:
            lugar, por, esq = en_almacen(ruta, raiz) if ruta else f"{raiz}/{nom}", n.por, n.esq
            if esq is None:          # sin columnas: se miran los ficheros que ya hay
                try: d = DataFrameReader(sesion).format(fmt).options(**opc)._abrir([lugar])
                except AnalysisException as x:
                    if x.getCondition() not in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"): raise
                    malo("UNABLE_TO_INFER_SCHEMA", NOMBRES[fmt])
                esq, por = d.schema, [f.name for f in d._carpetas]
            vistas = set()
            for f in esq:
                if f.name.lower() in vistas: malo("COLUMN_ALREADY_EXISTS", f.name.lower())
                vistas.add(f.name.lower())
            for p in por:
                if p.lower() not in vistas: raise AnalysisException("COLUMN_NOT_DEFINED_IN_TABLE", f"partition column `{p}` is not defined in table {largo}, defined table columns are: {_lista(esq.names)}.", "42703")
            if not ruta and os.path.isdir(lugar) and os.listdir(lugar): _ocupada(largo, lugar)
            t = Tabla(base, nom, fmt, opc, esq, lugar, "EXTERNAL" if ruta else "MANAGED", por, n.cubo and (n.cubo[1], n.cubo[0]), n.orden)
            if not ruta: os.makedirs(lugar, exist_ok=True)
        t.de_sql = n.esq is not None
        sesion._alm.poner(t)
    t.notas, t.defectos, t.nota, t.props = n.notas, n.defectos, n.nota, n.props


# ---------------------------------------------------------------- Particiones
def _carpeta(t, spec):
    """dia=2025-01-05, a partir de {dia: '2025-01-05'}."""
    return "/".join(f"{p}={D.escapar(spec[p.lower()])}" for p in t.por)


def _de_spec(t, spec):
    """Las particiones apuntadas que cumplen lo que se pide, que puede ser solo una parte."""
    quiero = {f"{k.lower()}={D.escapar(v)}" for k, v in spec.items() if v is not None}
    return sorted(p for p in t.partes if quiero <= {x.partition("=")[0].lower() + "=" + x.partition("=")[2] for x in p.split("/")})


def _en_spec(spec): return "PARTITION (" + ", ".join(f"`{k}` = {X.texto(v)}" for k, v in spec.items()) + ")"


def reparar(t, modo="add"):
    """MSCK REPAIR TABLE: apunta las carpetas nuevas y, si se pide, olvida las que ya no estan."""
    if not t.por: malo("NOT_A_PARTITIONED_TABLE", "MSCK REPAIR TABLE", t.largo)
    hay = t.encontrar()
    if modo in ("add", "sync"): t.partes |= hay
    if modo in ("drop", "sync"): t.partes &= hay
    t.tocada()


# ---------------------------------------------------------------- Leer las ordenes (`l` es el Lector de la consulta)
def _si(l, *ps):
    """IF [NOT] EXISTS"""
    if not l.toma("if"): return False
    for p in ps: l.exige(p)
    return True


def _texto(l):
    if l.i >= len(l.t) or l.t[l.i][0] != "str": l.error()
    l.i += 1
    return X._sin_barras(l.t[l.i - 1][1].replace("''", "'"))


def _nombre(l):
    n = l.nombre()
    if l.mira("-") and l.i + 1 < len(l.t):
        n = l.s[l.pos[l.i - 1]:].split()[0]
        raise ParseException("INVALID_IDENTIFIER", f"The unquoted identifier {n} is invalid and must be back quoted as: `{n}`.\nUnquoted identifiers can only contain ASCII letters ('a' - 'z', 'A' - 'Z'), digits "
                             "('0' - '9'), and underbar ('_').\nUnquoted identifiers must also not start with a digit.\nDifferent data sources and meta stores may impose additional restrictions on valid identifiers.", "42602")
    return n


def _partes(l):
    if l.mira("identifier") and l.sigue("("): return l.nombre_tabla()
    ns = [_nombre(l)]
    while l.toma("."): ns.append(_nombre(l))
    return ns


def _base(l):
    p = _partes(l)
    if len(p) == 2 and p[0].lower() == "spark_catalog": p = p[1:]
    return p


def _una(p):
    if len(p) > 1: malo("REQUIRES_SINGLE_PART_NAMESPACE", cita(p))
    return p[0]


def _props(l):
    """(clave = valor, 'otra.clave' 'valor')"""
    sal = {}
    l.exige("(")
    def una():
        k = _texto(l) if l.t[l.i][0] == "str" else ".".join(l.nombre_tabla())
        v = None
        l.toma("=")
        if not l.mira(",", ")"):
            if l.t[l.i][0] == "str": v = _texto(l)
            else: v = l.t[l.i][1]; v = v.lower() if l.t[l.i][0] == "id" else v; l.i += 1
        sal[k] = v
    l.lista(una); l.exige(")")
    return sal


def _spec(l):
    """PARTITION (dia = '2025-01-05', canal)"""
    if not l.toma("partition"): return None
    l.exige("("); sal = {}
    def una():
        n = l.nombre()
        sal[n] = l.suma().ev(()) if l.toma("=") else None
    l.lista(una); l.exige(")")
    return sal


def _trozo(l, i): return l.s[l.pos[i]:l.pos[l.i] if l.i < len(l.pos) else len(l.s)].strip()


def _columnas(l, entre=True):
    """(id INT NOT NULL COMMENT 'x', saldo DECIMAL(12,2) DEFAULT 0): las columnas, sus comentarios y sus valores por defecto."""
    fs, notas, defectos = [], {}, {}
    if entre: l.exige("(")
    def una():
        n = l.nombre(); l.toma(":"); i, hondo = l.i, 0
        if l.i >= len(l.t) or not l.es("id"): l.error()
        l.i += 1
        while l.i < len(l.t) and (hondo or l.mira("(", "<")):
            v = l.t[l.i][1]; hondo += (v in "(<") - (v in ")>"); l.i += 1
        fs.append(StructField(n, _DDL_(_trozo(l, i)).tipo()))
        while True:
            if l.toma("not"): l.exige("null"); fs[-1].nullable = False
            elif l.toma("comment"): notas[n.lower()] = _texto(l)
            elif l.toma("default"): i = l.i; e = l.o(); defectos[n.lower()] = _trozo(l, i), e
            elif l.mira("primary", "unique", "check", "references", "generated", "constraint"): raise NoSimulado(f"{l.t[l.i][1].upper()} en CREATE TABLE")
            else: break
    l.lista(una)
    if entre: l.exige(")")
    return StructType(fs), notas, defectos


def _crear(l):
    l.i += 1
    cambia = bool(l.toma("or") and (l.exige("replace") or True))
    glob = bool(l.toma("global"))
    temporal, externa = l.toma("temp", "temporary"), l.toma("external")
    if not temporal and l.toma("database", "schema", "namespace"):
        n = Nodo(que="crear_base", calla=_si(l, "not", "exists"), nombre=_base(l), nota="", ruta=None)
        while que := l.toma("comment", "location", "with"):
            if que == "with": raise NoSimulado("WITH DBPROPERTIES")
            setattr(n, "nota" if que == "comment" else "ruta", _texto(l))
        return n
    if l.toma("table"):
        if temporal: raise ParseException("_LEGACY_ERROR_TEMP_0046", "CREATE TEMPORARY TABLE is not supported yet. Please use CREATE TEMPORARY VIEW as an alternative.")
        n = Nodo(que="crear_tabla", calla=_si(l, "not", "exists"), partes=_partes(l), cambia=cambia, externa=bool(externa), como=None, q=None, notas={}, defectos={}, nota=None, props={}, opc={}, fmt=None,
                 ruta=None, por=[], cubo=None, orden=[], esq=None)
        if l.toma("like"): n.como = _partes(l)
        if l.mira("(") and not l.sigue("select", "with"): n.esq, n.notas, n.defectos = _columnas(l)
        while que := l.toma("using", "options", "partitioned", "clustered", "location", "comment", "tblproperties"):
            if que == "using": n.fmt = l.nombre()
            if que == "options": n.opc = _props(l)
            if que == "location": n.ruta = _texto(l)
            if que == "comment": n.nota = _texto(l)
            if que == "tblproperties": n.props = _props(l)
            if que == "partitioned":
                l.exige("by")
                if l.sigue(",", ")", a=2): n.por = l.nombres()
                else:
                    esq, notas, _ = _columnas(l)
                    n.por, n.esq, n.notas = esq.names, StructType([*(n.esq or []), *esq]), n.notas | notas
            if que == "clustered":
                l.exige("by"); cs = l.nombres()
                if l.toma("sorted"): l.exige("by"); n.orden = l.nombres()
                l.exige("into"); n.cubo = int(l.t[l.i][1]), cs; l.i += 1; l.exige("buckets")
        if l.mira("stored", "row"): raise NoSimulado("STORED AS y ROW FORMAT, las tablas con formato de Hive,")
        if l.toma("as") or l.mira("select", "with"): n.q = l.consulta()
        return n
    if not l.toma("view"): raise NoSimulado("Crear en SQL algo que no sea una base de datos, una tabla o una vista")
    calla = _si(l, "not", "exists")
    if temporal:
        n = l.nombre(); cols = l.nombres() if l.mira("(") else None
        if l.toma("using"):
            fmt = l.nombre()
            return Nodo(que="vista_de", nombre=n, fmt=fmt, opc=_props(l) if l.toma("options") else {}, cambia=cambia, glob=glob)
        l.exige("as")
        return Nodo(que="crear", nombre=n, cols=cols, q=l.consulta(), cambia=cambia, glob=glob)
    n = Nodo(que="crear_vista", partes=_partes(l), cols=l.nombres() if l.mira("(") else None, nota=None, cambia=cambia, calla=calla)
    if l.toma("comment"): n.nota = _texto(l)
    l.exige("as"); i = l.i; n.q = l.consulta(); n.texto = _trozo(l, i)
    return n


def _meter(l):
    l.i += 1
    pisa = l.toma("into", "overwrite") == "overwrite"
    l.toma("table")
    n = Nodo(que="meter", pisa=pisa, partes=_partes(l), fijas=_spec(l), cols=None, por_nombre=False)
    if l.toma("by"): l.exige("name"); n.por_nombre = True
    elif l.mira("(") and not l.sigue("select", "with", "values", "from", "("): n.cols = l.nombres()
    n.q = l.consulta()
    return n


def _alterar(l):
    l.i += 1
    if not l.toma("table"): raise NoSimulado("ALTER sobre algo que no sea una tabla")
    n = Nodo(que="alterar", partes=_partes(l))
    def specs():
        sal = [_spec(l)]
        while l.mira("partition") or l.toma(","): sal.append(_spec(l))
        return sal
    if l.toma("rename"):
        if l.toma("to"): n.hace, n.a = "renombrar", _partes(l)
        elif l.toma("column"): l.nombre(); l.exige("to"); l.nombre(); n.hace, n.op = "no", "RENAME COLUMN"
        else: raise NoSimulado("ALTER TABLE ... RENAME PARTITION")
    elif l.toma("add"):
        if l.toma("columns", "column"):
            if l.mira("("): n.esq, n.notas, _ = _columnas(l)
            else: n.esq, n.notas, _ = _columnas(l, False)
            n.hace = "columnas"
        elif l.toma("constraint"):
            n.nombre = l.nombre(); l.exige("check"); l.exige("("); i = l.i; l.o(); n.expr = " ".join(l.s[l.pos[k]:l.pos[k + 1]].strip() for k in range(i, l.i)); l.exige(")"); n.hace = "regla"          # Delta guarda la regla palabra a palabra
        else: n.calla, n.hace = _si(l, "not", "exists"), "poner"; n.specs = specs()
    elif l.toma("drop"):
        if l.toma("constraint"): n.calla = _si(l, "exists"); n.nombre, n.hace = l.nombre(), "sin_regla"
        elif l.toma("columns", "column"): l.nombres() if l.mira("(") else l.nombre(); n.hace, n.op = "no", "DROP COLUMN"
        else: n.calla, n.hace = _si(l, "exists"), "quitar"; n.specs = specs()
    elif l.toma("set"):
        if not l.toma("tblproperties"): raise NoSimulado("Ese ALTER TABLE ... SET")
        n.hace, n.props = "props", _props(l)
    elif l.toma("unset"): l.exige("tblproperties"); n.calla, n.hace, n.props = _si(l, "exists"), "sin_props", _props(l)
    elif l.toma("alter", "change"):
        l.toma("column"); n.col = l.nombre()
        if que := l.toma("set", "drop"): l.exige("not"); l.exige("null"); n.hace, n.admite = "nulos", que == "drop"
        else:
            if not l.toma("comment"): raise NoSimulado("Ese ALTER COLUMN")
            n.hace, n.nota = "nota", _texto(l)
    else: raise NoSimulado("Ese ALTER TABLE")
    return n


def _mostrar(l):
    l.i += 1
    def en(): return _una(_base(l)) if l.toma("in", "from") else None
    def patron():
        l.toma("like")
        return _texto(l) if l.i < len(l.t) and l.t[l.i][0] == "str" else None
    que = l.toma("databases", "schemas", "namespaces", "tables", "views", "columns", "partitions", "tblproperties", "create", "catalogs")
    if que in ("databases", "schemas", "namespaces"): return Nodo(que="ver_bases", patron=patron())
    if que in ("tables", "views"): b = en(); return Nodo(que="mostrar", vistas=que == "views", base=b, patron=patron())
    if que == "columns": l.toma("in", "from") or l.error(); return Nodo(que="ver_columnas", partes=_partes(l))
    if que == "partitions": return Nodo(que="ver_particiones", partes=_partes(l), spec=_spec(l))
    if que == "tblproperties":
        p, k = _partes(l), None
        if l.toma("("): k = _texto(l) if l.t[l.i][0] == "str" else ".".join(l.nombre_tabla()); l.exige(")")
        return Nodo(que="ver_props", partes=p, clave=k)
    if que == "create" and l.toma("table"): return Nodo(que="ver_crear", partes=_partes(l))
    raise NoSimulado("Esa orden SHOW")


def _sin_permisos(l, que):
    s = l.s.strip()
    x = ParseException("INVALID_STATEMENT_OR_CLAUSE", f"The statement or clause: {que} is not valid.", "42601")
    x.args = (f"\n{x.args[0]}\n== SQL (line 1, position 1) ==\n{s}\n{'^' * len(s)}\n",)
    raise x


def leer_orden(l):
    """El arbol de una orden, o None si lo que viene es una consulta."""
    from pyspark.sql._consulta import OTRAS
    from pyspark.sql import _delta
    if (n := _delta.leer_orden(l)) is not None: return n
    if l.mira("create", "drop", "show") and l.sigue("role", "roles"): _sin_permisos(l, f"{l.t[l.i][1]} {l.t[l.i + 1][1]}".upper())
    if l.mira("create"): return _crear(l)
    if l.mira("insert"): return _meter(l)
    if l.mira("alter"): return _alterar(l)
    if l.mira("show"): return _mostrar(l)
    if l.mira("drop"):
        l.i += 1
        que = l.toma("view", "table", "database", "schema", "namespace")
        if not que: raise NoSimulado("Borrar en SQL algo que no sea una base de datos, una tabla o una vista")
        calla = _si(l, "exists")
        if que in ("view", "table"): n = Nodo(que="borrar" if que == "view" else "quitar", partes=_partes(l), calla=calla); l.toma("purge"); return n
        b = _base(l)
        return Nodo(que="quitar_base", nombre=b, calla=calla, todo=l.toma("cascade", "restrict") == "cascade")
    if l.mira("describe", "desc"):
        l.i += 1
        if (l.mira("database", "schema", "namespace")) and l.sigue(".") is False: l.i += 1; todo = bool(l.toma("extended")); return Nodo(que="describir_base", nombre=_base(l), todo=todo)
        l.toma("table")
        todo = bool(l.mira("extended", "formatted") and l.i + 1 < len(l.t) and not l.sigue(".") and (l.toma("extended", "formatted")))
        n = Nodo(que="describir", partes=_partes(l), todo=todo)
        if l.mira("partition"): raise NoSimulado("DESCRIBE de una partición")
        if l.i < len(l.t) and not l.mira(";"): n.que, n.col = "describir_columna", ".".join(l.nombre_tabla())
        return n
    if l.mira("use"):
        l.i += 1
        l.toma("database", "schema", "namespace")
        return Nodo(que="usar", nombre=_partes(l))
    if l.mira("truncate"): l.i += 1; l.exige("table"); return Nodo(que="vaciar", partes=_partes(l), spec=_spec(l))
    if l.mira("refresh"):
        l.i += 1
        if l.i < len(l.t) and l.t[l.i][0] == "str": raise NoSimulado("REFRESH con una ruta")
        l.toma("table"); return Nodo(que="refrescar", partes=_partes(l))
    if l.mira("msck"):
        l.i += 1
        if not l.toma("repair"): l.error()
        l.exige("table"); p, modo = _partes(l), l.toma("add", "drop", "sync") or "add"
        l.toma("partitions")
        return Nodo(que="reparar", partes=p, modo=modo)
    if l.mira("comment"):
        l.i += 1; l.exige("on")
        que = l.toma("table", "database", "schema")
        if not que: raise NoSimulado("COMMENT ON algo que no sea una tabla o una base de datos")
        p = _partes(l); l.exige("is")
        return Nodo(que="comentar", tabla=que == "table", partes=p, nota=None if l.toma("null") else _texto(l))
    if l.mira("analyze"):
        l.i += 1; l.exige("table"); p = _partes(l); l.exige("compute"); l.exige("statistics")
        cols = None
        if l.toma("for"):
            if l.toma("all"): l.exige("columns"); cols = "todas"
            else:
                l.exige("columns"); cols = [_una(l.nombre_tabla())]
                while l.toma(","): cols.append(_una(l.nombre_tabla()))
        if l.i < len(l.t) and not l.mira(";"): raise NoSimulado("Ese ANALYZE TABLE")
        return Nodo(que="contar", partes=p, cols=cols)
    if l.mira("cache"):
        l.i += 1; luego = bool(l.toma("lazy")); l.exige("table"); p = _partes(l)
        nivel, q = next((v for k, v in (_props(l) if l.toma("options") else {}).items() if k.lower() == "storagelevel"), None), None
        if nivel is not None:
            v = _NIVELES_SQL.get(nivel.upper())
            if not v: raise IllegalArgumentException("", f"Invalid StorageLevel: {nivel}")
            nivel = StorageLevel(*v)
        if l.mira("as", "select", "with"): l.toma("as"); q = l.consulta()
        if l.i < len(l.t) and not l.mira(";"): raise NoSimulado("Ese CACHE TABLE")
        return Nodo(que="recordar", partes=p, nivel=nivel, luego=luego, q=q)
    if l.mira("uncache"): l.i += 1; l.exige("table"); return Nodo(que="olvidar", calla=_si(l, "exists"), partes=_partes(l))
    if l.mira("clear") and l.sigue("cache"): l.i += 2; return Nodo(que="olvidar_todo")
    if l.mira("set"):
        m = re.fullmatch(r"\s*set(?:\s+(?P<k>[\w.\-]+)\s*(?P<i>=\s*(?P<v>.*?))?)?\s*;?\s*", l.s, re.I | re.S)
        if not m or m["k"] and m["k"].startswith("-") or not m["k"]: raise NoSimulado("Ese SET")
        l.i = len(l.t)
        return Nodo(que="ajustar", clave=m["k"], valor=m["v"] if m["i"] else None)
    if l.mira("reset"):
        m = re.fullmatch(r"\s*reset(?:\s+(?P<k>[\w.\-]+))?\s*;?\s*", l.s, re.I)
        if not m: raise NoSimulado("Ese RESET")
        l.i = len(l.t)
        return Nodo(que="reponer", clave=m["k"])
    if l.mira("explain"):
        l.i += 1
        modo = l.toma("extended", "cost", "formatted", "codegen") or "simple"
        return Nodo(que="explicar", modo=modo, de=l.sentencia())
    q = l.t[l.i][1].upper() if l.i < len(l.t) else ""
    if q in ("GRANT", "REVOKE"): _sin_permisos(l, q)          # Spark, sin nada mas, no tiene usuarios ni permisos
    if l.mira(*OTRAS): raise NoSimulado(f"La orden SQL {l.t[l.i][1].upper()}")
    return None


# ---------------------------------------------------------------- Hacer lo que piden
def _columna_de(t, c):
    f = next((f for f in t.esq if f.name.lower() == c.lower()), None)
    if f is None: raise AnalysisException("COLUMN_NOT_FOUND", f'The column `{c}` cannot be found. Verify the spelling and correctness of the column name according to the SQL config "spark.sql.caseSensitive".', "42703")
    return f


class Ordenes:
    """Una orden, un metodo con el nombre de su nodo. Devuelve (filas, columnas), una tabla o nada."""
    def delta(self, n):
        from pyspark.sql import _delta
        return getattr(_delta.Hacer(self.s), n.hace)(n)

    def __init__(self, sesion): self.s, self.a = sesion, sesion._alm

    def explicar(self, n):
        """EXPLAIN SELECT ...: el plan, en una sola casilla de texto."""
        from pyspark.sql._consulta import con_texto, ejecutar
        from pyspark.sql._fisico import explica
        if n.de.que not in ("consulta", "select", "conjunto"): raise NoSimulado("EXPLAIN de algo que no es una consulta")
        try: d = con_texto(ejecutar(self.s, n.de), n.de)
        except AnalysisException: raise NoSimulado("EXPLAIN de una consulta con un error") from None
        return [(explica(d, n.modo),)], [("plan", STR, True)]

    # --- bases de datos
    def crear_base(self, n):
        nom = _una(n.nombre)
        _valido(nom); nom = nom.lower()
        if nom in self.a.bases: return None if n.calla else malo("SCHEMA_ALREADY_EXISTS", nom)
        self.a.bases[nom] = Base(nom, n.nota, n.ruta and en_almacen(n.ruta, self.a.ruta_de("default")))
        os.makedirs(self.a.ruta_de(nom), exist_ok=True)

    def quitar_base(self, n):
        nom = _una(n.nombre).lower()
        if nom == "default": malo("UNSUPPORTED_FEATURE.DROP_DATABASE")
        if nom not in self.a.bases: return None if n.calla else malo("SCHEMA_NOT_FOUND", nom)
        suyas = [t for t in self.a.tablas.values() if t.base == nom]
        if suyas and not n.todo: malo("SCHEMA_NOT_EMPTY", nom)
        for t in suyas: self.a.quitar(t)
        shutil.rmtree(self.a.ruta_de(nom), ignore_errors=True)
        del self.a.bases[nom]

    def usar(self, n):
        p = [x.lower() for x in n.nombre]
        if p == ["spark_catalog"]: self.s._bd = "default"; return
        self.s._bd = self.a.base(_una(p[1:] if len(p) == 2 and p[0] == "spark_catalog" else p)).nombre

    def ver_bases(self, n): return [(b,) for b in sorted(self.a.bases) if _casa(n.patron, b)], [("namespace", STR, False)]

    def describir_base(self, n):
        from pyspark.sql._ficheros import _con_file
        b = self.a.base(_una(n.nombre))
        filas = [("Catalog Name", "spark_catalog"), ("Namespace Name", b.nombre), ("Comment", b.nota), ("Location", _con_file(self.a.ruta_de(b.nombre))), ("Owner", "alumno")]
        return filas + ([("Properties", "")] if n.todo else []), [("info_name", STR, False), ("info_value", STR, True)]

    # --- crear, llenar y borrar
    def crear_tabla(self, n): crear(self.s, n)

    def crear_vista(self, n):
        from pyspark.sql._consulta import Plan
        base, nom = nombre_de(self.s, n.partes)
        self.a.base(base); _valido(nom)
        largo, hay = cita(["spark_catalog", base, nom]), self.a.tablas.get((base, nom))
        if hay and n.calla: return
        if hay and not n.cambia or hay and hay.tipo != "VIEW": malo("TABLE_OR_VIEW_ALREADY_EXISTS", largo)
        self.s._usadas = []
        try: d = Plan(self.s).renombrar(Plan(self.s).consulta(n.q), n.cols)
        finally: usadas, self.s._usadas = self.s._usadas, None
        if usadas: malo("INVALID_TEMP_OBJ_REFERENCE", largo, usadas[0])
        t = Tabla(base, nom, None, {}, d.schema, None, "VIEW")
        t.texto, t.cols, t.nota = n.texto, n.cols, n.nota
        self.a.poner(t)

    def vista_de(self, n):
        from pyspark.sql._consulta import guardar_vista
        from pyspark.sql._ficheros import DataFrameReader
        guardar_vista(self.s, DataFrameReader(self.s).format(n.fmt).options(**n.opc).load(), f"`{n.nombre}`", n.cambia, n.glob)

    def meter(self, n):
        from pyspark.sql._consulta import Plan
        t = buscar(self.s, n.partes)
        q = n.q.cuerpo if n.q.que == "consulta" and not n.q.ctes else n.q
        if q.que == "valores":          # DEFAULT, en el sitio de un valor
            sitios = [c.lower() for c in n.cols] if n.cols else [f.name.lower() for f in t.esq if f.name.lower() not in {k.lower() for k, v in (n.fijas or {}).items() if v is not None}]
            def valor(e, k): return (t.defectos[k][1] if k in t.defectos else X.Lit(None)) if isinstance(e, X.Col) and [p.lower() for p in e.partes] == ["default"] else e
            q.filas = [[valor(e, sitios[i]) if i < len(sitios) else e for i, e in enumerate(f)] for f in q.filas]
        meter(self.s, t, Plan(self.s).consulta(n.q), n.pisa, n.por_nombre, n.cols, n.fijas)

    def quitar(self, n):
        from pyspark.sql._consulta import no_esta
        if len(n.partes) == 1 and _sin_vista(self.s._vistas, n.partes[0]): return
        k = nombre_de(self.s, n.partes)
        if t := self.a.tablas.get(k): self.a.quitar(t)
        elif not n.calla: no_esta(["spark_catalog", *k], self.s)

    def borrar(self, n):
        from pyspark.sql._consulta import no_esta
        if len(n.partes) == 2 and n.partes[0].lower() == "global_temp":
            if not _sin_vista(self.s._globales, n.partes[1]) and not n.calla: no_esta(n.partes, self.s)
            return
        if len(n.partes) == 1 and _sin_vista(self.s._vistas, n.partes[0]): return
        k = nombre_de(self.s, n.partes)
        t = self.a.tablas.get(k)
        if t is None: return None if n.calla else no_esta(["spark_catalog", *k], self.s)
        if t.tipo != "VIEW": malo("WRONG_COMMAND_FOR_OBJECT_TYPE", "DROP VIEW", "VIEW or METRIC_VIEW", t.punto, t.tipo, "DROP TABLE")
        self.a.quitar(t)

    def vaciar(self, n):
        t = solo_tabla(self.s, n.partes, "TRUNCATE TABLE")
        if t.tipo == "EXTERNAL": malo("CANNOT_TRUNCATE_EXTERNAL_TABLE", t.largo)
        if t.fmt == "delta":
            from pyspark.sql import _delta
            return _delta.vaciar(t, n)
        if n.spec and not t.por: malo("INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY", t.largo)
        for r in [f"{t.ruta}/{p}" for p in (_de_spec(t, n.spec or {}) if t.por else [])] or [t.ruta]: shutil.rmtree(r, ignore_errors=True); os.makedirs(r, exist_ok=True)
        t.tocada()

    # --- cambiar
    def alterar(self, n):
        t = solo_tabla(self.s, n.partes, "ALTER TABLE")
        if t.fmt == "delta":
            from pyspark.sql import _delta
            if _delta.alterar(self.s, t, n) is not False: return
        if n.hace in ("regla", "sin_regla", "nulos"): raise NoSimulado("Las restricciones en una tabla que no es Delta")
        corto = cita([t.base, t.nombre])
        if n.hace == "no": malo("UNSUPPORTED_FEATURE.TABLE_OPERATION", t.largo, n.op)
        if n.hace == "renombrar":
            base, nom = nombre_de(self.s, n.a, t.base)
            _valido(nom)
            if (base, nom) in self.a.tablas: malo("TABLE_OR_VIEW_ALREADY_EXISTS", cita([base, nom]))
            if base != t.base: raise NoSimulado("Cambiar una tabla de base de datos con RENAME TO")
            del self.a.tablas[t.clave]
            if t.tipo == "MANAGED":
                nueva = f"{self.a.ruta_de(base)}/{nom}"
                if os.path.exists(t.ruta): os.replace(t.ruta, nueva)
                t.ruta = nueva
            t.nombre, t.fs = nom, None
            self.a.poner(t)
        if n.hace == "columnas":
            for f in n.esq:
                if f.name.lower() in map(str.lower, t.esq.names): malo("COLUMN_ALREADY_EXISTS", f.name.lower())
            k = len(t.esq) - len(t.por)
            t.esq = StructType([*t.esq[:k], *n.esq, *t.esq[k:]]); t.notas |= n.notas
        if n.hace == "props": t.props |= n.props
        if n.hace == "sin_props": t.props = {k: v for k, v in t.props.items() if k not in n.props}
        if n.hace == "nota":
            if n.col.lower() not in map(str.lower, t.esq.names): X.no_resuelta([n.col], t.esq)
            t.notas[n.col.lower()] = n.nota
        if n.hace in ("poner", "quitar"):
            if not t.por: malo("INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY", t.largo)
            for spec in n.specs:
                m = {k.lower(): v for k, v in spec.items()}
                p = _carpeta(t, m) if set(m) == set(map(str.lower, t.por)) else None
                if n.hace == "poner":
                    if p is None: raise NoSimulado("ADD PARTITION sin todas las columnas de partición")
                    if p in t.partes and not n.calla: malo("PARTITIONS_ALREADY_EXIST", _en_spec(spec), corto)
                    t.partes.add(p); os.makedirs(f"{t.ruta}/{p}", exist_ok=True)
                elif p in t.partes:
                    t.partes.discard(p)
                    if t.tipo == "MANAGED": shutil.rmtree(f"{t.ruta}/{p}", ignore_errors=True)
                elif not n.calla: malo("PARTITIONS_NOT_FOUND", _en_spec(spec), corto)
            t.tocada()

    def comentar(self, n):
        if n.tabla: buscar(self.s, n.partes).nota = n.nota
        else: self.a.base(n.partes[-1]).nota = n.nota or ""

    def refrescar(self, n):
        if len(n.partes) == 1 and n.partes[0].lower() in self.s._vistas: return
        t = buscar(self.s, n.partes)
        t.fs = None
        if t.ruta: M.cambia(t.ruta)

    def reparar(self, n): reparar(solo_tabla(self.s, n.partes, "MSCK REPAIR TABLE"), n.modo)

    def contar(self, n):
        t = solo_tabla(self.s, n.partes, "ANALYZE TABLE")
        from pyspark.sql import _coste
        cols = [] if n.cols is None else [f.name for f in t.esq] if n.cols == "todas" else [_columna_de(t, c).name for c in n.cols]
        d = t.leer(self.s)
        t.filas = d.count()
        t.cuenta = f"{t.bytes()} bytes, {t.filas} rows"
        k = [f.name for f in t.esq]
        filas = d._ejecutar("collect") if cols else []
        for c in cols:
            dato = _coste.mira([f[k.index(c)] for p in filas for f in p], t.esq[c].dataType)
            if dato is None: raise NoSimulado("ANALYZE TABLE de una columna vacía o de un tipo compuesto")
            t.datos[c.lower()] = dato

    def describir_columna(self, n):
        """DESCRIBE EXTENDED tabla columna: su tipo y lo que apunto ANALYZE TABLE ... FOR COLUMNS."""
        if len(n.partes) == 1 and n.partes[0].lower() in self.s._vistas: raise NoSimulado("DESCRIBE de una columna de una vista")
        t = solo_tabla(self.s, n.partes, "DESCRIBE")
        f = _columna_de(t, n.col)
        filas = [("col_name", f.name), ("data_type", f.dataType.simple), ("comment", t.notas.get(f.name.lower()) or "NULL")]
        d = t.datos.get(f.name.lower())
        def v(x): return "NULL" if x is None else X.texto(x)
        if n.todo: filas += [(a, v(d and getattr(d, b))) for a, b in (("min", "menor"), ("max", "mayor"), ("num_nulls", "nulos"), ("distinct_count", "distintos"), ("avg_col_len", "media"), ("max_col_len", "tope"))] + [("histogram", "NULL")]
        return filas, [("info_name", STR, False), ("info_value", STR, False)]

    def recordar(self, n):
        if n.q is not None:          # CACHE TABLE nombre AS SELECT ...: crea una vista temporal y la guarda
            from pyspark.sql._consulta import Plan, guardar_vista
            guardar_vista(self.s, Plan(self.s).consulta(n.q), n.partes[0], False, False)
        d = self.s._vista(n.partes)
        M.guarda(d, n.nivel or StorageLevel.MEMORY_AND_DISK_DESER, ".".join(n.partes))
        if not n.luego: d.count()

    def olvidar(self, n):
        try: M.suelta(self.s._vista(n.partes))
        except AnalysisException:
            if not n.calla: raise
    def olvidar_todo(self, n): M.suelta_todo()

    def ajustar(self, n):
        c = self.s.conf
        if n.valor is not None: c.set(n.clave, n.valor)
        try: v = c.get(n.clave)
        except SparkNoSuchElementException: v = "<undefined>"
        if re.search(r"secret|password|token|access[.]?key", n.clave, re.I) and n.valor is None and v != "<undefined>": v = "*********(redacted)"
        return [(n.clave, v)], [("key", STR, False), ("value", STR, False)]

    def reponer(self, n): self.s.conf._repon(self.s.sparkContext._conf, n.clave)

    # --- mirar
    def mostrar(self, n):
        b = self.a.base(n.base or self.s._bd).nombre
        filas = [(b, t.nombre, False) for _, t in sorted(self.a.tablas.items()) if t.base == b and (not n.vistas or t.tipo == "VIEW")] + [("", v, True) for v in sorted(self.s._vistas)]
        return [f for f in filas if _casa(n.patron, f[1])], [("namespace", STR, False), ("viewName" if n.vistas else "tableName", STR, False), ("isTemporary", BOOL, False)]

    def ver_columnas(self, n): return [(c,) for c in self.s._vista(n.partes).columns], [("col_name", STR, False)]

    def ver_props(self, n):
        t = buscar(self.s, n.partes)
        if n.clave is None: return sorted(t.props.items()), [("key", STR, False), ("value", STR, False)]
        return [(n.clave, t.props.get(n.clave, f"Table {t.punto} does not have property: {n.clave}"))], [("key", STR, False), ("value", STR, False)]

    def ver_particiones(self, n):
        t = solo_tabla(self.s, n.partes, "SHOW PARTITIONS")
        if not t.por: malo("INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY", t.largo)
        return [(p,) for p in _de_spec(t, n.spec or {})], [("partition", STR, False)]

    def describir(self, n):
        from pyspark.sql._ficheros import _con_file
        cols = [("col_name", STR, False), ("data_type", STR, False), ("comment", STR, True)]
        temporal = len(n.partes) == 1 and n.partes[0].lower() in self.s._vistas or len(n.partes) == 2 and n.partes[0].lower() == "global_temp"
        t = None if temporal else buscar(self.s, n.partes)
        def ficha(f): return f.name, f.dataType.simple, t.notas.get(f.name.lower()) if t else None
        filas = [ficha(f) for f in (t.esq if t else self.s._vista(n.partes).schema)]
        if t is None: return filas, cols
        if t.por: filas += [("# Partition Information", "", ""), ("# col_name", "data_type", "comment")] + [ficha(f) for f in t.esq[len(t.esq) - len(t.por):]]
        if not n.todo: return filas, cols
        if t.tipo == "VIEW": raise NoSimulado("DESCRIBE EXTENDED de una vista")
        def pares(m): return "[" + ", ".join(f"{k}={'*********(redacted)' if re.search('url|password|user' if t.fmt == 'jdbc' else 'password', k, re.I) else v}" for k, v in m.items()) + "]"
        datos = [("Catalog", "spark_catalog"), ("Database", t.base), ("Table", t.nombre), ("Created Time", t.nacio), ("Last Access", "UNKNOWN"), ("Created By", "Spark 4.3.0"), ("Type", t.tipo), ("Provider", t.fmt)]
        if t.cubo: datos += [("Num Buckets", str(t.cubo[1])), ("Bucket Columns", f"[{_lista(t.cubo[0])}]"), ("Sort Columns", f"[{_lista(t.orden)}]")]
        if t.nota is not None: datos.append(("Comment", t.nota))
        if t.props: datos.append(("Table Properties", pares(dict(sorted(t.props.items())))))
        if t.cuenta: datos.append(("Statistics", t.cuenta))
        if t.ruta: datos.append(("Location", _con_file(t.ruta)))
        if t.o: datos.append(("Storage Properties", pares(t.o)))
        if t.por: datos.append(("Partition Provider", "Catalog"))
        filas += [("", "", ""), ("# Detailed Table Information", "", "")] + [(a, b, "") for a, b in datos]
        if t.defectos: filas += [("", "", ""), ("# Column Default Values", "", "")] + [(f.name, f.dataType.simple, t.defectos[f.name.lower()][0]) for f in t.esq if f.name.lower() in t.defectos]
        return filas, cols

    def ver_crear(self, n):
        t = buscar(self.s, n.partes)
        if t.fmt == "delta": raise AnalysisException("DELTA_OPERATION_NOT_ALLOWED", "Operation not allowed: `SHOW CREATE TABLE` is not supported for Delta tables;")
        if t.tipo == "VIEW" or t.fmt == "jdbc": raise NoSimulado("SHOW CREATE TABLE de una vista o de una tabla JDBC")
        from pyspark.sql._ficheros import _con_file
        def q(s): return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"
        def col(f):
            k = f.name.lower()
            tipo = f.dataType.sql + (" COLLATE UTF8_BINARY" if isinstance(f.dataType, StringType) and not t.de_sql else "")
            return f"  {f.name} {tipo}" + (f" DEFAULT {t.defectos[k][0]}" if k in t.defectos else "") + (f" COMMENT {q(t.notas[k])}" if k in t.notas else "")
        def mapa(m): return "(\n" + ",\n".join(f"  {q(k)} = {q(v)}" for k, v in sorted(m.items())) + ")"
        s = f"CREATE TABLE {t.punto} (\n" + ",\n".join(map(col, t.esq)) + f")\nUSING {t.fmt}\n"
        if t.o: s += f"OPTIONS {mapa(t.o)}\n"
        if t.por: s += f"PARTITIONED BY ({', '.join(t.por)})\n"
        if t.cubo: s += f"CLUSTERED BY ({', '.join(t.cubo[0])})\n" + (f"SORTED BY ({', '.join(t.orden)})\n" if t.orden else "") + f"INTO {t.cubo[1]} BUCKETS\n"
        if t.tipo == "EXTERNAL": s += f"LOCATION '{_con_file(t.ruta)}'\n"
        if t.nota is not None: s += f"COMMENT {q(t.nota)}\n"
        if t.props: s += f"TBLPROPERTIES {mapa(t.props)}\n"
        return [(s,)], [("createtab_stmt", STR, False)]


# ---------------------------------------------------------------- spark.catalog
Database = namedtuple("Database", "name catalog description locationUri")
CatalogMetadata = namedtuple("CatalogMetadata", "name description")
Columna = namedtuple("Column", "name description dataType nullable isPartition isBucket isCluster")


class Table(namedtuple("Table", "name catalog namespace description tableType isTemporary")):
    __slots__ = ()
    @property
    def database(self): return self.namespace[0] if self.namespace and len(self.namespace) == 1 else None


class Catalogo:
    def __init__(self, sesion): self._s, self._o = sesion, Ordenes(sesion)

    # --- bases de datos
    def currentDatabase(self): return self._s._bd
    def currentCatalog(self): return "spark_catalog"
    def setCurrentDatabase(self, dbName): self._o.usar(Nodo(nombre=[dbName]))
    def setCurrentCatalog(self, catalogName):
        if catalogName != "spark_catalog": raise NoSimulado("Usar otro catálogo")
    def listCatalogs(self, pattern=None): return [c for c in [CatalogMetadata("spark_catalog", None)] if _casa(pattern, c.name)]

    def getDatabase(self, dbName):
        from pyspark.sql._ficheros import _con_file
        b = self._s._alm.base(dbName.removeprefix("spark_catalog."))
        return Database(b.nombre, "spark_catalog", b.nota, _con_file(self._s._alm.ruta_de(b.nombre)))

    def listDatabases(self, pattern=None): return [self.getDatabase(b) for b in sorted(self._s._alm.bases) if _casa(pattern, b)]
    def databaseExists(self, dbName): return dbName.lower().removeprefix("spark_catalog.") in self._s._alm.bases

    # --- tablas
    def _tabla(self, t): return Table(t.nombre, "spark_catalog", [t.base], t.nota, t.tipo, False)
    def _partes(self, tabla, base=None): return ([base] if base else []) + X._partir(tabla)
    def _temporal(self, p): return len(p) == 1 and p[0].lower() in self._s._vistas

    def listTables(self, dbName=None, pattern=None):
        n = self._s._alm.base(dbName or self._s._bd).nombre
        ts = [self._tabla(t) for _, t in sorted(self._s._alm.tablas.items()) if t.base == n] + [Table(v, None, [], None, "TEMPORARY", True) for v in sorted(self._s._vistas)]
        return [t for t in ts if _casa(pattern, t.name)]

    def getTable(self, tableName):
        p = self._partes(tableName)
        return Table(p[0].lower(), None, [], None, "TEMPORARY", True) if self._temporal(p) else self._tabla(buscar(self._s, p))

    def tableExists(self, tableName, dbName=None):
        try: self.getTable(tableName) if not dbName else buscar(self._s, [dbName, tableName])
        except AnalysisException: return False
        return True

    def listColumns(self, tableName, dbName=None):
        p = self._partes(tableName, dbName)
        t = None if self._temporal(p) else buscar(self._s, p)
        por, cubo = [x.lower() for x in t.por] if t else [], [x.lower() for x in t.cubo[0]] if t and t.cubo else []
        return [Columna(f.name, t.notas.get(f.name.lower()) if t else None, f.dataType.simple, f.nullable, f.name.lower() in por, f.name.lower() in cubo, False) for f in (t.esq if t else self._s._vista(p).schema)]

    def createTable(self, tableName, path=None, source=None, schema=None, description=None, **options):
        if isinstance(schema, str): schema = esquema_ddl(schema)
        crear(self._s, Nodo(partes=self._partes(tableName), cambia=False, calla=False, externa=False, como=None, q=None, notas={}, defectos={}, nota=description, props={}, opc=options, fmt=source, ruta=path, por=[],
                            cubo=None, orden=[], esq=schema))
        return self._s.table(tableName)

    def refreshTable(self, tableName): self._o.refrescar(Nodo(partes=self._partes(tableName)))
    def recoverPartitions(self, tableName): reparar(buscar(self._s, self._partes(tableName)))

    # --- cache
    def cacheTable(self, tableName, storageLevel=None): self._o.recordar(Nodo(partes=self._partes(tableName), nivel=storageLevel, luego=True, q=None))
    def isCached(self, tableName): return M.busca(self._s._vista(self._partes(tableName))) is not None
    def uncacheTable(self, tableName): self._o.olvidar(Nodo(partes=self._partes(tableName), calla=False))
    def clearCache(self): M.suelta_todo()
    def refreshByPath(self, path):
        from pyspark.sql._ficheros import _absoluta
        M.cambia(_absoluta(path))

    # --- vistas temporales y funciones
    def dropTempView(self, viewName): return _sin_vista(self._s._vistas, viewName)
    def dropGlobalTempView(self, viewName): return _sin_vista(self._s._globales, viewName)

    def functionExists(self, functionName, dbName=None):
        try: X._funcion(functionName.lower(), [])
        except AnalysisException as e: return e.getCondition() != "UNRESOLVED_ROUTINE"
        except Exception: return True
        return True

    def __getattr__(self, n):
        if n.startswith("_"): raise AttributeError(n)
        raise NoSimulado(f"spark.catalog.{n}()")
