import datetime as _dt
import json as _json
import re as _re
import struct as _st
from decimal import ROUND_HALF_UP as _HU, Context as _Ctx, Decimal as _D

from pyspark.sql import _fechas as _Fe
from pyspark.sql._json import VariantVal
from pyspark.errors import (ArithmeticException, ParseException, PySparkKeyError, PySparkTypeError,
                            PySparkValueError)


CTX = _Ctx(prec=120, rounding=_HU)          # Python calcula con 28 cifras; Spark llega a 38 y los pasos intermedios, a mas


def a_escala(v, s, modo=_HU):
    """Decimal con `s` cifras decimales. Un decimal de Spark no tiene cero negativo."""
    r = v.quantize(_D(1).scaleb(-s), modo, CTX)
    return r or r.copy_abs()


def cabe(v, t): return not v or v.adjusted() < t.precision - t.scale


class Flotante(float):
    """Un FLOAT: el numero mas cercano que cabe en 32 bits."""
    def __new__(cls, v):
        try: return float.__new__(cls, _st.unpack("f", _st.pack("f", v))[0])
        except OverflowError: return float.__new__(cls, "inf" if v > 0 else "-inf")

    def corto(self):
        """Las cifras justas para distinguirlo de los demas FLOAT, que es como lo escribe Spark."""
        return next(float(c) for c in (f"{float(self):.{p}g}" for p in range(1, 18)) if Flotante(float(c)) == self) if self == self else float(self)


class DataType:
    nombre = ""      # printSchema
    simple = ""      # dtypes / DDL

    @property
    def sql(self): return self.simple.upper()          # como sale en los mensajes de error
    def simpleString(self): return self.simple
    def typeName(self): return self.nombre.split("(")[0]
    def jsonValue(self): return self.nombre
    def json(self): return _json.dumps(self.jsonValue(), separators=(",", ":"), sort_keys=True)
    def __repr__(self): return f"{type(self).__name__}()"
    def __eq__(self, o): return type(self) is type(o) and self.__dict__ == o.__dict__
    def __hash__(self): return hash(repr(self))


class NullType(DataType): nombre = simple = "void"
class StringType(DataType): nombre = simple = "string"
class BooleanType(DataType): nombre = simple = "boolean"
class BinaryType(DataType): nombre = simple = "binary"
class DateType(DataType): nombre = simple = "date"
class TimestampType(DataType): nombre = simple = "timestamp"
class TimestampNTZType(DataType): nombre = simple = "timestamp_ntz"
class VariantType(DataType): nombre = simple = "variant"


class _Intervalo(DataType):
    """Tipo de una resta de fechas o de INTERVAL. Dice cuales son el primer y el ultimo campo."""
    def __init__(self, a=None, b=None):
        self.campos = (a or self.TODOS[0], b or a or self.TODOS[1])
        self.nombre = self.simple = "interval " + " to ".join(dict.fromkeys(c.lower() for c in self.campos))

    def __repr__(self): return f"{type(self).__name__}({', '.join(str(self.ORDEN.index(c)) for c in self.campos)})"


class DayTimeIntervalType(_Intervalo): TODOS, ORDEN = ("DAY", "SECOND"), ["DAY", "HOUR", "MINUTE", "SECOND"]
class YearMonthIntervalType(_Intervalo): TODOS, ORDEN = ("YEAR", "MONTH"), ["YEAR", "MONTH"]


class NumericType(DataType): ...
class ByteType(NumericType): nombre, simple = "byte", "tinyint"
class ShortType(NumericType): nombre, simple = "short", "smallint"
class IntegerType(NumericType): nombre, simple = "integer", "int"
class LongType(NumericType): nombre, simple = "long", "bigint"
class FloatType(NumericType): nombre = simple = "float"
class DoubleType(NumericType): nombre = simple = "double"


class DecimalType(NumericType):
    def __init__(self, precision=10, scale=0):
        self.precision, self.scale = precision, scale
        self.nombre = self.simple = f"decimal({precision},{scale})"

    def __repr__(self): return f"DecimalType({self.precision},{self.scale})"


class ArrayType(DataType):
    nombre = "array"

    def __init__(self, elementType, containsNull=True):
        self.elementType, self.containsNull = elementType, containsNull
        self.simple = f"array<{elementType.simple}>"

    @property
    def sql(self): return f"ARRAY<{self.elementType.sql}>"

    def __repr__(self): return f"ArrayType({self.elementType!r}, {self.containsNull})"
    def jsonValue(self):
        return {"type": "array", "elementType": self.elementType.jsonValue(), "containsNull": self.containsNull}


class MapType(DataType):
    nombre = "map"

    def __init__(self, keyType, valueType, valueContainsNull=True):
        self.keyType, self.valueType, self.valueContainsNull = keyType, valueType, valueContainsNull
        self.simple = f"map<{keyType.simple},{valueType.simple}>"

    @property
    def sql(self): return f"MAP<{self.keyType.sql}, {self.valueType.sql}>"

    def __repr__(self): return f"MapType({self.keyType!r}, {self.valueType!r}, {self.valueContainsNull})"
    def jsonValue(self):
        return {"type": "map", "keyType": self.keyType.jsonValue(), "valueType": self.valueType.jsonValue(),
                "valueContainsNull": self.valueContainsNull}


class StructField:
    def __init__(self, name, dataType, nullable=True, metadata=None):
        assert isinstance(dataType, DataType), f"dataType {dataType} should be an instance of {DataType}"
        assert isinstance(name, str), f"field name {name} should be a string"
        self.name, self.dataType, self.nullable, self.metadata = name, dataType, nullable, metadata or {}

    def simpleString(self): return f"{self.name}:{self.dataType.simple}"
    def __repr__(self): return f"StructField('{self.name}', {self.dataType!r}, {self.nullable})"
    def __eq__(self, o): return isinstance(o, StructField) and repr(self) == repr(o) and self.metadata == o.metadata


class StructType(DataType):
    nombre = "struct"

    ids, propios = None, None     # identidad de cada columna y cuantas se ven (el resto son ocultas)
    quals, dobles = None, frozenset()      # alias de la tabla de cada columna, y columnas que un autojoin deja sin saber de que lado son

    def __init__(self, fields=None):
        self.fields = list(fields or [])
        [f.name for f in self.fields]         # como Spark, falla ya si algo no es un StructField

    def __eq__(self, o): return isinstance(o, StructType) and self.fields == o.fields
    __hash__ = DataType.__hash__

    @classmethod
    def fromDDL(cls, ddl): return esquema_ddl(ddl)

    def toDDL(self):
        return ",".join((f.name if _re.fullmatch(r"\w+", f.name) else f"`{f.name}`") + " " + f.dataType.sql
                        + ("" if f.nullable else " NOT NULL") for f in self.fields)

    def jsonValue(self):
        return {"type": "struct", "fields": [{"name": f.name, "type": f.dataType.jsonValue(), "nullable": f.nullable,
                                              "metadata": f.metadata} for f in self.fields]}

    @property
    def sql(self):
        return "STRUCT<" + ", ".join((f.name if _re.fullmatch(r"\w+", f.name) else f"`{f.name}`") + f": {f.dataType.sql}" + ("" if f.nullable else " NOT NULL") for f in self.fields) + ">"

    @classmethod
    def fromJson(cls, json): return desde_json(json)

    def treeString(self, maxDepth=None):
        """El dibujo de printSchema()."""
        sal = ["root"]
        def dentro(t, sangria, nivel):
            if maxDepth is not None and nivel > maxDepth: return
            def linea(n, t, extra): sal.append(f"{sangria} |-- {n}: {t.nombre}{extra}"); dentro(t, sangria + " |   ", nivel + 1)
            def si(b): return str(b).lower()
            if isinstance(t, StructType):
                for f in t: linea(f.name, f.dataType, f" (nullable = {si(f.nullable)})")
            if isinstance(t, ArrayType): linea("element", t.elementType, f" (containsNull = {si(t.containsNull)})")
            if isinstance(t, MapType):
                linea("key", t.keyType, ""); linea("value", t.valueType, f" (valueContainsNull = {si(t.valueContainsNull)})")
        dentro(self, "", 1)
        return "\n".join(sal) + "\n"

    def add(self, field, data_type=None, nullable=True, metadata=None):
        if not isinstance(field, StructField): field = StructField(field, desde_json(data_type) if isinstance(data_type, str) else data_type, nullable, metadata)
        self.fields.append(field)
        return self

    @property
    def names(self): return [f.name for f in self.fields]
    def fieldNames(self): return self.names
    @property
    def simple(self): return "struct<" + ",".join(f"{f.name}:{f.dataType.simple}" for f in self.fields) + ">"
    def __iter__(self): return iter(self.fields)
    def __len__(self): return len(self.fields)
    def __getitem__(self, k):
        if not isinstance(k, str): return self.fields[k]
        for f in self.fields:
            if f.name == k: return f
        raise PySparkKeyError("KEY_NOT_EXISTS", f"Key `{k}` does not exist.")
    def __repr__(self): return "StructType([" + ", ".join(map(repr, self.fields)) + "])"


ENTEROS = (ByteType, ShortType, IntegerType, LongType)
_DDL = {"string": StringType, "int": IntegerType, "integer": IntegerType, "bigint": LongType, "long": LongType,
        "double": DoubleType, "float": FloatType, "boolean": BooleanType, "date": DateType, "timestamp": TimestampType, "timestamp_ltz": TimestampType, "timestamp_ntz": TimestampNTZType,
        "smallint": ShortType, "short": ShortType, "tinyint": ByteType, "byte": ByteType, "variant": VariantType, "binary": BinaryType, "void": NullType}


class _DDL_:
    """Lector de esquemas escritos como texto: nombre TIPO [NOT NULL] [COMMENT '...'], ..."""
    def __init__(self, s): self.t, self.i = _re.findall(r"`[^`]+`|'[^']*'|\w+|[^\s\w]", s), 0
    def mira(self): return self.t[self.i] if self.i < len(self.t) else ""

    def error(self, falta=""):
        cerca = f"'{self.mira()}'" if self.mira() else "end of input"
        raise ParseException("PARSE_SYNTAX_ERROR", f"Syntax error at or near {cerca}{falta}.", "42601")

    def toma(self, *v):
        if self.mira() and self.mira().upper() in v: self.i += 1; return True
        return False

    def exige(self, v):
        if not self.toma(v): self.error(f": missing '{v}'" if v == "NULL" else "")

    def palabra(self):
        x = self.mira()
        if not _re.fullmatch(r"\w+|`.+`", x): self.error()
        self.i += 1
        return x

    def tipo(self):
        x = self.palabra(); n = x.lower()
        if n in ("decimal", "numeric", "dec"):
            a = []
            if self.toma("("):
                a.append(int(self.palabra()))
                if self.toma(","): a.append(int(self.palabra()))
                self.exige(")")
            if a and a[0] > 38: raise ArithmeticException("DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION", f"Decimal precision {a[0]} exceeds max precision 38.", "22003")
            if len(a) > 1 and a[1] > a[0]: raise ParseException("DECIMAL_SCALE_EXCEEDS_PRECISION", f"Decimal scale ({a[1]}) cannot be greater than precision ({a[0]}).", "42K0E")
            return DecimalType(*a)
        if n in ("array", "map", "struct"):
            self.exige("<")
            if n == "array": r = ArrayType(self.tipo())
            elif n == "map": k = self.tipo(); self.exige(","); r = MapType(k, self.tipo())
            else: r = self.campos()
            self.exige(">")
            return r
        if n not in _DDL: raise ParseException("UNSUPPORTED_DATATYPE", f'Unsupported data type "{x.upper()}".', "0A000")
        return _DDL[n]()

    def campos(self):
        c = []
        while True:
            n = self.palabra().strip("`"); self.toma(":")
            t, nulo = self.tipo(), True
            if self.toma("NOT"): self.exige("NULL"); nulo = False
            if self.toma("COMMENT"): self.i += 1
            c.append(StructField(n, t, nulo))
            if not self.toma(","): return StructType(c)


def desde_ddl(txt):
    d = _DDL_(txt); t = d.tipo()
    if d.mira(): d.error()
    return t


def desde_json(j):
    """El tipo que describe schema.jsonValue(). Aqui los tipos llevan su nombre largo: integer, no int."""
    if isinstance(j, str):
        if m := _re.fullmatch(r"decimal\(\s*(\d+)\s*,\s*(-?\d+)\s*\)", j): return DecimalType(int(m[1]), int(m[2]))
        if j == "decimal": return DecimalType()
        t = next((t for t in _DDL.values() if t.nombre == j), None)
        if t is None: raise PySparkValueError("CANNOT_PARSE_DATATYPE", f"Unable to parse datatype. {j}.")
        return t()
    if j["type"] == "udt":          # el único que hay aquí es el de los vectores de pyspark.ml
        from pyspark.ml.linalg import VectorUDT
        return VectorUDT()
    if j["type"] == "array": return ArrayType(desde_json(j["elementType"]), j["containsNull"])
    if j["type"] == "map": return MapType(desde_json(j["keyType"]), desde_json(j["valueType"]), j["valueContainsNull"])
    return StructType([StructField(f["name"], desde_json(f["type"]), f.get("nullable", True), f.get("metadata")) for f in j["fields"]])


def esquema_ddl(txt):
    """Un esquema completo o, como permite createDataFrame, un tipo suelto."""
    d = _DDL_(txt)
    if len(d.t) == 1 and txt.strip().lower() in _DDL: return desde_ddl(txt)
    t = d.campos()
    if d.mira(): d.error()
    return t


def inferir(v):
    if v is None: return NullType()
    if isinstance(v, bool): return BooleanType()
    if isinstance(v, int): return LongType()
    if isinstance(v, float): return DoubleType()
    if isinstance(v, str): return StringType()
    if isinstance(v, _D): return DecimalType(38, 18)
    if isinstance(v, _dt.datetime): return TimestampType()
    if isinstance(v, _dt.date): return DateType()
    if isinstance(v, _dt.timedelta): return DayTimeIntervalType(*getattr(v, "campos", ()))
    if isinstance(v, _Fe.Meses): return YearMonthIntervalType(*v.campos)
    if isinstance(v, dict):
        k = x = NullType()
        for a, b in v.items(): k, x = fusionar(k, inferir(a)), fusionar(x, inferir(b))
        return MapType(k, x)
    if isinstance(v, tuple):
        return StructType([StructField(n, inferir(x)) for n, x in zip(nombres_de(v) or [f"_{i + 1}" for i in range(len(v))], v)])
    if isinstance(v, list):
        t = NullType()
        for x in v: t = fusionar(t, inferir(x))
        return ArrayType(t)
    if isinstance(v, (bytes, bytearray)): return BinaryType()
    if hasattr(type(v), "__UDT__"): return type(v).__UDT__          # un vector de pyspark.ml
    raise PySparkTypeError("UNSUPPORTED_DATA_TYPE", f"Unsupported DataType `{type(v).__name__}`.")


def nombres_de(f): return getattr(f, "__fields__", None) or getattr(f, "_fields", None)
def _atomico(t): return not isinstance(t, (NullType, ArrayType, MapType, StructType))


def fusionar(a, b):
    if isinstance(a, NullType): return b
    if isinstance(b, NullType) or a == b: return a
    if isinstance(a, StringType) and _atomico(b): return a
    if isinstance(b, StringType) and _atomico(a): return b
    if type(a) is not type(b):
        raise PySparkTypeError("CANNOT_MERGE_TYPE",
                               f"Can not merge type `{type(a).__name__}` and `{type(b).__name__}`.")
    if isinstance(a, ArrayType): return ArrayType(fusionar(a.elementType, b.elementType))
    if isinstance(a, MapType): return MapType(fusionar(a.keyType, b.keyType), fusionar(a.valueType, b.valueType))
    if isinstance(a, StructType):
        m = {f.name: f.dataType for f in b}
        return StructType([StructField(f.name, fusionar(f.dataType, m.pop(f.name, NullType()))) for f in a]
                          + [StructField(k, v) for k, v in m.items()])
    return a


_ACEPTA = {BooleanType: (bool,), DateType: (_dt.date, _dt.datetime), TimestampType: (_dt.datetime,), TimestampNTZType: (_dt.datetime,), DayTimeIntervalType: (_dt.timedelta,), DecimalType: (_D,),
           DoubleType: (float,), FloatType: (float,), ArrayType: (list, tuple), MapType: (dict,), **{t: (int,) for t in ENTEROS}}
_BITS = {ByteType: 7, ShortType: 15, IntegerType: 31, LongType: 63}


def verificar(v, t, nulable=True, nombre="", estricto=True):
    """Comprueba un valor contra su tipo y lo deja como lo guarda Spark. Los decimales se ajustan despues (guardar)."""
    if v is None:
        if not nulable and estricto:
            raise PySparkValueError("FIELD_NOT_NULLABLE_WITH_NAME", f"{nombre}: This field is not nullable, but got None.")
        return v
    if isinstance(t, StringType): return v if isinstance(v, str) else str(v).lower() if isinstance(v, bool) else str(v)
    bien = isinstance(v, (tuple, list, dict)) if isinstance(t, StructType) else type(v) in _ACEPTA.get(type(t), (type(v),))
    if not bien:
        if not estricto: return None
        raise PySparkTypeError("FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME",
                               f"{nombre}: {t!r} can not accept object {v!r} in type {type(v)}.")
    if isinstance(t, ENTEROS) and not -2 ** _BITS[type(t)] <= v < 2 ** _BITS[type(t)]:
        k = 2 ** _BITS[type(t)]
        raise PySparkValueError("VALUE_OUT_OF_BOUNDS", f"Value for `obj` must be between {-k} and {k - 1} (inclusive), got {v}")
    if isinstance(t, DateType) and isinstance(v, _dt.datetime): return v.date()
    if isinstance(t, TimestampType): return _Fe.entrar(v)
    if isinstance(t, DayTimeIntervalType): return _Fe.Lapso.de(v, t.campos)
    if isinstance(t, ArrayType):
        return [verificar(x, t.elementType, t.containsNull, f"element in array {nombre}", estricto) for x in v]
    if isinstance(t, MapType):
        return {verificar(k, t.keyType, False, f"key of map {nombre}", estricto):
                verificar(x, t.valueType, t.valueContainsNull, f"value of map {nombre}", estricto) for k, x in _Fe.como_java(_Fe.como_java(dict(reversed(v.items())), 16)).items()}
    if isinstance(t, StructType):
        from pyspark.sql._nucleo import Row
        if isinstance(v, dict): v = tuple(v.get(n) for n in t.names)
        if len(v) != len(t):
            raise PySparkValueError("FIELD_STRUCT_LENGTH_MISMATCH" + ("_WITH_NAME" if nombre else ""),
                                    (f"{nombre}: " if nombre else "") + f"Length of object ({len(v)}) does not match with "
                                    f"length of fields ({len(t)}).")
        return Row._de(t.names, [verificar(x, c.dataType, c.nullable, f"field {c.name}" + (f" in {nombre}" if nombre else ""),
                                           estricto) for x, c in zip(v, t)])
    return v


def guardar(v, t):
    """Ajusta los decimales a su escala. Spark lo hace al ejecutar, no al crear la tabla."""
    if v is None: return v
    if isinstance(t, DecimalType):
        r = a_escala(v, t.scale)
        if not cabe(r, t):
            raise ArithmeticException("NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION", f" The {r} rounded half up from {v} "
                                      f"cannot be represented as Decimal({t.precision}, {t.scale}).", "22003")
        return r
    if isinstance(t, FloatType): return Flotante(v)
    if isinstance(t, ArrayType): return [guardar(x, t.elementType) for x in v]
    if isinstance(t, MapType): return {k: guardar(x, t.valueType) for k, x in v.items()}
    if isinstance(t, StructType): return type(v)._de(t.names, [guardar(x, c.dataType) for x, c in zip(v, t)])
    return v
