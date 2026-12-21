import datetime as _dt
import re as _re
from decimal import Decimal as _D

from pyspark.errors import ParseException, PySparkTypeError, PySparkValueError


class DataType:
    nombre = ""      # printSchema
    simple = ""      # dtypes / DDL

    def simpleString(self): return self.simple
    def typeName(self): return self.nombre
    def __repr__(self): return f"{type(self).__name__}()"
    def __eq__(self, o): return type(self) is type(o) and self.__dict__ == o.__dict__
    def __hash__(self): return hash(repr(self))


class NullType(DataType): nombre = simple = "void"
class StringType(DataType): nombre = simple = "string"
class BooleanType(DataType): nombre = simple = "boolean"
class DateType(DataType): nombre = simple = "date"
class TimestampType(DataType): nombre = simple = "timestamp"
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

    def __repr__(self): return f"ArrayType({self.elementType!r}, {self.containsNull})"


class StructField:
    def __init__(self, name, dataType, nullable=True, metadata=None):
        self.name, self.dataType, self.nullable = name, dataType, nullable

    def __repr__(self): return f"StructField('{self.name}', {self.dataType!r}, {self.nullable})"
    def __eq__(self, o): return isinstance(o, StructField) and repr(self) == repr(o)


class StructType(DataType):
    nombre = "struct"

    def __init__(self, fields=None): self.fields = list(fields or [])

    def add(self, field, data_type=None, nullable=True):
        if not isinstance(field, StructField):
            field = StructField(field, desde_ddl(data_type) if isinstance(data_type, str) else data_type, nullable)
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
        return next(f for f in self.fields if f.name == k) if isinstance(k, str) else self.fields[k]
    def __repr__(self): return "StructType([" + ", ".join(map(repr, self.fields)) + "])"


ENTEROS = (ByteType, ShortType, IntegerType, LongType)
_DDL = {"string": StringType, "int": IntegerType, "integer": IntegerType, "bigint": LongType, "long": LongType,
        "double": DoubleType, "float": FloatType, "boolean": BooleanType, "date": DateType, "timestamp": TimestampType,
        "smallint": ShortType, "short": ShortType, "tinyint": ByteType, "byte": ByteType}


def desde_ddl(txt):
    t = txt.strip().lower()
    if t in _DDL: return _DDL[t]()
    m = _re.fullmatch(r"(?:decimal|numeric|dec)(?:\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?", t)
    if m: return DecimalType(int(m[1] or 10), int(m[2] or 0))
    m = _re.fullmatch(r"array<(.+)>", t)
    if m: return ArrayType(desde_ddl(m[1]))
    raise ParseException("UNSUPPORTED_DATATYPE", f'Unsupported data type "{txt.strip().upper()}".', "0A000")


def esquema_ddl(txt):
    campos = []
    for parte in _re.split(r",(?![^(<]*[)>])", txt):
        m = _re.fullmatch(r"\s*`?(\w+)`?\s*:?\s+(.+?)(\s+not\s+null)?\s*", parte.replace(":", " ", 1), _re.I)
        if not m: raise ParseException("PARSE_SYNTAX_ERROR", f"Syntax error at or near '{parte.strip()}'.", "42601")
        campos.append(StructField(m[1], desde_ddl(m[2]), not m[3]))
    return StructType(campos)


def inferir(v):
    if v is None: return NullType()
    if isinstance(v, bool): return BooleanType()
    if isinstance(v, int): return LongType()
    if isinstance(v, float): return DoubleType()
    if isinstance(v, str): return StringType()
    if isinstance(v, _D): return DecimalType(38, 18)
    if isinstance(v, _dt.datetime): return TimestampType()
    if isinstance(v, _dt.date): return DateType()
    if isinstance(v, (list, tuple)):
        t = NullType()
        for x in v: t = fusionar(t, inferir(x))
        return ArrayType(t)
    raise PySparkTypeError("UNSUPPORTED_DATA_TYPE", f"Unsupported DataType `{type(v).__name__}`.")


def fusionar(a, b, campo=None):
    if isinstance(a, NullType): return b
    if isinstance(b, NullType) or a == b: return a
    raise PySparkTypeError("CANNOT_MERGE_TYPE",
                           f"Can not merge type `{type(a).__name__}` and `{type(b).__name__}`.")


_ACEPTA = {StringType: str, BooleanType: bool, DateType: _dt.date, TimestampType: _dt.datetime, DecimalType: _D,
           DoubleType: float, FloatType: float, ArrayType: (list, tuple), **{t: int for t in ENTEROS}}


def verificar(v, campo):
    t = campo.dataType
    if v is None:
        if not campo.nullable:
            raise PySparkValueError("FIELD_NOT_NULLABLE_WITH_NAME",
                                    f"field {campo.name}: This field is not nullable, but got None.")
        return v
    ok = isinstance(v, _ACEPTA.get(type(t), object)) and not (isinstance(v, bool) and not isinstance(t, BooleanType))
    if isinstance(t, StringType): return v if isinstance(v, str) else str(v)
    if not ok:
        raise PySparkTypeError("FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME",
                               f"field {campo.name}: {t!r} can not accept object {v!r} in type {type(v)}.")
    return v.quantize(_D(1).scaleb(-t.scale)) if isinstance(t, DecimalType) else v
