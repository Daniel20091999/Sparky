"""assertDataFrameEqual y assertSchemaEqual, con los mismos mensajes que Spark 4.3. Casos en tests/casos_pruebas.py.

Diferencia aceptada: Spark real pinta de rojo las filas distintas, con los códigos de color del terminal. Aquí salen sin color.
"""
import difflib
from decimal import Decimal
from itertools import zip_longest
from pyspark.errors import NoSimulado, PySparkAssertionError, PySparkTypeError
from pyspark.sql import DataFrame, Row
from pyspark.sql.functions import col, when
from pyspark.sql.types import ArrayType, DecimalType, MapType, StructField, StructType
from pyspark.sql._json import VariantVal

__all__ = ["assertDataFrameEqual", "assertSchemaEqual"]
_SIGNO = {"insert": "+ ", "delete": "- ", "replace": "! ", "equal": "  "}


def _falla(clase, mensaje, data=None):
    e = PySparkAssertionError(clase, mensaje); e.data = data
    return e


def _dos_listas(hay, quiere, n):
    """Primero lo que ha salido y luego lo que se esperaba, con una marca en lo que no cuadra."""
    for g in difflib.SequenceMatcher(None, hay, quiere).get_grouped_opcodes(n):
        yield "*** actual ***"
        if any(t in ("replace", "delete") for t, *_ in g): yield from (_SIGNO[t] + l for t, a, b, _, _ in g for l in hay[a:b])
        yield "\n"
        yield "*** expected ***"
        if any(t in ("replace", "insert") for t, *_ in g): yield from (_SIGNO[t] + l for t, _, _, a, b in g for l in quiere[a:b])


def _mismo_tipo(a, b):
    """El mismo tipo, sin mirar si admite nulos."""
    if a.typeName() != b.typeName(): return False
    if isinstance(a, ArrayType): return _mismo_tipo(a.elementType, b.elementType)
    if isinstance(a, MapType): return _mismo_tipo(a.keyType, b.keyType) and _mismo_tipo(a.valueType, b.valueType)
    if isinstance(a, DecimalType): return (a.precision, a.scale) == (b.precision, b.scale)
    if isinstance(a, StructType): return len(a) == len(b) and all(x.name == y.name and _mismo_tipo(x.dataType, y.dataType) for x, y in zip(a, b))
    return True


def _esquemas_distintos(a, b):
    return _falla("DIFFERENT_SCHEMA", "Schemas do not match.\n--- actual\n+++ expected\n" + "\n".join(difflib.ndiff(str(a).splitlines(), str(b).splitlines())))


def assertSchemaEqual(actual, expected, ignoreNullable=True, ignoreColumnOrder=False, ignoreColumnName=False):
    __tracebackhide__ = True
    for n, x in (("actual", actual), ("expected", expected)):
        if not isinstance(x, StructType): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `{n}` should be struct type, got {type(x).__name__}.")
    if ignoreColumnOrder: actual, expected = (StructType(sorted(x, key=lambda f: f.name)) for x in (actual, expected))
    if ignoreColumnName: actual, expected = (StructType([StructField(str(i), f.dataType, f.nullable) for i, f in enumerate(x)]) for x in (actual, expected))
    if not (_mismo_tipo(actual, expected) if ignoreNullable else actual == expected): raise _esquemas_distintos(actual, expected)


def assertDataFrameEqual(actual, expected, checkRowOrder=False, rtol=1e-5, atol=1e-8, ignoreNullable=True, ignoreColumnOrder=False,
                         ignoreColumnName=False, ignoreColumnType=False, maxErrors=None, showOnlyDiff=False, includeDiffRows=False):
    __tracebackhide__ = True
    if actual is None and expected is None: return True
    for n, x in (("actual", actual), ("expected", expected)):
        if type(x).__module__.startswith("pandas"): raise NoSimulado("assertDataFrameEqual con tablas de pandas")
    for n, x in sorted((("actual", actual), ("expected", expected)), key=lambda p: p[1] is not None):
        if not isinstance(x, (DataFrame, list)):
            raise _falla("INVALID_TYPE_DF_EQUALITY_ARG", f"Expected type Union[DataFrame, ps.DataFrame, List[Row]] for `{n}` but got type {None if x is None else type(x)}.")
    if ignoreColumnOrder: actual, expected = (x.select(*sorted(x.columns)) for x in (actual, expected))
    if ignoreColumnName: actual, expected = (x.toDF(*map(str, range(len(x.columns)))) for x in (actual, expected))

    def en_texto(df):
        for c in df.columns:
            df = df.withColumn(c, when(col(c).cast("float").isNotNull() & (col(c).cast("float") == col(c).cast("int")), col(c).cast("int").cast("string")).otherwise(col(c).cast("string")))
        return df
    if ignoreColumnType: actual, expected = en_texto(actual), en_texto(expected)

    def igual(a, b):
        if isinstance(a, list) and isinstance(b, list): return len(a) == len(b) and all(map(igual, a, b))
        if isinstance(a, Row) and isinstance(b, Row): return all(igual(x, y) for x, y in zip(a, b))
        if isinstance(a, dict) and isinstance(b, dict): return a.keys() == b.keys() and all(igual(a[k], b[k]) for k in a)
        if isinstance(a, float) and isinstance(b, float): return not abs(a - b) > atol + rtol * abs(b)
        if isinstance(a, Decimal) and isinstance(b, Decimal): return not abs(a - b) > Decimal(atol) + Decimal(rtol) * abs(b)
        if isinstance(a, VariantVal) and isinstance(b, VariantVal): return igual(a.toPython(), b.toPython())
        return not a != b

    def parejas(hay, quiere):
        """De dos en dos. Si no hay las mismas filas y no importa el orden, se casan como dos listas ordenadas: así, una fila de menos no descoloca al resto."""
        if checkRowOrder or len(hay) == len(quiere):
            for a, b in zip_longest(hay, quiere): yield a, b, a is not None and b is not None and igual(a, b), (str(a), str(b))
            return
        i = j = 0
        while i < len(hay) or j < len(quiere):
            a, b = hay[i] if i < len(hay) else None, quiere[j] if j < len(quiere) else None
            if a is not None and b is not None and (igual(a, b) or str(a) == str(b)): yield a, b, igual(a, b), (str(a), str(b)); i += 1; j += 1
            elif b is None or a is not None and str(a) < str(b): yield a, None, False, (str(a), None); i += 1
            else: yield None, b, False, (None, str(b)); j += 1

    if not isinstance(actual, list) and not isinstance(expected, list):
        if ignoreNullable: assertSchemaEqual(actual.schema, expected.schema)
        elif actual.schema != expected.schema: raise _esquemas_distintos(actual.schema, expected.schema)
    hay, quiere = (x if isinstance(x, list) else x.collect() for x in (actual, expected))
    if not checkRowOrder: hay, quiere = sorted(hay, key=str), sorted(quiere, key=str)
    malas, textos, total = [], ([], []), max(len(hay), len(quiere))
    for a, b, bien, t in parejas(hay, quiere):
        if not bien: malas.append((a, b))
        if not (bien and showOnlyDiff):
            for lado, x in zip(textos, t):
                if x is not None: lado.extend(x.splitlines())
        if not bien and maxErrors is not None and len(malas) >= maxErrors: break
    if malas:
        raise _falla("DIFFERENT_ROWS", f"Results do not match: ( {len(malas) / total * 100:.5f} % )\n" + "\n".join(_dos_listas(*textos, total)), malas if includeDiffRows else None)
