"""spark.read y df.write: ficheros CSV, JSON, de texto, Parquet y ORC. En el navegador viven en el disco en memoria de Python.

Parquet es de verdad (_parquet.py). ORC, no: dentro lleva lo mismo que un Parquet, con otra marca.

Una lectura es perezosa: al crearla solo se mira que la ruta exista y, si nadie da el esquema, se lee el fichero para averiguarlo.
Como Spark, al ejecutar solo se convierten las columnas que la consulta necesita (`Poda`): por eso count() no descarta filas rotas.
"""
import bz2
import datetime as dt
import functools
import gzip
import os
import re
import shutil
import uuid
import zlib
from decimal import Decimal, InvalidOperation

from pyspark.errors import (AnalysisException, ArithmeticException, DateTimeException, IllegalArgumentException, NoSimulado, Py4JJavaError, PySparkTypeError, SparkRuntimeException)
from pyspark.sql import _anidados as A, _arbol as T, _disco as D, _expr as X, _fechas, _json as J, _memoria as M, _parquet as P
from pyspark.sql._nucleo import RDD, Column, DataFrame, Leida, Poda, Registro, Row, en_bytes
from pyspark.sql.types import (ENTEROS, ArrayType, BooleanType, DateType, DecimalType, DoubleType, FloatType, Flotante, IntegerType, LongType, MapType, NullType, StringType, StructField,
                               StructType, TimestampNTZType, TimestampType, VariantType, a_escala, cabe, esquema_ddl)

STR, INT, LONG, DOUBLE, DATE, TS, BOOL = StringType(), IntegerType(), LongType(), DoubleType(), DateType(), TimestampType(), BooleanType()
NOMBRES = {"csv": "CSV", "json": "JSON", "text": "Text", "parquet": "Parquet", "orc": "ORC"}
MARCA = {"parquet": b"PAR1", "orc": b"ORC"}
OTROS = {"statestore": "statestore (el estado de un flujo)", "state-metadata": "state-metadata (el estado de un flujo)", "xml": "XML", "avro": "Avro", "iceberg": "Iceberg",
         "binaryfile": "binaryFile"}


# ---------------------------------------------------------------- Rutas
def _absoluta(p):
    """La ruta en el disco. Acepta file:/x y file:///x; de los almacenes en la nube, avisa."""
    if not p: raise IllegalArgumentException("", "Can not create a Path from an empty string")
    if m := re.match(r"([A-Za-z][A-Za-z0-9+.\-]+):", p):
        if m[1] != "file": raise NoSimulado(f"Leer o escribir en {m[1]}://")
        p = "/" + p[5:].lstrip("/")
        if re.match(r"/[A-Za-z]:", p): p = p[1:]
    return os.path.abspath(p).replace("\\", "/")


def _con_file(p): return "file:" + ("" if p.startswith("/") else "/") + p                 # como lo escribe Hadoop: file:/datos/a.csv
def _uri(p):
    from urllib.parse import quote
    return "file://" + ("" if p.startswith("/") else "/") + quote(p, safe="/:~!$&'()*+,;=@")          # como input_file_name(): file:///datos/a.csv


def _patron(g):
    """Un patron de Hadoop (*, ?, [ab], [^a], {a,b}) como expresion regular."""
    sal, i, llaves = "", 0, 0
    while i < len(g):
        c = g[i]
        if c == "\\" and i + 1 < len(g): i += 1; sal += re.escape(g[i])
        elif c == "*": sal += "[^/]*"
        elif c == "?": sal += "[^/]"
        elif c == "[" and "]" in g[i + 2:]:
            j = g.index("]", i + 2)
            sal += "[" + ("^" if g[i + 1] in "!^" else "") + g[i + 1:j].lstrip("!^").replace("\\", "\\\\") + "]"; i = j
        elif c == "{": llaves += 1; sal += "(?:"
        elif c == "}" and llaves: llaves -= 1; sal += ")"
        elif c == "," and llaves: sal += "|"
        else: sal += re.escape(c)
        i += 1
    return re.compile(sal)


def _buscar(p):
    """Las rutas que cumplen un patron, en orden alfabetico."""
    hay = [""] if p.startswith("/") else [p.split("/")[0]]
    for t in [x for x in p.split("/") if x] if p.startswith("/") else p.split("/")[1:]:
        if not re.search(r"[*?\[{]", t): hay = [f"{h}/{t}" for h in hay if os.path.exists(f"{h}/{t}")]; continue
        r = _patron(t)
        hay = [f"{h}/{n}" for h in hay if os.path.isdir(h or "/") for n in sorted(os.listdir(h or "/")) if r.fullmatch(n) and not _oculto(n)]
    return hay


def _oculto(n): return n.startswith(".") or n.startswith("_") and "=" not in n


def _clave_valor(n):
    from urllib.parse import unquote
    m = re.fullmatch(r"([^=]+)=(.*)", n)
    return m and (m[1], None if m[2] == "__HIVE_DEFAULT_PARTITION__" else unquote(m[2]))


class Fichero:
    def __init__(self, ruta, claves=(), raiz=None):
        self.ruta, self.tam, self.fecha, self.claves, self.raiz = ruta, os.path.getsize(ruta), os.path.getmtime(ruta), dict(claves), raiz

    @property
    def cubo(self):
        """En que cubo esta, si es de una tabla con bucketBy: part-00000-..._00002.c000.snappy.parquet"""
        m = re.search(r"_(\d{5})(?:\.c\d+)?\.", self.ruta.rsplit("/", 1)[1])
        return int(m[1]) if m else None


class Trozo:
    """Una parte de un fichero, del byte `ini` al `fin`: lo que lee una tarea cuando el fichero no cabe en un solo trozo."""
    def __init__(self, f, ini, fin): self.f, self.ini, self.fin, self.tam = f, ini, fin, fin - ini
    def __getattr__(self, n): return getattr(self.__dict__["f"], n)

    def suyas(self, t, cod="utf-8"):
        """Como Hadoop: una linea es del trozo en el que empieza, y la que empieza justo en el corte, del anterior."""
        p, sal = 0, []
        for l in t.splitlines(True) if "\r" not in t else re.findall(r"[^\r\n]*(?:\r\n|\r|\n)|[^\r\n]+$", t):
            if (p > self.ini or p == 0 == self.ini) and p <= self.fin: sal.append(l)
            p += len(l.encode(cod))
        return "".join(sal)


def _del_flujo(d):
    """Si en esta carpeta escribe un flujo, los ficheros que ha dado por buenos. Los demás no cuentan, y Spark no avisa."""
    if not os.path.isdir(d + "/_spark_metadata"): return None
    import json
    from urllib.parse import unquote
    from pyspark.sql._flujos import Registros
    return {re.sub(r"^/(?=[A-Za-z]:)", "", unquote(json.loads(l)["path"][7:])) for _, ls in Registros(d + "/_spark_metadata").todo() for l in ls}


def listar(rutas, o):
    """Los ficheros que se van a leer. En una carpeta, los de dentro, sin entrar en subcarpetas que no sean clave=valor."""
    def falta(p): raise AnalysisException("PATH_NOT_FOUND", f"Path does not exist: {_con_file(p)}.", "42K03")
    filtro, todo, raices, sal = o.get("pathglobfilter"), o.get("recursivefilelookup") == "true", [], []
    for r in rutas:
        a = _absoluta(r)
        hay = _buscar(a) if re.search(r"[*?\[{]", a) else [a] if os.path.exists(a) else []
        if not hay: falta(a)
        raices += hay

    def entra(d, claves):
        for n in sorted(os.listdir(d)):
            p = f"{d}/{n}"
            if _oculto(n): continue
            if not os.path.isdir(p): sal.append(Fichero(p, claves, base or r))
            elif todo: entra(p, claves)
            elif c := _clave_valor(n): entra(p, [*claves, c])
    suyos = _del_flujo(raices[0]) if len(rutas) == 1 and raices == [_absoluta(rutas[0])] else None
    for r in raices:
        base, cs = _absoluta(o["basepath"]) if "basepath" in o else None, []
        if base and r.startswith(base + "/"): cs = [c for n in r[len(base) + 1:].split("/") if (c := _clave_valor(n))]          # las carpetas entre basePath y lo pedido
        if os.path.isdir(r): entra(r, cs)
        elif not _oculto(r.rsplit("/", 1)[1]): sal.append(Fichero(r, cs, base or r.rsplit("/", 1)[0]))
    if suyos is not None: sal = [f for f in sal if f.ruta in suyos]
    bases = dict.fromkeys(f.raiz for f in sal if f.claves)
    if len(bases) > 1:
        raise SparkRuntimeException("CONFLICTING_DIRECTORY_STRUCTURES", "Conflicting directory structures detected.\nSuspicious paths:\n\t" + "\n\t".join(map(_con_file, bases)) + "\nIf provided paths are partition "
                                    "directories, please set \"basePath\" in the options of the data source to specify the root directory of the table.\nIf there are multiple root directories, please load them separately and then union them.", "KD009")
    if bases: sal = [f for f in sal if f.claves]          # con carpetas clave=valor, lo que quede suelto fuera de ellas no se lee, y Spark no avisa
    if filtro: sal = [f for f in sal if _patron(filtro).fullmatch(f.ruta.rsplit("/", 1)[1])]
    for que in ("modifiedbefore", "modifiedafter"):
        if que in o:
            t = _fechas.leer_instante(o[que]).timestamp()
            sal = [f for f in sal if (f.fecha < t if que == "modifiedbefore" else f.fecha > t)]
    return sal


def contenido(f, o):
    try:
        with open(f.ruta, "rb") as h: b = h.read()
    except FileNotFoundError:
        if o.get("ignoremissingfiles") == "true": return ""
        raise _ya_no_esta(f) from None
    for fin, abre in ((".gz", gzip.decompress), (".bz2", bz2.decompress), (".deflate", zlib.decompress)):
        if f.ruta.endswith(fin): b = abre(b)
    cod = (o.get("encoding") or o.get("charset") or "utf-8").lower()
    return b.decode({"utf-8": "utf-8-sig"}.get(cod, cod), "replace")


def _ya_no_esta(f):
    return SparkRuntimeException("FAILED_READ_FILE.FILE_NOT_EXIST", f"Encountered error while reading file {_uri(f.ruta)}. File does not exist. It is possible the underlying files have been updated.\n"
                                    "You can explicitly invalidate the cache in Spark by running 'REFRESH TABLE tableName' command in SQL or by recreating the Dataset/DataFrame involved.", "KD001")


def columnar(f, fmt):
    """Un fichero Parquet u ORC abierto, con el pie ya leido."""
    try:
        with open(f.ruta, "rb") as h: return P.Parquet(h.read(), MARCA[fmt])
    except FileNotFoundError: raise _ya_no_esta(f) from None
    except ValueError as e:
        cola = e.args[0]
        if fmt == "orc": raise SparkRuntimeException("FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER", f"Encountered error while reading file {_con_file(f.ruta)}. Could not read footer. Please ensure that the file is in either ORC or Parquet format.\n"
                                                     "If not, please convert it to a valid format. If the file is in the valid format, please check if it is corrupt.\nIf it is, you can choose to either ignore it or fix the corruption.", "KD001") from None
        raise SparkRuntimeException("FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER", f"Encountered error while reading file {_con_file(f.ruta)}. Could not read footer. Please ensure that the file is in either ORC or Parquet format.\n"
                                    "If not, please convert it to a valid format. If the file is in the valid format, please check if it is corrupt.\nIf it is, you can choose to either ignore it or fix the corruption.  SQLSTATE: KD001\n"
                                    f"Caused by: {_con_file(f.ruta)} is not a Parquet file. Expected magic number at tail, but found {list(cola)}", "KD001") from None


def lineas(t, sep=None):
    r = t.split(sep) if sep else re.split(r"\r\n|\r|\n", t)
    return r[:-1] if r[-1] == "" else r


# ---------------------------------------------------------------- Opciones de CSV
def _bandera(o, k, nombre, normal=False):
    v = o.get(k.lower())
    if v is None: return normal
    if v.lower() not in ("true", "false"): raise IllegalArgumentException("", f"{nombre} flag can be true or false.")
    return v.lower() == "true"


def _una_letra(o, k, nombre, normal):
    v = o.get(k)
    if v is None: return normal
    if len(v) > 1: raise SparkRuntimeException("OPTION_VALUE_EXCEEDS_ONE_CHARACTER", f"The value of {nombre} cannot be more than one character, but got {v}.", "22023")
    return v or None


_CODIFICA = ["iso-8859-1", "us-ascii", "utf-16", "utf-16be", "utf-16le", "utf-32", "utf-8"]


class Csv:
    """Las opciones de CSV, ya comprobadas."""
    def __init__(self, o, escribe=False):
        self.o, s = o, o.get("sep", o.get("delimiter", ","))
        if not s: raise IllegalArgumentException("", "Delimiter cannot be empty")
        if s == "\\": raise IllegalArgumentException("INVALID_DELIMITER_VALUE.SINGLE_BACKSLASH", "Invalid value for delimiter. Single backslash is prohibited. It has special meaning as beginning of an escape sequence. "
                                                     "To get the backslash character, pass a string with two backslashes as the delimiter.", "42602")
        def suelta(m):
            c = {"t": "\t", "r": "\r", "b": "\b", "f": "\f", '"': '"', "'": "'", "\\": "\\"}.get(m[1])
            if c is None: raise IllegalArgumentException("INVALID_DELIMITER_VALUE.UNSUPPORTED_SPECIAL_CHARACTER", f"Invalid value for delimiter. Unsupported special character for delimiter: \\{m[1]}.", "42602")
            return c
        self.sep = re.sub(r"\\(.)", suelta, s)
        self.quote, self.escape = _una_letra(o, "quote", "quote", '"'), _una_letra(o, "escape", "escape", "\\")
        self.comment = _una_letra(o, "comment", "comment", None)
        self.header, self.multi = _bandera(o, "header", "header"), _bandera(o, "multiLine", "multiLine")
        self.inferir = _bandera(o, "inferSchema", "inferSchema")
        self.izq, self.der = _bandera(o, "ignoreLeadingWhiteSpace", "ignoreLeadingWhiteSpace", escribe), _bandera(o, "ignoreTrailingWhiteSpace", "ignoreTrailingWhiteSpace", escribe)
        self.nulo, self.vacio = o.get("nullvalue", ""), o.get("emptyvalue", '""' if escribe else "")
        self.fecha, self.hora, self.salto = o.get("dateformat"), o.get("timestampformat"), o.get("linesep")
        self.max = int(o.get("maxcolumns", 20480))
        self.nan, self.mas, self.menos = o.get("nanvalue", "NaN"), o.get("positiveinf", "Inf"), o.get("negativeinf", "-Inf")
        self.ajusta = _bandera(o, "enforceSchema", "enforceSchema", True)
        cod = o.get("encoding", o.get("charset", "UTF-8"))
        if cod.lower() not in _CODIFICA:
            raise IllegalArgumentException("INVALID_PARAMETER_VALUE.CHARSET", f"The value of parameter(s) `charset` in `CSVOptions` is invalid: expects one of the {', '.join(_CODIFICA)}, but got {cod}.", "22023")

    # --- de texto a trozos
    def valor(self, s, i, multi):
        """Lee el valor que empieza en i. Devuelve el valor (None si no hay nada) y donde acaba."""
        q, e, sep, n = self.quote, self.escape, self.sep, len(s)
        def fin(j): return j >= n or s.startswith(sep, j) or multi and s[j] == "\n"
        def hasta(j):
            while not fin(j): j += 1
            return j
        if self.izq:
            while not fin(i) and s[i] <= " ": i += 1
        if q and i < n and s[i] == q:
            sal, antes, j = "", "", i + 1
            while j < n:
                c = s[j]
                if antes == q and q != e or antes == q == e:
                    k = j
                    while k < n and s[k] <= " " and s[k] != "\n" and not s.startswith(sep, k): k += 1
                    if fin(k): return sal if sal else self.vacio, k
                if c != q and c != e:
                    if antes == q:                                      # una comilla suelta dentro: se deja todo tal cual hasta el separador
                        k = hasta(j)
                        return q + sal + q + s[j:k], k
                    if antes == e: sal += e
                    sal += c; antes = c
                elif c == e and antes == e and e != q: sal += e; antes = ""
                elif antes == e and c == q: sal += q; antes = ""
                elif antes == q and c == q: sal += q; antes = c
                elif antes == e: sal += e; antes = c
                elif antes == q:
                    k = hasta(j)
                    return q + sal + q + s[j:k], k
                else: antes = c
                j += 1
            if antes == q: return sal if sal else self.vacio, n
            return sal + (e if antes == e else "") or q, n              # sin cerrar: llega hasta el final
        j = hasta(i)
        t = s[i:j]
        if self.der: t = t.rstrip("".join(map(chr, range(33))))
        return (t or None), j

    def trozos(self, s, i=0, multi=False):
        """Los valores de una linea (o, con multi, del registro que empieza en i) y donde acaba."""
        sal = []
        while True:
            v, i = self.valor(s, i, multi)
            sal.append(self.nulo if v is None else v)
            if len(sal) > self.max: raise SparkRuntimeException("MALFORMED_CSV_RECORD", f"Malformed CSV record: {s}", "KD000")
            if i >= len(s) or multi and s[i] == "\n": return sal, i + 1
            i += len(self.sep)

    def registros(self, t):
        """(trozos, texto original) de cada registro, sin lineas vacias ni comentarios."""
        if not self.multi:
            return [(None, l) for l in lineas(t, self.salto) if l.strip() and not (self.comment and l.startswith(self.comment))]
        t, i, sal = re.sub(r"\r\n?", "\n", t), 0, []
        while i < len(t):
            if t[i] == "\n": i += 1; continue
            if self.comment and t[i] == self.comment: i = (t.find("\n", i) + 1) or len(t); continue
            v, j = self.trozos(t, i, True)
            sal.append((v, t[i:j].rstrip("\n"))); i = j
        return sal

    def partido(self, r): return r[0] if r[0] is not None else self.trozos(r[1])[0]

    def cabecera(self, v):
        """Nombres de columna seguros: los vacios se llaman _c0, _c1..., y los repetidos llevan su posicion detras."""
        m = [x.lower() for x in v]
        return [f"_c{i}" if not x or x == self.nulo else f"{x}{i}" if m.count(x.lower()) > 1 else x for i, x in enumerate(v)]

    # --- de trozo a dato
    def leer(self, v, t):
        """El dato, del tipo que toca. Lanza ValueError si no encaja."""
        if v == self.nulo: return None
        if isinstance(t, StringType): return v
        if isinstance(t, ENTEROS):
            if not re.fullmatch(r"[+-]?\d+", v, re.A) or not X.en_rango(int(v), t): raise ValueError(v)
            return int(v)
        if isinstance(t, (DoubleType, FloatType)):
            f = Flotante if isinstance(t, FloatType) else float
            for x, y in ((self.nan, "nan"), (self.mas, "inf"), (self.menos, "-inf")):
                if v == x: return f(y)
            s = v.strip("".join(map(chr, range(33))))
            if re.fullmatch(r"[+-]?(NaN|Infinity)", s): return f(s)
            if not re.fullmatch(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?[dDfF]?", s, re.A): raise ValueError(v)
            return f(float(s.rstrip("dDfF")))
        if isinstance(t, DecimalType): return self._decimal(v, t)
        if isinstance(t, BooleanType):
            if v.lower() not in ("true", "false"): raise ValueError(v)
            return v.lower() == "true"
        try:
            if isinstance(t, DateType): return _fechas.leer(v, self.fecha, "", True).date() if self.fecha else _fechas.leer_fecha(v)
            ntz = isinstance(t, TimestampNTZType)
            return _fechas.leer(v, self.hora, "", ntz) if self.hora else _fechas.leer_instante(v, ntz)
        except DateTimeException: raise ValueError(v) from None

    def _decimal(self, v, t):
        loc = re.split("[-_]", self.o.get("locale", "en-US"))[0].lower()
        if loc == "en": v = v.replace(",", "")
        elif loc in ("es", "de", "it", "pt", "nl"):          # miles con punto y decimales con coma
            if not re.fullmatch(r"-?[\d.]*(,\d*)?", v): raise ValueError(v)
            v = v.replace(".", "").replace(",", ".")
        else: raise NoSimulado(f"locale={loc}")
        if v != v.strip(): raise ValueError(v)
        try: d = a_escala(Decimal(v), t.scale)
        except InvalidOperation: raise ValueError(v) from None
        if not cabe(d, t): raise ValueError(v)
        return d

    # --- averiguar tipos
    def tipo_de(self, v, t):
        """El tipo de este valor, partiendo del que ya se cree que tiene la columna."""
        if v == self.nulo: return t
        def vale(tipo):
            try: self.leer(v, tipo); return True
            except ValueError: return False
        pasos = [NullType, IntegerType, LongType, DecimalType, DoubleType, DateType, TimestampType, BooleanType, StringType]
        for p in pasos[max(1, pasos.index(type(t))):]:
            if p in (IntegerType, LongType, DoubleType, TimestampType, BooleanType) and vale(p()): n = p(); break
            if p is DecimalType and re.fullmatch(r"[+-]?\d+\.?([eE]\+?\d+)?", v, re.A) and (d := Decimal(v)):
                if len(d.as_tuple().digits) + max(0, d.as_tuple().exponent) <= 38 and d.as_tuple().exponent <= 0: n = DecimalType(len(d.as_tuple().digits), 0); break
            if p is DateType and self.o.get("preferdate") != "false":
                try: _fechas.leer(v, self.fecha or "yyyy-MM-dd", "", True); n = DATE; break
                except DateTimeException: pass
            if p is StringType: n = STR
        return _comun(t, n)

    def esquema(self, filas):
        """El esquema de unos registros. El primero manda en cuantas columnas hay."""
        if not filas: return StructType([])
        primera, cruda = self.partido(filas[0]), filas[0][1]
        nombres = self.cabecera(primera) if self.header else [f"_c{i}" for i in range(len(primera))]
        ts = [NullType()] * len(nombres)
        if self.inferir:
            for r in filas:
                if self.header and r[1] == cruda: continue
                for i, v in enumerate(self.partido(r)[:len(ts)]): ts[i] = self.tipo_de(v, ts[i])
        return StructType([StructField(n, STR if isinstance(t, NullType) else t) for n, t in zip(nombres, ts)])

    # --- de dato a texto
    def escribir(self, f, ts):
        """Una linea. Al escribir, Spark quita los espacios de los extremos si no se le dice lo contrario."""
        def uno(v, t, primera):
            if v is None: s, nada = self.nulo, True
            else: s, nada = self.texto(v, t), False
            if not nada and isinstance(t, StringType):
                blancos = "".join(map(chr, range(33)))
                if self.izq: s = s.lstrip(blancos)
                if self.der: s = s.rstrip(blancos)
                if not s: s, nada = self.vacio, True
                if nada and s == '""': return s
            q, todo = self.quote or "", _bandera(self.o, "quoteAll", "quoteAll")
            con = q and q in s and _bandera(self.o, "escapeQuotes", "escapeQuotes", True)
            if not (todo or con or self.sep in s or "\n" in s or "\r" in s or primera and s.startswith("#")) or not q: return s
            e = self.escape or ""
            if e and e != q: s = s.replace(e, e + e)
            return q + s.replace(q, e + q) + q
        return self.sep.join(uno(v, t, i == 0) for i, (v, t) in enumerate(zip(f, ts)))

    def texto(self, v, t):
        if isinstance(t, TimestampType): return _fechas.dar_formato(v, self.hora or "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
        if isinstance(t, TimestampNTZType): return _fechas.dar_formato(v, self.hora or "yyyy-MM-dd'T'HH:mm:ss.SSS")
        if isinstance(t, DateType) and self.fecha: return _fechas.dar_formato(v, self.fecha)
        return X.texto(v)


def _comun(a, b):
    if isinstance(a, NullType) or a == b: return b
    if X.es_num(a) and X.es_num(b): return X.comun(a, b)
    return TS if {type(a), type(b)} == {DateType, TimestampType} else STR


# ---------------------------------------------------------------- Leer
class Rota(Exception):
    """Una fila mal formada, con lo que se ha podido salvar de ella."""
    def __init__(self, filas): self.filas = filas


def _abierto(f): return "[" + ",".join("null" if v is None else X.texto(v) for v in f) + "]"


def _fallo_rapido(f): return ("[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: " + _abierto(f)
                              + ".\nParse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'.  SQLSTATE: 22023")


def fila_csv(c, trozos, campos, donde, entera):
    """Los datos de un registro. `donde` es la posicion de cada campo y `entera`, si se leen todas las columnas: solo entonces se nota que sobran o faltan."""
    mal, r = entera is not None and len(trozos) != entera, []
    for f, i in zip(campos, donde):
        try: r.append(c.leer(trozos[i], f.dataType) if i < len(trozos) else None)
        except ValueError: mal = True; r.append(None)
    if mal: raise Rota([r])
    return [r]


class LectorJson:
    def __init__(self, o, campos):
        self.l = A.LeeJson(X.Lit(None), None, o, "")
        self.o, self.t = o, StructType(campos)

    def filas(self, texto):
        n = len(self.t)
        try: v = J.leer(texto, self.o.get("allowsinglequotes", "true") == "true", self.o)
        except J.Malo: raise Rota([[None] * n]) from None
        self.l.mal, r = False, []
        if v is None: return [[None] * n]
        for x in v if isinstance(v, list) and not isinstance(v, J.Objeto) else [v]:
            if not isinstance(x, J.Objeto): raise Rota([[None] * n])
            r.append(list(self.l.dato(x, self.t)))
        if self.l.mal: raise Rota(r)
        return r


def esquema_json(textos, o, malo):
    modo, t, rotos = o.get("mode", "PERMISSIVE").upper(), StructType([]), False
    def tipo(v):
        if o.get("primitivesasstring") == "true" and not isinstance(v, list) and v is not None: return STR
        if isinstance(v, J.Num) and not re.fullmatch(r"-?\d+", v) and o.get("prefersdecimal") == "true" and re.fullmatch(r"-?[\d.]+", v):
            d = Decimal(v).as_tuple(); return DecimalType(max(len(d.digits), -d.exponent), -d.exponent)
        if isinstance(v, J.Objeto):
            m = [k.lower() for k, _ in v]
            if r := next((k for k in m if m.count(k) > 1), None): _repetida(r)
            return StructType([StructField(k, tipo(x)) for k, x in sorted(v, key=lambda p: p[0])])
        if isinstance(v, list): return ArrayType(functools.reduce(A._juntar, map(tipo, v), NullType()))
        return A.esquema_de(v)
    for s in textos:
        try:
            v = J.leer(s, o.get("allowsinglequotes", "true") == "true", o)
            v = v if isinstance(v, list) and not isinstance(v, J.Objeto) else [] if v is None else [v]
            if not all(isinstance(x, J.Objeto) for x in v): raise J.Malo
        except J.Malo:
            if modo == "FAILFAST":
                raise SparkRuntimeException("MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION", f"Malformed records are detected in record parsing: {malo}.\nParse Mode: FAILFAST. To process malformed records as "
                                            "null result, try setting the option 'mode' as 'PERMISSIVE'. ", "22023") from None
            rotos = rotos or modo != "DROPMALFORMED"
            continue
        for x in v: t = A._juntar(t, tipo(x))

    def limpio(t):          # sin estructuras vacias, y lo que no se sabe que es, texto
        if isinstance(t, NullType): return STR
        if isinstance(t, ArrayType): e = limpio(t.elementType); return e and ArrayType(e)
        if not isinstance(t, StructType): return t
        cs = [StructField(f.name, x) for f in t if (x := limpio(f.dataType))]
        return StructType(cs) if cs else None
    def vacio(t): return isinstance(t, NullType) or isinstance(t, ArrayType) and vacio(t.elementType)
    cs = [f for f in t if not (o.get("dropfieldifallnull") == "true" and vacio(f.dataType))]
    cs = list(limpio(StructType(cs)) or []) + ([StructField(malo, STR)] if rotos and malo not in t.names else [])
    _repetidas([f.name for f in cs])
    return StructType(sorted(cs, key=lambda f: f.name))


def _repetida(n): raise AnalysisException("COLUMN_ALREADY_EXISTS", f"The column `{n}` already exists. Choose another name or rename the existing column.", "42711")
def _repetidas(ns):
    m = [n.lower() for n in ns]
    if r := next((k for k in m if m.count(k) > 1), None): _repetida(r)


def _tipo_clave(vs):
    """El tipo de una columna sacada del nombre de la carpeta: dia=2025-01-05."""
    vs = [v for v in vs if v is not None]
    def todos(p, f=lambda v: True): return bool(vs) and all(re.fullmatch(p, v) and f(v) for v in vs)
    def bien(f):
        def g(v):
            try: f(v); return True
            except ValueError: return False
        return g
    if todos(r"[+-]?\d+", lambda v: X.en_rango(int(v), INT)): return INT
    if todos(r"[+-]?\d+", lambda v: X.en_rango(int(v), LONG)): return LONG
    if todos(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?"): return DOUBLE
    if todos(r"\d{4}-\d\d-\d\d", bien(_fechas.leer_fecha)): return DATE
    if todos(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(\.\d+)?", bien(_fechas.leer_instante)): return TS
    return STR


def _fundir(a, b, ruta):
    """mergeSchema: las columnas de los dos esquemas. Las que se llaman igual deben ser del mismo tipo."""
    def une(x, y):
        if isinstance(x, StructType) and isinstance(y, StructType): return campos(x, y)
        if isinstance(x, ArrayType) and isinstance(y, ArrayType): return ArrayType(une(x.elementType, y.elementType))
        if isinstance(x, MapType) and isinstance(y, MapType): return MapType(une(x.keyType, y.keyType), une(x.valueType, y.valueType))
        if isinstance(x, DecimalType) and isinstance(y, DecimalType) and x.scale == y.scale: return DecimalType(max(x.precision, y.precision), x.scale)
        if x != y:
            raise SparkRuntimeException("CANNOT_MERGE_SCHEMAS", f"Failed merging schemas:\nInitial schema:\n\"{a.sql}\"\nSchema that cannot be merged with the initial schema:\n\"{b.sql}\".  SQLSTATE: 42KD9\n"
                                        f'Caused by: [CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE] Failed to merge incompatible data types "{x.sql}" and "{y.sql}". Please check the data types of the columns being merged and ensure that they are compatible.', "42KD9")
        return x

    def campos(x, y):
        otros = {f.name.lower(): f for f in y}
        juntos = [StructField(f.name, une(f.dataType, otros.pop(f.name.lower()).dataType) if f.name.lower() in otros else f.dataType, metadata=f.metadata) for f in x]
        return StructType(juntos + list(otros.values()))
    return campos(a, b)


def _llevar(t, a):
    """La funcion que pasa un dato guardado como t a la columna pedida, de tipo a. None si Parquet no sabe hacerlo."""
    if t == a: return lambda v: v
    if isinstance(t, StructType) and isinstance(a, StructType):
        suyos = {f.name.lower(): (k, f.dataType) for k, f in enumerate(t)}
        ps = [(suyos[f.name.lower()][0], _llevar(suyos[f.name.lower()][1], f.dataType)) if f.name.lower() in suyos else None for f in a]
        if any(p and p[1] is None for p in ps): return None
        return lambda v: None if v is None else Row._de(a.names, [p and p[1](v[p[0]]) for p in ps])
    if isinstance(t, ArrayType) and isinstance(a, ArrayType):
        g = _llevar(t.elementType, a.elementType)
        return g and (lambda v: None if v is None else [g(x) for x in v])
    if isinstance(t, MapType) and isinstance(a, MapType):
        g = _llevar(t.valueType, a.valueType) if t.keyType == a.keyType else None
        return g and (lambda v: None if v is None else {k: g(x) for k, x in v.items()})
    orden = [*ENTEROS]
    bien = type(t) in orden and type(a) in orden and orden.index(type(t)) <= orden.index(type(a)) or type(t) in orden[:3] and isinstance(a, DoubleType) or isinstance(t, FloatType) and isinstance(a, DoubleType) \
        or isinstance(t, DecimalType) and isinstance(a, DecimalType) and a.scale >= t.scale and a.precision - a.scale >= t.precision - t.scale \
        or type(t) in orden and isinstance(a, DecimalType) and a.precision - a.scale >= (20 if isinstance(t, LongType) else 10) or isinstance(t, DateType) and isinstance(a, TimestampNTZType)
    return (lambda v: X.convertir(v, a)) if bien else None


def _comprobar_tipos(esq, fmt):
    if fmt == "text":
        for f in esq:
            if not isinstance(f.dataType, StringType): _no_admite(f, fmt)
        if len(esq) != 1: raise AnalysisException("", f"Text data source supports only a single column, and you have {len(esq)} columns.")
    if fmt == "csv":
        for f in esq:
            if isinstance(f.dataType, (ArrayType, MapType, StructType, VariantType, NullType)) or f.dataType.simple == "vector": _no_admite(f, fmt)


def _no_admite(f, fmt):
    raise AnalysisException("UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE", f"The {NOMBRES[fmt]} datasource doesn't support the column `{f.name}` of the type {f.dataType.sql if f.dataType.simple == "vector" else f'"{f.dataType.sql}"'}.", "0A000")


class Lectura(DataFrame):
    """La tabla que sale de un spark.read. `textos` hace de fichero cuando se lee un RDD o una tabla de textos."""
    def __init__(self, sesion, fmt, o, esq, claves, ficheros, textos=None, cubo=None):
        self._cubo = cubo          # (columnas, n) de una tabla con bucketBy
        self._vivas = []          # la poda dinamica: que valores de una carpeta interesan mientras se hace un join
        self._o, self._fmt, self._fs, self._textos, self._carpetas = o, fmt, ficheros, textos, claves
        self._csv = Csv(o) if fmt == "csv" else None
        self._malo = o.get("columnnameofcorruptrecord", "_corrupt_record")
        super().__init__(sesion, StructType([StructField(f.name, f.dataType, metadata=f.metadata) for f in [*esq, *claves]]), self._leer, 1, self._dibujo)
        self._con_meta = textos is None
        self._pide = self._apuntar
        self._datos_n = len(self.schema) - len(claves)
        if textos is None:
            self._tam = sum(f.tam for f in ficheros)
            self._es(lambda: T.P("rel", cols=T.columnas(self.schema), fmt=fmt, nombre=None, fuente=self, tam=lambda: self._tam))
            self._crudo = lambda: [f"UnresolvedDataSource format: {fmt}, isStreaming: false, paths: 1 provided"]
        if cubo: self._reparto = ([self.schema.ids[self.schema.names.index(n)] for n in cubo[0]], cubo[1], True)

    def _apuntar(self, ids):
        """Una accion necesita estas columnas (None, todas)."""
        antes = Poda.pedidas.get(self, set())
        Poda.pedidas[self] = None if ids is None or antes is None else antes | set(ids)

    def _hacen_falta(self):
        ids = Poda.pedidas.get(self)
        return [f for f, k in zip(self.schema, self.schema.ids) if ids is None or any(k is x for x in ids)]

    def _filtros(self): return D.Filtros(getattr(self, "_conds", []), self._datos_n)

    def _cubos(self, q):
        """Los cubos que hay que abrir, si los filtros permiten saltarse alguno."""
        if not self._cubo or len(self._cubo[0]) > 1: return None
        i = self.schema.names.index(self._cubo[0][0])
        return q.cubos(i, self.schema[i].dataType, self._cubo[1])

    def _elegidos(self):
        """Los ficheros que hay que abrir: los de las carpetas y los cubos que cumplen los filtros."""
        q = self._filtros()
        fs, cs = self._fs, self._cubos(q)
        if q.carpeta: fs = [f for f in fs if q.vale((None,) * self._datos_n + tuple(self._clave(f, k) for k in self._carpetas))]
        for n, pasa in self._vivas: fs = [f for f in fs if pasa(self._clave(f, next(k for k in self._carpetas if k.name == n)))]
        return fs if cs is None else [f for f in fs if f.cubo in cs]

    def _dibujo(self):
        cs, q = [f for f in self._hacen_falta() if f.name not in [k.name for k in self._carpetas]], self._filtros()
        lotes = str(self._fmt in ("parquet", "orc")).lower()
        cubos = "" if not self._cubo else f", Bucketed: true, SelectedBucketsCount: {len(self._cubos(q) or range(self._cubo[1]))} out of {self._cubo[1]}" if Poda.cubo else ", Bucketed: false (disabled by query planner)"
        return [f"FileScan {self._fmt} [{','.join(f.name for f in self._hacen_falta())}] Batched: {lotes}, Format: {NOMBRES[self._fmt]}, Location: InMemoryFileIndex({len(self._fs)} paths), "
                f"PartitionFilters: [{q.txt_carpeta()}], PushedFilters: [{q.txt_datos()}], ReadSchema: {StructType(cs).simple}{cubos}"]

    def _grupos(self):
        """Los ficheros, de mayor a menor, repartidos en particiones como lo hace Spark: abrir uno cuenta como 4 MB."""
        c, enteros = self.sparkSession.conf, self._elegidos()
        maximo, abrir = (en_bytes(c.get("spark.sql.files." + k)) for k in ("maxPartitionBytes", "openCostInBytes"))
        total, minimo, tapa = sum(f.tam + abrir for f in enteros), c.get("spark.sql.files.minPartitionNum", None), c.get("spark.sql.files.maxPartitionNum", None)
        tope = min(maximo, max(abrir, total // int(minimo or c.get("spark.sql.leafNodeDefaultParallelism", None) or self.sparkSession.sparkContext.defaultParallelism)))
        fs = [x for f in enteros for x in ([f] if f.tam <= tope or not self._se_parte(f) else [Trozo(f, i, min(i + tope, f.tam)) for i in range(0, f.tam, tope)])]
        fs.sort(key=lambda f: -f.tam)
        def reparte(tope):
            sal, hay = [], 0
            for f in fs:
                if not sal or hay + f.tam > tope: sal.append([]); hay = 0
                sal[-1].append(f); hay += f.tam + abrir
            return sal
        sal = reparte(tope)
        return reparte(-(-total // int(tapa))) if tapa and len(sal) > int(tapa) else sal

    def _se_parte(self, f):
        """Un fichero comprimido con gzip, o el que se lee de una pieza, no se puede empezar por la mitad."""
        if self._fmt in MARCA: return True
        return not f.ruta.endswith((".gz", ".deflate")) and "true" not in (self._o.get("multiline"), self._o.get("wholetext"))

    def _leer(self):
        datos, pedidos = list(self.schema)[:len(self.schema) - len(self._carpetas)], {f.name for f in self._hacen_falta()}
        malo = next((f for f in datos if f.name == self._malo), None) if self._fmt != "text" else None
        if malo and not isinstance(malo.dataType, StringType):
            raise AnalysisException("INVALID_CORRUPT_RECORD_TYPE", f'The column `{malo.name}` for corrupt records must have the nullable STRING type, but got "{malo.dataType.sql}".', "42804")
        if malo and [f.name for f in datos if f.name in pedidos] == [malo.name] and self._textos is None:
            raise AnalysisException("UNSUPPORTED_FEATURE.QUERY_ONLY_CORRUPT_RECORD_COLUMN", "The feature is not supported: Queries from raw JSON/CSV/XML files are disallowed when the\nreferenced columns only include the "
                                    "internal corrupt record column\n(named `_corrupt_record` by default). For example:\n`spark.read.schema(schema).json(file).filter($\"_corrupt_record\".isNotNull).count()`\nand "
                                    "`spark.read.schema(schema).json(file).select(\"_corrupt_record\").show()`.\nInstead, you can cache or save the parsed results and then send the same query.\nFor example, `val df = "
                                    "spark.read.schema(schema).json(file).cache()` and then\n`df.filter($\"_corrupt_record\".isNotNull).count()`.", "0A000")
        if self._textos is not None:
            ps = self._textos()
            if self._csv and self._csv.header and (cab := next((x for p in ps for x in p if x.strip()), None)) is not None: ps = [[cab, *p] for p in ps]
            return [self._del_texto("\n".join(p), None, datos, pedidos, malo) for p in ps]
        gs = self._grupos()
        Registro.leido[0] += len({f.ruta for g in gs for f in g})
        if self._fmt in MARCA: return [[x for f in g for x in self._de_columnas(f, datos, pedidos)] for g in gs]
        Registro.leido[1] += sum(f.tam for g in gs for f in g)
        def texto(f): t = contenido(f, self._o); return f.suyas(t) if isinstance(f, Trozo) else t
        return [[x for f in g for x in self._del_texto(texto(f), f, datos, pedidos, malo)] for g in gs]

    def _de_columnas(self, f, datos, pedidos):
        """Las filas de un fichero Parquet u ORC. Solo se leen las columnas pedidas; las que el fichero no tiene, a nulo."""
        p, cols, leer = columnar(f, self._fmt), [], []
        if isinstance(f, Trozo) and not f.ini <= 4 + (f.f.tam - p.tam_pie) // 2 < f.fin: return []          # cada grupo de filas lo lee la tarea que tiene su punto medio
        suyas = {x.name.lower(): (k, x.dataType) for k, x in enumerate(p.esquema)}
        for x in datos:
            if x.name not in pedidos or x.name.lower() not in suyas: cols.append([None] * p.n); continue
            k, t = suyas[x.name.lower()]
            g = _llevar(t, x.dataType)
            if g is None:
                fis = P.FISICO[P._fisico(t)[0]] if not isinstance(t, (StructType, ArrayType, MapType)) else t.simple
                raise SparkRuntimeException("FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH", f"Encountered error while reading file {_uri(f.ruta)}. Data type mismatches when reading Parquet column {x.name}. "
                                            f"Expected Spark type {x.dataType.simple}, actual Parquet type {fis}.", "KD001")
            leer.append((len(cols), k, None if t == x.dataType else g)); cols.append(None)
        def limites(i):
            k, t = suyas.get(datos[i].name.lower(), (0, None))
            return p.limites_de(k) if t == datos[i].dataType else None
        if p.n and self._filtros().descarta(limites): Registro.leido[1] += p.tam_pie; return []          # con el minimo y el maximo basta: los datos no se leen
        for i, k, g in leer: cols[i] = p.columna(k) if g is None else [g(y) for y in p.columna(k)]
        Registro.leido[1] += p.leidos + p.tam_pie
        claves = tuple(self._clave(f, k) for k in self._carpetas)
        filas = [Leida(v + claves) for v in zip(*cols)] if cols else [Leida(claves) for _ in range(p.n)]
        for y in filas: y.meta = f
        return filas

    def _del_texto(self, t, f, datos, pedidos, malo):
        """Las filas de un fichero."""
        utiles = [x for x in datos if x is not malo]
        campos = [x for x in utiles if x.name in pedidos]
        modo, c = self._o.get("mode", "PERMISSIVE").upper(), self._csv
        if self._fmt == "text":
            ls = [t] if self._o.get("wholetext") == "true" else lineas(t, self._o.get("linesep"))
            return [self._fila([x], campos, None, malo, None, f, datos) if campos else self._fila([], campos, None, malo, None, f, datos) for x in ls]
        if self._fmt == "csv":
            regs = c.registros(t)
            if c.header and regs and not getattr(f, "ini", 0):
                if not c.ajusta: self._mirar_cabecera(c.partido(regs[0]), utiles, f)
                regs = [r for r in regs if r[1] != regs[0][1]] if f is None else regs[1:]
            donde, entera = [utiles.index(x) for x in campos], len(utiles) if len(campos) == len(utiles) else None
            def leer(r): return fila_csv(c, c.partido(r), campos, donde, entera) if campos or entera == 0 or malo and malo.name in pedidos else [[]]
        else:
            l = LectorJson(self._o, campos)
            regs = [(None, t)] if self._o.get("multiline") == "true" else [(None, x) for x in lineas(t, self._o.get("linesep")) if x.strip()]
            def leer(r): return l.filas(r[1])
        sal = []
        for r in regs:
            texto = None
            try: filas = leer(r)
            except Rota as e:
                if modo == "DROPMALFORMED": continue
                if modo == "FAILFAST":
                    if Poda.limite and Poda.limite[0] is self and len(sal) >= Poda.limite[1]: return sal          # take(1) no llega a leer la fila rota
                    raise SparkRuntimeException("FAILED_READ_FILE.NO_HINT", f"Encountered error while reading file {_uri(f.ruta) if f else ''}.  SQLSTATE: KD001\nCaused by: {_fallo_rapido(e.filas[0])}") from None
                filas, texto = e.filas, r[1]
            sal += [self._fila(x, campos, texto, malo, r, f, datos) for x in filas]
        return sal

    def _fila(self, vals, campos, texto, malo, r, f, datos):
        m = {x.name: v for x, v in zip(campos, vals)}
        if malo: m[malo.name] = texto
        fila = Leida([m.get(x.name) for x in datos] + [self._clave(f, k) for k in self._carpetas])
        fila.meta = f
        return fila

    def _clave(self, f, k):
        v = f.claves.get(k.name)
        return None if v is None else X.convertir(v, k.dataType)

    def _mirar_cabecera(self, cab, campos, f):
        def mal(t): raise SparkRuntimeException("FAILED_READ_FILE.NO_HINT", f"Encountered error while reading file {_uri(f.ruta)}.  SQLSTATE: KD001\nCaused by: {t}\nCSV file: {_uri(f.ruta)}")
        ns = [x.name for x in campos]
        if len(cab) != len(ns):
            mal(f"Number of column in CSV header is not equal to number of fields in the schema:\n Header length: {len(cab)}, schema size: {len(ns)}")
        if [x.lower() for x in cab] != [x.lower() for x in ns]:
            i = next(i for i, (a, b) in enumerate(zip(cab, ns)) if a.lower() != b.lower())
            mal(f"CSV header does not conform to the schema.\n Header: {', '.join(cab)}\n Schema: {', '.join(ns)}\nExpected: {ns[i]} but found: {cab[i]}")

    def inputFiles(self): return [_uri(f.ruta) for f in self._fs]


def _si_texto(v): return str(v).lower() if isinstance(v, bool) else str(v)


class _Opciones:
    _c = {}          # como escribio el alumno cada opcion: dentro se guardan en minusculas
    def option(self, key, value):
        self._c = {**self._c, key.lower(): key}
        if value is not None: self._o[key.lower()] = _si_texto(value)
        return self

    def options(self, **options):
        for k, v in options.items(): self.option(k, v)
        return self


class DataFrameReader(_Opciones):
    def __init__(self, sesion): self._s, self._o, self._f, self._esq = sesion, {}, "parquet", None

    def format(self, source): self._f = source; return self

    def schema(self, schema):
        if isinstance(schema, str): schema = esquema_ddl(schema)
        elif not isinstance(schema, StructType): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `schema` should be str or struct type, got {type(schema).__name__}.")
        self._esq = schema
        return self

    def load(self, path=None, format=None, schema=None, **options):
        if format is not None: self.format(format)
        if schema is not None: self.schema(schema)
        self.options(**options)
        if path is None: path = self._o.get("path", [])
        return self._abrir([path] if not isinstance(path, (list, tuple)) else list(path))

    def table(self, tableName):
        if any(k in self._o for k in ("versionasof", "timestampasof")):
            from pyspark.sql import _catalogo, _delta
            t = _catalogo.buscar(self._s, X._partir(tableName))
            if isinstance(t, _delta.TablaDelta): return t.leer(self._s, self._o)
        return self._s.table(tableName)

    def jdbc(self, url, table, column=None, lowerBound=None, upperBound=None, numPartitions=None, predicates=None, properties=None):
        """La tabla de una base de datos. En varias particiones, si se dice como repartirla."""
        self.format("jdbc").options(**{**(properties or {}), "url": url, "dbtable": table})
        if column is not None:
            for n, v in (("lowerBound", lowerBound), ("upperBound", upperBound), ("numPartitions", numPartitions)): assert v is not None, f"{n} can not be None when ``column`` is specified"
            self.options(partitionColumn=column, lowerBound=int(lowerBound), upperBound=int(upperBound), numPartitions=int(numPartitions))
        elif predicates is not None: self._pred = list(predicates)
        return self._abrir([])
    def text(self, paths, wholetext=False, lineSep=None, pathGlobFilter=None, recursiveFileLookup=None, modifiedBefore=None, modifiedAfter=None):
        return self._con("text", paths, None, wholetext=wholetext, lineSep=lineSep, pathGlobFilter=pathGlobFilter, recursiveFileLookup=recursiveFileLookup, modifiedBefore=modifiedBefore, modifiedAfter=modifiedAfter)

    def csv(self, path, schema=None, sep=None, encoding=None, quote=None, escape=None, comment=None, header=None, inferSchema=None, ignoreLeadingWhiteSpace=None, ignoreTrailingWhiteSpace=None,
            nullValue=None, nanValue=None, positiveInf=None, negativeInf=None, dateFormat=None, timestampFormat=None, maxColumns=None, maxCharsPerColumn=None, maxMalformedLogPerPartition=None, mode=None,
            columnNameOfCorruptRecord=None, multiLine=None, charToEscapeQuoteEscaping=None, samplingRatio=None, enforceSchema=None, emptyValue=None, locale=None, lineSep=None, pathGlobFilter=None,
            recursiveFileLookup=None, modifiedBefore=None, modifiedAfter=None, unescapedQuoteHandling=None):
        o = {k: v for k, v in locals().items() if k not in ("self", "path", "schema")}
        return self._con("csv", path, schema, **o)

    def json(self, path, schema=None, primitivesAsString=None, prefersDecimal=None, allowComments=None, allowUnquotedFieldNames=None, allowSingleQuotes=None, allowNumericLeadingZero=None,
             allowBackslashEscapingAnyCharacter=None, mode=None, columnNameOfCorruptRecord=None, dateFormat=None, timestampFormat=None, multiLine=None, allowUnquotedControlChars=None, lineSep=None,
             samplingRatio=None, dropFieldIfAllNull=None, encoding=None, locale=None, pathGlobFilter=None, recursiveFileLookup=None, modifiedBefore=None, modifiedAfter=None, allowNonNumericNumbers=None,
             useUnsafeRow=None):
        o = {k: v for k, v in locals().items() if k not in ("self", "path", "schema")}
        return self._con("json", path, schema, **o)

    def parquet(self, *paths, **options): return self._de_golpe("parquet", paths, options)
    def orc(self, path, mergeSchema=None, pathGlobFilter=None, recursiveFileLookup=None, modifiedBefore=None, modifiedAfter=None):
        return self._de_golpe("orc", [path] if isinstance(path, str) else path, dict(mergeSchema=mergeSchema, pathGlobFilter=pathGlobFilter, recursiveFileLookup=recursiveFileLookup, modifiedBefore=modifiedBefore, modifiedAfter=modifiedAfter))

    def _de_golpe(self, fmt, paths, o): self.format(fmt); self.options(**o); return self._abrir(list(paths))

    def _con(self, fmt, path, schema, **o):
        self.format(fmt)
        if schema is not None: self.schema(schema)
        self.options(**o)
        if fmt != "text" and not isinstance(path, (str, list)):
            if isinstance(path, RDD): return self._abrir([], lambda: [list(map(str, p)) for p in path._partes()])
            if isinstance(path, DataFrame): return self._abrir([], lambda: [[f[0] for f in p if f[0] is not None] for p in path._partes()])
            raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `path` should be str, list, RDD, or DataFrame, got {type(path).__name__}.")
        return self._abrir([path] if isinstance(path, str) else list(path))

    _pred = None
    def _abrir(self, rutas, textos=None, cubo=None, tabla=None):
        fmt, o = self._f.lower(), dict(self._o)
        self._s._viva()
        if fmt == "jdbc":
            from pyspark.sql import _jdbc
            return _jdbc.leer(self._s, o, self._esq, self._pred)
        if fmt == "kafka":
            from pyspark.sql import _kafka
            return _kafka.leer(self._s, o)
        if fmt == "delta":
            from pyspark.sql import _delta
            return _delta.abrir(self._s, rutas, o, self._esq)
        if suya := getattr(self._s._alm, "fuentes", {}).get(fmt):
            from pyspark.sql import datasource
            return datasource.leer(self._s, suya, {self._c.get(k, k): v for k, v in o.items() if k != "path"}, rutas, self._esq)
        if fmt in OTROS: raise NoSimulado(f"El formato {OTROS[fmt]}")
        if fmt not in NOMBRES:
            raise Py4JJavaError("", f"An error occurred while calling o99.load.\n: org.apache.spark.SparkClassNotFoundException: [DATA_SOURCE_NOT_FOUND] Failed to find the data source: {self._f}. Make sure the provider name is correct and the package is properly registered and compatible with your Spark version. SQLSTATE: 42K02")
        fs, c = tabla.ficheros() if tabla else [] if textos else listar(rutas, o), Csv(o) if fmt == "csv" else None
        for k in ("mode",):
            if o.get(k, "PERMISSIVE").upper() not in ("PERMISSIVE", "DROPMALFORMED", "FAILFAST"): o.pop(k)          # Spark avisa en el registro y usa el normal
        esq, claves = self._esq, []
        for n in dict.fromkeys([*(tabla.por if tabla else ()), *(k for f in fs for k in f.claves)] if not tabla or tabla.por else ()):
            dado = esq and next((f for f in esq if f.name.lower() == n.lower()), None)
            claves.append(dado or StructField(n, _tipo_clave([f.claves.get(n) for f in fs])))
        if esq is not None: esq = StructType([f for f in esq if f not in claves])
        elif fmt == "text": esq = StructType([StructField("value", STR)])
        else:
            if not fs and not textos: raise AnalysisException("UNABLE_TO_INFER_SCHEMA", f"Unable to infer schema for {NOMBRES[fmt]}. It must be specified manually.", "42KD9")
            if fmt in MARCA: esq = self._de_pies(fs, fmt, o)
            else: ts = ["\n".join(p) for p in textos()] if textos else [contenido(f, o) for f in sorted(fs, key=lambda f: -f.tam)]
            if fmt not in MARCA: esq = self._deducir(fmt, c, o, ts)
            esq = StructType([f for f in esq if f.name.lower() not in [k.name.lower() for k in claves]])          # si esta en los dos sitios, manda la carpeta
        _comprobar_tipos(esq, fmt)
        _repetidas([f.name for f in esq])
        r = Lectura(self._s, fmt, o, esq, claves, fs, textos, cubo)
        r._rutas = [_con_file(x) for a in map(_absoluta, rutas) for x in (_buscar(a) if re.search(r"[*?\[{]", a) else [a])]
        return r

    def _de_pies(self, fs, fmt, o):
        """El esquema esta en el pie de cada fichero. Sin mergeSchema, basta con el del primero."""
        fs = sorted(fs, key=lambda f: f.ruta)
        Registro.job("esquema", 1, 1)
        if o.get("mergeschema", self._s.conf.get(f"spark.sql.{fmt}.mergeSchema", "false")) != "true": return columnar(fs[0], fmt).esquema
        esq = columnar(fs[0], fmt).esquema
        for f in fs[1:]: esq = _fundir(esq, columnar(f, fmt).esquema, f.ruta)
        return esq

    def _deducir(self, fmt, c, o, ts):
        razon = float(o.get("samplingratio", 1.0))
        def muestra(l):
            from pyspark.sql._nucleo import Azar
            if razon > .99: return l
            azar = Azar(1)
            return [x for x in l if azar.siguiente() < razon]
        if fmt == "csv":
            regs = [r for t in ts for r in c.registros(t)]
            Registro.job("cabecera", 1, 1)
            if c.inferir: Registro.job("inferSchema", 1, max(1, len(ts)))
            return c.esquema(regs[:1] + muestra(regs) if regs else regs)
        Registro.job("inferSchema", 1, max(1, len(ts)))
        textos = ts if o.get("multiline") == "true" else [x for t in ts for x in lineas(t, o.get("linesep")) if x.strip()]
        return esquema_json(muestra(textos), o, o.get("columnnameofcorruptrecord", "_corrupt_record"))

    def __getattr__(self, n):
        if n == "xml": raise NoSimulado(f"El formato {OTROS[n]}")
        raise AttributeError(f"'DataFrameReader' object has no attribute '{n}'")


# ---------------------------------------------------------------- Escribir
_MODOS = {"append": "append", "overwrite": "overwrite", "error": "error", "errorifexists": "error", "default": "error", "ignore": "ignore"}


def _crc(b):
    """El fichero oculto con el que Hadoop comprueba que nadie ha tocado los datos."""
    return b"crc\0" + (512).to_bytes(4, "big") + b"".join(zlib.crc32(b[i:i + 512]).to_bytes(4, "big") for i in range(0, len(b), 512))


class DataFrameWriter(_Opciones):
    def __init__(self, df): self._d, self._o, self._f, self._m, self._por, self._cubo, self._orden = df, {}, "parquet", "error", [], None, []

    def format(self, source): self._f = source; return self

    def mode(self, saveMode):
        if saveMode is None: return self
        if saveMode.lower() not in _MODOS:
            raise AnalysisException("INVALID_SAVE_MODE", f'The specified save mode "{saveMode}" is invalid. Valid save modes include "append", "overwrite", "ignore", "error", "errorifexists", and "default".', "42000")
        self._m = _MODOS[saveMode.lower()]
        return self

    def save(self, path=None, format=None, mode=None, partitionBy=None, **options):
        if partitionBy is not None: self.partitionBy(partitionBy)
        self.mode(mode).options(**options)
        if format is not None: self.format(format)
        self._guardar(path if path is not None else self._o.get("path"))

    def csv(self, path, mode=None, compression=None, sep=None, quote=None, escape=None, header=None, nullValue=None, escapeQuotes=None, quoteAll=None, dateFormat=None, timestampFormat=None,
            ignoreLeadingWhiteSpace=None, ignoreTrailingWhiteSpace=None, charToEscapeQuoteEscaping=None, encoding=None, emptyValue=None, lineSep=None):
        o = {k: v for k, v in locals().items() if k not in ("self", "path", "mode")}
        self.mode(mode).options(**o).format("csv")._guardar(path)

    def json(self, path, mode=None, compression=None, dateFormat=None, timestampFormat=None, lineSep=None, encoding=None, ignoreNullFields=None):
        self.mode(mode).options(compression=compression, dateFormat=dateFormat, timestampFormat=timestampFormat, lineSep=lineSep, encoding=encoding, ignoreNullFields=ignoreNullFields)
        self.format("json")._guardar(path)

    def partitionBy(self, *cols):
        self._por = list(cols[0]) if len(cols) == 1 and isinstance(cols[0], (list, tuple)) else list(cols)
        return self

    def bucketBy(self, numBuckets, col, *cols):
        if not isinstance(numBuckets, int): raise PySparkTypeError("NOT_EXPECTED_TYPE", f"Argument `numBuckets` should be int, got {type(numBuckets).__name__}.")
        self._cubo = numBuckets, [*col, *cols] if isinstance(col, (list, tuple)) else [col, *cols]
        return self

    def sortBy(self, col, *cols):
        self._orden = [*col, *cols] if isinstance(col, (list, tuple)) else [col, *cols]
        return self

    def parquet(self, path, mode=None, partitionBy=None, compression=None): self._suelto("parquet", path, mode, partitionBy, compression)
    def orc(self, path, mode=None, partitionBy=None, compression=None): self._suelto("orc", path, mode, partitionBy, compression)

    def _suelto(self, fmt, path, mode, por, comp):
        self.mode(mode).option("compression", comp).format(fmt)
        if por is not None: self.partitionBy(por)
        self._guardar(path)

    def text(self, path, compression=None, lineSep=None): self.options(compression=compression, lineSep=lineSep).format("text")._guardar(path)

    def _guardar(self, path, tabla=None, flujo=False):
        """Con `flujo`, lo que escribe un lote: sin _SUCCESS, y devuelve los nombres de los ficheros nuevos."""
        d, fmt, o = self._d, self._f.lower(), self._o
        d.sparkSession._viva()
        if fmt == "jdbc" and tabla is None:
            from pyspark.sql import _jdbc
            return _jdbc.escribir(self)
        if fmt == "kafka" and tabla is None:
            from pyspark.sql import _kafka
            return _kafka.escribir(d, o, self._m)
        if fmt == "delta" and tabla is None:
            from pyspark.sql import _delta
            return _delta.guardar(self, path)
        if suya := getattr(d.sparkSession._alm, "fuentes", {}).get(fmt):
            from pyspark.sql import datasource
            if tabla is not None or flujo: raise NoSimulado("Guardar una tabla o un flujo con una fuente de datos propia")
            return datasource.escribir(self, suya, path)
        if fmt in OTROS or fmt == "jdbc": raise NoSimulado(f"El formato {OTROS.get(fmt, 'JDBC en saveAsTable')}")
        if fmt not in NOMBRES:
            raise Py4JJavaError("", f"An error occurred while calling o99.save.\n: org.apache.spark.SparkClassNotFoundException: [DATA_SOURCE_NOT_FOUND] Failed to find the data source: {self._f}. Make sure the provider name is correct and the package is properly registered and compatible with your Spark version. SQLSTATE: 42K02")
        if tabla is None:
            if self._cubo: raise AnalysisException("", "'save' does not support bucketBy right now.")
            if self._orden: raise AnalysisException("SORT_BY_WITHOUT_BUCKETING", "sortBy must be used together with bucketBy.", "42601")
        if path is None: raise IllegalArgumentException("", "Expected exactly one path to be specified, but got: ")
        p = _absoluta(path)
        c = Csv(o, True) if fmt == "csv" else None
        hay = os.path.exists(p)
        if hay and self._m == "error": raise AnalysisException("PATH_ALREADY_EXISTS", f'Path {_con_file(p)} already exists. Set mode as "overwrite" to overwrite the existing path.', "42K04")
        if hay and self._m == "ignore": return
        por = self._claves_de(self._por, d.schema)
        dentro = [k for k in range(len(d.columns)) if k not in por]
        esq = StructType([d.schema[k] for k in dentro])
        _comprobar_tipos(esq, fmt)
        if fmt in ("json", "parquet", "orc"): _repetidas(d.columns)          # en un CSV, Spark deja repetir nombres
        comp = o.get("compression", o.get("codec", {"parquet": "snappy", "orc": "zstd"}.get(fmt, "none"))).lower()
        fin = {"none": "", "uncompressed": "", "gzip": ".gz", "bzip2": ".bz2", "deflate": ".deflate"}
        if fmt == "parquet": fin = {k: v[1] for k, v in P.COMPRIME.items()}
        if fmt == "orc": fin = {"none": "", "uncompressed": "", "zstd": ".zstd", "snappy": ".snappy", "zlib": ".zlib"}
        if comp not in fin:
            if comp in ("lz4", "snappy", "zstd", "brotli", "lzo", "lz4_raw"): raise NoSimulado(f"La compresion {comp}")
            todas = {"parquet": "brotli, uncompressed, lzo, snappy, lz4_raw, none, zstd, lz4, gzip", "orc": "brotli, uncompressed, lz4, lzo, snappy, zlib, none, zstd"}.get(fmt, "bzip2, deflate, uncompressed, snappy, none, lz4, gzip, zstd")
            raise IllegalArgumentException("CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION", f"The codec {comp} is not available. Available codecs are {todas}.", "56038")
        ts, salto = [f.dataType for f in esq], o.get("linesep", "\n")
        cod = (o.get("encoding") or o.get("charset") or "utf-8").lower()
        cambia = self._m == "overwrite" and por and o.get("partitionoverwritemode", d.sparkSession.conf.get("spark.sql.sources.partitionOverwriteMode", "static")).lower() == "dynamic"

        def linea(f):
            if fmt == "csv": return c.escribir(f, ts)
            return ("" if f[0] is None else f[0]) if fmt == "text" else A.a_json(Row._de(esq.names, f), o)

        def sitio():          # como Spark: con overwrite se borra lo que hay antes de calcular nada, y si algo falla ya no esta
            if hay and self._m == "overwrite" and not cambia:
                if os.path.isdir(p): shutil.rmtree(p)
                else: os.remove(p)
            elif hay and not os.path.isdir(p): raise SparkRuntimeException("", f"Parent path is not a directory: {_con_file(p)}")
            os.makedirs(p, exist_ok=True)
        partes = d._ejecutar("write", antes=sitio) or [[]]
        marca, ext = uuid.uuid4(), {"csv": ".csv", "json": ".json", "text": ".txt"}.get(fmt)
        ext = ext + fin[comp] if ext else f"{fin[comp]}.{fmt}"
        tope = int(o.get("maxrecordsperfile", d.sparkSession.conf.get("spark.sql.files.maxRecordsPerFile", 0)))
        cab = [c.sep.join(c.escribir([n], [STR]) for n in esq.names)] if fmt == "csv" and c.header else []

        def graba(nombre, b):
            sitio, n = os.path.split(f"{p}/{nombre}")
            os.makedirs(sitio, exist_ok=True)
            with open(f"{sitio}/{n}", "wb") as h: h.write(b)
            with open(f"{sitio}/.{n}.crc", "wb") as h: h.write(_crc(b))

        def bytes_de(fs):
            if fmt in MARCA: return P.escribir(esq, fs, {"zstd": "gzip", "zlib": "gzip"}.get(comp, comp), MARCA[fmt])
            b = "".join(x + salto for x in cab + [linea(f) for f in fs]).encode(cod, "replace")
            return {"": bytes, ".gz": gzip.compress, ".bz2": bz2.compress, ".deflate": zlib.compress}[fin[comp]](b)
        cubo = self._claves_de(self._cubo[1], d.schema) if self._cubo else []
        orden = self._claves_de(self._orden, d.schema)
        nuevos = []
        for k, filas in enumerate(partes):
            if not por and not cubo:
                if k and not filas: continue                              # una particion vacia no deja fichero, salvo la primera
                grupos = {("", None): filas}
            else:                                                         # un fichero por cada carpeta y cada cubo que toque esta tarea
                grupos = {}
                for f in filas:
                    v = "/".join(f"{D.escapar(d.columns[i] if n is None else n)}={D.escapar(f[i])}" for i, n in zip(por, self._por)) + "/" if por else ""
                    b = D.resumen([f[i] for i in cubo], [d.schema[i].dataType for i in cubo]) % self._cubo[0] if cubo else None
                    grupos.setdefault((v, b), []).append(f)
            for (v, b), g in grupos.items():
                for i in reversed(orden): g = sorted(g, key=lambda f: X.clave_orden(f[i], True, True))
                if por: g = [tuple(f[i] for i in dentro) for f in g]
                trozos = [g[i:i + tope] for i in range(0, len(g), tope)] or [[]] if tope else [g]
                raya = "-" if not por and not cubo else ("" if b is None else f"_{b:05d}") + "."
                for j, fs in enumerate(trozos): nuevos.append((v, f"part-{k:05d}-{marca}{raya}c{j:03d}{ext}", bytes_de(fs)))
        if cambia:          # sobrescribir por particiones: solo se vacian las carpetas que traen algo nuevo, y con todo ya calculado
            for v in dict.fromkeys(v for v, _, _ in nuevos): shutil.rmtree(f"{p}/{v}", ignore_errors=True)
        for v, n, b in nuevos: graba(v + n, b)
        if not flujo: graba("_SUCCESS", b"")
        M.cambia(p)
        if flujo: return [v + n for v, n, _ in nuevos]
        return {v.strip("/") for v, _, _ in nuevos if v}          # las particiones que ha tocado

    def _claves_de(self, ns, esq):
        """Las posiciones de las columnas de partitionBy, bucketBy o sortBy."""
        por, sal = ns is self._por, []
        if por: _repetidas(ns)
        for n in ns:
            k = next((k for k, f in enumerate(esq) if f.name.lower() == n.lower()), None)
            if k is None: raise AnalysisException("", f"Partition column `{n}` not found in schema {esq.simple}.")
            if por and isinstance(esq[k].dataType, (ArrayType, MapType, StructType, VariantType)):
                raise AnalysisException("INVALID_PARTITION_COLUMN_DATA_TYPE", f'Cannot use "{esq[k].dataType.sql}" for partition column.', "0A000")
            sal.append(k)
        if por and sal and len(sal) == len(esq): raise AnalysisException("ALL_PARTITION_COLUMNS_NOT_ALLOWED", "Cannot use all columns for partition columns.", "KD005")
        return sal

    # --- tablas con nombre
    def saveAsTable(self, name, format=None, mode=None, partitionBy=None, **options):
        from pyspark.sql import _catalogo
        self.mode(mode).options(**options)
        if format is not None: self.format(format)
        if partitionBy is not None: self.partitionBy(partitionBy)
        _catalogo.crear_con_datos(self, X._partir(name))

    def insertInto(self, tableName, overwrite=None):
        from pyspark.sql import _catalogo
        _catalogo.insertar(self, tableName, overwrite)

    def jdbc(self, url, table, mode=None, properties=None):
        self.mode(mode).options(**{**(properties or {}), "url": url, "dbtable": table}).format("jdbc")._guardar(None)

    def __getattr__(self, n):
        if n == "xml": raise NoSimulado(f"El formato {OTROS[n]}")
        if n in ("clusterBy",): raise NoSimulado(f"df.write.{n}()")
        raise AttributeError(f"'DataFrameWriter' object has no attribute '{n}'")


def _origenes(d):
    """Las lecturas de las que sale una tabla, siguiendo solo el primer camino."""
    while d is not None:
        if isinstance(d, Lectura): yield d
        d = next(iter(d._baja([])), None) if d._padre is None and d._baja else d._padre


# ---------------------------------------------------------------- De donde viene cada fila
_META = StructType([StructField("file_path", STR, False), StructField("file_name", STR, False), StructField("file_size", LONG, False), StructField("file_block_start", LONG, False),
                    StructField("file_block_length", LONG, False), StructField("file_modification_time", TS, False)])


class Metadatos(X.Expr):
    """La columna oculta _metadata."""
    def nombre(self): return "_metadata"
    def tipo(self, esq): return _META
    def nulo(self, esq): return False
    def ev(self, f):
        m = f.meta
        return Row._de(_META.names, [_con_file(m.ruta), m.ruta.rsplit("/", 1)[1], m.tam, 0, m.tam, _fechas.EPOCA + dt.timedelta(milliseconds=int(m.fecha * 1000))])


class NombreFichero(X.Expr):
    """input_file_name(). Tras un shuffle, o si la tabla no viene de un fichero, un texto vacio."""
    vale = False
    def nombre(self): return "input_file_name()"
    def tipo(self, esq): return STR
    def nulo(self, esq): return False
    def ev(self, f): return _uri(f.meta.ruta) if self.vale and getattr(f, "meta", None) else ""


# ---------------------------------------------------------------- CSV dentro de una columna
class LeeCsv(X.Fun):
    """from_csv: un texto separado por comas, leido segun un esquema."""
    def __init__(self, h, esquema, o, rep):
        super().__init__("from_csv", [h], None, None, reps=f"from_csv({h.rep()}, {rep})")
        self.e, self.c, self.modo, self.malo = esquema, Csv(o), o.get("mode", "PERMISSIVE").upper(), o.get("columnnameofcorruptrecord", "_corrupt_record")

    def nulo(self, esq): return True

    def tipo(self, esq):
        t = self.hijos[0].tipo(esq)
        if not isinstance(t, (StringType, NullType)): X._pide(self, 0, '"STRING"', self.hijos[0], t)
        if self.modo not in ("PERMISSIVE", "FAILFAST"):
            raise AnalysisException("PARSE_MODE_UNSUPPORTED", f"The function `from_csv` doesn't support the {self.modo} mode. Acceptable modes are PERMISSIVE and FAILFAST.", "42601")
        return self.e

    def ev(self, f):
        s, r, roto = self.hijos[0].ev(f), None, None
        if s is None: return None
        campos = [x for x in self.e if x.name != self.malo]
        if s == "": r = [None] * len(campos)
        else:
            try: r = fila_csv(self.c, self.c.trozos(s)[0], campos, range(len(campos)), len(campos))[0]
            except Rota as e:
                r, roto = e.filas[0], s
                if self.modo == "FAILFAST":
                    m = _fallo_rapido(r).split("] ", 1)[1].rsplit("  SQLSTATE", 1)[0]
                    raise SparkRuntimeException("MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION", m, "22023") from None
        m = {x.name: v for x, v in zip(campos, r)} | {self.malo: roto}
        return Row._de(self.e.names, [m[n] for n in self.e.names])
