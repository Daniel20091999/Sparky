"""Fechas y horas como en Spark: zonas horarias, lectura y escritura con formato, y sumas de calendario.

Dentro del simulador, un `timestamp` es un datetime con zona UTC (un instante) y un `timestamp_ntz`, uno sin zona.
La zona de la sesion solo cuenta al leer un texto, al mostrarlo y al sacar sus partes.
"""
import datetime as dt
import functools
import re

from pyspark.errors import DateTimeException, IllegalArgumentException, NoSimulado, SparkRuntimeException, SparkUpgradeException
from pyspark.sql import _zonas

UTC, MAQUINA = dt.timezone.utc, "Europe/Madrid"       # el simulador siempre corre en un ordenador de Madrid
EPOCA = dt.datetime(1970, 1, 1, tzinfo=UTC)
MICRO, SEG, DIA = dt.timedelta(microseconds=1), dt.timedelta(seconds=1), dt.timedelta(1)
MESES = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]
DIAS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
_CORTOS = {"EST": "-05:00", "MST": "-07:00", "HST": "-10:00", "PST": "America/Los_Angeles", "CST": "America/Chicago", "JST": "Asia/Tokyo",
           "IST": "Asia/Kolkata", "Z": "UTC", "UT": "UTC"}


# ---- Zonas
@functools.cache
def zona(n):
    """La zona con ese nombre, o None. Admite Europe/Madrid, UTC, +02:00 y GMT+2."""
    n = _CORTOS.get(n, n)
    if n in ("UTC", "GMT"): return UTC
    m = re.fullmatch(r"(?:UTC|GMT|UT)?([+-])(\d{1,2})(?::?(\d\d))?(?::?(\d\d))?", n)
    if m:
        d = dt.timedelta(hours=int(m[2]), minutes=int(m[3] or 0), seconds=int(m[4] or 0))
        return dt.timezone(d if m[1] == "+" else -d) if d <= dt.timedelta(hours=18) else None
    return _zonas.cargar(n)


def zona_valida(n):
    z = zona(n)
    if z is None:
        raise DateTimeException("INVALID_TIMEZONE", f"The timezone: {n} is invalid. The timezone must be either a region-based zone ID or a zone offset. "
                                "Region IDs must have the form 'area/city', such as 'America/Los_Angeles'. Zone offsets must be in the format "
                                "'(+|-)HH', '(+|-)HH:mm’ or '(+|-)HH:mm:ss', e.g '-08' , '+01:00' or '-13:33:33', and must be in the range from "
                                "-18:00 to +18:00. 'Z' and 'UTC' are accepted as synonyms for '+00:00'.", "22009")
    return z


def nombre_sesion():
    from pyspark.sql._nucleo import SparkSession
    s = SparkSession._activa
    return s.conf.get("spark.sql.session.timeZone") if s else MAQUINA


def sesion(): return zona(nombre_sesion())


def situar(v, z=None):
    """Fecha y hora de pared -> instante. Una hora que no existe se adelanta; de una repetida, la primera."""
    return v.replace(tzinfo=z or sesion(), fold=0).astimezone(UTC)


def entrar(v):
    """Lo que hace createDataFrame: un datetime sin zona se toma en la hora del ordenador, no en la de la sesion."""
    return v.astimezone(UTC) if v.tzinfo else v.replace(tzinfo=zona(MAQUINA)).astimezone(UTC)


def como_java(d, casillas=1):
    """Un diccionario pasa por un HashMap de Java al entrar y al salir de Spark: sus claves quedan en el orden de sus casillas."""
    def hash_(k):
        if isinstance(k, bool): return 1231 if k else 1237
        if isinstance(k, int): return (k if -2 ** 31 <= k < 2 ** 31 else k ^ (k >> 32)) & 0xFFFFFFFF
        h, b = 0, k.encode("utf-16-le")
        for i in range(0, len(b), 2): h = (31 * h + b[i] + 256 * b[i + 1]) & 0xFFFFFFFF
        return h
    if len(d) < 2 or not all(isinstance(k, (int, str)) for k in d): return d
    while casillas < len(d): casillas *= 2          # HashMap(n) empieza justo, y se dobla al pasar del 75 %
    while len(d) > casillas * 0.75: casillas *= 2
    def casilla(k): h = hash_(k); return (h ^ h >> 16) & (casillas - 1)
    return {k: d[k] for k in sorted(d, key=casilla)}


def salir(v):
    """Lo que hace collect()."""
    if isinstance(v, dt.datetime): return v.astimezone(zona(MAQUINA)).replace(tzinfo=None) if v.tzinfo else v
    if isinstance(v, Lapso): return dt.timedelta(v.days, v.seconds, v.microseconds)
    if type(v) is list: return [salir(x) for x in v]
    if type(v) is dict: return como_java({salir(k): salir(x) for k, x in v.items()})
    return v._de(v.__fields__, [salir(x) for x in v]) if isinstance(v, tuple) and hasattr(v, "_de") else v


def local(v):
    """Fecha y hora de pared en la zona de la sesion, sin zona."""
    if isinstance(v, str): v = leer_instante(v)
    if isinstance(v, dt.datetime): return v.astimezone(sesion()).replace(tzinfo=None) if v.tzinfo else v
    return dt.datetime(v.year, v.month, v.day)


def instante(v):
    if isinstance(v, str): return leer_instante(v)
    return v if isinstance(v, dt.datetime) and v.tzinfo else situar(local(v))


def fecha(v): return leer_fecha(v) if isinstance(v, str) else local(v).date() if isinstance(v, dt.datetime) else v
def como(v, x): return situar(v) if x.tzinfo else v          # de vuelta al tipo de x


def escribir(v):
    v = local(v)
    s = f"{v.year:04d}-{v.month:02d}-{v.day:02d} {v.hour:02d}:{v.minute:02d}:{v.second:02d}"
    return s + (f".{v.microsecond:06d}".rstrip("0") if v.microsecond else "")


# ---- Textos sin formato, como cast
class Malo(ValueError): ...


def _palabra(s):
    if s in ("now", "today", "yesterday", "tomorrow"):
        h = dt.datetime.now(sesion()).replace(tzinfo=None)
        return h if s == "now" else dt.datetime(h.year, h.month, h.day) + DIA * {"today": 0, "yesterday": -1, "tomorrow": 1}[s]
    return dt.datetime(1970, 1, 1) if s == "epoch" else None


def _ymd(m):
    try: return dt.date(int(m[1]), int(m[2] or 1), int(m[3] or 1))
    except ValueError: raise Malo from None


def leer_fecha(s):
    """Admite 2025, 2025-1 y 2025-1-3, y no mira lo que venga detras de un espacio o una T."""
    s = s.strip()
    if p := _palabra(s.lower()): return p.date()
    m = re.fullmatch(r"(\d{4})(?:-(\d{1,2})(?:-(\d{1,2})(?:[ T].*)?)?)?", s, re.S)
    if not m: raise Malo
    return _ymd(m)


def leer_instante(s, sin_zona=False):
    s = s.strip()
    p, z = _palabra(s.lower()), None
    if p is None:
        m = re.fullmatch(r"(?:(\d{4})(?:-(\d{1,2})(?:-(\d{1,2}))?)?)?(?:(?<=\d)[ T]|T)?(?:(?<![\d-])(\d{1,2})(?::(\d{1,2})(?::(\d{1,2})(?:\.(\d*))?)?)?\s*([A-Za-z+\-Z][\w/+:\-]*)?)?", s)
        if not m or not s or not m[1] and (m[5] is None or sin_zona) or m[1] and m[4] and not m[3]: raise Malo
        d = _ymd(m) if m[1] else dt.datetime.now(sesion()).date()
        try: p = dt.datetime(d.year, d.month, d.day, *(int(x or 0) for x in m.group(4, 5, 6)), int((m[7] or "")[:6].ljust(6, "0")))
        except ValueError: raise Malo from None
        if m[8]:
            z = zona(m[8])
            if z is None: raise Malo
    elif s.lower() == "epoch" and not sin_zona: z = UTC
    return p if sin_zona else situar(p, z)


# ---- Formatos
_LEGADO = set("GyYMLwWDdFEuaHkKhmsSzZX")           # letras que entendia Spark 2: con ellas el error es otro
_MAXIMO = {**dict.fromkeys("dHhKkms", 2), "D": 3, "F": 1, "a": 1, **dict.fromkeys("EMLQqGz", 4), "y": 6, "S": 9, "Z": 5, "X": 5, "x": 5, "O": 4, "V": 2}


def _trocear(p):
    """Trozos de un patron: (letra, veces), ("'", texto literal), ("[", None) y ("]", None)."""
    sal, i = [], 0
    while i < len(p):
        c = p[i]
        if c == "'":
            t, i = "", i + 1
            while True:
                j = p.find("'", i)
                if j < 0: return None
                t += p[i:j]
                if p[j + 1:j + 2] != "'": break
                t += "'"; i = j + 2
            sal.append(("'", t or ("'" if p[i - 1:j + 1] == "''" else ""))); i = j + 1
        elif c.isascii() and c.isalpha():
            n = len(p) - i - len(p[i:].lstrip(c))
            sal.append((c, n)); i += n
        else: sal.append((c, None) if c in "[]" else ("'", c)); i += 1
    return sal


@functools.cache
def _patron(p, leer):
    """Comprueba el patron con las mismas reglas y los mismos errores que Spark."""
    ts = _trocear(p)
    letras = [t for t in ts or [] if t[0] not in "'[]"]
    antiguo = ts is not None and all(c in _LEGADO for c, _ in letras)

    def mal(e):
        if not antiguo: raise e
        raise SparkUpgradeException("INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION", "You may get a different result due to the "
                                    f"upgrading to Spark >= 3.0:\nFail to recognize '{p}' pattern in the DateTimeFormatter.\n1) You can set "
                                    '"spark.sql.legacy.timeParserPolicy" to "LEGACY" to restore the behavior before Spark 3.0.\n2) You can form a valid '
                                    "datetime pattern with the guide from 'https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html'.", "42K0B")
    for c, n in letras:
        if c in "YWwuec":
            mal(IllegalArgumentException("INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN", "You may get a different result due to the "
                                         f"upgrading to Spark >= 3.0:\nAll week-based patterns are unsupported since Spark 3.0, detected week-based character: {c}.\n"
                                         "Please use the SQL function EXTRACT instead.", "42K0B"))
        if c in "ABnNp" or leer and c in "EFqQ":
            mal(IllegalArgumentException("INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER", f"Unrecognized datetime pattern: {p}. Illegal pattern character "
                                         f"found in datetime pattern: {c}. Please provide legal character.", "22007"))
    raros = any(t == ("'", c) for t in ts or [] for c in "{}#")
    if ts is None or raros or any(c not in _MAXIMO or n > _MAXIMO[c] or c == "V" and n != 2 or c == "O" and n not in (1, 4) for c, n in letras):
        q = p.replace("'", "\\'")
        mal(SparkRuntimeException("INVALID_DATETIME_PATTERN.WITH_SUGGESTION", f"Unrecognized datetime pattern: '{q}'. You can form a valid datetime "
                                  "pattern with the guide from 'https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html'.", "22007"))
    return ts


def _desfase(z, c, n):
    s = int(z.utcoffset().total_seconds())
    if s == 0 and c == "X": return "Z"
    sig, h, m = "-" if s < 0 else "+", abs(s) // 3600, abs(s) // 60 % 60
    if c == "O": return "GMT" + ("" if not s else f"{sig}{h}" + (f":{m:02d}" if m else "") if n == 1 else f"{sig}{h:02d}:{m:02d}")
    if c == "Z": return f"GMT{sig}{h:02d}:{m:02d}" if n == 4 and s else "GMT" if n == 4 else "Z" if n == 5 and not s else f"{sig}{h:02d}{':' if n == 5 else ''}{m:02d}"
    return f"{sig}{h:02d}" + (f"{m:02d}" if m else "") if n == 1 else f"{sig}{h:02d}{'' if n in (2, 4) else ':'}{m:02d}"


def dar_formato(v, p):
    """date_format"""
    v, z, sal = local(v), instante(v).astimezone(sesion()), []
    for c, n in _patron(p, False):
        if c in "[]": continue
        if c == "'": sal.append(n); continue
        t = (v.month - 1) // 3 + 1
        if c == "y": x = f"{v.year % 100:02d}" if n == 2 else f"{v.year:0{n}d}"
        elif c in "ML" and n > 2: x = MESES[v.month - 1][:3 if n == 3 else None]
        elif c == "E": x = DIAS[v.weekday()][:3 if n < 4 else None]
        elif c in "Qq" and n > 2: x = f"Q{t}" if n == 3 else ("1st", "2nd", "3rd", "4th")[t - 1] + " quarter"
        elif c == "a": x = "AM" if v.hour < 12 else "PM"
        elif c == "G": x = "AD" if n < 4 else "Anno Domini"
        elif c == "S": x = f"{v.microsecond:06d}000"[:n]
        elif c == "V": x = nombre_sesion()
        elif c == "z":
            x = z.tzname() or ""
            if n == 4 or not x.isalpha(): raise NoSimulado(f"El nombre de esta zona con {c * n}")
        elif c in "XxZO": x = _desfase(z, c, n)
        else:
            x = {"M": v.month, "L": v.month, "d": v.day, "D": v.timetuple().tm_yday, "H": v.hour, "k": v.hour or 24, "K": v.hour % 12,
                 "h": v.hour % 12 or 12, "m": v.minute, "s": v.second, "Q": t, "q": t, "F": (v.day - 1) // 7 + 1}[c]
            x = f"{x:0{n}d}"
        sal.append(x)
    return "".join(sal)


_CAMPO = {"y": "Year", "M": "MonthOfYear", "L": "MonthOfYear", "d": "DayOfMonth", "D": "DayOfYear", "H": "HourOfDay", "k": "ClockHourOfDay", "K": "HourOfAmPm",
          "h": "ClockHourOfAmPm", "m": "MinuteOfHour", "s": "SecondOfMinute"}
_LIMITES = {"MonthOfYear": (1, 12), "DayOfMonth": (1, 31), "DayOfYear": (1, 366), "HourOfDay": (0, 23), "ClockHourOfDay": (1, 24), "HourOfAmPm": (0, 11),
            "ClockHourOfAmPm": (1, 12), "MinuteOfHour": (0, 59), "SecondOfMinute": (0, 59)}
_TOPE = {"DayOfMonth": "28/31", "DayOfYear": "365/366"}


class _NoCuadra(Exception): ...


def _leer_campos(s, ts):
    """Primer paso de java.time: recorre el texto y apunta cada campo. Devuelve los campos y donde se ha quedado."""
    cam, i, k = {}, 0, 0

    def fijo(c, n): return c in "MLdHhKkmsD" and n in ((2,) if c != "D" else (3,)) or c == "y" and n == 2
    while k < len(ts):
        c, n = ts[k]; k += 1
        if c == "]": continue
        if c == "[":                         # opcional: si lo de dentro no encaja, se salta entero
            hondo, j = 1, k
            while j < len(ts) and hondo: hondo += {"[": 1, "]": -1}.get(ts[j][0], 0); j += 1
            try: d, m = _leer_campos(s[i:], ts[k:j - 1 if not hondo else j])
            except _NoCuadra: k = j; continue
            cam |= d; i += m; k = j
        elif c == "'":
            if s[i:i + len(n)].lower() != n.lower(): raise _NoCuadra(i)
            i += len(n)
        elif c in "ML" and n > 2:
            x = next((q for q, t in enumerate(MESES) if s[i:].lower().startswith(t[:3 if n == 3 else None].lower())), None)
            if x is None: raise _NoCuadra(i)
            cam["MonthOfYear"] = x + 1; i += 3 if n == 3 else len(MESES[x])
        elif c == "a":
            if s[i:i + 2].upper() not in ("AM", "PM"): raise _NoCuadra(i)
            cam["pm"] = s[i:i + 2].upper() == "PM"; i += 2
        elif c == "S":
            m = re.match(r"\d{1,%d}" % n, s[i:])
            if not m: raise _NoCuadra(i)
            cam["micro"] = int(m[0][:6].ljust(6, "0")); i += len(m[0])
        elif c in "XxZOzV":
            m = re.match(r"Z|[+-]\d\d(?::?\d\d)?" if c in "XxZ" else r"[A-Za-z][\w/+:\-]*|[+-]\d\d?(?::?\d\d)?", s[i:])
            z = m and (UTC if m[0] == "Z" else zona(m[0]))
            if not z or m[0] == "Z" and c in "xZ": raise _NoCuadra(i)
            cam["zona"] = z; i += len(m[0])
        elif c == "G": raise NoSimulado("Leer la era de una fecha")
        else:                                # numeros. Si van pegados a otros de ancho fijo, les dejan su sitio
            minimo, maximo, reserva = n, (n if fijo(c, n) else 3 if c == "D" else 2 if c != "y" else 19), 0
            if not fijo(c, n):
                for c2, n2 in ts[k:]:
                    if c2 in "'[]" or not fijo(c2, n2): break
                    reserva += n2
            m = re.match(r"\d*", s[i:i + maximo + reserva])[0]
            largo = max(minimo, min(maximo, len(m) - reserva)) if reserva else len(m)
            if len(m) < minimo or c == "y" and n > 3 and largo > n: raise _NoCuadra(i)
            campo, x = _CAMPO[c], int(m[:largo]) + (2000 if c == "y" and n == 2 else 0)
            if cam.setdefault(campo, x) != x: raise _NoCuadra(i)
            i += largo
    return cam, i


def _resolver(cam):
    """Segundo paso: de los campos a una fecha y hora. Lo que falta vale 1970-01-01 00:00."""
    def valido(n):
        a, b = _LIMITES[n]
        if n in cam and not a <= cam[n] <= b: raise ValueError(f"Invalid value for {n} (valid values {a} - {_TOPE.get(n, b)}): {cam[n]}")
        return cam.get(n)
    a, mes, dia = cam.get("Year", 1970), valido("MonthOfYear"), valido("DayOfMonth")
    if a > 9999: raise NoSimulado("Un año de más de cuatro cifras")
    if valido("DayOfYear") and "Year" in cam and not (mes and dia):
        try: f = dt.datetime.strptime(f"{a:04d} {cam['DayOfYear']}", "%Y %j").date()
        except ValueError: raise ValueError(f"Invalid date 'DayOfYear {cam['DayOfYear']}' as '{a}' is not a leap year") from None
        for n, x, y in (("MonthOfYear", f.month, mes), ("DayOfMonth", f.day, dia)):
            if y and x != y: raise ValueError(f"Conflict found: Field {n} {x} differs from {n} {y} derived from {f}")
    else:
        mes, dia = mes or 1, dia or 1
        try: f = dt.date(a, mes, dia)
        except ValueError:
            raise ValueError(f"Invalid date 'February 29' as '{a}' is not a leap year" if (mes, dia) == (2, 29)
                             else f"Invalid date '{MESES[mes - 1].upper()} {dia}'") from None
    h = valido("HourOfDay")
    if valido("ClockHourOfDay") is not None: h = cam["ClockHourOfDay"] % 24
    if valido("ClockHourOfAmPm") is not None: cam["HourOfAmPm"] = cam["ClockHourOfAmPm"] % 12
    if valido("HourOfAmPm") is not None: h = cam["HourOfAmPm"] + 12 * cam.get("pm", False)
    return dt.datetime(f.year, f.month, f.day, h or 0, valido("MinuteOfHour") or 0, valido("SecondOfMinute") or 0, cam.get("micro", 0))


def leer(s, p, ayuda, sin_zona=False):
    """to_date y to_timestamp con formato."""
    ts = _patron(p, True)

    def mal(por):
        raise DateTimeException("CANNOT_PARSE_TIMESTAMP", f"Text '{s}' could not be parsed{por}. Use `{ayuda}` to tolerate invalid input string and "
                                "return NULL instead.", "22007")
    try: cam, i = _leer_campos(s, ts)
    except _NoCuadra as e: mal(f" at index {e.args[0]}")
    if i < len(s): mal(f", unparsed text found at index {i}")
    try: v = _resolver(cam)
    except ValueError as e: mal(f": {e}")
    return v if sin_zona else situar(v, cam.get("zona"))


# ---- Intervalos
_CAMPOS = ["DAY", "HOUR", "MINUTE", "SECOND"]


class Lapso(dt.timedelta):
    """INTERVAL de dias, horas, minutos y segundos. `campos` son el primero y el ultimo que se muestran."""
    campos = ("DAY", "SECOND")

    @classmethod
    def de(cls, t, campos=("DAY", "SECOND")):
        r = cls(t.days, t.seconds, t.microseconds)
        r.campos = campos
        return r

    def __str__(self):
        a, b = (_CAMPOS.index(c) for c in self.campos)
        us, sig = abs(self // MICRO), "-" if self < dt.timedelta(0) else ""
        d, h, m, s = us // 86400000000, us // 3600000000, us // 60000000, us // 1000000
        v = [d, h if a == 1 else h % 24, m if a == 2 else m % 60, s if a == 3 else s % 60]
        frac = f".{us % 1000000:06d}".rstrip("0") if us % 1000000 and b == 3 else ""
        txt = "".join((f"{v[k]}" if k == 0 else f"{v[k]:02d}") + (" " if k == 0 else ":" if k < b else "") for k in range(a, b + 1)).strip()
        return f"INTERVAL '{sig}{txt}{frac}' {self.campos[0]}" + ("" if a == b else f" TO {self.campos[1]}")


@functools.total_ordering
class Meses:
    """INTERVAL de años y meses."""
    def __init__(self, n, campos=("YEAR", "MONTH")): self.n, self.campos = n, campos
    def __eq__(self, o): return isinstance(o, Meses) and self.n == o.n
    def __lt__(self, o): return self.n < o.n
    def __hash__(self): return hash(self.n)
    def __neg__(self): return Meses(-self.n, self.campos)

    def __str__(self):
        sig, n = "-" if self.n < 0 else "", abs(self.n)
        if self.campos[0] == self.campos[1]: return f"INTERVAL '{sig}{n // 12 if self.campos[0] == 'YEAR' else n}' {self.campos[0]}"
        return f"INTERVAL '{sig}{n // 12}-{n % 12}' YEAR TO MONTH"


def mas_meses(v, n):
    """Suma meses. Si el dia no existe en el mes de llegada, el ultimo de ese mes."""
    k = v.year * 12 + v.month - 1 + n
    a, m = k // 12, k % 12 + 1
    return v.replace(year=a, month=m, day=min(v.day, fin_de_mes(dt.date(a, m, 1)).day))


def fin_de_mes(f): return (f.replace(day=28) + 4 * DIA).replace(day=1) - DIA


def sumar(v, x, exacto=False):
    """Fecha o instante mas un intervalo. Los dias son de calendario; con `exacto`, 24 horas son 24 horas."""
    if isinstance(x, Meses): return mas_meses(v, x.n) if not isinstance(v, dt.datetime) else como(mas_meses(local(v), x.n), v)
    if not isinstance(v, dt.datetime): return v + x
    if exacto: return v + x
    dias = x // DIA if x >= dt.timedelta(0) else -(-x // DIA)
    return (como(local(v) + DIA * dias, v) if dias else v) + (x - DIA * dias)


def truncar(v, p):
    """trunc y date_trunc sobre una fecha y hora de pared. None si no conoce la unidad."""
    d = v.replace(hour=0, minute=0, second=0, microsecond=0) if isinstance(v, dt.datetime) else v
    p = p.upper()
    if p in ("YEAR", "YYYY", "YY"): return d.replace(month=1, day=1)
    if p == "QUARTER": return d.replace(month=(d.month - 1) // 3 * 3 + 1, day=1)
    if p in ("MONTH", "MON", "MM"): return d.replace(day=1)
    if p == "WEEK": return d - DIA * d.weekday()
    if not isinstance(v, dt.datetime): return None
    if p in ("DAY", "DD"): return d
    return {"HOUR": lambda: v.replace(minute=0, second=0, microsecond=0), "MINUTE": lambda: v.replace(second=0, microsecond=0),
            "SECOND": lambda: v.replace(microsecond=0), "MILLISECOND": lambda: v.replace(microsecond=v.microsecond // 1000 * 1000),
            "MICROSECOND": lambda: v}.get(p, lambda: None)()


UNIDADES = {"YEAR": 12, "QUARTER": 3, "MONTH": 1, "WEEK": 7 * DIA, "DAY": DIA, "DAYOFYEAR": DIA, "HOUR": 3600 * SEG, "MINUTE": 60 * SEG, "SECOND": SEG,
            "MILLISECOND": 1000 * MICRO, "MICROSECOND": MICRO}


def unidad(u, quien):
    if u.upper() not in UNIDADES:
        raise IllegalArgumentException("INVALID_PARAMETER_VALUE.DATETIME_UNIT", f"The value of parameter(s) `unit` in `{quien}` is invalid: expects one of the "
                                       f"units without quotes YEAR, QUARTER, MONTH, WEEK, DAY, DAYOFYEAR, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, "
                                       f"but got the string literal '{u}'.", "22023")
    return UNIDADES[u.upper()]


def sumar_unidad(v, n, k):
    if isinstance(k, int): return sumar(v, Meses(n * k))
    return sumar(v, k * n, exacto=k < DIA)


def diferencia(a, b, k):
    """Unidades completas entre dos fechas y horas de pared."""
    if not isinstance(k, int): return int((b - a) / k) if abs(b - a) < 10**4 * DIA and k >= SEG else (abs(b - a) // k) * (1 if b >= a else -1)
    n = (b.year - a.year) * 12 + b.month - a.month
    if n > 0 and (b.day, b.time()) < (a.day, a.time()): n -= 1
    if n < 0 and (b.day, b.time()) > (a.day, a.time()): n += 1
    return int(n / k)


def meses_entre(a, b, redondea):
    a, b = local(a), local(b)
    n = (a.year - b.year) * 12 + a.month - b.month
    if a.day == b.day or all(x.date() == fin_de_mes(x.date()) for x in (a, b)): return float(n)
    s = [x.hour * 3600 + x.minute * 60 + x.second for x in (a, b)]
    r = n + ((a.day - b.day) * 86400 + s[0] - s[1]) / (31 * 86400)
    return (int(r * 1e8 + (0.5 if r >= 0 else -0.5)) / 1e8) if redondea else r
