"""JSON: leerlo, escribirlo y buscar dentro con rutas como $.cliente.id; y el valor de una columna VARIANT.

Al leerlo, un objeto es una lista de pares (`Objeto`) y un numero conserva el texto con el que venia (`Num`): Spark necesita las
dos cosas, porque distingue 1 de 1.0 y decide que hacer con las claves repetidas.
"""
import json
import re
from decimal import Decimal


class Malo(ValueError): """El texto no es JSON valido."""
class Num(str): ...
class Objeto(list): ...


_HUECO = re.compile(r"[ \t\r\n]*")
_NUM = re.compile(r"-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?")
_DOBLE, _SIMPLE = re.compile(r'"(?:[^"\\\x00-\x1f]|\\.)*"'), re.compile(r"'(?:[^'\\\x00-\x1f]|\\.)*'")
_FIJOS = {"true": True, "false": False, "null": None}


def leer(s, simples=True, o=None):
    """Texto a valor. `simples` admite comillas simples, como from_json. Lo que sobra detras no se mira, igual que en Spark.
    `o` son las opciones de spark.read.json: comentarios, nombres sin comillas..."""
    def si(k, normal="false"): return o is not None and o.get(k, normal) == "true"
    notas, sueltos, raros = si("allowcomments"), si("allowunquotedfieldnames"), si("allownonnumericnumbers", "true")
    hueco_ = re.compile(r"(?:[ \t\r\n]|/\*.*?\*/|//[^\n]*)*", re.S) if notas else _HUECO
    def hueco(i): return hueco_.match(s, i).end()

    def cadena(i):
        m = _DOBLE.match(s, i) or simples and _SIMPLE.match(s, i)
        if not m: raise Malo
        t = m[0]
        if t[0] == "'": t = '"' + re.sub(r'\\(.)|(")', lambda x: '\\"' if x[2] else "'" if x[1] == "'" else x[0], t[1:-1]) + '"'
        try: return json.loads(t), m.end()
        except ValueError: raise Malo from None

    def valor(i):
        i = hueco(i)
        c = s[i:i + 1]
        if c == "{":
            r, i = Objeto(), hueco(i + 1)
            if s[i:i + 1] == "}": return r, i + 1
            while True:
                i = hueco(i)
                if sueltos and (m := re.compile(r"[A-Za-z_$][\w$]*").match(s, i)): k, i = m[0], m.end()
                else: k, i = cadena(i)
                i = hueco(i)
                if s[i:i + 1] != ":": raise Malo
                v, i = valor(i + 1)
                r.append((k, v)); i = hueco(i)
                if s[i:i + 1] == "}": return r, i + 1
                if s[i:i + 1] != ",": raise Malo
                i += 1
        if c == "[":
            r, i = [], hueco(i + 1)
            if s[i:i + 1] == "]": return r, i + 1
            while True:
                v, i = valor(i)
                r.append(v); i = hueco(i)
                if s[i:i + 1] == "]": return r, i + 1
                if s[i:i + 1] != ",": raise Malo
                i += 1
        if c and c in "\"'": return cadena(i)
        for p, v in _FIJOS.items():
            if s.startswith(p, i) and not re.match(r"\w", s[i + len(p):i + len(p) + 1]): return v, i + len(p)
        if raros and (m := re.compile(r"NaN|[+-]?INF|-?Infinity").match(s, i)): return Num(m[0].replace("INF", "Infinity")), m.end()
        m = _NUM.match(s, i)
        if not m or re.match(r"[\w.]", s[m.end():m.end() + 1]): raise Malo
        return Num(m[0]), m.end()
    return valor(0)[0]


def cita(s): return json.dumps(s, ensure_ascii=False)


def _num(n):
    """Un numero suelto, como lo reescribe Spark: 2.50 es 2.5 y 1e3, 1000.0."""
    from pyspark.sql._expr import txt_double
    return n if re.fullmatch(r"-?\d+", n) else txt_double(float(n))


def escribir(v):
    if v is None: return "null"
    if isinstance(v, bool): return str(v).lower()
    if isinstance(v, Num): return _num(v)
    if isinstance(v, str): return cita(v)
    if isinstance(v, Objeto): return "{" + ",".join(f"{cita(k)}:{escribir(x)}" for k, x in v) + "}"
    return "[" + ",".join(map(escribir, v)) + "]"


# ---------------------------------------------------------------- Rutas
_PASO = re.compile(r"\.\*|\.([^.\[]+)|\[\s*(\d+)\s*\]|\[\*\]|\[\s*'([^']+)'\s*\]|\[\s*\"([^\"]+)\"\s*\]")


def ruta(p):
    """$.a[0]['b c'][*] -> [("k", "a"), ("i", 0), ("k", "b c"), ("*", "")]. None si no se entiende."""
    if not p.startswith("$"): return None
    sal, i = [], 1
    while i < len(p):
        m = _PASO.match(p, i)
        if not m: return None
        n = m[1] or m[3] or m[4]
        sal.append(("k", n) if n else ("i", int(m[2])) if m[2] else ("*", m[0][0]))
        i = m.end()
    return sal


def buscar(v, pasos):
    """get_json_object. Con un asterisco, un solo acierto sale sin corchetes; con varios, como una lista."""
    def ir(v, ps, estilo):          # devuelve los trozos de JSON encontrados
        if not ps:
            if estilo == "crudo" and isinstance(v, str) and not isinstance(v, Num): return [v]
            if estilo == "aplana" and isinstance(v, list) and not isinstance(v, Objeto): return [y for x in v for y in ir(x, [], estilo)]
            return [escribir(v)]
        (que, x), resto = ps[0], ps[1:]
        if isinstance(v, Objeto):
            if que == "i" or que == "*" and x == "[": return []
            for k, w in v:
                if (que == "*" or k == x) and w is not None and (r := ir(w, resto, estilo)): return r
            return []
        if not isinstance(v, list): return []
        if que == "i": return ir(v[x], resto, "cita" if resto[:1] == [("*", "[")] else estilo) if x < len(v) else []
        if (que, x) != ("*", "["): return []
        if resto[:1] == [("*", "[")]:
            r = [y for w in v for y in ir(w, resto[1:], "aplana")]
            return ["[" + ",".join(r) + "]"] if r else []
        r = [ir(w, resto, "aplana" if estilo == "aplana" else "cita") for w in v]
        todos, n = [y for x in r for y in x], sum(map(bool, r))
        if not n: return []
        return ["[" + ",".join(todos) + "]"] if estilo == "cita" or n > 1 else [",".join(todos)]
    r = ir(v, pasos, "crudo")
    return r[0] if r else None


# ---------------------------------------------------------------- VARIANT
class VariantVal:
    """Un valor de una columna VARIANT. En Spark real son bytes; aqui, el dato de Python que representan."""
    def __init__(self, v): self.v = v
    def toPython(self): return self.v
    def toJson(self, zone_id="UTC"): return texto_variante(self.v, True)
    def __str__(self): return self.toJson()
    def __repr__(self): return f"VariantVal({self.toJson()})"
    def __eq__(self, o): return isinstance(o, VariantVal) and self.v == o.v
    def __hash__(self): return hash(self.toJson())


def a_variante(v):
    """Lo leido por leer(), como dato de Python. Una clave repetida no vale."""
    if isinstance(v, Num):
        if not re.search("[eE]", v):
            d = Decimal(v)
            if "." not in v and -2**63 <= int(v) < 2**63: return int(v)
            if len(d.as_tuple().digits) <= 38 and -d.as_tuple().exponent <= 38: return d
        return float(v)
    if isinstance(v, Objeto):
        d = {k: a_variante(x) for k, x in v}
        if len(d) != len(v): raise Malo
        return dict(sorted(d.items()))
    return [a_variante(x) for x in v] if isinstance(v, list) else v


def texto_variante(v, crudo=False):
    """El JSON de un VARIANT. Python escribe los decimales como venian (1.50); el resto de Spark, sin ceros de mas."""
    from pyspark.sql._expr import txt_double
    if v is None: return "null"
    if isinstance(v, bool): return str(v).lower()
    if isinstance(v, str): return cita(v)
    if isinstance(v, Decimal): return f"{v:f}" if crudo else f"{v.normalize():f}"
    if isinstance(v, float): return txt_double(v)
    if isinstance(v, dict): return "{" + ",".join(f"{cita(k)}:{texto_variante(x, crudo)}" for k, x in v.items()) + "}"
    if isinstance(v, list): return "[" + ",".join(texto_variante(x, crudo) for x in v) + "]"
    return str(v) if isinstance(v, int) else cita(str(v))
