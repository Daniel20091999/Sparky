"""Expresiones regulares de Java escritas con las de Python: traduce el patron, busca, sustituye y separa."""
import functools
import re
import string
import sys
import unicodedata

from pyspark.errors import NoSimulado

_ASCII = {"alpha": string.ascii_letters, "digit": string.digits, "upper": string.ascii_uppercase, "lower": string.ascii_lowercase,
          "alnum": string.ascii_letters + string.digits, "punct": string.punctuation, "space": " \t\n\x0b\f\r", "blank": " \t",
          "ascii": "".join(map(chr, range(128)))}
_HUECOS = "\\ \\t\\xa0\\u1680\\u180e\\u2000-\\u200a\\u202f\\u205f\\u3000"       # \h de Java
_PUNTO = "[^\\n\\r\\x85\\u2028\\u2029]"


class Invalido(Exception):
    """El patron no vale en Java."""


@functools.cache
def _clase(n):
    """Contenido de unos corchetes que reconocen \\p{n}: una categoria de Unicode (L, Lu, Nd...) o un grupo ASCII."""
    if n.lower() in _ASCII and len(n) > 2: return re.escape(_ASCII[n.lower()])
    n = {"IsAlphabetic": "L", "IsLetter": "L", "IsDigit": "Nd", "IsUppercase": "Lu", "IsLowercase": "Ll", "IsPunctuation": "P"}.get(n, n)
    n = n[2:] if n.startswith("Is") else n
    if len(n) > 2 or n[:1] not in "LMNPSZC": raise Invalido
    sal, ini = [], None
    for c in range(sys.maxunicode + 2):
        si = c <= sys.maxunicode and unicodedata.category(chr(c)).startswith(n)
        if si and ini is None: ini = c
        elif not si and ini is not None:
            sal.append(f"\\U{ini:08x}" + (f"-\\U{c - 1:08x}" if c - 1 > ini else "")); ini = None
    return "".join(sal)


@functools.lru_cache(200)
def compilar(p):
    """Patron de Java compilado con re. Lanza Invalido si no es correcto y NoSimulado si Python no puede imitarlo."""
    marcas, m = re.A, re.match(r"\(\?([a-zA-Z]+)\)", p)
    if m:                                  # (?i) al principio; en Java solo afecta a letras ASCII, salvo con u
        for c in m[1]:
            if c not in "imsuUxd": raise Invalido
            if c in "uU": marcas &= ~re.A
            elif c != "d": marcas |= getattr(re, c.upper())
        p = p[m.end():]
    sal, i, dentro, vacio, letras = [], 0, False, False, not marcas & re.A
    while i < len(p):
        c, sig = p[i], p[i + 1:i + 2]
        i += 1
        if c == "\\":
            i, vacio = i + 1, False
            if not sig: raise Invalido
            if sig in "pP":
                if p[i:i + 1] == "{":
                    f = p.find("}", i)
                    if f < 0: raise Invalido
                    n, i = p[i + 1:f], f + 1
                else: n, i = p[i:i + 1], i + 1
                x = _clase(n)
                if dentro and sig == "P": raise NoSimulado("Un \\P dentro de corchetes")
                sal.append(x if dentro else f"[{'^' * (sig == 'P')}{x}]")
            elif sig == "h": sal.append(_HUECOS if dentro else f"[{_HUECOS}]")
            elif sig == "z": sal.append("\\Z")
            elif sig == "Z": sal.append("(?=\\n?\\Z)")
            elif sig == "R": sal.append("(?:\\r\\n|[\\n\\x0b\\f\\r\\x85\\u2028\\u2029])")
            elif sig == "Q":
                f = p.find("\\E", i)
                f = len(p) if f < 0 else f
                sal.append(re.escape(p[i:f])); i = f + 2
            elif sig == "k": sal.append("(?P="); i += 1; f = p.find(">", i); sal.append(p[i:f] + ")"); i = f + 1
            elif sig in "HvVXGN": raise NoSimulado(f"\\{sig} en una expresion regular")
            elif sig.isascii() and sig.isalpha() and sig not in "wWdDsSbBAtnrfaxu": raise Invalido
            elif sig in "wWdDsS" and letras and "U" not in (m[1] if m else ""):       # (?iu) no cambia \d ni \w
                x = {"w": "a-zA-Z0-9_", "d": "0-9", "s": " \\t\\n\\x0b\\f\\r"}[sig.lower()]
                sal.append(x if dentro and sig.islower() else f"[{'^' * sig.isupper()}{x}]")
            else: sal.append(c + sig)
        elif dentro:
            if c == "[" or c == "&" and sig == "&": raise NoSimulado("Unos corchetes dentro de otros en una expresion regular")
            if c == "]" and not vacio: dentro = False
            vacio = False
            sal.append("\\]" if c == "]" and dentro else c)
        elif c == "[":
            dentro = vacio = True
            sal.append(c)
            if sig == "^": sal.append(sig); i += 1
        elif c == "(" and re.match(r"\?<[a-zA-Z]", p[i:]): sal.append("(?P<"); i += 2
        elif c == "(" and re.match(r"\?[a-zA-Z-]+\)", p[i:]): raise NoSimulado("Un (?i) que no esta al principio del patron")
        elif c == "{" and not re.match(r"\d+(,\d*)?\}", p[i:]): raise Invalido
        elif c == ".": sal.append(c if marcas & re.S else _PUNTO)
        else: sal.append(c)
    try: return re.compile("".join(sal), marcas)
    except re.error as e:
        if "fixed-width" in str(e): raise NoSimulado("Un (?<= ) de longitud variable") from None
        raise Invalido from None


def sustituir(r, x, nuevo):
    """replaceAll de Java: en `nuevo`, $1 es el primer grupo y la barra protege al caracter siguiente."""
    def pieza(m):
        sal, i = [], 0
        while i < len(nuevo):
            c = nuevo[i]; i += 1
            if c == "\\":
                if i == len(nuevo): raise ValueError("character to be escaped is missing")
                sal.append(nuevo[i]); i += 1
            elif c == "$":
                if nuevo[i:i + 1] == "{":
                    f = nuevo.find("}", i); n = nuevo[i + 1:f]; i = f + 1
                    if n not in r.groupindex: raise ValueError(f"No group with name {{{n}}}")
                    sal.append(m[n] or ""); continue
                if i == len(nuevo): raise ValueError("Illegal group reference: group index is missing")
                if not nuevo[i].isdigit(): raise ValueError("Illegal group reference")
                n = int(nuevo[i]); i += 1
                if n > r.groups: raise IndexError(f"No group {n}")
                while i < len(nuevo) and nuevo[i].isdigit() and n * 10 + int(nuevo[i]) <= r.groups: n = n * 10 + int(nuevo[i]); i += 1
                sal.append(m[n] or "")
            else: sal.append(c)
        return "".join(sal)
    return r.sub(pieza, x)


def separar(r, x, limite):
    """split de Java: conserva los trozos vacios del final y no crea uno vacio si coincide sin gastar nada al empezar."""
    if not r.pattern and x: return [*x[:limite - 1], x[limite - 1:]] if 0 < limite < len(x) else [*x]
    sal, p = [], 0
    for m in r.finditer(x):
        if 0 < limite <= len(sal) + 1: break
        if m.end() == 0: continue
        sal.append(x[p:m.start()]); p = m.end()
    return sal + [x[p:]]
