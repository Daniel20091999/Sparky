"""El servidor de Kafka de mentira: temas, particiones y lo que ha leído cada grupo. Vive en la memoria y solo responde en localhost:9092.

Lo usan igual la biblioteca `kafka` de esta carpeta y el conector de Spark (`pyspark/sql/_kafka.py`).
"""
import collections
import re
import time

DIRECCION = "localhost:9092"
INTERNO = "__consumer_offsets"
Registro = collections.namedtuple("Registro", "clave valor cabeceras instante")          # el instante, en milisegundos

TEMAS, GRUPOS, VIVOS = {}, {}, []          # {tema: [[registros], ...]}, {grupo: {(tema, particion): por donde va}}, consumidores abiertos
_turno = [0]


def vaciar():
    """Un servidor recién encendido."""
    TEMAS.clear(); GRUPOS.clear(); VIVOS.clear(); _turno[0] = 0


def responde(servidores):
    """¿Alguna de estas direcciones es la del servidor?"""
    ds = servidores if isinstance(servidores, (list, tuple)) else str(servidores).split(",")
    return any(re.fullmatch(r"(localhost|127\.0\.0\.1|\[?::1\]?):9092", str(d).strip()) for d in ds)


def crear(tema, particiones=1): TEMAS[tema] = [[] for _ in range(particiones)]


def murmur2(b):
    """El resumen con el que Kafka decide la partición de una clave."""
    m, n = 0x5BD1E995, len(b)
    h = (0x9747B28C ^ n) & 0xFFFFFFFF
    for i in range(0, n - n % 4, 4):
        k = int.from_bytes(b[i:i + 4], "little") * m & 0xFFFFFFFF
        k = (k ^ k >> 24) * m & 0xFFFFFFFF
        h = h * m & 0xFFFFFFFF ^ k
    if n % 4: h = (h ^ int.from_bytes(b[n - n % 4:], "little")) * m & 0xFFFFFFFF
    h = (h ^ h >> 13) * m & 0xFFFFFFFF
    return h ^ h >> 15


def particion_de(tema, clave):
    """La misma clave, siempre a la misma partición. Sin clave, Kafka elige: no se puede contar con ninguna."""
    n = len(TEMAS[tema])
    if clave is not None: return (murmur2(clave) & 0x7FFFFFFF) % n
    _turno[0] += 1
    return _turno[0] % n


def anadir(tema, clave, valor, particion=None, cabeceras=(), instante=None):
    """Apunta un mensaje al final de su partición. Devuelve (partición, offset, instante)."""
    if tema not in TEMAS: crear(tema)
    p = particion_de(tema, clave) if particion is None else particion
    r = Registro(clave, valor, list(cabeceras or []), int(time.time() * 1000) if instante is None else instante)
    TEMAS[tema][p].append(r)
    return p, len(TEMAS[tema][p]) - 1, r.instante
