"""Cifrado y binarios: AES (GCM, CBC y ECB), HMAC, hex y base64, en Python puro. En Spark real lo hace Java, y da los mismos bytes."""
import base64 as _b64, functools, hashlib, hmac as _hm, os, re
from pyspark.errors import IllegalArgumentException, NoSimulado, SparkRuntimeException


def en_bytes(v): return v if isinstance(v, bytes) else v.encode()


# ---------------------------------------------------------------- AES
def _por2(a): return (a << 1 ^ 0x1B) & 255 if a & 128 else a << 1


def _por(a, b):
    r = 0
    while b: r, a, b = r ^ a if b & 1 else r, _por2(a), b >> 1
    return r


def _caja():
    s, p, q = [0] * 256, 1, 1
    while True:
        p ^= _por2(p)
        q ^= q << 1; q ^= q << 2; q ^= q << 4; q &= 255
        if q & 128: q ^= 9
        x = q
        for k in range(1, 5): x ^= (q << k | q >> 8 - k) & 255
        s[p] = x ^ 0x63
        if p == 1: break
    s[0] = 0x63
    return s


_S = _caja()
_I = [_S.index(i) for i in range(256)]
_M = {n: [_por(i, n) for i in range(256)] for n in (2, 3, 9, 11, 13, 14)}
_VA, _VUELVE = [(i + 4 * (i % 4)) % 16 for i in range(16)], [(i - 4 * (i % 4)) % 16 for i in range(16)]


@functools.lru_cache(256)
def _claves(k):
    n, w, c = len(k) // 4, [list(k[i:i + 4]) for i in range(0, len(k), 4)], 1
    for i in range(n, 4 * (n + 7)):
        t = w[-1]
        if i % n == 0: t = [_S[b] for b in t[1:] + t[:1]]; t[0] ^= c; c = _por2(c)
        elif n > 6 and i % n == 4: t = [_S[b] for b in t]
        w.append([a ^ b for a, b in zip(w[i - n], t)])
    return [sum(w[i:i + 4], []) for i in range(0, len(w), 4)]


def _mezcla(b, a, c, d, e):
    a, c, d, e = _M[a], _M[c], _M.get(d), _M.get(e)
    f = lambda t, x: t[x] if t else x
    return [f(a, b[i]) ^ f(c, b[i - i % 4 + (i + 1) % 4]) ^ f(d, b[i - i % 4 + (i + 2) % 4]) ^ f(e, b[i - i % 4 + (i + 3) % 4]) for i in range(16)]


def _bloque(b, ks):
    b = [x ^ y for x, y in zip(b, ks[0])]
    for r in range(1, len(ks)):
        b = [_S[b[i]] for i in _VA]
        if r < len(ks) - 1: b = _mezcla(b, 2, 3, 1, 1)
        b = [x ^ y for x, y in zip(b, ks[r])]
    return bytes(b)


def _al_reves(b, ks):
    b = [x ^ y for x, y in zip(b, ks[-1])]
    for r in range(len(ks) - 2, -1, -1):
        b = [_I[b[i]] ^ k for i, k in zip(_VUELVE, ks[r])]
        if r: b = _mezcla(b, 14, 11, 13, 9)
    return bytes(b)


def _xor(a, b): return bytes(x ^ y for x, y in zip(a, b))
def _trozos(b): return [b[i:i + 16] for i in range(0, len(b), 16)]


def _marca(h, aad, c):
    """GHASH: la suma de control de GCM."""
    y, relleno = 0, lambda b: b + bytes(-len(b) % 16)
    for t in _trozos(relleno(aad) + relleno(c) + (len(aad) * 8).to_bytes(8, "big") + (len(c) * 8).to_bytes(8, "big")):
        x, z = y ^ int.from_bytes(t, "big"), 0
        v = h
        for i in range(127, -1, -1):
            if x >> i & 1: z ^= v
            v = v >> 1 ^ (0xE1 << 120 if v & 1 else 0)
        y = z
    return y.to_bytes(16, "big")


def _gcm(b, ks, iv):
    return b"".join(_xor(t, _bloque(iv + (i + 2).to_bytes(4, "big"), ks)) for i, t in enumerate(_trozos(b)))


def _sello(c, ks, iv, aad): return _xor(_marca(int.from_bytes(_bloque(bytes(16), ks), "big"), aad, c), _bloque(iv + b"\0\0\0\1", ks))


# ---------------------------------------------------------------- Lo que pide Spark
def _parametro(clase, nombres, func, txt):
    return SparkRuntimeException("INVALID_PARAMETER_VALUE." + clase, f"The value of parameter(s) {nombres} in {func} is invalid: {txt}", "22023")


_AES = "`aes_encrypt`/`aes_decrypt`"
def _falla(txt): return _parametro("AES_CRYPTO_ERROR", "`expr`, `key`", _AES, f"detail message: {txt}")
def _no_hay(clase, txt): return SparkRuntimeException("UNSUPPORTED_FEATURE." + clase, f"The feature is not supported: {txt}", "0A000")


def _comprueba(k, modo, relleno):
    if len(k) not in (16, 24, 32): raise _parametro("AES_KEY_LENGTH", "`key`", _AES, f"expects a binary value with 16, 24 or 32 bytes, but got {len(k)} bytes.")
    m, r = modo.upper(), relleno.upper()
    if (m, r) not in {("ECB", "PKCS"), ("ECB", "DEFAULT"), ("CBC", "PKCS"), ("CBC", "DEFAULT"), ("GCM", "NONE"), ("GCM", "DEFAULT")}:
        raise _no_hay("AES_MODE", f"AES-{modo} with the padding {relleno} by the {_AES} function.")
    return m


def cifrar(b, k, modo="GCM", relleno="DEFAULT", iv=b"", aad=b""):
    b, k, iv, aad = map(en_bytes, (b, k, iv, aad))
    m = _comprueba(k, modo, relleno)
    if iv and m == "ECB": raise _no_hay("AES_MODE_IV", "`aes_encrypt` with AES-ECB does not support initialization vectors (IVs).")
    if aad and m != "GCM": raise _no_hay("AES_MODE_AAD", f"`aes_encrypt` with AES-{m} does not support additional authenticate data (AAD).")
    n = {"GCM": 12, "CBC": 16, "ECB": 0}[m]
    if iv and len(iv) != n: raise _parametro("AES_IV_LENGTH", "`iv`", _AES, f"supports 16-byte CBC IVs and 12-byte GCM IVs, but got {len(iv)} bytes for {m}.")
    ks, iv = _claves(k), iv or os.urandom(n)
    if m == "GCM": c = _gcm(b, ks, iv); return iv + c + _sello(c, ks, iv, aad)
    b += bytes([16 - len(b) % 16]) * (16 - len(b) % 16)
    if m == "ECB": return b"".join(_bloque(t, ks) for t in _trozos(b))
    sal = [iv]
    for t in _trozos(b): sal.append(_bloque(_xor(t, sal[-1]), ks))
    return b"".join(sal)


def descifrar(b, k, modo="GCM", relleno="DEFAULT", aad=b""):
    b, k, aad = map(en_bytes, (b, k, aad))
    m = _comprueba(k, modo, relleno)
    if aad and m != "GCM": raise _no_hay("AES_MODE_AAD", f"`aes_decrypt` with AES-{m} does not support additional authenticate data (AAD).")
    ks = _claves(k)
    if m == "GCM":
        if len(b) < 12: raise _falla("Invalid buffer arguments")
        iv, c, s = b[:12], b[12:-16], b[-16:]
        if len(b) < 28: raise _falla("Input data too short to contain an expected tag length of 16bytes")
        if _sello(c, ks, iv, aad) != s: raise _falla("Tag mismatch")
        return _gcm(c, ks, iv)
    if m == "CBC":
        if len(b) < 16: raise _falla("Invalid buffer arguments")
        antes, b = b[:-16], b[16:]
    if len(b) % 16: raise _falla("Input length must be multiple of 16 when decrypting with padded cipher")
    if not b: return b""
    t = b"".join(_al_reves(x, ks) for x in _trozos(b))
    if m == "CBC": t = _xor(t, antes)
    n = t[-1]
    if not 1 <= n <= 16 or t[-n:] != bytes([n]) * n: raise _falla("Given final block not properly padded. Such issues can arise if a bad key is used during decryption.")
    return t[:-n]


def sin_fallar(b, k, modo="GCM", relleno="DEFAULT", aad=b""):
    try: return descifrar(b, k, modo, relleno, aad)
    except SparkRuntimeException: return None


_HMAC = {"SHA224": "sha224", "SHA256": "sha256", "SHA384": "sha384", "SHA512": "sha512", "SHA1": "sha1", "MD5": "md5"}
def hmac(k, m, alg="SHA-256"):
    if (n := _HMAC.get(alg.upper().replace("-", ""))) is None:
        raise _parametro("HMAC_ALGORITHM", "`algorithm`", "`hmac`", f"expects one of the algorithms 'SHA-224', 'SHA-256', 'SHA-384', 'SHA-512', 'SHA-1', 'MD5', but got '{alg}'.")
    if not k: raise _parametro("HMAC_CRYPTO_ERROR", "`key`", "`hmac`", "detail message: Empty key")
    return _hm.new(en_bytes(k), en_bytes(m), n).digest()


def hexa(v):
    if isinstance(v, (str, bytes)): return en_bytes(v).hex().upper()
    return f"{int(v) & 2**64 - 1:X}"


def deshexa(s):
    s = s if isinstance(s, str) else s.decode("utf-8", "replace")
    return bytes.fromhex("0" * (len(s) % 2) + s) if re.fullmatch("[0-9a-fA-F]*", s) else None


def a_base64(v): return _b64.b64encode(en_bytes(v)).decode()


def de_base64(s):
    s = re.sub(r"[^A-Za-z0-9+/=]", "", s if isinstance(s, str) else s.decode("utf-8", "replace")).split("=")[0]
    if len(s) % 4 == 1: raise IllegalArgumentException("", "Last unit does not have enough valid bits")
    return _b64.b64decode(s + "=" * (-len(s) % 4))


def _malo(v, f):
    return IllegalArgumentException("CONVERSION_INVALID_INPUT", f"The value '{v}' ('{f.upper()}') cannot be converted to \"BINARY\" because it is malformed. Correct the value as per the syntax, or change its format. "
                                    "Use `try_to_binary` to tolerate malformed input and return NULL instead.", "22018")


def a_binario(s, f="hex", prueba=False):
    f = f.lower()
    if f in ("utf-8", "utf8"): return s.encode()
    if f not in ("hex", "base64"): raise NoSimulado(f"to_binary con el formato {f}")
    try: r = deshexa(s) if f == "hex" else _b64.b64decode(s, validate=True)
    except ValueError: r = None
    if r is None and not prueba: raise _malo(s, f)
    return r
