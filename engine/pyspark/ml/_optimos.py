"""Buscar los números que menos se equivocan. Es lo que hacen por dentro la regresión lineal y la logística.

Son los mismos métodos que usa Spark: L-BFGS y, si hay penalización L1, OWL-QN, los dos de la biblioteca Breeze; y mínimos cuadrados resueltos de una vez.
"""
import math

from pyspark.ml.linalg import SparseVector

INF = math.inf


def suma(xs):
    """Sin el redondeo mejorado del sum() de Python, que Java no tiene."""
    t = 0.0
    for x in xs: t += x
    return t


def punto(a, b):
    t = 0.0
    for x, y in zip(a, b): t += x * y
    return t


def largo(a): return math.sqrt(punto(a, a))
def signo(x): return (x > 0) - (x < 0)


class NoBaja(Exception): """El camino elegido no mejora nada."""


# ---------------------------------------------------------------- Cuánto avanzar en cada paso
def _con_wolfe(f, t):
    """f(t) da el valor y la pendiente. Busca un paso que baje bastante y donde la pendiente ya sea suave."""
    v0, d0 = f(0.0)
    if d0 > 0: raise NoBaja
    bajo = (0.0, d0, v0)

    def entre(l, r):
        (tl, dl, vl), (tr, dr, vr) = l, r
        a = dl + dr - 3 * (vl - vr) / (tl - tr)
        q = a * a - dl * dr
        b = math.sqrt(q) if q >= 0 else math.nan
        den = dr - dl + 2 * b
        x = tr - (tr - tl) * (dr + b - a) / den if den else math.nan
        return max(tl + 0.1 * (tr - tl), min(tl + 0.9 * (tr - tl), x)) if x == x else x

    def acerca(bajo, alto):
        for _ in range(10):
            t = entre(alto, bajo) if bajo[0] > alto[0] else entre(bajo, alto)
            if t != t: raise NoBaja
            v, d = f(t)
            if v > v0 + 1e-4 * t * d0 or v >= bajo[2]: alto = (t, d, v)
            else:
                if abs(d) <= 0.9 * abs(d0): return t
                if d * (alto[0] - bajo[0]) >= 0: alto = bajo
                bajo = (t, d, v)
        raise NoBaja
    for i in range(10):
        v, d = f(t)
        if math.isinf(v) or v != v: t /= 2.0; continue
        c = (t, d, v)
        if v > v0 + 1e-4 * t * d0 or v >= bajo[2] and i > 0: return acerca(bajo, c)
        if abs(d) <= 0.9 * abs(d0): return t
        if d >= 0: return acerca(c, bajo)
        bajo = c
        t *= 1.5
    raise NoBaja


def _con_retroceso(f, t, valor, encoge):
    v0, d0 = f(0.0)
    v, d = valor, f(t)[1]
    for i in range(20):
        por = encoge if v > v0 + t * d0 * 1e-4 else 2.1 if d < 0.9 * d0 else encoge if d > -0.9 * d0 else 1.0
        if por == 1.0 or i == 19: return t
        n = t * por
        if not 1e-10 <= n <= 1e10: raise NoBaja
        v, d = f(n)
        t = n
    return t


# ---------------------------------------------------------------- El método
def minimiza(funcion, x, vueltas, tol, l1=None):
    """(la solución, el valor de cada vuelta). funcion(x) da el valor y el gradiente; l1[i], lo que cuesta cada número por ser grande."""
    ultimo = [None, None]

    def f(x):
        if ultimo[0] != x: ultimo[:] = [x, funcion(x)]
        return ultimo[1]

    def ajusta(x, g, v):
        if l1 is None: return v, g
        r = []
        for a, b, c in zip(x, g, l1):
            if c:
                v += abs(c * a)
                b = b + signo(a) * c if a else b - c if b - c > 0 else b + c if b + c < 0 else 0.0
            r.append(b)
        return v, r

    def direccion(g, pasos):
        d = list(g)
        por, guarda = 1.0, []
        if pasos:
            s, y = pasos[0]
            sy, yy = punto(s, y), punto(y, y)
            if sy < 0 or sy != sy or not yy: raise NoBaja
            por = sy / yy
        for s, y in pasos:
            r = punto(s, y)
            if not r: raise NoBaja
            a = punto(s, d) / r
            if a != a: raise NoBaja
            guarda.append((a, r))
            d = [q - a * w for q, w in zip(d, y)]
        d = [q * por for q in d]
        for (s, y), (a, r) in zip(reversed(pasos), reversed(guarda)):
            b = punto(y, d) / r
            d = [q + (a - b) * w for q, w in zip(d, s)]
        return [-q for q in d]

    v, g = f(x)
    va, ga = ajusta(x, g, v)
    inicial, n, pasos, ultimos, fallo, rendido = va, 0, [], [INF], False, False
    historia = [va]
    while not (0 <= vueltas <= n or len(ultimos) >= 2 and abs(va - max(ultimos)) <= tol * abs(inicial) or largo(ga) <= max(tol * abs(va), 1e-8) or rendido):
        try:
            if l1 is None:
                d = direccion(g, pasos)
                def linea(t):
                    v, g = f([a * t + b for a, b in zip(d, x)])
                    return v, punto(g, d)
                t = _con_wolfe(linea, 1.0 / largo(d) if n == 0 else 1.0)
                if t * largo(g) < 1e-10: raise NoBaja
                nx = [a * t + b for a, b in zip(d, x)]
            else:
                d = [a if a * b < 0 else 0.0 for a, b in zip(direccion(ga, pasos), ga)]
                lado = [signo(a) if a else signo(-b) for a, b in zip(x, ga)]
                def paso(t): return [z if signo(z := a + b * t) == o else 0.0 for a, b, o in zip(x, d, lado)]
                def linea(t):
                    nx = paso(t)
                    v, g = f(nx)
                    v, g = ajusta(nx, g, v)
                    return v, punto(g, d)
                t = _con_retroceso(linea, .5 / largo(g) if n < 1 else 1.0, v, 0.1 if n < 1 else 0.5)
                nx = paso(t)
            nv, ng = f(nx)
            pasos = [([a - b for a, b in zip(nx, x)], [a - b for a, b in zip(ng, g)]), *pasos][:10]
            x, v, g = nx, nv, ng
            va, ga = ajusta(x, g, v)
            ultimos = [*ultimos, va][-20:]
            n, fallo = n + 1, False
        except NoBaja:
            if fallo: rendido = True
            else: fallo, pasos = True, []
        historia.append(va)
    return x, historia


# ---------------------------------------------------------------- Las cuentas de cada modelo
def escala(ps, por):
    """Las filas de cada partición, con cada columna multiplicada por lo suyo: (etiqueta, peso, posiciones o None, números)."""
    return [[(y, w, v._i, [x * por[i] for i, x in v.pares()]) if isinstance(v, SparseVector) else (y, w, None, [x * p for x, p in zip(v._v, por)]) for y, w, v in q if w > 0] for q in ps]


def _con_l2(f, l2, hasta, desvios):
    """Le suma a lo que cuesta equivocarse lo que cuesta tener números grandes."""
    if not l2: return f
    def g(c):
        v, gr = f(c)
        t = 0.0
        for j in range(hasta):
            if desvios is None: a = c[j]
            elif desvios[j]: a = c[j] / (desvios[j] * desvios[j])
            else: continue
            t += c[j] * a
            gr[j] += l2 * a
        return v + 0.5 * t * l2, gr
    return g


def logistica(ps, clases, medias, desvios, pesos, reg, elastica, estandar, corte, vueltas, tol):
    """(coeficientes de cada clase, cortes, historia). clases = 1 es la de dos respuestas."""
    n, k = len(medias), clases
    por = [1.0 / d if d else 0.0 for d in desvios]
    centro = [a * b for a, b in zip(por, medias)]
    datos = escala(ps, por)
    total = suma(suma(w for _, w, _, _ in q) for q in datos)

    def una(c):
        base = c[n] - punto(c, centro) if corte else 0.0
        perdida, gr = 0.0, [0.0] * n
        multis = 0.0
        for q in datos:
            p1 = 0.0
            for y, w, ii, vs in q:
                m = base
                if ii is None:
                    for a, b in zip(vs, c): m += a * b
                else:
                    for i, a in zip(ii, vs): m += a * c[i]
                p1 += w * (_log1p_exp(-m) if y > 0 else _log1p_exp(-m) + m)
                r = w * (_un_paso(m) - y)
                multis += r
                if ii is None:
                    for i in range(n): gr[i] += r * vs[i]
                else:
                    for i, a in zip(ii, vs): gr[i] += r * a
            perdida += p1
        if corte: gr = [a - multis * b for a, b in zip(gr, centro)] + [multis]
        return perdida / total, [a / total for a in gr]

    def varias(c):          # c va por columnas: las k clases de la primera variable, las de la segunda...
        cs = [[c[j * k + i] for j in range(n)] for i in range(k)]
        bases = [c[n * k + i] - punto(cs[i], centro) for i in range(k)] if corte else [0.0] * k
        perdida, gr, multis = 0.0, [[0.0] * n for _ in range(k)], [0.0] * k
        for q in datos:
            for y, w, ii, vs in q:
                ms = []
                for b, co in zip(bases, cs):
                    if ii is None:
                        for a, d in zip(vs, co): b += a * d
                    else:
                        for i, a in zip(ii, vs): b += a * co[i]
                    ms.append(b)
                ps_ = blanda(ms)
                mx = max(ms)
                perdida += w * (math.log(suma(math.exp(m - mx) for m in ms)) + mx - ms[int(y)])
                for i, p in enumerate(ps_):
                    r = w * (p - (y == i))
                    multis[i] += r
                    g = gr[i]
                    for j, a in enumerate(vs) if ii is None else zip(ii, vs): g[j] += r * a
        if corte: gr = [[a - m * b for a, b in zip(g, centro)] for g, m in zip(gr, multis)]
        return perdida / total, [gr[i][j] / total for j in range(n) for i in range(k)] + ([m / total for m in multis] if corte else [])

    x = [0.0] * (n * k)
    if corte:
        if k == 1: x.append(math.log(pesos[1] / pesos[0]))
        else:
            b = [math.log1p(p) for p in pesos]
            x += [a - suma(b) / len(b) for a in b]
    por_columna = [d for d in desvios for _ in range(k)]
    f = _con_l2(una if k == 1 else varias, (1.0 - elastica) * reg, n * k, None if estandar else por_columna)
    l1 = [elastica * reg if estandar else elastica * reg / d if d else 0.0 for d in por_columna] + [0.0] * (k if corte else 0) if elastica and reg else None
    x, historia = minimiza(f, x, vueltas, tol, l1)
    cs = [[x[j * k + i] for j in range(n)] for i in range(k)]
    cortes = [x[n * k + i] - punto(cs[i], centro) for i in range(k)] if corte else [0.0] * k
    cs = [[a / d if d else 0.0 for a, d in zip(c, desvios)] for c in cs]
    if k > 1:
        if not reg:
            medio = [suma(c[j] for c in cs) / k for j in range(n)]
            cs = [[a - b for a, b in zip(c, medio)] for c in cs]
        if corte: cortes = [a - suma(cortes) / k for a in cortes]
    return cs, cortes, historia


def _log1p_exp(x): return x + math.log1p(math.exp(-x)) if x > 0 else math.log1p(math.exp(x))


def _un_paso(m):
    try: return 1.0 / (1.0 + math.exp(-m))
    except OverflowError: return 0.0


def blanda(ms):
    """De puntuaciones a probabilidades que suman 1 (softmax)."""
    mx = max(ms)
    if mx == INF: return [float(m == INF) / sum(m == INF for m in ms) for m in ms]
    e = [math.exp(m - mx) for m in ms]
    t = suma(e)
    return [a / t for a in e]


def cuadrados(ps, medias, desvios, y_media, y_desvio, reg, elastica, estandar, corte, vueltas, tol):
    """La regresión lineal poco a poco, con solver="l-bfgs"."""
    n = len(medias)
    por = [1.0 / d if d else 0.0 for d in desvios]
    centro = [a * b for a, b in zip(por, medias)]
    datos = escala(ps, por)
    total = suma(suma(w for _, w, _, _ in q) for q in datos)

    def f(c):
        c = [a if p else 0.0 for a, p in zip(c, por)]
        base = y_media / y_desvio - punto(c, centro) if corte else 0.0
        perdida, gr = 0.0, [0.0] * n
        for q in datos:
            for y, w, ii, vs in q:
                d = base - y / y_desvio
                for i, a in enumerate(vs) if ii is None else zip(ii, vs): d += a * c[i]
                perdida += w * d * d / 2
                for i, a in enumerate(vs) if ii is None else zip(ii, vs): gr[i] += w * d * a
        return perdida / total, [a / total for a in gr]
    r = reg / y_desvio
    l1 = [elastica * r if estandar else elastica * r / d if d else 0.0 for d in desvios] if elastica and r else None
    x, historia = minimiza(_con_l2(f, (1.0 - elastica) * r, n, None if estandar else desvios), [0.0] * n, vueltas, tol, l1)
    c = [a * y_desvio / d if d else 0.0 for a, d in zip(x, desvios)]
    return c, y_media - punto(c, medias) if corte else 0.0, historia


# ---------------------------------------------------------------- Mínimos cuadrados de una vez
class _Singular(Exception): """Dos columnas dicen lo mismo: no hay una solución única."""


def _cholesky(A):
    n = len(A)
    L = [[0.0] * n for _ in range(n)]
    for j in range(n):
        for i in range(j, n):
            t = A[i][j]
            for k in range(j): t -= L[i][k] * L[j][k]
            if i == j:
                if t <= 0 or t != t: raise _Singular
                L[j][j] = math.sqrt(t)
            else: L[i][j] = t / L[j][j]
    return L


def _resuelve(L, b):
    n, x = len(b), list(b)
    for i in range(n):
        for k in range(i): x[i] -= L[i][k] * x[k]
        x[i] /= L[i][i]
    for i in reversed(range(n)):
        for k in range(i + 1, n): x[i] -= L[k][i] * x[k]
        x[i] /= L[i][i]
    return x


def de_una_vez(ps, corte, reg, elastica, estandar, vueltas, tol):
    """(coeficientes, corte, diagonal para los errores típicos, historia)."""
    n = None
    for q in ps:
        s = None
        for y, w, v in q:
            if s is None: k = len(v); s = [0.0, 0.0, 0.0, [0.0] * k, [0.0] * k, [[0.0] * k for _ in range(k)]]
            s[0] += w; s[1] += w * y; s[2] += w * y * y
            pares = list(v.pares())
            for i, a in pares:
                s[3][i] += w * a; s[4][i] += w * y * a
                f = s[5][i]
                for j, b in pares:
                    if j > i: break
                    f[j] += w * a * b
        if s is None: continue
        if n is None: n, (total, by, byy, sa, sab, saa) = k, s
        else:
            total += s[0]; by += s[1]; byy += s[2]
            sa, sab = [a + b for a, b in zip(sa, s[3])], [a + b for a, b in zip(sab, s[4])]
            saa = [[a + b for a, b in zip(f, g)] for f, g in zip(saa, s[5])]
    media, media2 = by / total, byy / total
    d_real = math.sqrt(max(media2 - media * media, 0.0))
    d = d_real or abs(media)
    if not d_real and (corte or not media): return [0.0] * n, media, [0.0], [0.0]
    a_media = [a * (1.0 / total) for a in sa]
    a_desvio = [math.sqrt(max(saa[i][i] / total - (sa[i] / total) ** 2, 0.0)) for i in range(n)]
    b = media / d
    a_bar = [a / s if s else 0.0 for a, s in zip(a_media, a_desvio)]
    ab = [a * (1.0 / total) / (s * d) if s else 0.0 for a, s in zip(sab, a_desvio)]
    A = [[0.0] * n for _ in range(n)]
    for i in range(n):
        for j in range(i + 1):
            si, sj = a_desvio[i], a_desvio[j]
            A[i][j] = A[j][i] = saa[i][j] * (1.0 / total) / (si * sj) if si and sj else 0.0
    r = reg / d
    for i in range(n): A[i][i] += (1.0 - elastica) * r if estandar else (1.0 - elastica) * r / a_desvio[i] ** 2 if a_desvio[i] else 0.0
    if corte:
        for f, m in zip(A, a_bar): f.append(m)
        A.append([*a_bar, 1.0]); ab.append(b)
    inversa, historia = None, [0.0]

    def poco_a_poco(l1):
        def f(c):
            if corte: c[n] = b - punto(c[:n], a_bar)
            ac = [punto(g, c) for g in A]
            return 0.5 * (media2 / (d * d)) - punto(ab, c) + 0.5 * punto(c, ac), [p - q for p, q in zip(ac, ab)]
        return minimiza(f, [0.0] * n + ([b] if corte else []), vueltas, tol, l1)
    if elastica and reg:
        x, historia = poco_a_poco([elastica * r if estandar else elastica * r / s if s else 0.0 for s in a_desvio] + ([0.0] if corte else []))
    else:
        try:
            L = _cholesky(A)
            x = _resuelve(L, ab)
            m = len(ab)
            inversa = [_resuelve(L, [float(i == j) for j in range(m)])[i] for i in range(m)]
        except _Singular: x, historia = poco_a_poco(None)
    c = [a * d / s if s else 0.0 for a, s in zip(x, a_desvio)]
    diag = [v / (total * (a_desvio[i] ** 2 if i < n else 1.0)) if i == n or a_desvio[i] else INF for i, v in enumerate(inversa)] if inversa else [0.0]
    return c, x[n] * d if corte else 0.0, diag, historia


# ---------------------------------------------------------------- La t de Student
def cola_t(t, g):
    """La probabilidad de alejarse de cero tanto como t, por los dos lados, con g grados de libertad."""
    if t != t: return math.nan
    x = g / (g + t * t)
    a, b = g / 2, 0.5
    if x >= 1: return 1.0
    if x <= 0: return 0.0
    frente = math.exp(math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x))

    def fraccion(a, b, x):
        c, d = 1.0, 1 - (a + b) * x / (a + 1)
        d = 1 / (d or 1e-300); h = d
        for m in range(1, 500):
            for q in (m * (b - m) * x / ((a + 2 * m - 1) * (a + 2 * m)), -(a + m) * (a + b + m) * x / ((a + 2 * m) * (a + 2 * m + 1))):
                d = 1 / ((1 + q * d) or 1e-300); c = (1 + q / c) or 1e-300
                h *= d * c
            if abs(d * c - 1) < 1e-16: break
        return h
    p = frente * fraccion(a, b, x) / a if x < (a + 1) / (a + b + 2) else 1 - frente * fraccion(b, a, 1 - x) / b
    return 2.0 * (1.0 - (1.0 - 0.5 * p))
