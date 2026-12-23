"""La firma de src/firma.ts, hecha con la biblioteca de Python. Si las dos dan lo mismo, un servidor también podrá comprobarla."""
import hashlib, hmac, json
def firmar(x): return hmac.new(b"sparky:resultados:1", json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(), hashlib.sha256).hexdigest()


def resultado(id, nota, fecha="2026-01-15", antes=None, vistas=()):
    """Un examen como lo guarda la web, con su firma."""
    s = {"v": 1, "examen": id, "nota": nota, "fecha": fecha, "entrega": {"preguntas": [], "ejercicios": []}, **({"aprobado": fecha} if nota >= 70 else {}), **({"antes": antes} if antes else {})}
    dia = (antes or {}).get("aprobado") or s.get("aprobado")
    return {"mejor": max(nota, (antes or {}).get("mejor", 0)), **({"aprobado": dia} if dia else {}), "vistas": [*vistas], "sello": {**s, "firma": firmar(s)}}
