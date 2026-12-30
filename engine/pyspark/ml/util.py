"""El identificador de cada pieza, y cómo se guardan y se leen los modelos."""
import json
import os
import shutil
import time
import uuid

from pyspark.errors import AnalysisException, NoSimulado, Py4JJavaError


class Identifiable:
    """Todo lo de pyspark.ml tiene un identificador: el nombre de su clase y doce cifras al azar."""
    def __init__(self): self.uid = self._randomUID()
    def __repr__(self): return self.uid
    @classmethod
    def _randomUID(cls): return str(cls.__name__ + "_" + uuid.uuid4().hex[-12:])


def _sesion():
    from pyspark.sql import SparkSession
    return SparkSession._activa or SparkSession.builder.getOrCreate()


def _ruta(r):
    from pyspark.sql._ficheros import _absoluta
    return _absoluta(r)


# ---------------------------------------------------------------- Escribir
def _clase_java(o):
    m = type(o).__module__
    return ("org.apache.spark.ml." + (m.split("pyspark.ml.")[1] + "." if "." in m.split("pyspark.")[1] and not m.endswith("pipeline") else "") if m.startswith("pyspark.ml") else m + ".") + type(o).__name__


def _apto(v):
    """Un valor tal como cabe en JSON."""
    if isinstance(v, float) and v != v: return "NaN"
    if isinstance(v, float) and v in (float("inf"), float("-inf")): return "Inf" if v > 0 else "-Inf"
    return [_apto(x) for x in v] if isinstance(v, list) else v


def _vuelve(v): return {"NaN": float("nan"), "Inf": float("inf"), "-Inf": float("-inf")}.get(v, v) if isinstance(v, str) else [_vuelve(x) for x in v] if isinstance(v, list) else v


def _fichas(o, extra=None, mapa=None):
    de_spark = type(o).__module__.startswith("pyspark.ml")
    d = {"class": _clase_java(o), "timestamp": int(time.time() * 1000), "sparkVersion": "4.3.0", "uid": o.uid,
         "paramMap": mapa if mapa is not None else {p.name: _apto(v) for p, v in sorted(o._paramMap.items(), key=lambda x: x[0].name)},
         "defaultParamMap": {p.name: _apto(v) for p, v in sorted(o._defaultParamMap.items(), key=lambda x: x[0].name)}, **(extra or {})}
    return json.dumps(d, separators=(",", ":") if de_spark else None, ensure_ascii=False)


def _texto(ruta, t):
    os.makedirs(ruta)
    open(os.path.join(ruta, "_SUCCESS"), "w").close()
    with open(os.path.join(ruta, f"part-00000-{uuid.uuid4()}-c000.txt"), "w", encoding="utf-8", newline="\n") as f: f.write(t + "\n")


class MLWriter:
    def __init__(self, instance=None): self.instance, self.shouldOverwrite, self._o = instance, False, {}
    def overwrite(self): self.shouldOverwrite = True; return self
    def session(self, sparkSession): return self
    def option(self, key, value): self._o[key] = value; return self
    def format(self, source): raise NoSimulado(f"Guardar un modelo con format('{source}')")

    def save(self, path):
        if not isinstance(path, str): raise TypeError("path should be a string, got type %s" % type(path))
        r = _ruta(path)
        if os.path.exists(r):
            if not self.shouldOverwrite:
                raise Py4JJavaError("", f"An error occurred while calling o99.save.\n: java.io.IOException: Path {path} already exists. To overwrite it, please use write.overwrite().save(path) for Scala "
                                        "and use write().overwrite().save(path) for Java and Python.")
            shutil.rmtree(r) if os.path.isdir(r) else os.remove(r)
        self.saveImpl(r)

    def saveImpl(self, path):
        o = self.instance
        os.makedirs(path)
        if hasattr(o, "_guarda"): return o._guarda(path)
        _texto(os.path.join(path, "metadata"), _fichas(o))
        if (d := getattr(o, "_datos", lambda: None)()) is not None:
            import io, contextlib
            with contextlib.redirect_stdout(io.StringIO()):
                _sesion().createDataFrame([(json.dumps(_apto_todo(d), ensure_ascii=False),)], "modelo STRING").coalesce(1).write.parquet(os.path.join(path, "data"))


def _apto_todo(v): return {k: _apto_todo(x) for k, x in v.items()} if isinstance(v, dict) else [_apto_todo(x) for x in v] if isinstance(v, (list, tuple)) else _apto(v)
def _vuelve_todo(v): return {k: _vuelve_todo(x) for k, x in v.items()} if isinstance(v, dict) else [_vuelve_todo(x) for x in v] if isinstance(v, list) else v if not isinstance(v, str) else _vuelve(v)


def _guarda_etapas(o, etapas, path):
    """Una tubería: su ficha y, dentro de stages, una carpeta por cada pieza, numeradas."""
    for e in etapas:
        if not isinstance(e, MLWritable): raise ValueError("Pipeline write will fail on this pipeline because stage %s of type %s is not MLWritable", e.uid, type(e))
    java = all(type(e).__module__.startswith("pyspark.ml") for e in etapas)
    _texto(os.path.join(path, "metadata"), _fichas(o, mapa={"stageUids": [e.uid for e in etapas], **({} if java else {"language": "Python"})}))
    os.makedirs(os.path.join(path, "stages"))
    for i, e in enumerate(etapas): e.write().save(os.path.join(path, "stages", f"{str(i).zfill(len(str(len(etapas))))}_{e.uid}"))


class MLWritable:
    def write(self): return MLWriter(self)
    def save(self, path): self.write().save(path)


# ---------------------------------------------------------------- Leer
def _ficha(path):
    r = os.path.join(_ruta(path), "metadata")
    if not os.path.isdir(r):
        from pyspark.sql._ficheros import _con_file
        raise AnalysisException("PATH_NOT_FOUND", f"Path does not exist: {_con_file(r.replace(os.sep, '/'))}.", "42K03")
    f = next(x for x in sorted(os.listdir(r)) if x.startswith("part-"))
    with open(os.path.join(r, f), encoding="utf-8") as h: return json.loads(h.read())


def _clase(nombre):
    import importlib
    m, c = nombre.replace("org.apache.spark.ml.", "pyspark.ml.").rsplit(".", 1)
    return getattr(importlib.import_module(m), c)


def _lee(path):
    """El objeto que hay guardado en una carpeta, sea de la clase que sea."""
    f = _ficha(path)
    c = _clase(f["class"])
    if hasattr(c, "_abre"): return c._abre(f, _ruta(path))
    d, r = None, os.path.join(_ruta(path), "data")
    if os.path.isdir(r): d = _vuelve_todo(json.loads(_sesion().read.parquet(r).first()[0]))
    o = c._de_datos(d) if d is not None else c()
    o._resetUid(f["uid"])
    o._defaultParamMap = {}
    o._setDefault(**{k: _vuelve(v) for k, v in f["defaultParamMap"].items() if o.hasParam(k)})
    return o._set(**{k: _vuelve(v) for k, v in f["paramMap"].items() if o.hasParam(k)})


def _etapas(f, path):
    r = os.path.join(path, "stages")
    return [_lee(os.path.join(r, next(x for x in os.listdir(r) if x.endswith("_" + u)))) for u in f["paramMap"]["stageUids"]]


class MLReader:
    def __init__(self, clase=None): self.clase = clase
    def session(self, sparkSession): return self

    def load(self, path):
        if not isinstance(path, str): raise TypeError("path should be a string, got type %s" % type(path))
        f = _ficha(path)
        if f["class"].split(".")[-1] != self.clase.__name__:
            if f["class"].endswith("Model") and not self.clase.__name__.endswith("Model"): raise Py4JJavaError("", f"An error occurred while calling o99.load.\n: java.lang.NoSuchMethodException: {f['class']}.<init>(java.lang.String)")
            raise Py4JJavaError("", f"An error occurred while calling o99.load.\n: java.lang.IllegalArgumentException: requirement failed: Error loading metadata: Expected class name "
                                    f"org.apache.spark.{self.clase.__module__[8:]}.{self.clase.__name__} but found class name {f['class']}")
        return _lee(path)


class MLReadable:
    @classmethod
    def read(cls): return MLReader(cls)
    @classmethod
    def load(cls, path): return cls.read().load(path)


class DefaultParamsWritable(MLWritable): """Para que una clase tuya se pueda guardar: basta con heredar de aquí si todo lo que sabe está en sus parámetros."""
class DefaultParamsReadable(MLReadable): """Y para leerla."""
class JavaMLWritable(MLWritable): ...
class JavaMLReadable(MLReadable): ...


class HasTrainingSummary:
    """Un modelo que recuerda cómo le fue al entrenar. El resumen no se guarda con save()."""
    _resumen = None
    @property
    def hasSummary(self): return self._resumen is not None
    @property
    def summary(self):
        if self._resumen is None: raise Py4JJavaError("", "An error occurred while calling o99.summary.\n: org.apache.spark.SparkException: No training summary available for this %s" % type(self).__name__)
        return self._resumen() if callable(self._resumen) else self._resumen
