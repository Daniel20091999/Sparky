"""Los parámetros de los transformadores y los estimadores. Cada objeto tiene los suyos, con un valor de fábrica y, si lo pones, otro."""
import copy

__all__ = ["Param", "Params", "TypeConverters"]


class Param:
    """Un parámetro: de quién es, cómo se llama y para qué sirve. No guarda su valor: lo guarda su dueño."""
    def __init__(self, parent, name, doc, typeConverter=None):
        if not hasattr(parent, "uid"): raise TypeError("Parent must be an Identifiable but got type %s." % type(parent))
        self.parent, self.name, self.doc = parent.uid, str(name), str(doc)
        self.typeConverter = TypeConverters.identity if typeConverter is None else typeConverter

    def _copy_new_parent(self, parent):
        if self.parent != "undefined": raise ValueError("Cannot copy from non-dummy parent %s." % parent)
        p = copy.copy(self)
        p.parent = parent.uid
        return p

    def __str__(self): return str(self.parent) + "__" + self.name
    def __repr__(self): return "Param(parent=%r, name=%r, doc=%r)" % (self.parent, self.name, self.doc)
    def __hash__(self): return hash(str(self))
    def __eq__(self, o): return isinstance(o, Param) and self.parent == o.parent and self.name == o.name


def _lista(v):
    from pyspark.ml.linalg import Vector
    if isinstance(v, Vector): return list(v)
    return list(v) if type(v) in (list, tuple, range) or type(v).__name__ in ("ndarray", "array") else None


class TypeConverters:
    """Comprueban el valor que se le da a un parámetro y, si se puede, lo llevan a su tipo."""
    @staticmethod
    def _is_numeric(value): return type(value).__name__ in ("int", "float", "float64", "int64")
    @staticmethod
    def _is_integer(value): return TypeConverters._is_numeric(value) and float(value).is_integer()
    @staticmethod
    def identity(value): return value

    @staticmethod
    def _todos(value, bien, uno, que):
        v = _lista(value)
        if v is None or not all(map(bien, v)): raise TypeError("Could not convert %s to %s" % (value, que))
        return [uno(x) for x in v]

    @staticmethod
    def toList(value): return TypeConverters._todos(value, lambda v: True, lambda v: v, "list")
    @staticmethod
    def toListFloat(value): return TypeConverters._todos(value, TypeConverters._is_numeric, float, "list of floats")
    @staticmethod
    def toListListFloat(value): return TypeConverters._todos(value, lambda v: True, TypeConverters.toListFloat, "list of list of floats")
    @staticmethod
    def toListInt(value): return TypeConverters._todos(value, TypeConverters._is_integer, int, "list of ints")
    @staticmethod
    def toListString(value): return TypeConverters._todos(value, lambda v: isinstance(v, str), str, "list of strings")

    @staticmethod
    def toVector(value):
        from pyspark.ml.linalg import DenseVector, Vector
        return value if isinstance(value, Vector) else DenseVector(TypeConverters._todos(value, TypeConverters._is_numeric, float, "vector"))

    @staticmethod
    def toMatrix(value):
        from pyspark.ml.linalg import Matrix
        if isinstance(value, Matrix): return value
        raise TypeError("Could not convert %s to matrix" % value)

    @staticmethod
    def toFloat(value):
        if TypeConverters._is_numeric(value): return float(value)
        raise TypeError("Could not convert %s to float" % value)

    @staticmethod
    def toInt(value):
        if TypeConverters._is_integer(value): return int(value)
        raise TypeError("Could not convert %s to int" % value)

    @staticmethod
    def toString(value):
        if isinstance(value, str): return str(value)
        raise TypeError("Could not convert %s to string type" % type(value))

    @staticmethod
    def toBoolean(value):
        if isinstance(value, bool): return value
        raise TypeError("Boolean Param requires value of type bool. Found %s." % type(value))


from pyspark.ml.util import Identifiable          # noqa: E402  (util no necesita nada de aquí)


class Params(Identifiable):
    """Algo con parámetros. Los que se declaran en la clase se copian en cada objeto, con su identificador."""
    def __init__(self):
        super().__init__()
        self._paramMap, self._defaultParamMap, self._params = {}, {}, None
        for n in dir(type(self)):
            if isinstance(p := getattr(type(self), n), Param): setattr(self, n, p._copy_new_parent(self))

    @staticmethod
    def _dummy():
        d = Params()
        d.uid = "undefined"
        return d

    @property
    def params(self):
        if self._params is None: self._params = [v for _, v in sorted(self.__dict__.items()) if isinstance(v, Param)]
        return self._params

    def explainParam(self, param):
        p, v = self._resolveParam(param), []
        if p in self._defaultParamMap: v.append("default: %s" % (self._defaultParamMap[p],))
        if p in self._paramMap: v.append("current: %s" % (self._paramMap[p],))
        return "%s: %s (%s)" % (p.name, p.doc, ", ".join(v) or "undefined")

    def explainParams(self): return "\n".join(map(self.explainParam, self.params))

    def getParam(self, paramName):
        p = getattr(self, paramName)
        if isinstance(p, Param): return p
        raise ValueError("Cannot find param with name %s." % paramName)

    def isSet(self, param): return self._resolveParam(param) in self._paramMap
    def hasDefault(self, param): return self._resolveParam(param) in self._defaultParamMap
    def isDefined(self, param): return self.isSet(param) or self.hasDefault(param)

    def hasParam(self, paramName):
        if not isinstance(paramName, str): raise TypeError("hasParam(): paramName must be a string")
        return isinstance(getattr(self, paramName, None), Param)

    def getOrDefault(self, param):
        p = self._resolveParam(param)
        return self._paramMap[p] if p in self._paramMap else self._defaultParamMap[p]

    def _de(self, nombre):
        """El valor de un parámetro, o None si no tiene ninguno."""
        p = getattr(self, nombre, None)
        return self._paramMap.get(p, self._defaultParamMap.get(p)) if isinstance(p, Param) else None

    def extractParamMap(self, extra=None): return {**self._defaultParamMap, **self._paramMap, **(extra or {})}

    def copy(self, extra=None):
        that = copy.copy(self)
        that._paramMap, that._defaultParamMap = {}, {}
        return self._copyValues(that, extra)

    def set(self, param, value):
        self._shouldOwn(param)
        try: self._paramMap[param] = param.typeConverter(value)
        except ValueError as e: raise ValueError('Invalid param value given for param "%s". %s' % (param.name, e))

    def _shouldOwn(self, param):
        if not (self.uid == param.parent and self.hasParam(param.name)): raise ValueError("Param %r does not belong to %r." % (param, self))

    def _resolveParam(self, param):
        if isinstance(param, Param): self._shouldOwn(param); return param
        if isinstance(param, str): return self.getParam(param)
        raise TypeError("Cannot resolve %r as a param." % param)

    def _pon(self, donde, que, kwargs):
        for n, v in kwargs.items():
            p = getattr(self, n)
            if v is not None:
                try: v = p.typeConverter(v)
                except TypeError as e: raise TypeError('Invalid %sparam value given for param "%s". %s' % (que, p.name, e))
            donde[p] = v
        return self

    def _set(self, **kwargs): return self._pon(self._paramMap, "", kwargs)
    def _setDefault(self, **kwargs): return self._pon(self._defaultParamMap, "default ", kwargs)

    def clear(self, param):
        if self.isSet(param): del self._paramMap[self._resolveParam(param)]

    def _copyValues(self, to, extra=None):
        if extra is not None and not isinstance(extra, dict): raise TypeError("Expecting a dict, but received an object of type {}.".format(type(extra)))
        for p in extra or {}:
            if not isinstance(p, Param): raise TypeError("Expecting a valid instance of Param, but received: {}".format(p))
        puestos = {**self._paramMap, **(extra or {})}
        for p in self.params:
            if not to.hasParam(p.name): continue
            if p in self._defaultParamMap: to._defaultParamMap[to.getParam(p.name)] = self._defaultParamMap[p]
            if p in puestos: to._set(**{p.name: puestos[p]})
        return to

    def _resetUid(self, newUid):
        """Cambia el identificador, también en sus parámetros."""
        fabrica, puestos = ({p.name: v for p, v in m.items()} for m in (self._defaultParamMap, self._paramMap))
        self.uid = str(newUid)
        for p in self.params: q = copy.copy(p); q.parent = self.uid; setattr(self, p.name, q)
        self._params = None
        self._defaultParamMap, self._paramMap = ({getattr(self, n): v for n, v in m.items()} for m in (fabrica, puestos))
        return self
