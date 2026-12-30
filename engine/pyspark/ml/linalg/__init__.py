"""Vectores y matrices: las filas de números con las que trabajan los modelos.

Por dentro son listas de Python. numpy solo hace falta para lo que en Spark real también es de numpy: toArray(), values y las matrices.
"""
import math
import struct

from pyspark.errors import NoSimulado
from pyspark.sql._expr import txt_double
from pyspark.sql.types import ArrayType, ByteType, DataType, DoubleType, IntegerType, StructField, StructType

__all__ = ["Vector", "DenseVector", "SparseVector", "Vectors", "Matrix", "DenseMatrix", "SparseMatrix", "Matrices"]


def _np():
    import numpy
    return numpy


class VectorUDT(DataType):
    """El tipo de una columna de vectores. Por dentro es una estructura; de cara a ti, un tipo suelto."""
    nombre = simple = "vector"
    CAMPOS = StructType([StructField("type", ByteType(), False), StructField("size", IntegerType()), StructField("indices", ArrayType(IntegerType(), False)),
                         StructField("values", ArrayType(DoubleType(), False))])

    @property
    def sql(self): return 'UDT("STRUCT<type: TINYINT NOT NULL, size: INT, indices: ARRAY<INT>, values: ARRAY<DOUBLE>>")'
    def typeName(self): return "vector"
    def sqlType(self): return self.CAMPOS
    def jsonValue(self): return {"type": "udt", "class": "org.apache.spark.ml.linalg.VectorUDT", "pyClass": "pyspark.ml.linalg.VectorUDT", "sqlType": self.CAMPOS.jsonValue()}
    def module(self): return "pyspark.ml.linalg"
    def serialize(self, v): return v.fila()
    def deserialize(self, f): return SparseVector(f[1], f[2], f[3]) if f[0] == 0 else DenseVector(f[3])


def _corto(f, n=4): return round(float(f), n)
def _bits(x): return struct.unpack(">q", struct.pack(">d", x))[0]


def _numeros(v):
    if isinstance(v, bytes): return list(struct.unpack(f"{len(v) // 8}d", v))
    if isinstance(v, Vector): return v.lista()
    return [float(x) for x in v]


class Vector:
    __UDT__ = VectorUDT()

    def _mismo(self, o):
        if len(self) != len(o): raise AssertionError("dimension mismatch")

    def dot(self, other):
        """El producto escalar: multiplica cada pareja de números y lo suma todo."""
        self._mismo(other)
        b = other if isinstance(other, Vector) else DenseVector(other)
        if isinstance(b, SparseVector): self, b = b, self
        if isinstance(self, SparseVector): b = b.lista(); return sum((x * b[i] for i, x in zip(self._i, self._v)), 0.0)
        return sum((x * y for x, y in zip(self._v, b._v)), 0.0)

    def squared_distance(self, other):
        self._mismo(other)
        return sum(((x - y) ** 2 for x, y in zip(self.lista(), _numeros(other))), 0.0)

    def norm(self, p):
        v = [abs(x) for x in self._v]
        if p == math.inf: return max(v, default=0.0)
        return math.sqrt(sum(x * x for x in v)) if p == 2 else sum(v) if p == 1 else sum(x ** p for x in v) ** (1 / p)

    def numNonzeros(self): return sum(x != 0 for x in self._v)
    def __iter__(self): return iter(self.lista())
    def __ne__(self, o): return not self == o
    def __eq__(self, o): return isinstance(o, Vector) and len(self) == len(o) and self.lista() == o.lista()

    def __hash__(self):
        r, n = 31 + len(self), 0
        for i, x in self.pares():
            if x and n < 128: b = _bits(x); r = 31 * (31 * r + i) + (b ^ b >> 32); n += 1
        return r

    def lista(self): raise NotImplementedError


class DenseVector(Vector):
    """Un vector con todos sus números, uno detrás de otro."""
    def __init__(self, ar): self._v = _numeros(ar)
    def __reduce__(self): return DenseVector, (list(self._v),)
    def lista(self): return self._v
    def pares(self): return enumerate(self._v)
    def fila(self): return 1, None, None, self._v

    def toArray(self): return _np().array(self._v, dtype=float)
    array = values = property(toArray)

    def __len__(self): return len(self._v)
    def __getitem__(self, i): return self.toArray()[i] if isinstance(i, slice) else self._v[i]
    def __str__(self): return "[" + ",".join(map(str, self._v)) + "]"
    def __repr__(self): return "DenseVector([%s])" % ", ".join(str(_corto(x)) for x in self._v)
    def java(self): return "[" + ",".join(map(txt_double, self._v)) + "]"

    def __getattr__(self, n):
        if n.startswith("__") or n in ("_v", "_i"): raise AttributeError(n)
        return getattr(self.toArray(), n)

    def _con(self, o, f):
        if isinstance(o, SparseVector): raise TypeError("unsupported operand type(s): 'DenseVector' and 'SparseVector'")
        if isinstance(o, (int, float)): return DenseVector([f(x, o) for x in self._v])
        o = _numeros(o)
        if len(o) != len(self): raise ValueError(f"operands could not be broadcast together with shapes ({len(self)},) ({len(o)},) ")
        return DenseVector(list(map(f, self._v, o)))

    def __neg__(self): return DenseVector([-x for x in self._v])
    def __add__(self, o): return self._con(o, lambda a, b: a + b)
    def __sub__(self, o): return self._con(o, lambda a, b: a - b)
    def __mul__(self, o): return self._con(o, lambda a, b: a * b)
    def __truediv__(self, o): return self._con(o, lambda a, b: a / b if b else math.nan if not a or a != a else math.copysign(math.inf, a))
    def __mod__(self, o): return self._con(o, lambda a, b: a % b)
    def __rsub__(self, o): return self._con(o, lambda a, b: b - a)
    def __rtruediv__(self, o): return self._con(o, lambda a, b: b / a)
    __radd__, __rmul__ = __add__, __mul__


class SparseVector(Vector):
    """Un vector que solo apunta lo que no es cero: cuántos números tiene, en qué posiciones hay algo y qué hay."""
    def __init__(self, size, *args):
        self.size = int(size)
        assert 1 <= len(args) <= 2, "must pass either 2 or 3 arguments"
        if len(args) == 1:
            ps = sorted(args[0].items() if isinstance(args[0], dict) else args[0])
            self._i, self._v = [int(p[0]) for p in ps], [float(p[1]) for p in ps]
        else:
            self._i, self._v = [int(i) for i in args[0]], _numeros(args[1])
            assert len(self._i) == len(self._v), "index and value arrays not same length"
            for a, b in zip(self._i, self._i[1:]):
                if a >= b: raise TypeError("Indices %s and %s are not strictly increasing" % (a, b))
        if self._i:
            assert max(self._i) < self.size, "Index %d is out of the size of vector with size=%d" % (max(self._i), self.size)
            assert min(self._i) >= 0, "Contains negative index %d" % min(self._i)

    def __reduce__(self): return SparseVector, (self.size, list(self._i), list(self._v))

    def lista(self):
        r = [0.0] * self.size
        for i, x in zip(self._i, self._v): r[i] = x
        return r

    def pares(self): return zip(self._i, self._v)
    def fila(self): return 0, self.size, self._i, self._v
    def toArray(self): return _np().array(self.lista(), dtype=float)
    @property
    def values(self): return _np().array(self._v, dtype=float)
    @property
    def indices(self): return _np().array(self._i, dtype="int32")
    def __len__(self): return self.size

    def __getitem__(self, i):
        if not isinstance(i, int): raise TypeError("Indices must be of type integer, got type %s" % type(i))
        if not -self.size <= i < self.size: raise IndexError("Index %d out of bounds." % i)
        return dict(self.pares()).get(i % self.size, 0.0)

    def __str__(self): return f"({self.size},[{','.join(map(str, self._i))}],[{','.join(map(str, self._v))}])"
    def __repr__(self): return "SparseVector(%d, {%s})" % (self.size, ", ".join(f"{i}: {_corto(x)}" for i, x in self.pares()))
    def java(self): return f"({self.size},[{','.join(map(str, self._i))}],[{','.join(map(txt_double, self._v))}])"


def comprimido(v, fijo=16):
    """El que menos ocupe de los dos, como hace Spark al juntar columnas: disperso si hay muchos ceros."""
    n = sum(x != 0 for x in v)
    return SparseVector(len(v), [(i, x) for i, x in enumerate(v) if x]) if 12 * n + fijo < 8 * len(v) else DenseVector(v)


class Vectors:
    """La forma cómoda de crear vectores."""
    @staticmethod
    def dense(*elements): return DenseVector(elements[0] if len(elements) == 1 and not isinstance(elements[0], (int, float)) else elements)
    @staticmethod
    def sparse(size, *args): return SparseVector(size, *args)
    @staticmethod
    def zeros(size): return DenseVector([0.0] * size)
    @staticmethod
    def norm(vector, p): return vector.norm(p)
    @staticmethod
    def squared_distance(v1, v2): return (v1 if isinstance(v1, Vector) else DenseVector(v1)).squared_distance(v2)


class Matrix:
    def __init__(self, numRows, numCols, isTransposed=False): self.numRows, self.numCols, self.isTransposed = numRows, numCols, isTransposed
    def __eq__(self, o): return isinstance(o, Matrix) and self.filas() == o.filas()
    def toArray(self): return _np().array(self.filas(), dtype=float).reshape(self.numRows, self.numCols)

    def __getitem__(self, ij):
        i, j = ij
        if not 0 <= i < self.numRows: raise IndexError("Row index %d is out of range [0, %d)" % (i, self.numRows))
        if not 0 <= j < self.numCols: raise IndexError("Column index %d is out of range [0, %d)" % (j, self.numCols))
        return self.filas()[i][j]


class DenseMatrix(Matrix):
    """Una tabla de números. Se dan todos seguidos: por columnas o, con isTransposed, por filas."""
    def __init__(self, numRows, numCols, values, isTransposed=False):
        super().__init__(numRows, numCols, bool(isTransposed))
        self._v = _numeros(values)
        assert len(self._v) == numRows * numCols

    @property
    def values(self): return _np().array(self._v, dtype=float)

    def filas(self):
        n, m = self.numRows, self.numCols
        return [[self._v[i * m + j] if self.isTransposed else self._v[i + j * n] for j in range(m)] for i in range(n)]

    def __repr__(self):
        v = [str(_corto(x)) for x in self._v]
        return "DenseMatrix({0}, {1}, [{2}], {3})".format(self.numRows, self.numCols, ", ".join(v if len(v) < 17 else v[:8] + ["..."] + v[-8:]), self.isTransposed)

    def __str__(self):
        l = repr(self.toArray()).splitlines()
        return l[0].replace("array", "DenseMatrix") + "\n" + "\n".join(" " * 6 + x for x in l[1:])


class SparseMatrix(Matrix):
    def __init__(self, *a, **k): raise NoSimulado("SparseMatrix")


class Matrices:
    @staticmethod
    def dense(numRows, numCols, values): return DenseMatrix(numRows, numCols, values)
    @staticmethod
    def sparse(*a): return SparseMatrix(*a)
