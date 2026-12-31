"""Las tablas y las columnas de la API de pandas sobre Spark: por dentro llevan las de pandas."""
import builtins
import contextlib
import inspect
import math

import numpy as np
import pandas as pd

from pyspark.errors import NoSimulado

_FABRICA = {"display.max_rows": 1000, "compute.max_rows": 1000, "compute.shortcut_limit": 1000, "compute.ops_on_diff_frames": True, "compute.default_index_type": "distributed-sequence",
            "compute.default_index_cache": "MEMORY_AND_DISK_SER", "compute.ordered_head": False, "compute.eager_check": True, "compute.isin_limit": 80, "compute.pandas_fallback": False,
            "compute.fail_on_ansi_mode": True, "compute.ansi_mode_support": True, "plotting.max_rows": 1000, "plotting.sample_ratio": None, "plotting.backend": "plotly"}
_opc = dict(_FABRICA)


class PandasNotImplementedError(NotImplementedError): ...
class OptionError(AttributeError, KeyError): 
    __str__ = Exception.__str__


OptionError.__module__ = "pyspark.pandas.config"


def _hay(k):
    if k not in _FABRICA: raise OptionError(f"No such option: '{k}'. Available options are [{', '.join(_FABRICA)}]")


def get_option(key, default=None): _hay(key); return _opc[key]
def set_option(key, value):
    _hay(key)
    de = _FABRICA[key]
    if de is not None and value is not None and type(value) is not type(de): raise TypeError(f"The value for option '{key}' was {type(value)}; however, expected types are [{type(de)}].")
    if key == "compute.default_index_type" and value not in ("sequence", "distributed", "distributed-sequence"): raise ValueError("Index type should be one of 'sequence', 'distributed', 'distributed-sequence'.")
    if key == "compute.default_index_type" and value == "distributed": raise NoSimulado("El índice de tipo distributed")
    _opc[key] = value
def reset_option(key): _hay(key); _opc[key] = _FABRICA[key]


@contextlib.contextmanager
def option_context(*args):
    antes = {k: get_option(k) for k in args[::2]}
    try:
        for k, v in zip(args[::2], args[1::2]): set_option(k, v)
        yield
    finally: _opc.update(antes)


class _Opciones:
    def __init__(self, p=""): object.__setattr__(self, "_p", p)
    def __getattr__(self, n):
        k = self._p + n
        return _opc[k] if k in _opc else _Opciones(k + ".")
    def __setattr__(self, n, v): set_option(self._p + n, v)


options = _Opciones()


# ---------------------------------------------------------------- Ayudas
def _sesion():
    from pyspark.sql import SparkSession
    return SparkSession.builder.getOrCreate()


def _d(x):
    """Lo de dentro: la tabla o la columna de pandas."""
    if isinstance(x, _Base): return x._p
    if isinstance(x, (list, tuple)): return type(x)(map(_d, x)) if not hasattr(x, "_fields") else x
    if isinstance(x, dict): return {k: _d(v) for k, v in x.items()}
    return x


def _f(x, ancla=None):
    """Un resultado de pandas, con el envoltorio de Spark."""
    if isinstance(x, pd.DataFrame): return DataFrame._de(x, ancla)
    if isinstance(x, pd.Series): return Series._de(x, ancla)
    if isinstance(x, pd.Index): return Index._de(x, ancla)
    if isinstance(x, np.generic): return x.item()
    return x


def _junta(a, *otros):
    """Mezclar tablas distintas obliga a un join por el indice. Se puede prohibir."""
    anclas = {id(o._ancla) for o in (a, *otros) if isinstance(o, _Base)}
    if len(anclas) > 1 and not _opc["compute.ops_on_diff_frames"]:
        raise ValueError("Cannot combine the series or dataframe because it comes from a different dataframe. In order to allow this operation, enable 'compute.ops_on_diff_frames' option.")


def _orden_de_grupos(claves):
    """En que orden devuelve Spark los grupos: el del reparto por hash, no el alfabetico."""
    from pyspark.sql import functions as F
    from pyspark.sql._pandas import a_tabla
    d = _a_spark(claves.reset_index(drop=True))
    return [tuple(f) for f in d.groupBy(*d.columns).agg(F.count("*")).drop("count(1)").collect()]


def _clave(v): return None if v is None or isinstance(v, float) and v != v or v is pd.NaT else v


def _a_spark(p, index_col=None):
    if index_col is not None:
        ns = [index_col] if isinstance(index_col, str) else list(index_col)
        if len(ns) != p.index.nlevels: raise ValueError(f"length of index columns is not equal to the length of 'index_col'; however, the length of 'index_col' is {len(ns)}.")
        p = p.copy(); p.index.names = ns; p = p.reset_index()
    p = p.copy(); p.columns = [str(c) for c in p.columns]
    s = _sesion()
    from pyspark.sql.types import StructType
    if not len(p.columns): return s.createDataFrame([()] * len(p), StructType([]))
    if not len(p): return s.createDataFrame([], StructType([_campo(p[c]) for c in p.columns]))
    # Los huecos de una columna de numeros son NULL en Spark
    return s.createDataFrame([tuple(_llano(v) for v in f) for f in zip(*(p[c].tolist() for c in p.columns))], StructType([_campo(p[c]) for c in p.columns]))


def _llano(v):
    if v is None or v is pd.NaT or v is pd.NA or isinstance(v, float) and v != v: return None
    if isinstance(v, pd.Timestamp): return v.to_pydatetime()
    return v.tolist() if isinstance(v, np.ndarray) else v


def _campo(s):
    from pyspark.sql._pandas import _tipo_de
    from pyspark.sql.types import StructField
    return StructField(s.name, _tipo_de(s), bool(s.isna().any()))


_SIN = {
    "DataFrame": "asfreq asof combine compare convert_dtypes infer_objects lookup memory_usage reorder_levels set_axis to_gbq to_period to_pickle to_sql to_timestamp to_xarray tz_convert tz_localize",
    "Series": "array asfreq combine convert_dtypes infer_objects memory_usage nbytes ravel reorder_levels set_axis to_period to_pickle to_sql to_timestamp to_xarray tz_convert tz_localize view",
    "SeriesGroupBy": "agg aggregate corr cov dtype groups hist indices is_monotonic_decreasing is_monotonic_increasing ngroup ngroups ohlc pct_change pipe plot resample take",
    "DataFrameGroupBy": "boxplot corrwith dtypes groups hist indices ngroup ngroups ohlc pct_change pipe plot resample take"}
_NI_ESTA = {"DataFrame": "attrs flags from_arrow isetitem set_flags sparse to_iceberg to_xml value_counts style append".split(), "Series": "attrs case_when flags from_arrow info list set_flags sparse struct append".split()}
_POR_QUE = {"memory_usage": "Unlike pandas, most DataFrames are not materialized in memory in Spark (and pandas-on-Spark), and as a result memory_usage() does not do what you intend it to do. Use Spark's web UI to monitor disk and memory usage of your application."}


def _sin_hacer(clase, n):
    """Lo que Spark sabe que existe en pandas, pero no ha hecho."""
    def no(*a, **k): raise PandasNotImplementedError(f"The method `pd.{clase}.{n}()` is not implemented" + (f". {_POR_QUE[n]}" if n in _POR_QUE else " yet."))
    return no


class _Base:
    _propio, _vale, _igual = "", (), ()

    @classmethod
    def _de(cls, p, ancla=None):
        r = object.__new__(cls); object.__setattr__(r, "_p", p); object.__setattr__(r, "_ancla", ancla or object())
        return r

    def __getattr__(self, n):
        if n.startswith("_"): raise AttributeError(n)
        if n in type(self)._vale: return self._metodo(n)
        c = type(self).__name__
        if n in _SIN.get(c, "").split(): return _sin_hacer(c, n)
        if n in ("iterrows", "itertuples", "items") and hasattr(self._p, n): return getattr(self._p, n)
        if hasattr(type(self._p), n) and n not in _NI_ESTA.get(c, ()): raise NoSimulado(f"{type(self).__name__}.{n} de la API de pandas")
        raise AttributeError(f"'{type(self).__name__}' object has no attribute '{n}'")

    def _metodo(self, n):
        v = getattr(self._p, n)
        if not callable(v): return _f(v)
        def hace(*a, **k):
            _junta(self, *a)
            if k.get("inplace"):
                getattr(self._p, n)(*_d(a), **_d(k)); object.__setattr__(self, "_ancla", object()); return None
            return _f(getattr(self._p, n)(*_d(a), **_d(k)), self._ancla if n in type(self)._igual else None)
        hace.__name__ = n
        return hace

    def _opera(self, n, o):
        _junta(self, o)
        r = getattr(self._p, n)(_d(o))
        return r if r is NotImplemented else _f(r, self._ancla)

    def _escrito(self):
        tope, p = _opc["display.max_rows"], self._p
        if isinstance(p, pd.Index): return repr(p)
        lleno = p.ndim == 1
        pie = dict(name=p.name is not None, dtype=True) if lleno else {}
        if tope is None or len(p) <= tope: return p.to_string(**pie)
        t = p.iloc[:tope].to_string(**pie)
        return t + (f"\nShowing only the first {tope}" if lleno else f"\n\n[Showing only the first {tope} rows x {p.shape[1]} columns]")

    __repr__ = __str__ = lambda self: self._escrito()
    def __len__(self): return len(self._p)
    def __bool__(self):
        n = type(self).__name__
        raise ValueError(f"The truth value of a {n} is ambiguous. Use a.empty, a.bool(), a.item(), a.any() or a.all().")
    __hash__ = None
    def to_pandas(self): return self._p.copy()
    def round(self, decimals=0):
        """Como round() de Spark: 42.5 sube a 43. pandas lo deja en 42, el par mas cercano."""
        from decimal import ROUND_HALF_UP, Decimal
        def uno(v): return v if v != v or math.isinf(v) else float(Decimal(repr(v)).quantize(Decimal(1).scaleb(-decimals), ROUND_HALF_UP))
        def col(s): return s.map(uno) if s.dtype.kind == "f" else s
        if not isinstance(decimals, int): raise NoSimulado("round con un número distinto para cada columna")
        return _f(col(self._p) if self._p.ndim == 1 else self._p.apply(col), self._ancla)
    def __array_ufunc__(self, uf, metodo, *a, **k):
        _junta(self, *a)
        return _f(getattr(uf, metodo)(*_d(a), **k), self._ancla)
    @property
    def at(self): return _Lugar(self, "at")
    def copy(self, deep=True): return type(self)._de(self._p.copy(), self._ancla)
    @property
    def loc(self): return _Lugar(self, "loc")
    @property
    def iloc(self): return _Lugar(self, "iloc")
    def head(self, n=5): return _f(self._p.head(n))
    @property
    def shape(self): return self._p.shape
    @property
    def empty(self): return self._p.empty
    @property
    def index(self): return _f(self._p.index, self._ancla)
    @index.setter
    def index(self, v): self._p.index = _d(v)

    def drop_duplicates(self, *a, **k):
        r = self._p.drop_duplicates(*a, **k)
        if r is None or not len(r): return None if r is None else _f(r)
        cs = a[0] if a and self._p.ndim == 2 else k.get("subset")
        cs = [cs] if isinstance(cs, str) else cs
        ks = r.to_frame("x") if r.ndim == 1 else r[cs] if cs else r
        return _f(r.iloc[_como_ventana(ks)])


def _como_ventana(claves):
    """El orden en que quedan las filas tras repartirlas y ordenarlas por sus claves."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    p = claves.reset_index(drop=True); p.columns = [f"c{i}" for i in builtins.range(p.shape[1])]
    cs = list(p.columns); p["__k"] = builtins.range(len(p))
    d = _a_spark(p)
    return [f["__k"] for f in d.withColumn("n", F.row_number().over(Window.partitionBy(*cs).orderBy("__k"))).collect()]


for _n in ("add", "radd", "sub", "rsub", "mul", "rmul", "truediv", "rtruediv", "floordiv", "rfloordiv", "mod", "rmod", "pow", "rpow", "eq", "ne", "lt", "le", "gt", "ge", "and", "or", "rand", "ror"):
    setattr(_Base, f"__{_n}__", (lambda n: lambda self, o: self._opera(n, o))(f"__{_n}__"))
for _n in ("neg", "invert", "abs"): setattr(_Base, f"__{_n}__", (lambda n: lambda self: _f(getattr(self._p, n)(), self._ancla))(f"__{_n}__"))


class _Lugar:
    def __init__(self, d, n): self._x, self._n = d, n
    def __getitem__(self, k):
        try: r = getattr(self._x._p, self._n)[_d(k)]
        except KeyError as e: raise KeyError(str(e.args[0])) from None
        fila = isinstance(r, pd.Series) and self._x._p.ndim == 2 and not (isinstance(k, tuple) and len(k) == 2 and not isinstance(k[1], (list, builtins.slice)))
        return r if fila else _f(r)          # una sola fila llega como Series de pandas
    def __setitem__(self, k, v):
        if self._n == "iloc" and isinstance(k, int): raise NoSimulado("Cambiar filas con iloc")
        getattr(self._x._p, self._n)[_d(k)] = _d(v)


def _percentil(s, q):
    """percentile_approx: siempre un valor que esta en los datos."""
    v = sorted(s.dropna().tolist())
    return float(v[max(0, math.ceil(q * len(v)) - 1)]) if v else math.nan


def _numericas(p, solo=None): return p.select_dtypes("number" if solo else ["number", "bool"])


def _con_tipo(f):
    """Lo que anuncia la funcion que devuelve, si lo anuncia."""
    try: return inspect.signature(f).return_annotation
    except (TypeError, ValueError): return inspect.Signature.empty


class Series(_Base):
    _vale = ("sum", "mean", "min", "max", "count", "std", "var", "product", "prod", "nunique", "isna", "isnull", "notna", "notnull", "fillna", "dropna", "astype", "abs", "isin", "between", "clip", "shift", "diff",
             "cumsum", "cummax", "cummin", "cumprod", "rename", "sort_index", "sort_values", "to_list", "tolist", "to_dict", "to_numpy", "where", "mask", "replace", "nlargest", "nsmallest", "any", "all", "reset_index", "idxmax", "idxmin",
             "map", "tail", "add", "sub", "mul", "div", "eq", "ne", "lt", "le", "gt", "ge", "values", "ndim", "size", "duplicated", "drop", "corr", "rank", "bfill", "ffill", "pct_change", "interpolate", "is_unique", "hasnans", "squeeze", "item", "to_string", "add_prefix", "add_suffix", "skew", "kurt", "sem", "combine_first", "update", "pop", "keys", "to_csv")
    _igual = ("isna", "isnull", "notna", "notnull", "fillna", "astype", "abs", "isin", "between", "clip", "shift", "diff", "cumsum", "cummax", "cummin", "cumprod", "rename", "where", "mask", "replace", "map", "add", "sub", "mul", "div", "eq", "ne", "lt", "le", "gt", "ge", "rank", "bfill", "ffill")

    def __init__(self, data=None, index=None, dtype=None, name=None, copy=False):
        object.__setattr__(self, "_p", pd.Series(_d(data), index=_d(index), dtype=dtype, name=name)); object.__setattr__(self, "_ancla", object())

    @property
    def name(self): return self._p.name
    @name.setter
    def name(self, n): self._p.name = n
    @property
    def dtype(self): return self._p.dtype
    dtypes = dtype
    def __iter__(self):
        raise PandasNotImplementedError("The method `pd.Series.__iter__()` is not implemented. If you want to collect your data as an NumPy array, use 'to_numpy()' instead.")
    def __getitem__(self, k): return _f(self._p[_d(k)])
    def __setitem__(self, k, v): self._p[_d(k)] = _d(v)
    def __contains__(self, k): return k in self._p
    def to_frame(self, name=None): return _f(self._p.to_frame() if name is None else self._p.to_frame(name), self._ancla)
    def unique(self):
        r = self._p.drop_duplicates()
        return _f(pd.Series(_distintos(r), name=self._p.name, dtype=self._p.dtype))
    def value_counts(self, normalize=False, sort=True, ascending=False, bins=None, dropna=True):
        if bins is not None or not sort: raise NoSimulado("value_counts con bins o sin ordenar")
        r = self._p.value_counts(normalize=normalize, dropna=dropna)
        orden = {_clave(g[0]): i for i, g in enumerate(_orden_de_grupos(self._p.dropna().to_frame("x") if dropna else self._p.to_frame("x")))}
        ks = sorted(builtins.range(len(r)), key=lambda i: (r.iloc[i] if ascending else -r.iloc[i], orden.get(_clave(r.index[i]), 0)))
        return _f(r.iloc[ks])
    def quantile(self, q=.5, accuracy=10000): return _percentil(self._p, q) if not isinstance(q, (list, tuple)) else _f(pd.Series([_percentil(self._p, x) for x in q], index=list(q), name=self._p.name))
    def median(self, *a, **k): return self.quantile(.5)
    def mode(self, dropna=True): return _f(self._p.mode(dropna))
    def describe(self, percentiles=None): return _f(_describe(self._p.to_frame("x"), percentiles)["x"].rename(self._p.name))
    def apply(self, func, args=(), **k):
        if not callable(func): raise NoSimulado("apply con el nombre de una función")
        if _con_tipo(func) is None: raise ValueError("Given function must return a scalar value or a Series; however, the return type was None.")
        return _f(self._p.apply(func, args=args, **k), self._ancla)
    def transform(self, func, *a, **k): return _f(self._p.transform(func, *a, **k), self._ancla)
    def agg(self, func): return _f(self._p.agg(func))
    aggregate = agg
    def groupby(self, by, **k): return _Grupos(self._p, _d(by), k)
    def rolling(self, window, min_periods=None): return _Ventana(self, self._p.rolling(window, min_periods))
    def expanding(self, min_periods=1): return _Ventana(self, self._p.expanding(min_periods))
    @property
    def str(self): return _Accesor(self, "str")
    @property
    def dt(self): return _Accesor(self, "dt")
    @property
    def spark(self): return _Spark(self)


def _distintos(r):
    ps = _orden_de_grupos(r.to_frame("x"))
    vs = {_clave(v): v for v in r.tolist()}
    return [vs[_clave(p[0])] for p in ps]


class _Accesor:
    def __init__(self, s, n): self._s, self._a = s, getattr(s._p, n)
    def __getattr__(self, n):
        v = getattr(self._a, n)
        return (lambda *a, **k: _f(v(*_d(a), **_d(k)), self._s._ancla)) if callable(v) else _f(v, self._s._ancla)
    def __getitem__(self, k): return _f(self._a[k], self._s._ancla)


class _Ventana:
    def __init__(self, s, v): self._s, self._v = s, v
    def __getattr__(self, n):
        if n not in ("sum", "mean", "min", "max", "count", "std", "var", "quantile"): raise NoSimulado(f"La ventana {n}")
        return lambda *a, **k: _f(getattr(self._v, n)(*a, **k), self._s._ancla)


def _describe(p, percentiles=None):
    qs = [.25, .5, .75] if percentiles is None else sorted({.5, *percentiles})
    n = _numericas(p, True)
    if not len(n.columns): return p.describe()
    r = {c: [n[c].count(), n[c].mean(), n[c].std(), n[c].min(), *(_percentil(n[c], q) for q in qs), n[c].max()] for c in n}
    return pd.DataFrame(r, index=["count", "mean", "std", "min", *(f"{q * 100:g}%" for q in qs), "max"], dtype="float64")


class DataFrame(_Base):
    _vale = ("sum", "mean", "min", "max", "count", "std", "var", "nunique", "isna", "isnull", "notna", "notnull", "fillna", "dropna", "astype", "abs", "isin", "clip", "shift", "diff", "cumsum", "cummax", "cummin",
             "rename", "sort_index", "sort_values", "to_dict", "to_numpy", "where", "mask", "replace", "nlargest", "nsmallest", "any", "all", "reset_index", "set_index", "drop", "query", "eval", "assign", "melt", "tail", "values", "ndim", "size", "duplicated",
             "corr", "rank", "bfill", "ffill", "filter", "select_dtypes", "add", "sub", "mul", "div", "T", "transpose", "idxmax", "idxmin", "pct_change", "to_string", "to_html", "add_prefix", "add_suffix", "explode", "insert", "pop", "get", "keys", "stack", "unstack", "squeeze", "xs", "swaplevel", "cov", "truncate", "reindex", "applymap", "map", "to_csv", "to_json")
    _igual = ("isna", "isnull", "notna", "notnull", "fillna", "astype", "abs", "isin", "clip", "shift", "diff", "cumsum", "rename", "where", "mask", "replace", "assign", "drop", "select_dtypes", "filter", "set_index", "reset_index")

    def __init__(self, data=None, index=None, columns=None, dtype=None, copy=False):
        from pyspark.sql import DataFrame as Tabla
        if isinstance(data, Tabla): data = data.toPandas()
        object.__setattr__(self, "_p", pd.DataFrame(_d(data), index=_d(index), columns=columns, dtype=dtype)); object.__setattr__(self, "_ancla", object())

    def __getattr__(self, n):
        p = self.__dict__["_p"]
        if n in p.columns and not hasattr(type(self), n) and n not in type(self)._vale: return self[n]
        return super().__getattr__(n)
    def __setattr__(self, n, v):
        if n in ("index",): object.__setattr__(self, n, v)
        elif n == "columns": self._p.columns = _d(v)
        elif n in self._p.columns: self[n] = v
        else: object.__setattr__(self, n, v)

    @property
    def columns(self): return self._p.columns
    @property
    def dtypes(self): return self._p.dtypes
    def __iter__(self): return iter(self._p)
    def __contains__(self, k): return k in self._p
    def __getitem__(self, k):
        if isinstance(k, Series): _junta(self, k)
        r = self._p[_d(k)]
        return _f(r, self._ancla if isinstance(k, (str, list)) else None)
    def __setitem__(self, k, v):
        _junta(self, v)
        if isinstance(v, Series) and v._ancla is not self._ancla: v = v._p.reindex(self._p.index)
        self._p[_d(k)] = _d(v)
    def __delitem__(self, k): del self._p[k]
    def info(self, verbose=None, buf=None, max_cols=None, **k):
        import io, sys
        b = io.StringIO(); self._p.info(buf=b, memory_usage=False)
        (buf or sys.stdout).write(b.getvalue().replace("<class 'pandas.DataFrame'>", "<class 'pyspark.pandas.frame.DataFrame'>").replace("RangeIndex:", "Index:").rstrip("\n"))
    def describe(self, percentiles=None): return _f(_describe(self._p, percentiles))
    def median(self, *a, **k): return self.quantile(.5).rename(None)
    def quantile(self, q=.5, axis=0, numeric_only=True, accuracy=10000):
        if isinstance(q, (list, tuple)): return _f(pd.DataFrame({c: [_percentil(self._p[c], x) for x in q] for c in _numericas(self._p, True)}, index=list(q)))
        return _f(pd.Series({c: _percentil(self._p[c], q) for c in _numericas(self._p, True)}, name=q))
    def sum(self, axis=None, numeric_only=None, **k): return self._cuenta("sum", axis, numeric_only, k)
    def mean(self, axis=None, numeric_only=None, **k): return self._cuenta("mean", axis, numeric_only, k)
    def _cuenta(self, n, axis, solo, k): return _f(getattr(self._p, n)(axis=axis or 0, numeric_only=True if solo is None and not axis else bool(solo), **k))
    def groupby(self, by, axis=0, as_index=True, dropna=True): return _Grupos(self._p, _d(by), {"as_index": as_index, "dropna": dropna})
    def merge(self, right, how="inner", on=None, left_on=None, right_on=None, left_index=False, right_index=False, suffixes=("_x", "_y")):
        return _f(self._p.merge(right._p, how=how, on=on, left_on=left_on, right_on=right_on, left_index=left_index, right_index=right_index, suffixes=suffixes))
    def join(self, right, on=None, how="left", lsuffix="", rsuffix=""): return _f(self._p.join(right._p, on=on, how=how, lsuffix=lsuffix, rsuffix=rsuffix))
    def pivot_table(self, values=None, index=None, columns=None, aggfunc="mean", fill_value=None):
        if columns is None:
            if isinstance(values, str) or not isinstance(index, (list, tuple)): raise ValueError("Wrong columns __none__.")
        elif not isinstance(index, (list, tuple, type(None))): raise TypeError("index should be a None or a list of columns.")
        if aggfunc == "sum": aggfunc = lambda s: s.sum(min_count=1)
        return _f(self._p.pivot_table(values=values, index=index, columns=columns, aggfunc=aggfunc, fill_value=fill_value, dropna=False))
    def apply(self, func, axis=0, args=(), **k):
        if axis not in (0, 1, "index", "columns"): raise ValueError(f"No axis named {axis} for object type {type(self).__name__}")
        r = self._p.apply(func, axis=axis, args=args, **k)
        return _f(r, self._ancla if len(r) == len(self._p) else None)
    def transform(self, func, axis=0, *a, **k): return _f(self._p.transform(func, axis, *a, **k), self._ancla)
    def agg(self, func): return _f(self._p.agg(func))
    aggregate = agg
    def to_spark(self, index_col=None): return _a_spark(self._p, index_col)
    def to_parquet(self, path, mode="w", partition_cols=None, compression=None, index_col=None, **o): self._guarda("parquet", path, mode, partition_cols, index_col, o)
    def _guarda(self, fmt, path, mode, por, idx, o):
        w = self.to_spark(idx).write.mode({"w": "overwrite", "a": "append"}.get(mode, mode)).format(fmt).options(**o)
        if por: w = w.partitionBy(por)
        w.save(path)
    def to_table(self, name, format=None, mode="w", partition_cols=None, index_col=None, **o):
        w = self.to_spark(index_col).write.mode({"w": "overwrite", "a": "append"}.get(mode, mode)).options(**o)
        if format: w = w.format(format)
        if partition_cols: w = w.partitionBy(partition_cols)
        w.saveAsTable(name)
    @property
    def spark(self): return _Spark(self)
    @property
    def plot(self): raise NoSimulado("Los gráficos de la API de pandas")


DataFrame.__module__, Series.__module__, PandasNotImplementedError.__module__ = "pyspark.pandas.frame", "pyspark.pandas.series", "pyspark.pandas.exceptions"


class Index(_Base):
    _vale = ("tolist", "to_list", "to_numpy", "values", "nlevels", "size", "is_unique", "unique", "min", "max", "isin", "to_series", "to_frame", "names", "sort_values", "nunique")
    def __iter__(self): return Series.__iter__(self)
    @property
    def name(self): return self._p.name
    @name.setter
    def name(self, n): self._p.name = n
    def __getitem__(self, k): return _f(self._p[k])


Index.__module__ = "pyspark.pandas.indexes.base"


class _Spark:
    """df.spark: lo que es de Spark y no de pandas."""
    def __init__(self, x): self._x = x
    def frame(self, index_col=None): return _a_spark(self._x._p, index_col)
    to_spark = frame
    def explain(self, *a, **k): raise NoSimulado("El plan de una tabla de la API de pandas")
    def cache(self): return self._x
    persist = lambda self, *a: self._x
    def repartition(self, n): return self._x
    coalesce = local_checkpoint = checkpoint = lambda self, *a: self._x
    def hint(self, *a): return self._x
    def schema(self, index_col=None): return _a_spark(self._x._p, index_col).schema
    def print_schema(self, index_col=None): _a_spark(self._x._p, index_col).printSchema()
    @property
    def column(self): raise NoSimulado("spark.column de la API de pandas")
    def transform(self, f):
        from pyspark.sql import functions as F
        d = _a_spark(self._x._p.to_frame("x")).select(F.monotonically_increasing_id().alias("k"), f(F.col("x")).alias("y")).orderBy("k").toPandas()["y"]
        d.index, d.name = self._x._p.index, self._x._p.name
        return _f(d, self._x._ancla)
    def apply(self, f, index_col=None): return pandas_api(f(self.frame(index_col)), index_col)


class _Grupos:
    def __init__(self, p, by, k, cols=None):
        self._p, self._by, self._k, self._cols = p, [by] if not isinstance(by, list) else by, k, cols
        for b in self._by:
            if isinstance(b, str) and b not in p.columns: raise KeyError(b)

    def __getitem__(self, c): return _Grupos(self._p, self._by, self._k, c)
    def __getattr__(self, n):
        if n in ("sum", "mean", "min", "max", "count", "std", "var", "nunique", "first", "last", "size", "any", "all", "prod"): return lambda *a, **k: self._hace(n, a, k)
        if n in ("cumsum", "cumcount", "cummax", "cummin", "shift", "diff", "rank", "transform", "ffill", "bfill"):
            def hace(*a, **k):
                if n == "transform" and not callable(a[0] if a else k.get("func")): raise TypeError(f"{type(a[0]).__name__} object is not callable")
                return _f(getattr(self._g(), n)(*a, **k))
            return hace
        if n in _SIN[self._clase()].split(): return _sin_hacer("groupby.GroupBy", n)
        if n in self._p.columns: return self[n]
        if hasattr(pd.core.groupby.DataFrameGroupBy, n): raise NoSimulado(f"groupby().{n} de la API de pandas")
        raise AttributeError(f"'{self._clase()}' object has no attribute '{n}'")

    def _clase(self): return "SeriesGroupBy" if isinstance(self._cols, str) else "DataFrameGroupBy"
    def _g(self, suyo=True):
        g = self._p.groupby(self._by if len(self._by) > 1 else self._by[0], sort=False, as_index=suyo, dropna=self._k.get("dropna", True))
        return g if self._cols is None else g[self._cols]

    def _reordena(self, r):
        """Los grupos salen como los deja el reparto de Spark; con as_index=False, el indice se numera despues."""
        ks = pd.concat([self._p[b] if isinstance(b, str) else b for b in self._by], axis=1)
        if self._k.get("dropna", True): ks = ks.dropna()
        puesto = {tuple(map(_clave, g)): i for i, g in enumerate(_orden_de_grupos(ks))} if len(ks) else {}
        suyas = [tuple(map(_clave, i if isinstance(i, tuple) else (i,))) for i in r.index]
        r = r.iloc[sorted(builtins.range(len(r)), key=lambda i: puesto[suyas[i]])]
        return _f(r if self._k.get("as_index", True) else r.reset_index())

    def _hace(self, n, a, k):
        g = self._g()
        if n in ("mean", "std", "var", "prod") and not isinstance(self._cols, str): k.setdefault("numeric_only", True)
        if n == "sum": k.setdefault("min_count", 1)          # la suma de un grupo sin ningun dato es NULL en Spark
        return self._reordena(getattr(g, n)(*a, **k))

    def median(self, numeric_only=True, accuracy=10000): return self._reordena(self._g().agg(lambda s: _percentil(s, .5)))
    def agg(self, func=None, *a, **k):
        if self._clase() == "SeriesGroupBy": _sin_hacer("groupby.GroupBy", "agg")()
        return self._reordena(self._g().agg(func, *a, **k) if func is not None else self._g().agg(**k))
    aggregate = agg
    def apply(self, func, *a, **k):
        r = self._g().apply(func, *a, **k)
        return self._reordena(r) if len(r) == self._g().ngroups and r.index.nlevels == len(self._by) else _f(r.sort_index())
    def filter(self, func): return _f(self._p.groupby(self._by).filter(func))


# ---------------------------------------------------------------- Crear y leer
def from_pandas(pobj): return _f(pobj.copy())


def pandas_api(df, index_col=None):
    p = df.toPandas()
    if index_col is not None:
        cs = [index_col] if isinstance(index_col, str) else list(index_col)
        for c in cs:
            if c not in p.columns: raise KeyError(f"'{c}' not in columns" if False else c)
        p = p.set_index(cs)
    return DataFrame._de(p)


def range(start, end=None, step=1, num_partitions=None): return pandas_api(_sesion().range(start, end, step))


def _lee(fmt, path, index_col, columns=None, **o):
    d = _sesion().read.options(**{k: v for k, v in o.items() if v is not None}).format(fmt).load(path)
    if columns is not None: d = d.select(*columns)
    return pandas_api(d, index_col)


def read_csv(path, sep=",", header="infer", names=None, index_col=None, usecols=None, dtype=None, nrows=None, parse_dates=False, quotechar=None, escapechar=None, comment=None, encoding=None, **options):
    if parse_dates: raise ValueError("parse_dates can only be `False`: %s" % parse_dates)
    if header not in ("infer", 0, None): raise ValueError(f"Unknown header argument {header}")
    if names is not None: raise NoSimulado("read_csv con names")
    d = _sesion().read.format("csv").option("inferSchema", True).option("header", header is not None).option("sep", sep)
    for k, v in (("quote", quotechar), ("escape", escapechar), ("comment", comment), ("encoding", encoding)): d = d.option(k, v) if v else d
    d = d.options(**options).load(path)
    if usecols is not None: d = d.select(*(usecols if isinstance(usecols[0], str) else [d.columns[i] for i in usecols]))
    if nrows is not None: d = d.limit(nrows)
    r = pandas_api(d, index_col)
    return r.astype(dtype) if dtype else r


def read_parquet(path, columns=None, index_col=None, pandas_metadata=False, **options): return _lee("parquet", path, index_col, columns, **options)
def read_json(path, lines=True, index_col=None, **options): return _lee("json", path, index_col, **options)
def read_table(name, index_col=None): return pandas_api(_sesion().table(name), index_col)


def sql(query, index_col=None, args=None, **kwargs):
    kw = {k: v.to_spark() if isinstance(v, DataFrame) else v for k, v in kwargs.items()}
    return pandas_api(_sesion().sql(query, args=args, **kw) if kw or args else _sesion().sql(query), index_col)


def concat(objs, axis=0, join="outer", ignore_index=False, sort=False):
    if not isinstance(objs, (list, tuple)): raise TypeError(f"first argument must be an iterable of pandas-on-Spark objects, you passed an object of type \"{type(objs).__name__}\"")
    if axis: _junta(*objs)
    return _f(pd.concat(_d(list(objs)), axis=axis, join=join, ignore_index=ignore_index, sort=sort))


def merge(obj, right, how="inner", **k): return obj.merge(right, how=how, **k)
def _suelta(n): return lambda x, *a, **k: _f(getattr(pd, n)(_d(x), *a, **k), getattr(x, "_ancla", None))
to_datetime, to_numeric, isna, isnull, notna, notnull, get_dummies, melt = map(_suelta, ("to_datetime", "to_numeric", "isna", "isnull", "notna", "notnull", "get_dummies", "melt"))
