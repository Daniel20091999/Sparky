"""La API de pandas sobre Spark: import pyspark.pandas as ps.

Por dentro usa el pandas autentico, que ya sabe hacer las cuentas, y se imita lo que Spark hace de otra manera: el orden de los grupos, los
percentiles aproximados, lo que no esta hecho y el limite de filas que se enseñan. Contrastado con Spark 4.3 y pandas 3.0.
"""
from pyspark.pandas._marco import (DataFrame, Index, PandasNotImplementedError, Series, concat, from_pandas, get_dummies, get_option, isna, isnull, melt, merge, notna, notnull, option_context, options, range,
                                   read_csv, read_json, read_parquet, read_table, reset_option, set_option, sql, to_datetime, to_numeric)
from pyspark.pandas import _marco


def __getattr__(n):
    if n.startswith("__"): raise AttributeError(n)
    if n in "bdate_range crosstab cut eval factorize infer_freq interval_range merge_ordered period_range pivot pivot_table qcut unique wide_to_long".split():
        def no(*a, **k): raise PandasNotImplementedError(f"The method `pd.{n}()` is not implemented yet.")
        return no
    import pandas
    if hasattr(pandas, n):
        from pyspark.errors import NoSimulado
        raise NoSimulado(f"ps.{n}")
    raise AttributeError(f"module 'pyspark.pandas' has no attribute '{n}'")
