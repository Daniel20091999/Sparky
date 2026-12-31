from pyspark.sql import functions as F


class _DeClase:
    def __init__(self, n): self.n = n
    def __get__(self, o, t): return F.col(self.n)


class AggregateMessages:
    """Lo que se puede mandar de una punta a otra de cada enlace: AM.src["x"], AM.dst["x"], AM.edge["x"]; y AM.msg, lo que llega."""
    src, dst, edge, msg = _DeClase("src"), _DeClase("dst"), _DeClase("edge"), _DeClase("MSG")


def __getattr__(n):
    if n[:1] == "_": raise AttributeError(n)
    from pyspark.errors import NoSimulado
    raise NoSimulado(f"graphframes.lib.{n}")
