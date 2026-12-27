import copy
import math


class StatCounter:
    """Cuenta, media, desviacion, maximo y minimo de una pasada, y se pueden juntar los de varias particiones."""
    def __init__(self, values=None):
        self.n, self.mu, self.m2, self.maxValue, self.minValue = 0, 0.0, 0.0, float("-inf"), float("inf")
        for v in values or []: self.merge(v)

    def merge(self, value):
        d = value - self.mu
        self.n += 1; self.mu += d / self.n; self.m2 += d * (value - self.mu)
        self.maxValue, self.minValue = float(max(self.maxValue, value)), float(min(self.minValue, value))          # como con numpy, que casi siempre está
        return self

    def mergeStats(self, other):
        if not isinstance(other, StatCounter): raise TypeError("Can only merge StatCounter but got %s" % type(other))
        if other is self: other = self.copy()
        if self.n == 0: self.__dict__.update(other.__dict__)
        elif other.n:
            d, t = other.mu - self.mu, self.n + other.n
            self.mu = self.mu + d * other.n / t if other.n * 10 < self.n else other.mu - d * self.n / t if self.n * 10 < other.n else (self.mu * self.n + other.mu * other.n) / t
            self.maxValue, self.minValue = max(self.maxValue, other.maxValue), min(self.minValue, other.minValue)
            self.m2 += other.m2 + d * d * self.n * other.n / t
            self.n = t
        return self

    def copy(self): return copy.deepcopy(self)
    def count(self): return int(self.n)
    def mean(self): return self.mu
    def sum(self): return self.n * self.mu
    def min(self): return self.minValue
    def max(self): return self.maxValue
    def variance(self): return self.m2 / self.n if self.n else float("nan")
    def sampleVariance(self): return self.m2 / (self.n - 1) if self.n > 1 else float("nan")
    def stdev(self): return math.sqrt(self.variance())
    def sampleStdev(self): return math.sqrt(self.sampleVariance())

    def asDict(self, sample=False):
        a, b = (self.stdev, self.variance) if sample else (self.sampleStdev, self.sampleVariance)          # al reves de lo que parece, como en Spark
        return {"count": self.count(), "mean": self.mean(), "sum": self.sum(), "min": self.min(), "max": self.max(), "stdev": a(), "variance": b()}

    def __repr__(self): return "(count: %s, mean: %s, stdev: %s, max: %s, min: %s)" % (self.count(), self.mean(), self.stdev(), self.max(), self.min())
