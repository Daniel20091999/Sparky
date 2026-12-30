"""Estadística de MLlib. Existe en Spark, y aquí no está."""
from pyspark.ml._comun import sin_simular

__getattr__ = sin_simular("pyspark.ml.stat", ["ChiSquareTest", "Correlation", "KolmogorovSmirnovTest", "Summarizer", "SummaryBuilder", "MultivariateGaussian"])
