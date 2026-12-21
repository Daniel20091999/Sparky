"""Acelera Spark real en las pruebas, sin cambiar lo que calcula.

En Windows, cada acción sobre una tabla creada desde Python arranca un proceso por partición, uno detrás de otro: unos 3 segundos.
Con la tabla en caché eso solo pasa la primera vez.
`comprobar.py` desactiva `partitionPruning`: con él, Spark real pierde los NaN al filtrar una tabla en caché.
"""
from pyspark.sql import SparkSession

_crear = SparkSession.createDataFrame
SparkSession.createDataFrame = lambda self, *a, **k: _crear(self, *a, **k).cache()
