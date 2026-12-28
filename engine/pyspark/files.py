"""Ficheros que se mandan a los executors: addFile, addPyFile y SparkFiles. Aqui todo corre junto, asi que solo se copian."""
import importlib
import os
import shutil
import sys
import tempfile

from pyspark.errors import Py4JJavaError


def _abre(sc):
    """La carpeta de la aplicacion. Se crea con el primer fichero."""
    if "_carpeta" not in sc.__dict__: sc._carpeta, sc._ficheros = os.path.realpath(tempfile.mkdtemp(prefix="userFiles-")), {}
    SparkFiles._sc = sc
    return sc._carpeta


def guarda(sc, ruta, recursiva=False):
    raiz, origen = _abre(sc), os.path.abspath(ruta.removeprefix("file://")).replace(os.sep, "/")
    nombre = os.path.basename(origen)
    if not os.path.exists(origen): raise Py4JJavaError("", f"An error occurred while calling addFile.\n: java.io.FileNotFoundException: File file:{origen} does not exist")
    if os.path.isdir(origen) and not recursiva: raise Py4JJavaError("", f"An error occurred while calling addFile.\n: org.apache.spark.SparkException: Added file file:{origen} is a directory and recursive is not turned on.")
    if nombre in sc._ficheros: return          # como en Spark, la segunda vez no hace nada
    sc._ficheros[nombre] = origen
    (shutil.copytree if os.path.isdir(origen) else shutil.copy)(origen, os.path.join(raiz, nombre))


def guarda_py(sc, ruta):
    guarda(sc, ruta)
    if ruta[-4:].lower() in (".zip", ".egg", ".jar"): sys.path.insert(1, os.path.join(sc._carpeta, os.path.basename(ruta)))
    elif sc._carpeta not in sys.path: sys.path.insert(1, sc._carpeta)
    importlib.invalidate_caches()


class SparkFiles:
    _sc = None

    def __init__(self): raise NotImplementedError("Do not construct SparkFiles objects")

    @classmethod
    def get(cls, filename): return os.path.abspath(os.path.join(cls.getRootDirectory(), filename))

    @classmethod
    def getRootDirectory(cls):
        from pyspark.sql._nucleo import SparkSession
        s = SparkSession.getActiveSession()
        assert s is not None
        return _abre(s.sparkContext)
