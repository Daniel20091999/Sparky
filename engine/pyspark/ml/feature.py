"""Preparar las columnas antes de entrenar: textos a números, números a la misma escala, huecos rellenos y todo en un vector."""
import bisect
import math

from pyspark.errors import IllegalArgumentException, SparkRuntimeException
from pyspark.ml._comun import (STRUCT, VECTOR, DeModelo, Fallo, a_doble, algo, campo, columna, con, cuantas, de_grupo, de_spark, de_tantos, declara, declara_modelo, de_java, etiqueta, exige, grupo,
                               java, leer, medidas, pide_libre, pide_numero, pide_vector, sin_simular, valida)
from pyspark.ml.base import Estimator, Model, Transformer
from pyspark.ml.linalg import DenseVector, SparseVector, Vector, VectorUDT, comprimido
from pyspark.ml.util import MLReadable, MLWritable
from pyspark.sql import _expr as X, _resumen as S
from pyspark.sql._nucleo import Column
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

_NO = """BucketedRandomProjectionLSH BucketedRandomProjectionLSHModel ChiSqSelector ChiSqSelectorModel CountVectorizer CountVectorizerModel DCT ElementwiseProduct FeatureHasher HashingTF IDF IDFModel Interaction
         MaxAbsScaler MaxAbsScalerModel MinHashLSH MinHashLSHModel NGram Normalizer PCA PCAModel PolynomialExpansion RobustScaler RobustScalerModel RegexTokenizer RFormula RFormulaModel StopWordsRemover TargetEncoder
         TargetEncoderModel Tokenizer UnivariateFeatureSelector UnivariateFeatureSelectorModel VarianceThresholdSelector VarianceThresholdSelectorModel VectorIndexer VectorIndexerModel VectorSizeHint Word2Vec
         Word2VecModel""".split()
__all__ = ["Binarizer", "Bucketizer", "Imputer", "ImputerModel", "IndexToString", "MinMaxScaler", "MinMaxScalerModel", "OneHotEncoder", "OneHotEncoderModel", "QuantileDiscretizer", "SQLTransformer",
           "StandardScaler", "StandardScalerModel", "StringIndexer", "StringIndexerModel", "VectorAssembler", "VectorSlicer"]
__getattr__ = sin_simular("pyspark.ml.feature", _NO)
DOBLE = DoubleType()


def _parejas(o, *una):
    """(columnas de entrada, columnas de salida): una con inputCol y outputCol, o varias con inputCols y outputCols."""
    quien = f"{type(o).__name__} {o.uid}"
    varias = [{"splits": "splitsArray"}.get(n, n + "s") for n in ("outputCol", *una)]
    una = ["outputCol", *una]
    if o.isSet("inputCol"): exige(not o.isSet("inputCols"), f"{quien} requires exactly one of inputCol, inputCols Params to be set, but both are set.")
    elif not o.isSet("inputCols"): raise IllegalArgumentException("", f"{quien} requires exactly one of inputCol, inputCols Params to be set, but neither is set.")
    sola = o.isSet("inputCol")
    sobran = ", ".join(n for n in (varias if sola else una) if o.isSet(n))
    faltan = ", ".join(n for n in (una if sola else varias) if not o.isDefined(n))
    if sobran or faltan:
        raise IllegalArgumentException("", f"{quien} has the input{'Col' if sola else 'Cols'} Param set for {'single' if sola else 'multi'}-column transform. "
                                           + (f"The following Params are not applicable and should not be set: {sobran}." if sobran else "") + (f"The following Params must be defined but are not set: {faltan}." if faltan else ""))
    return ([o.getInputCol()], [o.getOutputCol()]) if sola else (o.getInputCols(), o.getOutputCols())


def _cuantas_van(o): return "".join(f", num{n[0].upper()}{n[1:]}={len(o._de(n))}" for n in ("inputCols", "outputCols") if o.isSet(n))
def _texto_de(df, n): return X.Cast(columna(df, n), StringType())
_MANEJA = {"handleInvalid": lambda v: v in ("skip", "error", "keep")}


# ---------------------------------------------------------------- Textos a números
def _esquema_indices(o, esq, falta_bien=False):
    ent, sal = _parejas(o)
    exige(len(ent) == len(sal), "The number of input columns does not match output columns")
    exige(len(set(sal)) == len(sal), "Output columns should not be duplicate.")
    for a, b in zip(ent, sal):
        try: t = campo(esq, a).dataType
        except IllegalArgumentException:
            if falta_bien: continue
            raise de_spark("fit", f"Input column {a} does not exist.") from None
        exige(isinstance(t, StringType) or algo(t) and t.simple != "boolean", f"The input column {a} must be either string type or numeric type, but got {type(t).__name__}.")
        exige(b not in esq.names, f"Output column {b} already exists.")
    return ent, sal


@declara("feature.StringIndexer")
class StringIndexer(Estimator, MLWritable, MLReadable):
    """Da un número a cada texto distinto. El 0 es para el que más se repite."""
    _vale = _MANEJA

    def _fit(self, df):
        valida(self)
        ent, _ = _esquema_indices(self, df.schema)
        ps, orden, sal = leer(df, [_texto_de(df, c) for c in ent]), self.getStringOrderType(), []
        for i in range(len(ent)):
            n = {}
            for p in ps:
                for f in p:
                    if f[i] is not None and f[i] != "NaN": n[f[i]] = n.get(f[i], 0) + 1
            sal.append(sorted(n, reverse=orden == "alphabetDesc") if orden.startswith("alpha") else sorted(n, key=lambda t: (n[t] if orden.endswith("Asc") else -n[t], t)))
        return self._copyValues(StringIndexerModel(sal)._resetUid(self.uid))


@declara_modelo("feature.StringIndexerModel", "feature.StringIndexer")
class StringIndexerModel(Model, MLWritable, MLReadable):
    _vale = _MANEJA
    def __init__(self, labelsArray): self.labelsArray = [list(x) for x in labelsArray]
    def _datos(self): return {"labels": self.labelsArray}
    @classmethod
    def _de_datos(cls, d): return cls(d["labels"])
    @classmethod
    def from_labels(cls, labels, inputCol, outputCol=None, handleInvalid=None): return cls([labels])._pone(inputCol=inputCol, outputCol=outputCol, handleInvalid=handleInvalid)
    @classmethod
    def from_arrays_of_labels(cls, arrayOfLabels, inputCols, outputCols=None, handleInvalid=None): return cls(arrayOfLabels)._pone(inputCols=inputCols, outputCols=outputCols, handleInvalid=handleInvalid)
    def _pone(self, **k): return self._set(**{a: b for a, b in k.items() if b is not None})

    @property
    def labels(self):
        exige(len(self.labelsArray) == 1, "This StringIndexerModel is fit on multiple columns. Call `labelsArray` instead.")
        return self.labelsArray[0]

    def __repr__(self): return f"StringIndexerModel: uid={self.uid}, handleInvalid={self.getHandleInvalid()}" + (f", stringOrderType={self.getStringOrderType()}" if self.isSet("stringOrderType") else "") + _cuantas_van(self)

    def _transform(self, df):
        valida(self)
        ent, sal = _esquema_indices(self, df.schema, True)
        que, nuevas = self.getHandleInvalid(), {}
        hay = [(a, b, l) for a, b, l in zip(ent, sal, self.labelsArray) if a.lower() in map(str.lower, df.columns)]

        def indice(l):
            sitio = {t: float(i) for i, t in enumerate(l)}
            def fn(t):
                if t in sitio: return sitio[t]
                if que == "keep": return float(len(l))
                raise Fallo("StringIndexer encountered NULL value. To handle or skip NULLS, try setting StringIndexer.handleInvalid." if t is None
                            else f"Unseen label: {t}. To handle unseen labels, set Param handleInvalid to keep.")
            return fn
        for a, b, l in hay:
            nuevas[b] = Column(X.Alias(DeModelo("StringIndexerModel$$Lambda", [_texto_de(df, a)], DOBLE, indice(l), nulo=False, firma="(string) => double", fija=True), b,
                                       {"ml_attr": {"vals": l + ["__unknown"] * (que == "keep"), "name": b, "type": "nominal"}}))
        if que == "skip":
            for a, _, l in hay:
                s = set(l)
                df = df._filtrar(DeModelo("StringIndexerModel$$Lambda", [_texto_de(df, a)], X.BOOL, lambda t, s=s: t in s, firma="(string) => boolean"))
        return df.withColumns(nuevas) if nuevas else df


@declara("feature.IndexToString")
class IndexToString(Transformer, MLWritable, MLReadable):
    """El camino de vuelta: del número al texto."""
    def _transform(self, df):
        a, b = self.getInputCol(), self.getOutputCol()
        t = campo(df.schema, a).dataType
        exige(algo(t) and t.simple != "boolean", f"The input column {a} must be a numeric type, but got {type(t).__name__}.")
        exige(b not in df.columns, f"Output column {b} already exists.")
        l = self._de("labels")
        if not l:
            e = etiqueta(campo(df.schema, a))
            if e is None or e.get("type") != "nominal":
                raise de_java("transform", "java.lang.ClassCastException: class org.apache.spark.ml.attribute.UnresolvedAttribute$ cannot be cast to class org.apache.spark.ml.attribute.NominalAttribute "
                                                 "(org.apache.spark.ml.attribute.UnresolvedAttribute$ and org.apache.spark.ml.attribute.NominalAttribute are in unnamed module of loader 'app')")
            l = e["vals"]

        def fn(i):
            if i is None: return None
            if 0 <= int(i) < len(l): return l[int(i)]
            raise SparkRuntimeException("USER_RAISED_EXCEPTION", f"Unseen index: {X.texto(i)} ??", "P0001")
        return con(df, b, DeModelo("IndexToString", [columna(df, a)], StringType(), fn))


# ---------------------------------------------------------------- Una casilla por categoría
def _nombres_ohe(f):
    a = etiqueta(f)
    if a is None: return None
    if a.get("type", "numeric") == "numeric": raise de_spark("fit", f"The input column {f.name} cannot be continuous-value.")
    return a["vals"] if "vals" in a else [str(i) for i in range(n)] if (n := cuantas(a)) else None


def _filtra_ohe(l, quita, guarda): return l[:-1] if quita and not guarda else l + ["invalidValues"] if guarda and not quita else l


def _esquema_ohe(o, esq):
    ent, sal = _parejas(o)
    exige(len(ent) == len(sal), f"The number of input columns {len(ent)} must be the same as the number of output columns {len(sal)}.")
    for a in ent: pide_numero(esq, a)
    for b in sal: pide_libre(esq, b)
    return ent, sal, [_nombres_ohe(campo(esq, a)) for a in ent]


@declara("feature.OneHotEncoder")
class OneHotEncoder(Estimator, MLWritable, MLReadable):
    """Cada categoría, a su propia casilla de unos y ceros."""
    _vale = {"handleInvalid": lambda v: v in ("keep", "error")}

    def _fit(self, df):
        valida(self)
        ent, _, ns = _esquema_ohe(self, df.schema)
        for a, n in zip(ent, ns): exige(n is None or not self.getDropLast() or self.getHandleInvalid() == "keep" or len(n) > 1, f"The input column {a} should have at least two distinct values.")
        tam = [n and len(n) for n in ns]
        if None in tam:
            mirar = [i for i, t in enumerate(tam) if t is None]
            fs = [f for p in leer(df, [a_doble(df, ent[i]) for i in mirar]) for f in p]
            for k, i in enumerate(mirar):
                for f in fs:
                    if f[k] is None: raise de_java("fit", "java.lang.NullPointerException: Value at index 0 is null")
                    if f[k] < 0 or f[k] != int(f[k]): raise de_java("fit", f"java.lang.AssertionError: assertion failed: Values from column {ent[i]} must be indices, but got {X.txt_double(f[k])}.")
                tam[i] = int(max((f[k] for f in fs), default=0.0)) + 1
        return self._copyValues(OneHotEncoderModel(tam)._resetUid(self.uid))


@declara_modelo("feature.OneHotEncoderModel", "feature.OneHotEncoder")
class OneHotEncoderModel(Model, MLWritable, MLReadable):
    _vale = OneHotEncoder._vale
    def __init__(self, categorySizes): self.categorySizes = list(categorySizes)
    def _datos(self): return {"categorySizes": self.categorySizes}
    @classmethod
    def _de_datos(cls, d): return cls(d["categorySizes"])
    def __repr__(self): return f"OneHotEncoderModel: uid={self.uid}, dropLast={java(self.getDropLast())}, handleInvalid={self.getHandleInvalid()}" + _cuantas_van(self)

    def _transform(self, df):
        valida(self)
        ent, sal, ns = _esquema_ohe(self, df.schema)
        exige(len(ent) == len(self.categorySizes), f"The number of input columns {len(ent)} must be the same as the number of features {len(self.categorySizes)} during fitting.")
        quita, guarda, nuevas = self.getDropLast(), self.getHandleInvalid() == "keep", {}

        def casillas(n, tam):
            def fn(v):
                if not 0 <= v < n:
                    if not guarda:
                        raise Fallo(f"Negative value: {X.txt_double(v)}. Input can't be negative. To handle invalid values, set Param handleInvalid to keep" if v < 0
                                    else f"Unseen value: {X.txt_double(v)}. To handle unseen values, set Param handleInvalid to keep.")
                    v = n
                return SparseVector(tam, [int(v)], [1.0]) if v < tam else SparseVector(tam, [], [])
            return fn
        for a, b, n, l in zip(ent, sal, self.categorySizes, ns):
            tam = n - 1 if quita and not guarda else n + 1 if guarda and not quita else n
            l = _filtra_ohe(l if l is not None else [str(i) for i in range(n)], quita, guarda)
            exige(len(l) == tam, f"OneHotEncoderModel expected {tam} categorical values for input column {a}, but the input column had metadata specifying {len(l)} values.")
            nuevas[b] = Column(X.Alias(DeModelo("OneHotEncoderModel$$Lambda", [a_doble(df, a)], VECTOR, casillas(n, tam), propaga=True, firma=f"(double, int) => {STRUCT}"), b,
                                       de_grupo([{"name": x, "type": "binary"} for x in l])))
        return df.withColumns(nuevas)


# ---------------------------------------------------------------- Todo en un vector
@declara("feature.VectorAssembler")
class VectorAssembler(Transformer, MLWritable, MLReadable):
    """Junta varias columnas en una sola, de vectores: es lo que piden los modelos."""
    _vale = _MANEJA
    def __repr__(self): return self.uid

    def _transform(self, df):
        valida(self)
        ent, sal, que = self.getInputCols(), self.getOutputCol(), self.getHandleInvalid()
        cs = [campo(df.schema, c) for c in ent]
        if mal := [f"Data type {f.dataType.simple} of column {c} is not supported." for c, f in zip(ent, cs) if not algo(f.dataType) and not isinstance(f.dataType, VectorUDT)]: raise IllegalArgumentException("", "\n".join(mal))
        if sal in df.columns: raise IllegalArgumentException("", f"Output column {sal} already exists.")
        attrs, largos = [], []
        for c, f in zip(ent, cs):
            if isinstance(f.dataType, VectorUDT):
                n, xs = grupo(f)
                if n < 0: n = self._largo(df, c, que)
                xs = [{**x, "name": f"{c}_{x.get('name', i)}"} for i, x in enumerate(xs or [{} for _ in range(n)])]
            else: xs = [{**((isinstance(f.dataType, DoubleType) and etiqueta(f)) or {}), "name": c}]
            attrs += xs; largos.append(len(xs))

        def junta(*vs):
            r = []
            for v, n in zip(vs, largos):
                if v is None:
                    if que != "keep": raise Fallo('Encountered null while assembling a row with handleInvalid = "error". Consider\nremoving nulls from dataset or using handleInvalid = "keep" or "skip".')
                    r += [math.nan] * n
                elif isinstance(v, Vector): r += v.lista()
                else:
                    if v != v and que != "keep": raise Fallo('Encountered NaN while assembling a row with handleInvalid = "error". Consider\nremoving NaNs from dataset or using handleInvalid = "keep" or "skip".')
                    r.append(v)
            return comprimido(r)
        if que == "skip": df = df.na.drop(subset=ent)
        es = [columna(df, c) if isinstance(f.dataType, (VectorUDT, DoubleType)) else X.Cast(columna(df, c), DOBLE) for c, f in zip(ent, cs)]
        firma = "struct<" + ",".join((c if isinstance(f.dataType, (VectorUDT, DoubleType)) else f"{c}_double_{self.uid}") + ":" + (STRUCT if isinstance(f.dataType, VectorUDT) else "double") for c, f in zip(ent, cs)) + ">"
        return con(df, sal, DeModelo("VectorAssembler$$Lambda", es, VECTOR, junta, firma=f"({firma}) => {STRUCT}", fija=True), de_grupo(attrs))

    def _largo(self, df, c, que):
        if que == "keep":
            raise de_java("transform", f'java.lang.RuntimeException: Can not infer column lengths with handleInvalid = "keep". Consider using VectorSizeHint to add metadata for columns: [{c}].')
        f = (df.na.drop(subset=[c]) if que == "skip" else df).select(c).first()
        if f is None or f[0] is None:
            raise de_java("transform", f"java.lang.{'NullPointerException: Encountered null value' if f else 'NoSuchElementException: Encountered empty dataframe'} while inferring lengths from the first row. "
                                             f"Consider using VectorSizeHint to add metadata for columns: [{c}]. ")
        return len(f[0])


@declara("feature.VectorSlicer")
class VectorSlicer(Transformer, MLWritable, MLReadable):
    """Se queda con algunas posiciones de un vector, por su número o por su nombre."""
    def _transform(self, df):
        ent, sal = self.getInputCol(), self.getOutputCol()
        exige(self.getIndices() or self.getNames(), "VectorSlicer requires that at least one feature be selected.")
        pide_vector(df.schema, ent); pide_libre(df.schema, sal, "Output column {} already exists.")
        n, attrs = grupo(campo(df.schema, ent))
        de_nombre = []
        for x in self.getNames():
            i = next((i for i, a in enumerate(attrs or []) if a.get("name") == x), None)
            exige(i is not None, f"VectorSlicer invalid name {x}: the input column has no feature with that name")
            de_nombre.append(i)
        cuales = self.getIndices() + de_nombre
        def fn(v):
            if isinstance(v, SparseVector): d = dict(v.pares()); return SparseVector(len(cuales), [(k, d[i]) for k, i in enumerate(cuales) if i in d])
            return DenseVector([v[i] for i in cuales])
        return con(df, sal, DeModelo("VectorSlicer$$Lambda", [columna(df, ent)], VECTOR, fn, propaga=True, firma=f"({STRUCT}) => {STRUCT}"), de_grupo([attrs[i] for i in cuales]) if attrs else {})


# ---------------------------------------------------------------- La misma escala
def _esquema_escala(o, esq):
    pide_vector(esq, o.getInputCol()); pide_libre(esq, o.getOutputCol(), "Output column {} already exists.")


@declara("feature.StandardScaler")
class StandardScaler(Estimator, MLWritable, MLReadable):
    """Lleva cada columna a la misma escala: divide por su desviación típica y, si se pide, resta antes la media."""
    def _fit(self, df):
        valida(self); _esquema_escala(self, df.schema)
        m = medidas([[(f[0], 1.0) for f in p if f[0] is not None] for p in leer(df, [columna(df, self.getInputCol())])])
        if m.n is None: raise de_spark("fit", "ML algorithm was given empty dataset.")
        return self._copyValues(StandardScalerModel(comprimido(m.desviacion()), comprimido(m.media()))._resetUid(self.uid))


@declara_modelo("feature.StandardScalerModel", "feature.StandardScaler")
class StandardScalerModel(Model, MLWritable, MLReadable):
    def __init__(self, std, mean): self.std, self.mean = std, mean
    def _datos(self): return {"std": self.std.lista(), "mean": self.mean.lista()}
    @classmethod
    def _de_datos(cls, d): return cls(comprimido(d["std"]), comprimido(d["mean"]))
    def __repr__(self): return f"StandardScalerModel: uid={self.uid}, numFeatures={len(self.mean)}, withMean={java(self.getWithMean())}, withStd={java(self.getWithStd())}"

    def _transform(self, df):
        _esquema_escala(self, df.schema)
        resta = self.mean.lista() if self.getWithMean() else None
        por = [1.0 / s if s else 0.0 for s in self.std.lista()] if self.getWithStd() else None
        def fn(v):
            if resta is None and isinstance(v, SparseVector): return SparseVector(v.size, v._i, [x * por[i] for i, x in v.pares()] if por else v._v)
            r = v.lista()
            if resta: r = [a - b for a, b in zip(r, resta)]
            return DenseVector([a * b for a, b in zip(r, por)] if por else r)
        return con(df, self.getOutputCol(), DeModelo("StandardScalerModel$$Lambda", [columna(df, self.getInputCol())], VECTOR, fn, propaga=True, firma=f"({STRUCT}) => {STRUCT}"), de_tantos(len(self.mean)))


@declara("feature.MinMaxScaler")
class MinMaxScaler(Estimator, MLWritable, MLReadable):
    """Lleva cada columna a un intervalo, de 0 a 1 si no se dice otra cosa."""
    def _fit(self, df):
        valida(self)
        exige(self.getMin() < self.getMax(), f"The specified min({java(self.getMin())}) is larger or equal to max({java(self.getMax())})")
        _esquema_escala(self, df.schema)
        m = medidas([[(f[0], 1.0) for f in p if f[0] is not None] for p in leer(df, [columna(df, self.getInputCol())])])
        return self._copyValues(MinMaxScalerModel(comprimido(m.minimo()), comprimido(m.maximo()))._resetUid(self.uid))


@declara_modelo("feature.MinMaxScalerModel", "feature.MinMaxScaler")
class MinMaxScalerModel(Model, MLWritable, MLReadable):
    def __init__(self, originalMin, originalMax): self.originalMin, self.originalMax = originalMin, originalMax
    def _datos(self): return {"min": self.originalMin.lista(), "max": self.originalMax.lista()}
    @classmethod
    def _de_datos(cls, d): return cls(comprimido(d["min"]), comprimido(d["max"]))
    def __repr__(self): return f"MinMaxScalerModel: uid={self.uid}, numFeatures={len(self.originalMin)}, min={java(self.getMin())}, max={java(self.getMax())}"

    def _transform(self, df):
        _esquema_escala(self, df.schema)
        a, b, mn, mx = self.getMin(), self.getMax(), self.originalMin.lista(), self.originalMax.lista()
        por = [(b - a) / (y - x) if y != x else 0.0 for x, y in zip(mn, mx)]
        def fn(v):
            if len(v) != len(mn): raise Fallo(f"requirement failed: Number of features must be {len(mn)} but got {len(v)}", "java.lang.IllegalArgumentException")
            return comprimido([x if x != x else (x - m) * p + a if p else (a + b) / 2 for x, m, p in zip(v.lista(), mn, por)])
        return con(df, self.getOutputCol(), DeModelo("MinMaxScalerModel$$Lambda", [columna(df, self.getInputCol())], VECTOR, fn, propaga=True, firma=f"({STRUCT}) => {STRUCT}"), de_tantos(len(mn)))


# ---------------------------------------------------------------- Los huecos
def _esquema_huecos(o, esq):
    ent, sal = _parejas(o)
    exige(ent, "inputCols cannot be empty")
    exige(len(set(ent)) == len(ent), f"inputCols contains duplicates: ({', '.join(ent)})")
    exige(len(set(sal)) == len(sal), f"outputCols contains duplicates: ({', '.join(sal)})")
    exige(len(ent) == len(sal), f"inputCols({len(ent)}) and outputCols({len(sal)}) should have the same length")
    for a in ent: pide_numero(esq, a)
    return ent, sal


@declara("feature.Imputer")
class Imputer(Estimator, MLWritable, MLReadable):
    """Rellena los huecos con la media, la mediana o el valor que más se repite."""
    def _fit(self, df):
        valida(self)
        ent, _ = _esquema_huecos(self, df.schema)
        falta, modo, sal = self.getMissingValue(), self.getStrategy(), []
        ps = leer(df, [a_doble(df, c) for c in ent])
        for i in range(len(ent)):
            q = [[f[i] for f in p if f[i] is not None and f[i] == f[i] and f[i] != falta] for p in ps]
            vs = [x for p in q for x in p]
            if not vs: sal.append(math.nan)
            elif modo == "mean": sal.append(sum(sum(p) for p in q) / len(vs))
            elif modo == "median": sal.append((S.cuantiles(q, self.getRelativeError()).varios([0.5]) or [math.nan])[0])
            else:
                n = {}
                for x in vs: n[x] = n.get(x, 0) + 1
                sal.append(min(n, key=lambda x: (-n[x], x)))
        if mal := [c for c, x in zip(ent, sal) if x != x]:
            raise de_spark("fit", f"surrogate cannot be computed. All the values in {','.join(mal)} are Null, Nan or missingValue({java(falta)})")
        return self._copyValues(ImputerModel(ent, sal)._resetUid(self.uid))


@declara_modelo("feature.ImputerModel", "feature.Imputer")
class ImputerModel(Model, MLWritable, MLReadable):
    def __init__(self, nombres, valores): self._n, self._v = list(nombres), list(valores)
    def _datos(self): return {"columnas": self._n, "valores": self._v}
    @classmethod
    def _de_datos(cls, d): return cls(d["columnas"], d["valores"])
    def __repr__(self): return f"ImputerModel: uid={self.uid}, strategy={self.getStrategy()}, missingValue={java(self.getMissingValue())}" + _cuantas_van(self)

    @property
    def surrogateDF(self):
        from pyspark.ml.util import _sesion
        return _sesion().createDataFrame([tuple(self._v)], StructType([StructField(n, DOBLE, False) for n in self._n]))

    def _transform(self, df):
        from pyspark.sql import functions as F
        ent, sal = _esquema_huecos(self, df.schema)
        nuevas, falta = {}, self.getMissingValue()
        for a, b in zip(ent, sal):
            c, v = Column(X.Cast(columna(df, a), DOBLE)), self._v[self._n.index(a)]
            nuevas[b] = F.when(c.isNull(), F.lit(v)).when(c == F.lit(falta), F.lit(v)).otherwise(c).cast(campo(df.schema, a).dataType)
        return df.withColumns(nuevas)


# ---------------------------------------------------------------- Tramos
@declara("feature.Bucketizer")
class Bucketizer(Model, MLWritable, MLReadable):
    """Reparte los números en tramos con los cortes que le des."""
    _vale = _MANEJA

    def _transform(self, df):
        valida(self)
        ent, sal = _parejas(self, "splits")
        cortes, que = self.getSplitsArray() if self.isSet("inputCols") else [self.getSplits()], self.getHandleInvalid()
        exige(len(ent) == len(sal) == len(cortes), f"Bucketizer {self.uid} has mismatched Params for multi-column transform. Params (inputCols, outputCols, splitsArray) should have equal lengths, "
                                                   f"but they have different lengths: ({len(ent)}, {len(sal)}, {len(cortes)}).")
        for a, b in zip(ent, sal): pide_numero(df.schema, a); pide_libre(df.schema, b)
        if que == "skip": df = df.na.drop(subset=ent)

        def tramo(s):
            def fn(v):
                if v != v:
                    if que == "keep": return float(len(s) - 1)
                    raise Fallo("Bucketizer encountered NaN value. To handle or skip NaNs, try setting Bucketizer.handleInvalid.")
                if v == s[-1]: return float(len(s) - 2)
                if not s[0] <= v < s[-1]: raise Fallo(f"Feature value {X.txt_double(v)} out of Bucketizer bounds [{X.txt_double(s[0])}, {X.txt_double(s[-1])}]. Check your features, or loosen the lower/upper bound constraints.")
                return float(bisect.bisect_right(s, v) - 1)
            return fn
        nuevas = {}
        for i, (a, b, s) in enumerate(zip(ent, sal, cortes)):
            vals = [f"{X.txt_double(x)}, {X.txt_double(y)}" for x, y in zip(s, s[1:])]
            nuevas[b] = Column(X.Alias(DeModelo(f"bucketizer_{i} (Bucketizer$$Lambda)", [a_doble(df, a)], DOBLE, tramo(s), propaga=True, firma="(double) => double"), b, {"ml_attr": {"ord": True, "vals": vals, "type": "nominal"}}))
        return df.withColumns(nuevas)


@declara("feature.QuantileDiscretizer")
class QuantileDiscretizer(Estimator, MLWritable, MLReadable):
    """Hace los tramos solo: busca los cortes para que en cada uno caiga más o menos lo mismo."""
    _vale = _MANEJA

    def _fit(self, df):
        valida(self)
        ent, sal = _parejas(self)
        for a, b in zip(ent, sal): pide_numero(df.schema, a); pide_libre(df.schema, b, "Output column {} already exists.")
        ns = self._de("numBucketsArray") or [self.getNumBuckets()] * len(ent)
        exige(len(ns) == len(ent) == len(sal), f"QuantileDiscretizer {self.uid} has mismatched Params for multi-column transform. Params (inputCols, outputCols, numBucketsArray) should have equal lengths, "
                                               f"but they have different lengths: ({len(ent)}, {len(sal)}, {len(ns)}).")
        ps, cortes = leer(df, [a_doble(df, c) for c in ent]), []
        for i, n in enumerate(ns):
            c = S.cuantiles([[f[i] for f in p if f[i] is not None and f[i] == f[i]] for p in ps], self.getRelativeError()).varios([k / n for k in range(n + 1)])
            c[0], c[-1] = -math.inf, math.inf
            cortes.append(sorted({x or 0.0 for x in c}))
        b = Bucketizer()._resetUid(self.uid)._set(handleInvalid=self.getHandleInvalid(), **({"splitsArray": cortes} if self.isSet("inputCols") else {"splits": cortes[0]}))
        return self._copyValues(b)


@declara("feature.Binarizer")
class Binarizer(Transformer, MLWritable, MLReadable):
    """Un 1 si pasa del límite y un 0 si no."""
    def _transform(self, df):
        ent, sal = _parejas(self)
        limites, nuevas = self._de("thresholds") if self.isSet("inputCols") and self.isSet("thresholds") else [self.getThreshold()] * len(ent), {}
        for a, b, t in zip(ent, sal, limites):
            exige(b not in df.columns, f"Output column {b} already exists.")
            try: f = campo(df.schema, a)
            except IllegalArgumentException: raise de_spark("transform", f"Input column {a} does not exist.") from None
            if isinstance(f.dataType, DoubleType): e, m = DeModelo("Binarizer", [columna(df, a)], DOBLE, lambda v, t=t: 1.0 if v is not None and v == v and v > t else 0.0, nulo=False), {"ml_attr": {"type": "binary", "name": b}}
            elif isinstance(f.dataType, VectorUDT):
                n = grupo(f)[0]
                e, m = DeModelo("Binarizer$$Lambda", [columna(df, a)], VECTOR, lambda v, t=t: comprimido([float(x > t) for x in v.lista()]), propaga=True, firma=f"({STRUCT}) => {STRUCT}"), de_tantos(n) if n >= 0 else {}
            else: raise IllegalArgumentException("", f"Data type {type(f.dataType).__name__} is not supported.")
            nuevas[b] = Column(X.Alias(e, b, m))
        return df.withColumns(nuevas)


@declara("feature.SQLTransformer")
class SQLTransformer(Transformer, MLWritable, MLReadable):
    """Un paso escrito en SQL. __THIS__ es la tabla que llega."""
    def _transform(self, df):
        n = self._randomUID() + "_" + self.uid.split("_")[-1]
        df.createOrReplaceTempView(n)
        try: return df.sparkSession.sql(self.getStatement().replace("__THIS__", n))
        finally: df.sparkSession.catalog.dropTempView(n)
