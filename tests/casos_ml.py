"""Casos del bloque 34: vectores, preparación de variables, modelos, evaluadores, ajuste, guardado y transformadores propios."""
_F = r'''import warnings, os, re, json, random, shutil; warnings.simplefilter("ignore")
from pyspark import keyword_only
from pyspark.ml import Pipeline, PipelineModel, Transformer, UnaryTransformer, Estimator, Model
from pyspark.ml.linalg import Vectors, DenseVector, SparseVector, VectorUDT, Matrices, DenseMatrix
from pyspark.ml.functions import vector_to_array, array_to_vector
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.ml.param.shared import HasInputCol, HasOutputCol
from pyspark.ml.util import DefaultParamsReadable, DefaultParamsWritable
from pyspark.ml.feature import *
from pyspark.ml.classification import *
from pyspark.ml.regression import *
from pyspark.ml.clustering import *
from pyspark.ml.evaluation import *
from pyspark.ml.tuning import *
def limpio(s): return re.sub(r"default: -?\d{6,}", "default: AZAR", re.sub(r"calling o\d+\.\w+", "calling o", re.sub(r"_[0-9a-f]{12}(?![0-9a-f])|/0x[0-9a-f]+", "", re.sub(r"np\.(?:float|int)\d+\(([^()]*)\)", r"\1", str(s)))))
def T(n, f):
    try: x = f(); print(n, "=>", limpio(x if not isinstance(x, str) else x))
    except Exception as e: print(n, "!!", type(e).__name__, limpio(e).split("SQLSTATE")[0].split("JVM stacktrace")[0].split("\n\tat ")[0].strip()[:700])
def r6(x, n=6):
    if isinstance(x, float): return round(float(x), n) + 0.0
    if isinstance(x, (list, tuple)): return [r6(y, n) for y in x]
    if hasattr(x, "toArray"): return r6([float(y) for y in x.toArray().ravel()], n)
    return x
def tabla(d, n=20): d.show(n, truncate=False)
def prestamos(n=160, s=34):
    a = random.Random(s); sal = []
    for i in range(n):
        ing = round(a.uniform(900, 4200), 2); deuda = round(a.uniform(0, 0.9), 3); ant = a.randint(0, 25); tipo = a.choice(["fijo", "temporal", "autónomo"])
        x = -1.2 - 0.0009 * (ing - 2000) + 4.0 * (deuda - 0.4) - 0.06 * ant + {"fijo": -0.6, "temporal": 0.7, "autónomo": 0.2}[tipo] + a.gauss(0, 0.8)
        sal.append((i, ing, deuda, ant, tipo, 1 if x > 0 else 0))
    return sal
'''
_V = _F + r'''mv = spark.createDataFrame([(1, "nómina", 1200.5, 30, None), (2, "recibo", -80.0, 45, 0.5), (3, "nómina", 1500.0, 28, 0.0), (4, "bizum", -20.0, 28, 0.25), (5, "recibo", -60.25, 61, 1.0), (6, "nómina", 990.0, 33, None)], "id INT, tipo STRING, importe DOUBLE, edad INT, uso DOUBLE")
vv = spark.createDataFrame([(1, Vectors.dense([1.0, 20000000.0, 1e-5])), (2, Vectors.sparse(3, [1], [2.0]))], ["id", "v"])
si = StringIndexer(inputCol="tipo", outputCol="tipo_n"); im = si.fit(mv); con_n = im.transform(mv); nuevo = spark.createDataFrame([(1, "nómina"), (2, "cripto"), (3, None)], "id INT, tipo STRING").coalesce(1)
'''
_M = _F + r'''pr = spark.createDataFrame(prestamos(), "id INT, ingresos DOUBLE, deuda DOUBLE, antiguedad INT, contrato STRING, impago INT").cache(); pr.count()
num = VectorAssembler(inputCols=["ingresos", "deuda", "antiguedad"], outputCol="features").transform(pr); lin = VectorAssembler(inputCols=["deuda", "antiguedad", "impago"], outputCol="f").transform(pr)
cat = VectorAssembler(inputCols=["ingresos", "deuda", "antiguedad", "c"], outputCol="features").transform(StringIndexer(inputCol="contrato", outputCol="c").fit(pr).transform(pr)).withColumn("y", F.col("ingresos") * 0.1 + F.col("deuda") * 100).cache(); cat.count()
def pinta(m, d, n=5, cols=("rawPrediction", "probability", "prediction")): return "".join("\n  " + str([r6(x[c]) for c in cols]) for x in m.transform(d).orderBy("id").limit(n).collect())
def arbol(C, l, d=None, **q):
    m = C(labelCol=l, **q).fit(d or cat); s = [repr(m), r6(m.featureImportances), type(m.featureImportances).__name__, m.numFeatures] + ([m.depth, m.numNodes] if hasattr(m, "depth") else [m.getNumTrees, m.totalNumNodes, r6(m.treeWeights), [t.numNodes for t in m.trees]])
    return f"{s}\n{re.sub(r'-?[0-9]+[.][0-9]{7,}(E-?[0-9]+)?', lambda x: str(round(float(x[0]), 7)), m.toDebugString)[:1500]}{pinta(m, d or cat, 5, ('rawPrediction', 'probability', 'prediction') if 'Classif' in C.__name__ else ('prediction',))}"
'''
CASOS_ML = {
"b34_potencia": r'''x = spark.createDataFrame([(1, 2.0), (3, None), (-2, 0.5)], "a INT, b DOUBLE").select(F.col("a") ** 2, F.col("b") ** F.col("a"), 2 ** F.col("a"), (F.col("a") - 1.5) ** 2); x.show(); x.printSchema()''',
"b34_vectores": _V + r'''T("repr", lambda: (Vectors.dense([1.0, 2, 0]), Vectors.sparse(4, [1, 3], [2.0, 1e-5]), Vectors.sparse(4, {1: 2.0}), str(Vectors.dense(1.0, 2.5)), str(Vectors.sparse(4, [1], [2.0]))))
T("cuentas", lambda: (Vectors.dense([1, 2]).dot(Vectors.dense([3, 4])), Vectors.sparse(3, [0], [2.0]).toArray().tolist(), Vectors.dense([1, 2, 0]).numNonzeros(), len(Vectors.dense([1, 2])), Vectors.squared_distance(Vectors.dense([1, 2]), Vectors.dense([3, 5])), Vectors.dense([3, 4]).norm(2), Vectors.dense([1, 0]) == Vectors.sparse(2, [0], [1.0]), list(Vectors.dense([1, 2])), Vectors.dense([1, 2]).values, Vectors.zeros(2)))
T("mas", lambda: (Vectors.dense([1, 2]) + Vectors.dense([1, 2]), Vectors.dense([1, 2]) * 2, Vectors.dense([1, 2]) / 2, Vectors.sparse(3, [0], [2.0])[2], hash(Vectors.dense([1, 2])))); T("fuera", lambda: Vectors.sparse(2, [3], [1.0])); T("texto", lambda: Vectors.dense(["a"]))
vv.printSchema(); vv.show(); tabla(vv); print(vv.dtypes, vv.schema, vv.collect()); T("distintos", lambda: vv.select("v").distinct().count()); T("v[0]", lambda: vv.select(vv.v[0]).show()); T("v.values", lambda: vv.select("v.values").show()); T("texto", lambda: tabla(vv.select(F.col("v").cast("string"))))
shutil.rmtree("vcsv", ignore_errors=True); T("csv", lambda: vv.write.csv("vcsv")); vv.write.mode("overwrite").parquet("vpq"); spark.read.parquet("vpq").printSchema(); spark.read.parquet("vpq").orderBy("id").show()
tabla(vv.select("id", vector_to_array("v"))); vv.select(vector_to_array("v").alias("a"), vector_to_array("v", dtype="float32").alias("b")).printSchema(); vv.select(vector_to_array("v")[1].alias("b")).show(); T("lista mal", lambda: mv.select(vector_to_array("tipo")).show())
mv.select(array_to_vector(F.array("importe", "uso")).alias("x")).printSchema(); tabla(vv.select(array_to_vector(vector_to_array("v")).alias("x")))''',
"b34_indices": _V + r'''print(im.labels, im.labelsArray, con_n.schema["tipo_n"].metadata, con_n.schema["tipo_n"].nullable, limpio(im), limpio(si), si.uid[:14], len(si.uid)); tabla(con_n); con_n.printSchema()
T("nuevo", lambda: tabla(im.transform(nuevo))); T("nuevo sin nulo", lambda: tabla(im.transform(nuevo.where("id < 3")))); T("nulo", lambda: tabla(im.transform(nuevo.where("id <> 2")))); T("keep", lambda: tabla(im.copy().setHandleInvalid("keep").transform(nuevo))); T("skip", lambda: tabla(StringIndexer(inputCol="tipo", outputCol="n", handleInvalid="skip").fit(mv).transform(nuevo)))
for o in ("frequencyAsc", "alphabetAsc", "alphabetDesc"): T(o, lambda: StringIndexer(inputCol="tipo", outputCol="n", stringOrderType=o).fit(mv).labels)
T("numeros", lambda: (StringIndexer(inputCol="edad", outputCol="n").fit(mv).labels, StringIndexer(inputCol="importe", outputCol="n").fit(mv).labels)); vs = StringIndexer(inputCols=["tipo", "edad"], outputCols=["a", "b"]).fit(mv); print(vs.labelsArray); tabla(vs.transform(mv))
T("no existe", lambda: StringIndexer(inputCol="x", outputCol="n").fit(mv)); T("ya esta", lambda: StringIndexer(inputCol="tipo", outputCol="edad").fit(mv)); T("mal valor", lambda: StringIndexer(inputCol="tipo", outputCol="n", handleInvalid="x").fit(mv)); T("sin nombre", lambda: StringIndexer("tipo", "n")); T("numero", lambda: StringIndexer(inputCol=3, outputCol="n")); T("otro nombre", lambda: StringIndexer(entrada="n")); T("sin fit", lambda: si.transform(mv))
T("vuelta", lambda: tabla(IndexToString(inputCol="tipo_n", outputCol="t2").transform(con_n))); T("vuelta sin", lambda: tabla(IndexToString(inputCol="edad", outputCol="t2").transform(mv)))
ohe = OneHotEncoder(inputCols=["tipo_n"], outputCols=["tipo_v"]); oh = ohe.fit(con_n); z = oh.transform(con_n); tabla(z); z.printSchema(); print(oh.categorySizes, z.schema["tipo_v"].metadata)
z = OneHotEncoder(inputCol="tipo_n", outputCol="w", dropLast=False).fit(con_n).transform(con_n); tabla(z); print(z.schema["w"].metadata); T("texto", lambda: OneHotEncoder(inputCol="tipo", outputCol="w").fit(con_n))
T("nunca visto", lambda: tabla(oh.transform(con_n.select(F.lit(7.0).alias("tipo_n"))))); T("keep", lambda: tabla(OneHotEncoder(inputCol="tipo_n", outputCol="w", handleInvalid="keep").fit(con_n).transform(con_n.select(F.lit(7.0).alias("tipo_n")))))
print(limpio(si.explainParams()), si.getInputCol(), si.getOutputCol(), si.getHandleInvalid(), [p.name for p in si.params], limpio(repr(si.inputCol)), limpio(si.inputCol), si.isSet("inputCol"), si.isDefined("inputCols"), si.hasParam("zzz"))''',
"b34_preparar": _V + r'''z = OneHotEncoder(inputCols=["tipo_n"], outputCols=["tipo_v"]).fit(con_n).transform(con_n); va = VectorAssembler(inputCols=["importe", "edad", "tipo_v", "tipo_n"], outputCol="features"); a = va.transform(z); tabla(a.select("id", "features")); print(a.schema["features"].metadata, limpio(va)); a.printSchema()
T("nulo", lambda: VectorAssembler(inputCols=["uso"], outputCol="f").transform(mv).show()); T("nulo sin mirar", lambda: VectorAssembler(inputCols=["uso"], outputCol="f").transform(mv).select("id").count())
for h in ("keep", "skip"): T(h, lambda: VectorAssembler(inputCols=["uso", "edad"], outputCol="f", handleInvalid=h).transform(mv).show())
T("texto", lambda: VectorAssembler(inputCols=["tipo", "edad"], outputCol="f").transform(mv)); T("no existe", lambda: VectorAssembler(inputCols=["xx", "edad"], outputCol="f").transform(mv)); T("ya esta", lambda: VectorAssembler(inputCols=["edad"], outputCol="id").transform(mv)); T("nan", lambda: VectorAssembler(inputCols=["n"], outputCol="f").transform(mv.select(F.lit(float("nan")).alias("n"))).show()); T("sin lista", lambda: VectorAssembler(inputCols="edad", outputCol="id"))
b = VectorAssembler(inputCols=["importe", "edad"], outputCol="f").transform(mv)
for q in ({}, {"withMean": True}, {"withMean": True, "withStd": False}): k = StandardScaler(inputCol="f", outputCol="s", **q).fit(b); print(r6(k.mean), r6(k.std), limpio(k), k.transform(b).schema["s"].metadata, [r6(x.s) for x in k.transform(b).collect()])
T("escala mal", lambda: StandardScaler(inputCol="edad", outputCol="s").fit(b)); T("escala nada", lambda: StandardScaler(inputCol="nada", outputCol="s").fit(b)); k = MinMaxScaler(inputCol="f", outputCol="s").fit(b); print(r6(k.originalMin), r6(k.originalMax), [r6(x.s) for x in k.transform(b).collect()])
for s in ("mean", "median", "mode"): k = Imputer(inputCols=["uso", "edad"], outputCols=["u2", "e2"], strategy=s).fit(mv); k.surrogateDF.show(); k.transform(mv).show()
T("todo nulo", lambda: Imputer(inputCol="uso", outputCol="u2").fit(mv.where("id = 1"))); T("rellenar texto", lambda: Imputer(inputCol="tipo", outputCol="u2").fit(mv)); bk = Bucketizer(splits=[0, 30, 45, float("inf")], inputCol="edad", outputCol="tramo"); bk.transform(mv).show(); print(bk.transform(mv).schema["tramo"].metadata)
T("tramo fuera", lambda: Bucketizer(splits=[0, 30, 45], inputCol="edad", outputCol="tramo").transform(mv).show()); T("tramo nulo", lambda: Bucketizer(splits=[0, 0.3, 2], inputCol="uso", outputCol="tramo").transform(mv).show()); T("pocos", lambda: Bucketizer(splits=[0, 30], inputCol="edad", outputCol="tramo").transform(mv))
k = QuantileDiscretizer(numBuckets=3, inputCol="edad", outputCol="t").fit(mv); print(type(k).__name__, k.getSplits()); k.transform(mv).show(); SQLTransformer(statement="SELECT *, round(importe / edad, 3) AS r FROM __THIS__ WHERE edad > 30").transform(mv).show(); Binarizer(threshold=30.0, inputCol="edad", outputCol="t").transform(mv).show(); VectorSlicer(inputCol="features", outputCol="g", indices=[1, 2]).transform(a.select("features")).show()''',
"b34_regresion": _M + r'''for q in ({}, {"regParam": 0.3}, {"regParam": 0.3, "elasticNetParam": 0.5}, {"regParam": 5.0, "elasticNetParam": 1.0}, {"fitIntercept": False}, {"solver": "l-bfgs"}, {"standardization": False, "regParam": 0.1}):
    m = LinearRegression(featuresCol="f", labelCol="ingresos", **q).fit(lin); s = m.summary; print(q, limpio(m), r6(m.coefficients), r6(m.intercept), r6(s.rootMeanSquaredError), r6(s.r2), r6(s.meanAbsoluteError), s.totalIterations, r6(s.objectiveHistory), r6(s.r2adj), r6(s.explainedVariance, 3), r6(s.meanSquaredError, 3), s.numInstances, s.degreesOfFreedom, r6(s.devianceResiduals), r6(m.predict(Vectors.dense([0.5, 3, 1]))), m.numFeatures, m.scale)
m = LinearRegression(featuresCol="f", labelCol="ingresos").fit(lin); s = m.summary; print(r6(s.pValues), r6(s.tValues), r6(s.coefficientStandardErrors)); s.predictions.printSchema(); s.residuals.select(F.round("residuals", 4)).show(3); e = m.evaluate(lin.where("id < 50")); print(type(e).__name__, r6(e.r2), r6(e.rootMeanSquaredError))
p = m.transform(lin); print([(k, r6(RegressionEvaluator(labelCol="ingresos", metricName=k).evaluate(p), 4)) for k in ("rmse", "mse", "r2", "mae", "var")], RegressionEvaluator().isLargerBetter(), RegressionEvaluator(metricName="r2").isLargerBetter())''',
"b34_logistica": _M + r'''for q in ({}, {"regParam": 0.1}, {"regParam": 0.1, "elasticNetParam": 0.5}, {"regParam": 0.05, "elasticNetParam": 1.0}, {"fitIntercept": False}, {"standardization": False, "regParam": 0.1}, {"maxIter": 3}, {"threshold": 0.2}):
    m = LogisticRegression(labelCol="impago", **q).fit(num); s = m.summary; print(q, limpio(m), type(m.coefficients).__name__, r6(m.coefficients), r6(m.intercept), m.numClasses, m.numFeatures, s.totalIterations, r6(s.objectiveHistory), r6(s.accuracy), r6(s.areaUnderROC), r6(s.precisionByLabel), r6(s.recallByLabel), r6(s.fMeasureByLabel()), r6(s.weightedPrecision), s.labels, type(s).__name__, m.getThreshold(), pinta(m, num))
m = LogisticRegression(labelCol="impago").fit(num); s = m.summary; print([[r6(x[0], 5), r6(x[1], 5)] for d in (s.roc, s.pr, s.fMeasureByThreshold, s.precisionByThreshold, s.recallByThreshold) for x in d.limit(4).collect()]); print(s.roc.columns, s.pr.columns, s.fMeasureByThreshold.columns); s.predictions.printSchema(); e = m.evaluate(num.where("id < 60")); print(type(e).__name__, r6(e.areaUnderROC), r6(e.accuracy), r6(e.falsePositiveRateByLabel), r6(e.truePositiveRateByLabel))
x = Vectors.dense([1000, 0.8, 1]); print(r6(m.predictProbability(x)), m.predict(x), r6(m.predictRaw(x))); m.setThreshold(0.1); print(sorted(map(tuple, m.transform(num).groupBy("prediction").count().collect())), {c: m.transform(num).schema[c].metadata for c in ("rawPrediction", "probability", "prediction")})
m = LogisticRegression(labelCol="impago", weightCol="p").fit(num.withColumn("p", F.when(F.col("impago") == 1, 3.0).otherwise(1.0))); print(r6(m.coefficients), r6(m.intercept)); p = m.transform(num)
print([r6(BinaryClassificationEvaluator(labelCol="impago", metricName=k, rawPredictionCol=c).evaluate(p)) for k in ("areaUnderROC", "areaUnderPR") for c in ("rawPrediction", "probability", "prediction")])
for n in (2, 4, 5): x = spark.createDataFrame([(1.0, Vectors.dense([1.0] * n)), (1.0, Vectors.dense([2.0] * n))], ["label", "features"]); m = LogisticRegression().fit(x); print(m.coefficients, m.intercept)''',
"b34_arboles": _M + r'''for q in ({}, {"maxDepth": 3}, {"maxDepth": 2, "impurity": "entropy"}, {"minInstancesPerNode": 20}, {"maxBins": 8}, {"maxDepth": 0}): T(q, lambda: arbol(DecisionTreeClassifier, "impago", **q))
for q in ({"maxDepth": 3}, {"minInfoGain": 0.5}): T(q, lambda: arbol(DecisionTreeRegressor, "y", **q))
m = DecisionTreeClassifier(labelCol="impago", maxDepth=3, leafCol="hoja").fit(cat); print(m.transform(cat).dtypes[-1], [x.hoja for x in m.transform(cat).orderBy("id").limit(12).collect()]); m = DecisionTreeRegressor(labelCol="y", maxDepth=2, varianceCol="va").fit(cat); print(r6([x.va for x in m.transform(cat).orderBy("id").limit(5).collect()], 4)); T("pocos tramos", lambda: DecisionTreeClassifier(labelCol="impago", maxBins=2).fit(cat))''',
"b34_bosques": _M + r'''for q in ({"numTrees": 20}, {"numTrees": 5, "maxDepth": 3}, {"numTrees": 5, "maxDepth": 3, "subsamplingRate": 0.5}, {"numTrees": 4, "maxDepth": 3, "featureSubsetStrategy": "all"}): T(q, lambda: arbol(RandomForestClassifier, "impago", seed=7, **q))
T("numeros", lambda: arbol(RandomForestRegressor, "y", seed=7, numTrees=5, maxDepth=3))''',
"b34_refuerzo": _M + r'''for q in ({"maxIter": 5}, {"maxIter": 5, "maxDepth": 2, "stepSize": 0.3, "subsamplingRate": 0.7}): T(q, lambda: arbol(GBTClassifier, "impago", seed=7, **q))
for q in ({"maxIter": 4, "maxDepth": 3}, {"maxIter": 3, "maxDepth": 3, "lossType": "absolute"}): T(q, lambda: arbol(GBTRegressor, "y", seed=7, **q))''',
"b34_tres_clases": _M + r'''d = num.withColumn("tres", F.when(F.col("ingresos") < 1800, 0).when(F.col("deuda") < 0.4, 1).otherwise(2)); T("arbol", lambda: arbol(DecisionTreeClassifier, "tres", d, maxDepth=3)); T("bosque", lambda: arbol(RandomForestClassifier, "tres", d, maxDepth=3, seed=3, numTrees=3))
m = LogisticRegression(labelCol="tres", regParam=0.05).fit(d); print(m.numClasses, r6(m.coefficientMatrix), r6(m.interceptVector), m.summary.totalIterations, pinta(m, d)); T("coeficientes", lambda: m.coefficients); p = m.transform(d)
for k in ("f1", "accuracy", "weightedPrecision", "weightedRecall", "weightedTruePositiveRate", "weightedFalsePositiveRate", "weightedFMeasure", "truePositiveRateByLabel", "falsePositiveRateByLabel", "precisionByLabel", "recallByLabel", "fMeasureByLabel", "logLoss", "hammingLoss"): print(k, r6(MulticlassClassificationEvaluator(labelCol="tres", metricName=k, metricLabel=1.0).evaluate(p)))''',
"b34_grupos": _M + r'''for q in ({"k": 3, "seed": 1}, {"k": 2, "seed": 5}, {"k": 4, "seed": 9, "maxIter": 3}, {"k": 3, "seed": 1, "initMode": "random"}, {"k": 3, "seed": 1, "distanceMeasure": "cosine"}):
    d = StandardScaler(inputCol="features", outputCol="s", withMean="cosine" not in str(q)).fit(num).transform(num); m = KMeans(featuresCol="s", **q).fit(d); s = m.summary; p = m.transform(d)
    print(q, limpio(m), [r6([float(y) for y in x]) for x in m.clusterCenters()], s.clusterSizes, r6(s.trainingCost), s.numIter, s.k, [x.prediction for x in p.orderBy("id").limit(20).collect()], p.schema["prediction"], s.predictions.columns, m.predict(Vectors.dense([0, 0, 1])), [r6(ClusteringEvaluator(featuresCol="s", distanceMeasure=w).evaluate(p)) for w in ("squaredEuclidean", "cosine")])
T("k 1", lambda: KMeans(k=1).fit(num))''',
"b34_ajustar": _M + r'''lr = LogisticRegression(labelCol="impago"); pi = Pipeline(stages=[StringIndexer(inputCol="contrato", outputCol="c"), VectorAssembler(inputCols=["ingresos", "deuda", "antiguedad", "c"], outputCol="features"), lr]); a, b = pr.randomSplit([0.75, 0.25], seed=11); print(a.count(), b.count())
m = pi.fit(a); print([type(x).__name__ for x in m.stages], limpio(m), limpio(pi), len(pi.getStages())); g = ParamGridBuilder().addGrid(lr.regParam, [0.0, 0.1, 1.0]).addGrid(lr.maxIter, [5, 50]).build(); print(len(g), [sorted((k.name, v) for k, v in x.items()) for x in g])
ev = BinaryClassificationEvaluator(labelCol="impago"); cv = CrossValidator(estimator=pi, estimatorParamMaps=g, evaluator=ev, numFolds=3, seed=5).fit(a); print(r6(cv.avgMetrics), r6(cv.stdMetrics), type(cv.bestModel).__name__, cv.bestModel.stages[-1].getRegParam(), cv.bestModel.stages[-1].getMaxIter(), r6(ev.evaluate(cv.transform(b))), len(cv.subModels or []), limpio(cv))
tv = TrainValidationSplit(estimator=pi, estimatorParamMaps=g, evaluator=ev, trainRatio=0.7, seed=5).fit(a); print(r6(tv.validationMetrics), tv.bestModel.stages[-1].getRegParam()); cv.write().overwrite().save("cvm"); q = CrossValidatorModel.load("cvm"); print(r6(q.avgMetrics), type(q.bestModel).__name__, r6(ev.evaluate(q.transform(b))))
print(lr.fit(num, {lr.regParam: 0.5}).getRegParam(), [m.getRegParam() for m in lr.fit(num, [{lr.regParam: 0.5}, {lr.regParam: 0.1}])], lr.getRegParam())
print(LogisticRegression().getMaxIter(), RandomForestClassifier().getNumTrees(), RandomForestClassifier().getMaxDepth(), GBTClassifier().getMaxIter(), KMeans().getK(), LogisticRegression().getThreshold(), DecisionTreeClassifier().getMaxBins(), CrossValidator().getNumFolds())
for e in (LogisticRegression(), RandomForestClassifier(seed=1), KMeans(seed=1), LinearRegression(), GBTClassifier(seed=1), CrossValidator(seed=1)): print(limpio(e.explainParams()))''',
"b34_guardar": _M + r'''def ida(m, d, *cols):
    m.write().overwrite().save("guardado"); q = type(m).load("guardado"); f = lambda x: [r6([y[c] for c in cols]) for y in x.transform(d).orderBy("id").limit(6).collect()]; return type(q).__name__, q.uid == m.uid, f(m) == f(q), f(q)[0]
T("arbol", lambda: ida(DecisionTreeClassifier(labelCol="impago", maxDepth=3).fit(cat), cat, "probability")); T("bosque", lambda: ida(RandomForestClassifier(labelCol="impago", numTrees=3, seed=1).fit(cat), cat, "probability")); T("refuerzo", lambda: ida(GBTRegressor(labelCol="y", maxIter=3, seed=1).fit(cat), cat, "prediction")); T("grupos", lambda: ida(KMeans(k=3, seed=1).fit(num), num, "prediction")); T("lineal", lambda: ida(LinearRegression(featuresCol="f", labelCol="ingresos").fit(lin), lin, "prediction")); T("logistica", lambda: ida(LogisticRegression(labelCol="impago").fit(num), num, "probability"))
T("escala", lambda: ida(StandardScaler(inputCol="features", outputCol="s").fit(num), num, "s")); T("rellena", lambda: ida(Imputer(inputCol="deuda", outputCol="s").fit(num), num, "s"))
m = Pipeline(stages=[StringIndexer(inputCol="contrato", outputCol="c"), VectorAssembler(inputCols=["ingresos", "deuda", "antiguedad", "c"], outputCol="features"), LogisticRegression(labelCol="impago")]).fit(pr); shutil.rmtree("mod", ignore_errors=True); m.save("mod"); q = PipelineModel.load("mod"); print([type(x).__name__ for x in q.stages], q.stages[0].labels, r6(q.stages[-1].coefficients), q.stages[-1].hasSummary, m.stages[-1].hasSummary)
print(sorted(re.sub(r"_[0-9a-f]{12}", "", x) for x in os.listdir("mod/stages")), sorted(x for x in os.listdir("mod") if x[0] != "."))
T("dos veces", lambda: LogisticRegression().save("mod")); T("no existe", lambda: PipelineModel.load("noexiste")); T("otra clase", lambda: LogisticRegression.load("mod")); T("sin entrenar", lambda: (LogisticRegression(regParam=0.3).write().overwrite().save("lr"), LogisticRegression.load("lr").getRegParam())[1]); T("resumen", lambda: q.stages[-1].summary)''',
"b34_errores": _M + r'''T("nulo", lambda: LogisticRegression(labelCol="x").fit(num.withColumn("x", F.when(F.col("id") > 3, 1.0)))); T("tres", lambda: GBTClassifier(labelCol="antiguedad").fit(num)); T("texto", lambda: LogisticRegression(labelCol="contrato").fit(num)); T("sin etiqueta", lambda: LogisticRegression().fit(num)); T("sin variables", lambda: LogisticRegression(labelCol="impago").fit(pr)); T("variable suelta", lambda: LogisticRegression(labelCol="impago", featuresCol="deuda").fit(pr)); T("vacio", lambda: LogisticRegression(labelCol="impago").fit(num.where("id < 0")))
T("mal tipo", lambda: LogisticRegression(regParam="mucho")); T("negativo", lambda: LogisticRegression(regParam=-1.0, labelCol="impago").fit(num)); m = LogisticRegression(labelCol="impago").fit(num); T("ya existe", lambda: m.transform(m.transform(num))); T("otro tamaño", lambda: m.transform(cat.select("id", "features")).collect()); T("evaluar sin", lambda: BinaryClassificationEvaluator(labelCol="impago").evaluate(num)); T("medida", lambda: BinaryClassificationEvaluator(metricName="exactitud"))''',
"b34_propio": _M + r'''class Logaritmo(Transformer, HasInputCol, HasOutputCol, DefaultParamsReadable, DefaultParamsWritable):
    mas = Param(Params._dummy(), "mas", "lo que se suma antes", typeConverter=TypeConverters.toFloat)
    @keyword_only
    def __init__(self, inputCol=None, outputCol=None, mas=1.0): super().__init__(); self._setDefault(mas=1.0); self._set(**self._input_kwargs)
    def getMas(self): return self.getOrDefault(self.mas)
    def _transform(self, d): return d.withColumn(self.getOutputCol(), F.log(F.col(self.getInputCol()) + self.getMas()))
t = Logaritmo(inputCol="ingresos", outputCol="lg"); print(t.getMas(), limpio(t), limpio(t.explainParams()), t.hasParam("mas")); t.transform(pr).select("id", F.round("lg", 5)).show(3); print(t.transform(pr, {t.mas: 100.0}).select(F.round("lg", 5)).first(), t.copy({t.mas: 2.0}).getMas(), t.getMas())
m = Pipeline(stages=[t, VectorAssembler(inputCols=["lg", "deuda"], outputCol="features"), LogisticRegression(labelCol="impago")]).fit(pr); print(r6(m.stages[-1].coefficients)); t.write().overwrite().save("propio"); T("sin entrada", lambda: Logaritmo(entrada="x")); T("posicion", lambda: Logaritmo("x"))
class Doble(UnaryTransformer):
    def createTransformFunc(self): return lambda x: x * 2
    def outputDataType(self): return DoubleType()
    def validateInputType(self, t):
        if t != DoubleType(): raise TypeError("solo decimales")
d = Doble().setInputCol("deuda").setOutputCol("doble"); d.transform(pr).select("deuda", "doble").show(2); T("entero", lambda: d.copy().setInputCol("id").transform(pr))
class Centra(Estimator):
    def _fit(self, x): m = Centrada(); m.media = x.agg(F.avg("ingresos")).first()[0]; return m
class Centrada(Model):
    def _transform(self, x): return x.withColumn("ic", F.round(F.col("ingresos") - self.media, 3))
Pipeline(stages=[Centra()]).fit(pr).transform(pr).select("ic").show(2)
class Sinsuper(Transformer, HasInputCol):
    def _transform(self, d): return d
T("guardar sin mezcla", lambda: Pipeline(stages=[Sinsuper()]).fit(pr).write().overwrite().save("nose"))''',
"b34_reparto": r'''for n in (3, 10, 90, 250, 5000):          # el azar va por particiones: si se reparte de otra forma, sale otro modelo
    d = spark.createDataFrame([(i,) for i in range(n)], "id INT"); print(n, [len(x) for x in d.rdd.glom().collect()], [len(x) for x in spark.range(n).rdd.glom().collect()], [len(x) for x in sc.parallelize(range(n)).glom().collect()])''',
}
