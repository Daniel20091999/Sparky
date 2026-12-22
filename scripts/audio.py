"""Genera la voz de los vídeos con edge-tts.

Uso: python scripts/audio.py [b01-l01 ...]     (sin argumentos: todas)
Por lección crea public/audio/<id>.mp3 y <id>.json con los tiempos.
Solo regenera las lecciones cuyo guion ha cambiado.
"""
import asyncio, hashlib, json, pathlib, re, subprocess, sys, tempfile
import edge_tts, yaml

RAIZ = pathlib.Path(__file__).resolve().parent.parent
SALIDA = RAIZ / "public" / "audio"
VOZ, PAUSA_PASO, PAUSA_ESCENA = "es-ES-AlvaroNeural", 0.35, 0.8
HZ = 24000
# Cómo debe pronunciarse lo que la voz española lee mal. Los subtítulos usan el texto original.
FONETICA = {"PySpark": "Pai Spark", "Sparky": "Esparki", "SparkSession": "Spark Seshon", "DataFrames": "Deita Freims",
            "DataFrame": "Deita Freim", "MapReduce": "Map Ridius", "Databricks": "Deitabriks", "Hadoop": "Jadup",
            "Python": "Páiton", "Berkeley": "Bérkli", "Apache": "Apachi", "AMPLab": "Amp Lab", "YARN": "Yarn",
            "Kubernetes": "Kubernetis", "driver": "dráiver", "executors": "exekiútors", "executor": "exekiútor",
            "appName": "ap neim", "getOrCreate": "get or crieit", "createDataFrame": "crieit deita freim",
            "printSchema": "print eskima", "collect": "colect", "count": "caunt", "show": "shou", "cache": "cash",
            "nullable": "nálabol", "true": "tru", "NULL": "nul", "None": "nan", "job": "yob", "reduce": "ridius",
            "Matei": "Matéi", "Scala": "Escala", "string": "estring", "double": "dábol", "Google": "Gúguel",
            "Streaming": "Estrímin", "streaming": "estrímin", "Java": "Yava", "JAVA HOME": "Yava jóum", "Windows": "Güíndous", "main": "mein",
            "spark submit": "Spark sábmit", "Core": "Cor", "master": "máster",
            "return": "ritárn", "append": "apénd", "copy": "copi", "while": "uáil", "else": "els", "try": "trai", "except": "eksépt",
            "import": "ímport", "datetime": "deit taim", "date": "deit", "collections": "colékshons", "random": "rándom",
            "round": "ráund", "math": "maz",
            "withColumn": "uiz cólum", "WithColumn": "Uiz cólum", "withColumns": "uiz cólums", "withColumnRenamed": "uiz cólum rinéimd",
            "WithColumnRenamed": "Uiz cólum rinéimd", "withColumnsRenamed": "uiz cólums rinéimd", "toDF": "tu de efe", "ToDF": "Tu de efe",
            "StructType": "Strákt Taip", "StructField": "Strákt Fild", "IntegerType": "Íntiyer Taip", "types": "taips", "DDL": "de de ele",
            "Row": "Róu", "range": "réinch", "transform": "transfórm", "bigint": "big int", "not null": "not nul", "False": "fols",
            "missing attributes": "mísing átribiuts", "selectExpr": "seléct expr",
            "where": "uér", "isin": "is in", "between": "bituín", "like": "laik", "ilike": "ai laik", "rlike": "erre laik",
            "when": "uén", "When": "Uén", "otherwise": "óder uáis", "Otherwise": "Óder uáis", "order by": "órder bai", "Order by": "Órder bai",
            "limit": "límit", "Limit": "Límit", "distinct": "distínct", "Distinct": "Distínct", "drop duplicates": "drop dúplikeits",
            "sample": "sámpol", "Sample": "Sámpol", "random split": "rándom split",
            "NaN": "nan", "Null": "nul", "coalesce": "coalés", "Coalesce": "Coalés", "nvl": "ene uve ele", "null if": "nul if",
            "is null": "is nul", "isNull": "is nul", "drop na": "drop ene a", "Drop na": "Drop ene a", "Fill na": "Fil ene a",
            "replace": "ripléis", "try divide": "trai diváid", "Try divide": "Trai diváid", "max by": "max bai", "Max by": "Max bai",
            "how": "jau", "all": "ol", "count if": "caunt if", "Count": "Caunt",
            "upper": "áper", "lower": "lóuer", "trim": "trim", "length": "lenz", "substring": "sabstring", "Substring": "Sabstring", "el pad": "ele pad",
            "concat ws": "concat uve doble ese", "Concat ws": "Concat uve doble ese", "split": "split", "split part": "split part", "Split": "Split",
            "get": "guet", "explode": "eksplóud", "collect list": "colect list", "Replace": "Ripléis", "Translate": "Transléit", "translate": "transléit",
            "Mask": "Mask", "Overlay": "Óuverlei", "Levenshtein": "Lévenstain", "regexp extract": "régueks ekstrákt", "regexp replace": "régueks ripléis",
            "regexp count": "régueks caunt", "Excel": "Éksel", "bizum": "bísum",
            "timestamp": "táimstamp", "to date": "tu deit", "To date": "Tu deit", "to timestamp": "tu táimstamp", "try to date": "trai tu deit",
            "date format": "deit fórmat", "date add": "deit ad", "Date add": "Deit ad", "date sub": "deit sab", "date diff": "deit dif", "Date diff": "Deit dif",
            "add months": "ad monz", "Add months": "Ad monz", "months between": "monz bituín", "trunc": "tranc", "Trunc": "Tranc", "date trunc": "deit tranc",
            "month": "monz", "last day": "last dei", "Last day": "Last dei", "next day": "next dei", "Next day": "Next dei", "weekday": "uíkdei",
            "sequence": "síkuens", "size": "sais", "lambda": "lámda", "UTC": "u te ce",
            "Double": "Dábol", "Round": "Ráund", "Bround": "Bi ráund", "bround": "bi ráund", "Ceil": "Sil", "ceil": "sil",
            "Floor": "Flor", "floor": "flor", "Try cast": "Trai cast", "try cast": "trai cast", "ANSI": "Ansi",
            "group by": "grup bai", "Group by": "Grup bai", "agg": "ag", "Agg": "Ag", "shuffle": "sháfol", "sum": "sam", "Sum": "Sam",
            "count distinct": "caunt distínct", "Count distinct": "Caunt distínct", "Approx count distinct": "Aprox caunt distínct",
            "Count if": "Caunt if", "Collect list": "Colect list", "collect set": "colect set", "Collect set": "Colect set",
            "Sort array": "Sort arréi", "Pivot": "Pívot", "pivot": "pívot", "Unpivot": "An pívot", "unpivot": "an pívot",
            "Rollup": "Rol ap", "rollup": "rol ap", "Cube": "Kiub", "cube": "kiub", "Grouping": "Grúping", "grouping sets": "grúping sets",
            "Percentile approx": "Persentáil aprox", "Percentile": "Persentáil", "Median": "Mídian", "describe": "discráib", "summary": "sámari",
            "join": "yóin", "Join": "Yóin", "joins": "yóins", "inner": "íner", "Inner": "Íner", "left": "léft", "Left": "Léft",
            "right": "ráit", "Right": "Ráit", "full": "ful", "Full": "Ful", "broadcast": "bródcast", "cross join": "cros yóin",
            "Cross join": "Cros yóin", "union": "iúnion", "Union": "Iúnion", "union by name": "iúnion bai néim",
            "allow missing columns": "alóu mísing cólums", "intersect": "ínterset", "Intersect": "Ínterset",
            "subtract": "sabtráct", "Subtract": "Sabtráct", "alias": "éilias", "eq null safe": "ec nul séif",
            "over": "óuver", "Over": "Óuver", "Window": "Uíndou", "partition by": "partíshon bai", "Partition by": "Partíshon bai",
            "row number": "róu námber", "Row number": "Róu námber", "dense rank": "dens rank", "Dense rank": "Dens rank", "percent rank": "persént rank",
            "ntile": "en táil", "lead": "lid", "Lead": "Lid", "rows between": "róus bituín", "Rows between": "Róus bituín",
            "range between": "réinch bituín", "Range between": "Réinch bituín", "unbounded preceding": "anbáunded prisíding",
            "unbounded following": "anbáunded fólouing", "current row": "cárrent róu", "ignore nulls": "ignór nuls", "unix date": "iúniks deit",
            "unix timestamp": "iúniks táimstamp",
            "select": "seléct", "Select": "Seléct", "Where": "Uér", "having": "jávin", "Having": "Jávin", "with": "uíz",
            "With": "Uíz", "window": "uíndou", "qualify": "cuálifai", "Qualify": "Cuálifai", "exists": "eksísts", "Exists": "Eksísts",
            "not exists": "not eksísts", "using": "iúsing", "Using": "Iúsing", "identifier": "aidéntifaier", "create or replace temp view": "crieit or ripléis temp viú", "Create or replace temp view": "Crieit or ripléis temp viú",
            "Create or replace": "Crieit or ripléis", "O'Neill": "Onil", "except all": "eksépt ol",
            "JSON": "Yéison", "json": "yéison", "Explode": "Eksplóud", "Posexplode": "Pos eksplóud", "posexplode": "pos eksplóud", "outer": "áuter",
            "Inline": "Ínlain", "inline": "ínlain", "struct": "strakt", "schema": "eskíma", "Schema": "Eskíma", "array": "arréi", "Array": "Arréi",
            "Aggregate": "Ágregueit", "aggregate": "ágregueit", "Transform": "Transfórm", "Filter": "Fílter", "filter": "fílter",
            "forall": "for ol", "key": "ki", "value": "váliu", "values": "válius", "map from entries": "map from éntris", "Map from entries": "Map from éntris",
            "Variant": "Váriant", "variant": "váriant", "Parse json": "Pars yéison", "parse json": "pars yéison", "get json object": "guet yéison óbyect",
            "Get json object": "Guet yéison óbyect", "From json": "From yéison", "To json": "Tu yéison", "to json": "tu yéison",
            "lateral view": "láteral viú", "field": "fild", "fields": "filds", "print schema": "print eskíma", "Print schema": "Print eskíma",
            "Header": "Jéder", "header": "jéder", "read": "rid", "write": "ráit", "encoding": "encóuding", "null value": "nul váliu", "Infer schema": "Infér eskíma",
            "enforce schema": "enfórs eskíma", "permissive": "permísiv", "drop malformed": "drop malfórmd", "fail fast": "féil fast", "Fail fast": "Féil fast",
            "corrupt record": "corrápt récord", "multi line": "multi láin", "Overwrite": "Óuver ráit", "overwrite": "óuver ráit", "ignore": "ignór",
            "success": "saksés", "metadata": "metadéita", "input file name": "ínput fáil néim",
            "Parquet": "Parqué", "parquet": "parqué", "ORC": "ork", "Partition overwrite mode": "Partíshon óuver ráit móud", "partition filters": "partíshon fílters",
            "repartition": "ripartíshon", "repartition by range": "ripartíshon bai réinch", "Bucket by": "Báket bai", "bucketed": "báketed", "Sort by": "Sort bai",
            "merge schema": "merch eskíma", "explain": "ekspléin", "pushed filters": "pusht fílters", "dynamic": "dainámic", "save as table": "séif as téibol", "table": "téibol",
            "exchange": "ekschéinch", "hash": "jash", "max records per file": "max récords per fáil", "Hive": "Jáiv"}
PATRON = re.compile(r"\b(" + "|".join(sorted(map(re.escape, FONETICA), key=len, reverse=True)) + r")\b")

def hablado(texto): return PATRON.sub(lambda m: FONETICA[m[1]], texto)


async def voz(texto, destino):
    for intento in range(4):
        try:
            cues, c = [], edge_tts.Communicate(hablado(texto), VOZ, boundary="SentenceBoundary")
            with open(destino, "wb") as f:
                async for t in c.stream():
                    if t["type"] == "audio": f.write(t["data"])
                    elif t["type"] == "SentenceBoundary": cues.append(t["offset"] / 1e7)
            return cues
        except Exception:
            if intento == 3: raise
            await asyncio.sleep(2 * (intento + 1))


def pcm(mp3):
    r = subprocess.run(["ffmpeg", "-v", "error", "-i", mp3, "-f", "s16le", "-ac", "1", "-ar", str(HZ), "-"],
                       capture_output=True, check=True).stdout
    return r


async def leccion(ruta, sem):
    d = yaml.safe_load(ruta.read_text(encoding="utf-8"))
    guion = [e["pasos"] for e in d["video"]]
    huella = hashlib.sha256(json.dumps([VOZ, [[hablado(t) for t in p] for p in guion]], ensure_ascii=False).encode()).hexdigest()[:16]
    fj = SALIDA / f"{d['id']}.json"
    if fj.exists() and json.loads(fj.read_text(encoding="utf-8"))["huella"] == huella:
        return print(d["id"], "sin cambios")
    with tempfile.TemporaryDirectory() as tmp:
        async def uno(i, j, t):
            async with sem:
                f = pathlib.Path(tmp) / f"{i}-{j}.mp3"
                return i, j, t, f, await voz(t, f)
        partes = await asyncio.gather(*[uno(i, j, t) for i, p in enumerate(guion) for j, t in enumerate(p)])
        audio, pasos = bytearray(), []
        for i, j, t, f, cues in partes:
            ini, datos = len(audio) / 2 / HZ, pcm(f)
            frases = re.findall(r"\S.*?[.!?…](?=\s|$)|\S.+$", t)
            dur = len(datos) / 2 / HZ
            if len(cues) != len(frases):       # reparto proporcional si la voz agrupó frases
                largo, cues = sum(map(len, frases)), []
                for k in range(len(frases)): cues.append(dur * sum(map(len, frases[:k])) / largo)
            pasos.append({"e": i, "p": j, "t": round(ini, 2),
                          "s": [[round(ini + c, 2), x] for c, x in zip(cues, frases)]})
            audio += datos
            audio += bytes(int(HZ * (PAUSA_ESCENA if j == len(guion[i]) - 1 else PAUSA_PASO)) * 2)
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "s16le", "-ac", "1", "-ar", str(HZ), "-i", "-", "-b:a", "48k",
                    str(SALIDA / f"{d['id']}.mp3")], input=bytes(audio), check=True)
    total = round(len(audio) / 2 / HZ, 2)
    fj.write_text(json.dumps({"huella": huella, "total": total, "pasos": pasos}, ensure_ascii=False), encoding="utf-8")
    print(d["id"], f"{total:.0f} s")


async def main():
    SALIDA.mkdir(parents=True, exist_ok=True)
    sem = asyncio.Semaphore(6)
    rutas = [r for r in sorted((RAIZ / "content").glob("b*/l*.yaml"))
             if not sys.argv[1:] or f"{r.parent.name}-{r.stem}" in sys.argv[1:]]
    await asyncio.gather(*[leccion(r, sem) for r in rutas])

asyncio.run(main())
