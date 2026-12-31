"""Genera la voz de los vídeos con Chatterbox, en este ordenador y sin conexión. Instalación: docs/VOZ.md

Uso: python scripts/audio.py [b01-l01 ...]     (sin argumentos: todas)
Por lección crea public/audio/<id>.mp3 y <id>.json con los tiempos.
Solo regenera las lecciones cuyo guion ha cambiado; si se corta, sigue donde iba.
Lo que no se haya entendido bien queda en .capturas/voz-*.log con la palabra REVISAR.
"""
import difflib, hashlib, json, os, pathlib, random, re, subprocess, sys, tempfile, unicodedata

RAIZ = pathlib.Path(__file__).resolve().parent.parent
SALIDA = RAIZ / "public" / "audio"
MOTOR = pathlib.Path(os.environ.get("SPARKY_VOZ", pathlib.Path.home() / "sparky-voz"))
# La voz de referencia es inventada: salió de una descripción escrita, no es de nadie.
VOZ, REFERENCIA, PROCESOS = "chatterbox-es-es voz-e 1", RAIZ / "scripts" / "voz-e.wav", 3
PAUSA_FRASE, PAUSA_PASO, PAUSA_ESCENA, MINIMO = 0.3, 0.8, 1.3, 96
# Cómo debe pronunciarse lo que la voz española lee mal. Los subtítulos usan el texto original.
FONETICA = {"PySpark": "Pai Spark", "Sparky": "Esparki", "SparkSession": "Spark Seshon", "DataFrames": "Deita Freims",
            "DataFrame": "Deita Freim", "MapReduce": "Map Ridius", "Databricks": "Deitabriks", "Hadoop": "Jadup",
            "Python": "Páiton", "Berkeley": "Bérkli", "Apache": "Apachi", "AMPLab": "Amp Lab", "YARN": "Yarn",
            "Kubernetes": "Kubernetis", "driver": "dráiver", "executors": "exekiútors", "executor": "exekiútor",
            "appName": "ap neim", "getOrCreate": "get or crieit", "Get or create": "Guet or crieit", "Accepted": "Akséptid", "Pending": "Pénding", "createDataFrame": "crieit deita freim",
            "printSchema": "print eskima", "Raise error": "Réis érror", "collect": "colect", "count": "caunt", "show": "shou", "cache": "cash",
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
            "where": "güér", "isin": "is in", "between": "bituín", "like": "laik", "ilike": "ai laik", "rlike": "erre laik",
            "when": "uén", "When": "Uén", "otherwise": "óder-güáis", "Otherwise": "Óder-güáis", "order by": "órder bai", "Order by": "Órder bai",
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
            "MLlib": "eme ele lib", "features": "fíchers", "label": "léibol", "Pipeline": "Páip-lain", "pipeline": "páip-lain", "pipeline model": "páip-lain módel", "Model": "Módel",
            "estimators": "éstimeitors", "transformers": "transfórmers", "transformer": "transfórmer", "String indexer": "Estring índekser", "One hot encoder": "Uán jot encóuder",
            "Vector assembler": "Véctor asémbler", "vector assembler": "véctor asémbler", "Standard scaler": "Estándar eskéiler", "Imputer": "Impiúter",
            "Linear regression": "Línear regréshon", "Logistic regression": "Loyístic regréshon", "RMSE": "erre eme ese e", "Max depth": "Max dez", "Random forest": "Rándom fórest",
            "gradient boosting": "gréidient bústin", "k means": "ka mins", "cross validator": "cros válideitor", "cluster centers": "clúster sénters",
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
            "select": "seléct", "Select": "Seléct", "Where": "Güér", "having": "jávin", "Having": "Jávin", "with": "uíz",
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
            "exchange": "ekschéinch", "hash": "jash", "CSV": "ce ese uve", "csv": "ce ese uve", "DNI": "de ene i", "F": "efe",
            "max records per file": "max récords per fáil", "Hive": "Jáiv",
            "Show tables": "Shou téibols", "Show": "Shou", "Insert into": "Insért íntu", "insert into": "insért íntu", "Insert overwrite": "Insért óuver ráit",
            "insert overwrite": "insért óuver ráit", "create table": "crieit téibol", "Create table": "Crieit téibol", "Save as table": "Séif as téibol", "Save": "Séif", "save": "séif",
            "punto catalog": "punto cátalog", "managed": "mánachd", "external": "ekstérnal", "path": "paz", "location": "loukéishon", "type": "taip",
            "describe extended": "discráib eksténded", "Refresh table": "Rifrésh téibol", "refresh table": "rifrésh téibol", "USE": "ius", "metastore": "métastor",
            "enable hive support": "enéibol jáiv supórt", "repair table": "ripér téibol", "Repair table": "Ripér téibol", "add partition": "ad partíshon",
            "JDBC": "jota de be ce", "SQL Server": "ese cu ele Sérver", "Oracle": "Órakel", "U R L": "u erre ele", "db table": "de be téibol", "load": "lóud",
            "query": "cuéri", "environ": "envíron", "Git": "Guit", "RGPD": "erre ge pe de", "hmac": "hache mac", "hex": "ex", "k": "ka", "Iceberg": "Áisberg",
            "Delta Lake": "Delta Léik", "Merge": "Merch", "merge": "merch", "Merge into": "Merch íntu", "Merge schema": "Merch eskíma", "Update": "Apdéit", "update": "apdéit",
            "Delete": "Dilít", "delete": "dilít", "for path": "for paz", "alter table": "ólter téibol", "check": "chek", "Not null": "Not nul", "execute": "éksekiut",
            "version as of": "vérshon as of", "Restore": "Ristór", "restore": "ristór", "Optimize": "Óptimais", "optimize": "óptimais",
            "Vacuum": "Vákium", "vacuum": "vákium", "Zorder": "Zeta órder", "zorder": "zeta órder",
            "Reduce": "Ridius", "reduce by key": "ridius bai ki", "Reduce by key": "Ridius bai ki", "group by key": "grup bai ki", "Group by key": "Grup bai ki",
            "Aggregate by key": "Ágregueit bai ki", "aggregate by key": "ágregueit bai ki", "combine by key": "combáin bai ki", "Combine by key": "Combáin bai ki",
            "key by": "ki bai", "map values": "map válius", "Map values": "Map válius", "collect as map": "colect as map", "left outer join": "léft áuter yóin",
            "parallelize": "páralelais", "Flat map": "Flat map", "map partitions": "map partíshons", "Map partitions": "Map partíshons", "yield": "yild",
            "Fold": "Fóuld", "fold": "fóuld", "checkpoint": "chékpoint", "Jobs": "Yobs", "jobs": "yobs", "to DF": "tu de efe",
            "stages": "stéiyis", "skipped": "eskípt", "shuffles": "sháfols", "Exchange": "Ekschéinch", "Take Ordered": "Téik Órderd", "bytes": "báits",
            "Repartition": "Ripartíshon",
            "Tungsten": "Tángsten", "Scan": "Eskán", "FileScan": "Fáil Eskán", "HashAggregate": "Jash Ágregueit", "Analyze table": "Ánalais téibol",
            "analyze table": "ánalais téibol", "Partition filters": "Partíshon fílters", "Pushed filters": "Pusht fílters", "Read schema": "Rid eskíma", "Spark UI": "Spark iu ai",
            "Stages": "Stéiyis", "Storage": "Estórich", "Environment": "Enváironment", "Executors": "Exekiútors", "Event Timeline": "Ivént Táimlain", "GC Time": "ge ce táim",
            "Spill": "Espíl", "skew": "eskiú", "Warn": "Uórn", "Task Set Manager": "Task Set Mánayer", "Out of memory": "Áut of mémori", "exception": "eksépshon", "executor lost": "exekiútor lost",
            "setJobDescription": "set yob descrípshon",
            "persist": "persíst", "unpersist": "anpersíst", "spill": "espíl", "Cache": "Cash", "Checkpoint": "Chékpoint", "local checkpoint": "lóucal chékpoint",
            "Memory": "Mémori", "In Memory Table Scan": "In Mémori Téibol Eskán", "Deserialized": "Di sírialaist", "Serialized": "Sírialaist", "Collect": "Colect", "take": "téik", "pyspark": "pai spark",
            "Broadcast": "Bródcast", "Shuffle": "Sháfol", "Hash": "Jash", "hint": "jint", "hints": "jints", "Salting": "Sólting", "salting": "sólting", "pruning": "prúning", "expression": "ekspréshon",
            "UDF": "u de efe", "udf": "u de efe", "UDTF": "u de te efe", "Arrow": "Árrou", "numpy": "nam pái", "Yield": "Yild", "eval": "íval", "cogroup": "cou grup", "asof": "as of", "greatest": "gréitest", "least": "list", "terminate": "términeit", "apply": "aplái", "Apply": "Aplái",
            "logging": "lóguin", "Warning": "Uórnin", "argparse": "arg pars", "observe": "obsérv", "client": "cláient", "cluster": "clúster", "py files": "pai fáils", "files": "fáils", "archives": "árkaivs", "packages": "pákichis",
            "La C es una": "La ce es una", "La M": "La eme", "La D es un": "La de es un",
            "pytest": "pai test", "Pytest": "Pai test", "assert": "asért", "fixture": "fíkscher", "conftest": "conf test", "Scope": "Escóup", "session": "séshon", "is empty": "is émti", "tmp": "temp",
            "Airflow": "Érflou", "DAG": "dag", "backfill": "bákfil", "commit": "cómit",
            "Append": "Apénd", "stream": "estrím", "start": "estárt", "Start": "Estárt", "Process all available": "Próses, ol, avéilabol", "process all available": "próses, ol, avéilabol",
            "Await termination": "Auéit termineishon", "last progress": "last prógres", "Last progress": "Last prógres", "processing time": "prósesing táim", "Processing time": "Prósesing táim",
            "With watermark": "Uíz uótermark", "drop duplicates within watermark": "drop dúplikeits uizín uótermark", "within watermark": "uizín uótermark",
            "Session window": "Séshon uíndou", "session window": "séshon uíndou", "handle input rows": "jándel ínput róus", "En init": "En inít", "Drop duplicates": "Drop dúplikeits",
            "Max files per trigger": "Max fáils per tríguer", "output mode": "áutput móud", "complete": "complít",
            "For each batch": "For ich bach", "foreach batch": "for ich bach", "for each batch": "for ich bach", "Kafka": "Cafca", "kafka": "cafca", "offset": "ófset", "starting offsets": "estárting ófsets", "Earliest": "Érliest", "Flush": "Flash",
            "Connect": "Conéct", "remote": "rimóut", "ps": "pe ese", "Spark context": "Spark cóntext", "spark context": "spark cóntext",
            "GraphFrames": "Graf Freims", "GraphFrame": "Graf Freim", "src": "ese erre ce", "dst": "de ese te", "find": "fáind", "b": "be", "c": "ce", "component": "compónent",
            "shortest paths": "shórtest pads", "PageRank": "Péich Rank", "Commit": "Cómit", "Abort": "Abórt", "abort": "abórt", "Write": "Ráit", "register": "réyister",
            "Polars": "Pólars", "DuckDB": "Dak de be", "dbt": "de be te"}
PATRON = re.compile(r"\b(" + "|".join(sorted(map(re.escape, FONETICA), key=len, reverse=True)) + r")\b")

def hablado(texto): return PATRON.sub(lambda m: FONETICA[m[1]], texto)


def letras(t): return re.sub(r"[^a-z]", "", unicodedata.normalize("NFD", t.lower()).encode("ascii", "ignore").decode())
def trocear(t): return re.findall(r"\S.*?[.!?…](?=\s|$)|\S.+$", t)


def cargar():
    import torch
    from huggingface_hub import snapshot_download
    from safetensors.torch import load_file
    sys.path.insert(0, str(MOTOR))
    from chatterbox import tts as T
    torch.backends.cudnn.enabled = False          # en tarjetas AMD va mucho más rápido así
    d = "cuda" if torch.cuda.is_available() else "cpu"
    base = pathlib.Path(snapshot_download("ResembleAI/chatterbox", allow_patterns=["ve.pt"]))
    esp = pathlib.Path(snapshot_download("ResembleAI/Chatterbox-Multilingual-es-es", ignore_patterns=["*.pt"]))
    ve = T.VoiceEncoder(); ve.load_state_dict(torch.load(base / "ve.pt", weights_only=True, map_location="cpu")); ve.to(d).eval()
    c = T.T3ConfigMultilingual(); c.text_tokens_dict_size = T.T3_TEXT_VOCAB_SIZE
    t3 = T.T3(c); t3.load_state_dict(load_file(esp / T.T3_FILENAME)); t3.to(d).eval()
    gen = T.S3Gen(); gen.load_state_dict(load_file(esp / "s3gen_v3.safetensors"), strict=False); gen.to(d).eval()
    m = T.ChatterboxTTS(t3, gen, ve, T.MTLTokenizer(str(esp / T.TOKENIZER_FILENAME)), d); cifra = m.tokenizer.encode
    # Minúsculas y tildes separadas de su letra: sin esto dice «nací» donde pone «nació».
    m.tokenizer.encode = lambda t, *a, **k: cifra(unicodedata.normalize("NFKD", t.lower()), *a, **k)
    m.prepare_conditionals(str(REFERENCIA), exaggeration=.6)
    return m


class Locutor:
    def __init__(self):
        self.m = cargar(); self.hz = self.m.sr; self.tmp = pathlib.Path(tempfile.mkdtemp()) / "oye.npy"
        # El transcriptor va en su propio Python: junto a torch en el mismo proceso, chocan.
        self.oido = subprocess.Popen([MOTOR / "oido/Scripts/python.exe", "-X", "utf8", RAIZ / "scripts/oido.py"], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, text=True, encoding="utf-8")
        self.oido.stdout.readline()

    def decir(self, texto, semilla):
        import numpy as np, torch
        torch.manual_seed(semilla); random.seed(semilla); np.random.seed(semilla)
        w = self.m.generate(texto, language_id="es", exaggeration=.6, cfg_weight=.5, temperature=.7).squeeze(0).numpy()
        k = np.where(np.abs(w) > .003)[0]; w = w[max(0, k[0] - int(.08 * self.hz)):k[-1] + int(.15 * self.hz)]
        return w * min(.06 / np.sqrt((w ** 2).mean()), .95 / np.abs(w).max())          # mismo volumen en todos los pasos, sin saturar

    def escuchar(self, w):
        """Las letras que se oyen, y el segundo en que suena cada una."""
        import numpy as np
        np.save(self.tmp, np.interp(np.arange(0, len(w), self.hz / 16000), np.arange(len(w)), w).astype("float32"))
        self.oido.stdin.write(f"{self.tmp}\n"); self.oido.stdin.flush()
        ls, ts = "", []
        for p, c in json.loads(self.oido.stdout.readline()): l = letras(p); ls += l; ts += [c] * len(l)
        return ls, ts

    def paso(self, t):
        """El audio de un paso y el segundo en que empieza cada frase. Si no se entiende bien, lo repite."""
        mejor = None
        for s in range(1, 9):
            w = self.decir(hablado(t), s); ls, ts = self.escuchar(w); ritmo = len(letras(hablado(t))) / (len(w) / self.hz)
            for forma in (hablado, str):          # se transcribe unas veces «PySpark» y otras lo que suena: vale la más cercana
                sm = difflib.SequenceMatcher(None, letras(forma(t)), ls, autojunk=False)
                nota = sm.ratio() - (0 if 7 < ritmo < 24 else .2)          # demasiado lento o rápido: suele haber ruido o faltar algo
                if mejor is None or nota > mejor[0]: mejor = nota, w, ls, ts, sm, forma
            if mejor[0] > .975: break
        nota, w, ls, ts, sm, forma = mejor
        dur, total, frases, ini, n = len(w) / self.hz, len(letras(forma(t))), trocear(t), [], 0
        bloques = [b for b in sm.get_matching_blocks() if b.size > 2]
        for f in frases:
            b = next((b for b in bloques if b.a + b.size > n), None)
            c = 0.0 if n == 0 else ts[min(len(ts) - 1, b.b + max(0, n - b.a))] if b else dur * n / total
            if ini and not ini[-1] + .3 < c < dur - .1: c = max(ini[-1] + .3, min(dur - .15, dur * n / total)); nota = min(nota, .9)
            ini.append(c); n += len(letras(forma(f)))
        return *self.aire(w, ini), frases, nota, ls

    def aire(self, w, ini):
        """Una pausa entre frases. El corte va en el punto más callado."""
        import numpy as np
        trozos, antes, v = [], 0, int(.04 * self.hz)
        for c in ini[1:]:
            a = max(antes, int((c - .4) * self.hz)); b = max(a + 1, int((c + .12) * self.hz))
            x = min(range(a, b, v // 4), key=lambda i: np.abs(w[i:i + v]).mean() if i + v <= len(w) else 9) + v // 2
            trozos += [w[antes:x], np.zeros(int(PAUSA_FRASE * self.hz), "f4")]; antes = x
        return np.concatenate([*trozos, w[antes:]]), [c + k * PAUSA_FRASE for k, c in enumerate(ini)]


def leer(ruta):
    import yaml
    d = yaml.safe_load(ruta.read_text(encoding="utf-8")); guion = [e["pasos"] for e in d["video"]]
    huella = hashlib.sha256(json.dumps([VOZ, [[hablado(t) for t in p] for p in guion]], ensure_ascii=False).encode()).hexdigest()[:16]
    fj = SALIDA / f"{d['id']}.json"
    return d["id"], guion, huella, fj.exists() and json.loads(fj.read_text(encoding="utf-8"))["huella"] == huella


def leccion(loc, id, guion, huella):
    import numpy as np
    hechos = []
    for i, p in enumerate(guion):
        for j, t in enumerate(p):
            w, cues, frases, nota, oido = loc.paso(t)
            if nota < .955: print("REVISAR", id, i, j, f"{nota:.2f}", t, "| SE OYE", oido, flush=True)
            hechos.append((i, j, w, cues, frases, PAUSA_ESCENA if j == len(p) - 1 else PAUSA_PASO))
    falta = max(0, MINIMO - sum(len(h[2]) / loc.hz + h[5] for h in hechos)) / len(hechos)
    n, audio, pasos = 0, [], []
    for i, j, w, cues, frases, pausa in hechos:
        pasos.append({"e": i, "p": j, "t": round(n / loc.hz, 2), "s": [[round(n / loc.hz + c, 2), f] for c, f in zip(cues, frases)]})
        w = np.concatenate([w, np.zeros(int(loc.hz * (pausa + falta)))]); audio.append(w); n += len(w)
    datos = (np.clip(np.concatenate(audio), -1, 1) * 32767).astype("<i2").tobytes()
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "s16le", "-ac", "1", "-ar", str(loc.hz), "-i", "-", "-af", "loudnorm=I=-17:TP=-1.5:LRA=11",
                    "-ar", "24000", "-b:a", "64k", str(SALIDA / f"{id}.mp3")], input=datos, check=True)
    (SALIDA / f"{id}.json").write_text(json.dumps({"huella": huella, "total": round(n / loc.hz, 2), "pasos": pasos}, ensure_ascii=False), encoding="utf-8")
    print("HECHA", id, f"{n / loc.hz:.0f} s", f"pausa extra {falta:.2f}" if falta else "", flush=True)


def main():
    SALIDA.mkdir(parents=True, exist_ok=True); args = sys.argv[1:]
    if args[:1] == ["--parte"]:
        loc = Locutor()
        for r in args[1:]: leccion(loc, *leer(RAIZ / "content" / r[:3] / f"{r[4:]}.yaml")[:3])
        return loc.oido.kill()
    rutas = [r for r in sorted((RAIZ / "content").glob("b*/l*.yaml")) if not args or f"{r.parent.name}-{r.stem}" in args]
    faltan = [d[0] for d in map(leer, rutas) if not d[3]]
    print(len(rutas) - len(faltan), "sin cambios,", len(faltan), "por hacer", flush=True)
    if not faltan: return
    if os.name == "nt": import ctypes; ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)          # que no se suspenda a medias
    (RAIZ / ".capturas").mkdir(exist_ok=True); ps = []
    for k in range(min(PROCESOS, len(faltan))):
        f = open(RAIZ / f".capturas/voz-{k}.log", "w", encoding="utf-8")
        ps.append(subprocess.Popen([MOTOR / "cb/Scripts/python.exe", "-X", "utf8", __file__, "--parte", *faltan[k::PROCESOS]], stdout=f, stderr=f))
    mal = [p.wait() for p in ps]
    for f in sorted((RAIZ / ".capturas").glob("voz-*.log"))[:len(ps)]:
        print(*[l for l in f.read_text(encoding="utf-8").splitlines() if l.startswith(("REVISAR", "HECHA"))], sep="\n")
    if any(mal): sys.exit("Algún proceso ha fallado: mira .capturas/voz-*.log")


if __name__ == "__main__": main()
