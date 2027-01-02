# Plan de trabajo

El temario completo está en [`content/curso.yaml`](../content/curso.yaml). Este documento dice qué toca ahora y con qué criterio.

## Estado

- **Hecho:** aplicación, simulador y bloques 1 (9 lecciones), 2 (8), 3 (7), 4 (7), 5 (7), 6 (7), 7 (7), 8 (7), 9 (8), 10 (8), 11 (9), 12 (9), 13 (8), 14 (7), 15 (7), 16 (9), 17 (9), 18 (9), 19 (10), 20 (8), 21 (8), 22 (8), 23 (9), 24 (9), 25 (10), 26 (9), 27 (9), 28 (9), 29 (9), 30 (9), 31 (10), 32 (10), 33 (10), 34 (11), 35 (9), 36 (11), 37 (10), 38 (9) y 39 (10). La última de cada bloque es de repaso. Los cinco primeros forman la etapa Fundamentos; del 6 al 13, la etapa Transformar datos; del 14 al 18, Trabajar con ficheros y tablas; del 19 al 22, El motor por dentro. Del 23 al 26, Rendimiento. Del 27 al 31, Producción. Las seis están completas. El 32 abre la séptima, Especialidades.
- **Siguiente:** bloque 40, Proyecto 3: plataforma completa, el último del curso. Las lecciones previstas están en `curso.yaml`. Al acabarlo, el examen de la etapa 8, el final y la comparación del curso entero con Spark real.
- **Exámenes:** creados los de las etapas 1 a 7. Falta el de la etapa 8, al terminar el bloque 40: dos ejercicios por bloque, del 37 al 40, en `content/examenes/etapa-8.yaml`. Con él se abre el examen final.
- **Después:** nada más previsto en el temario. Lo que quede, en «Más adelante». Un bloque por conversación.

## Al terminar una etapa: su examen

**Una etapa no está terminada hasta que tiene su examen.** Se crea al acabar su último bloque. Solo falta la 8 (40). Si se olvida, `comprobar.py real` falla. Mientras no exista, la web dice «en preparación» y la etapa siguiente queda abierta.

1. Escribir `content/examenes/etapa-N.yaml` con dos ejercicios nuevos por bloque, copiando la forma de `etapa-7.yaml`: `id` `examen-bNN-a` y `-b`, `repasa` con la lección que conviene ver si se falla, y sin `pistas`.
2. Las preguntas salen solas de las lecciones de la etapa. Repasarlas y marcar con `examen: false` las que no se entiendan fuera de su lección («¿Y con el otro caso?»). Las 90 de los dos simulacros del bloque 37 no entran en el sorteo.
3. Contrastar con `python scripts/comprobar.py real ejercicios examen` y probar con `python scripts/comprobar.py examenes`.
4. En `tests/examenes.py`, la prueba `salto` aprueba todas las etapas que tienen examen y comprueba que la siguiente sale «en preparación»: añadirle la nueva.
5. Las medallas de las 8 etapas ya están en `public/medallas/`. No se redibujan.

El examen final se abre solo cuando existan los 8. No hay que escribir nada para él: saca 30 preguntas y 4 ejercicios de los de etapa, primero los que esa persona no ha visto. Hoy se prueba con un curso inventado completo que crea `tests/examenes.py` y que no se publica.

Reglas que no se cambian: para entrar en una etapa hay que aprobar el examen de la anterior, pero quien ya la había empezado la conserva abierta con todas las anteriores (`hastaEtapa`, en `src/progreso.ts`). El examen de una etapa abierta se puede hacer sin completar sus bloques. Aprobado, 70 %; matrícula, 95 %; las preguntas valen un 60 % y los ejercicios, un 40 %; la nota nunca se redondea hacia arriba. Una medalla ganada no se pierde nunca; solo deja de contar si su resultado se ha cambiado a mano.

## Notas protegidas y nivel

Cada resultado de examen lleva una firma (`sello`, en `src/progreso.ts`; HMAC-SHA256, en `src/firma.ts`) sobre el examen, la nota, la fecha y lo entregado. `situacion` dice cómo está:

| Resultado | Medalla | Abre etapas | Nivel y certificado |
|---|---|---|---|
| Cuadra con su firma | Sí | Sí | Sí |
| Sin firma y aprobado hasta `SIN_FIRMA_HASTA` | Sí | Sí | Hay que repetirlo |
| Cambiado, o sin firma y posterior | No | No abre nuevas; las empezadas siguen abiertas | No |

- `SIN_FIRMA_HASTA` es el día en que se publicó este cambio, el 23-12-2026. No se mueve nunca.
- Nada se borra: los valores imposibles y los resultados sustituidos pasan a `apartado`, y un progreso que no se entiende se copia en `sparky:progreso:aparte`. Vídeos, preguntas, ejercicios y logros no se bloquean nunca.
- **Límites:** el código y la clave son públicos. Esto frena los cambios a mano, no a quien sepa programar. Quitar la firma y poner una fecha antigua da la medalla y la etapa, pero no el nivel ni el certificado. Y nada impide usar la copia completa de otra persona. En la web no se dice nunca «verificado» ni «infalsificable».
- **Para un servidor:** `datosCertificado(...).resultados` reúne los nueve resultados firmados, con las respuestas y el código entregados, para volver a corregirlos. `tests/firma.py` hace la misma firma con la biblioteca de Python.
- **Nivel alcanzado en el curso** (`src/niveles.ts`): Básico, etapas 1 y 2; Intermedio, 1 a 5; Avanzado, las 8 y el final, que es lo mismo que pide el certificado. Las frases son fijas. La del Intermedio se repasó al cerrar la etapa 5; la del Avanzado, al terminar la 8.

## Más adelante

- **Prueba de nivel al empezar el curso**, cuando estén los 40 bloques, para comparar el antes y el después. No hacerla antes.

## Mínimos de cada lección

El curso debe ser **amplio y profundo**, no un resumen.

- Vídeo de 1:35 a 5 minutos, con ejemplos bancarios concretos.
- Teoría completa: explicación, ejemplos de código con su resultado, errores habituales y cuándo no usarlo.
- De 5 a 8 preguntas de 3 opciones. Un simulacro lleva 45 de 4. La respuesta correcta no debe ser casi siempre la más larga: en el bloque 29 lo es en una de cada cuatro. Alargar las falsas hasta que sean creíbles.
- De 5 a 8 ejercicios, de menor a mayor dificultad, con al menos uno de nivel 3.
- La última lección del bloque es un repaso: un caso práctico con 8 ejercicios o más que mezcla lo aprendido.

El temario puede crecer. Si al escribir un bloque un tema pide más espacio, se añade una lección.

Las pruebas comprueban solas estos mínimos, salvo los 8 ejercicios del repaso.

## Animaciones

Los vídeos se ven tanto en ordenador como en móvil. En pantallas estrechas el marco pasa a 4:5, lo que va en columnas se apila y la letra de código y tablas se ajusta a la línea más larga (`--l`). `web` recorre todas las escenas en los dos tamaños; desde el bloque 23 avisa también si una ficha se corta a lo alto.

La escena `fichas` sirve para casi todo lo que se mueve: el *shuffle* de un `groupBy` (b09/l01), ordenar (b04/l05), un join normal y un `broadcast` (b10/l01), un *sort merge join* y un *hash join* por dentro (b24/l01), el salting (b24/l06), la poda dinámica (b24/l08), una máquina que falla (b01/l03), `union`, `unionByName`, `intersect` y `subtract` (b10/l07), `pivot` (b09/l05), las filas multiplicadas y `crossJoin` (b10/l04), el filtro que estropea un `left join` (b10/l02), los días seguidos (b11/l08), `explode` y los totales inflados (b13/l01), `transform`, `filter` y `aggregate` (b13/l05), aplanar por niveles (b13/l06), la media con nulos (b05/l02), `concat` (b06/l02), `drop` (b01/l04) encadenar `withColumn` (b03/l05), los modos de escritura (b14/l05), una carpeta que se lee como una tabla (b14/l06), filas contra columnas (b15/l01), el diccionario y los rangos (b15/l02), podar carpetas y sustituir un día (b15/l03), ficheros pequeños (b15/l04), cubos (b15/l05), qué se borra con una tabla (b16/l02), columnas que se cruzan (b16/l03) una carga que falla a la mitad (b16/l07), `reduce` y la trampa de `fold` (b19/l03), `groupByKey` frente a `reduceByKey` (b19/l05), la media de las medias (b19/l06), copias por tarea y por máquina (b19/l07), un contador que no vuelve (b19/l08), rehacer un trozo perdido (b19/l09), un trabajo que se parte en etapas (b20/l01), un paso estrecho y uno ancho (b20/l02), el shuffle con sus ficheros en disco (b20/l03), la ejecución adaptativa que junta particiones (b20/l04), `coalesce` y `repartition` (b20/l05), una tarea que se reintenta (b20/l06), resumir antes de un join (b20/l07), el filtro que baja hasta la lectura (b21/l01 y l03), leer un plan de abajo arriba (b21/l02), carpetas, columnas y trozos que se saltan (b21/l04), las filas de pieza en pieza (b21/l05), la estimación frente a la realidad (b21/l06), agrupar y unir frente a una ventana (b21/l07) un plan antes y después de arreglarlo (b21/l08), el reparto de la memoria de un executor (b23/l01), lo que guarda un `show` (b23/l02), ordenar con volcado (b23/l06) y una clave gigante (b23/l08). `notas` lleva un texto **por paso**, no por caja; en `en`, `x1.0` es una ficha oculta. Conviene que ningún paso pase de unos 12 segundos: si la voz cuenta dos cosas, son dos pasos. Sus opciones están en el comentario de `Fichas`, en `Escenas.tsx`. Cambiar la escena no obliga a regenerar la voz si no se tocan los `pasos`.

Desde el bloque 22 hay dos escenas más. `interfaz` (b22/l01) dibuja una pestaña de Spark UI: cada paso puede cambiar `tab`, `titulo`, `columnas` y `filas`, y resaltar una `fila` o una `col`; lo que no se repite se hereda del paso anterior. `cronograma` (b22/l02) pinta barras en el tiempo: `filas` son los núcleos y cada barra lleva `f` (fila), `a` y `b` (de 0 a 100), `p` (paso en que sale), `t` (texto) y `c` (color).

Las capturas reales de Spark UI están en `public/ui/`, en WebP. En la teoría, una imagen sola en su párrafo, `![lo que se ve](./ui/x.webp)`, sale con su pie y se abre a tamaño completo. Antes de guardar una, comprobar que no lleva el nombre del ordenador, el usuario ni rutas.

## Simulador

Ya cubre: `select`, `filter`, `withColumn`, `groupBy/agg`, `orderBy`, nulos, `union`, `distinct`, RDD básicos, `when`, textos y fechas básicas, `Decimal`, expresiones SQL en cadenas, `local[N]`, cierre de sesión y el recuento de trabajos. Desde el bloque 3, también:

- Todas las formas de crear tablas, esquemas DDL y `StructType`, y listas, mapas y estructuras (crear, mostrar y leer campos).
- `df.columna` ligada a su tabla (`MISSING_ATTRIBUTES`), nombres con puntos y acentos graves, y `transform`.
- Dos comportamientos poco conocidos de Spark: usar un alias creado antes en el mismo `select`, y filtrar u ordenar por una columna que un `select` anterior quitó.

Desde el bloque 4: `rlike`, `ilike`, `offset`, `F.rand`, `greatest`, `least`, `count_if`, orden por posición y muestras (`sample`, `randomSplit`, `sampleBy`). Con semilla, las muestras dan **las mismas filas** que Spark real, porque usan su generador. Se imita también un fallo de PySpark: `sample(0.1, seed=42)` ignora la semilla.

Desde el bloque 5: `coalesce` con conversión de tipos, `nvl`, `nvl2`, `ifnull`, `nullif`, `zeroifnull`, `nullifzero`, `equal_null`, `isnan`, `nanvl`, `try_divide`, `max_by`, `min_by`, `any_value`, `bool_or`, `bool_and` y `replace`. NaN se comporta como en Spark: es igual a sí mismo, el mayor de todos los números, y `fillna` y `dropna` lo tratan como nulo.

Desde el bloque 6: todas las funciones de texto habituales, listas sencillas (`split`, `get`, `element_at`, `array_join`, `sort_array`, `slice`), `format_string`, `mask`, `levenshtein`, resúmenes `sha2` y `md5`, y las expresiones regulares (`regexp_*`). `engine/pyspark/sql/_regex.py` traduce los patrones de Java a Python: `\w` sin ñ ni tildes, `\p{L}`, `$1` y los mismos errores. Lo que Python no puede imitar avisa con `NoSimulado`. Cuando Spark real falla con un error interno de Java (`rlike`, `split` o `format_string` con un patrón incorrecto), el simulador da un mensaje más claro: es la única diferencia aceptada.

Desde el bloque 7: `date`, `timestamp` y `timestamp_ntz`, formatos de lectura y escritura con los mismos errores, sumas y diferencias, intervalos sencillos, `trunc`, `date_trunc`, `last_day`, `next_day`, `extract`, `sequence`, y `filter`, `transform`, `exists` y `forall` con `lambda`. `_fechas.py` tiene el calendario y `_zonas.py`, las zonas horarias, porque el navegador no las trae. El «ordenador» simulado está siempre en `Europe/Madrid`. En un ejercicio de zonas, fija `spark.sql.session.timeZone` y compara textos o fechas; no uses `current_date` en un resultado que se compare. Aún dan `NoSimulado`: `F.window`, `make_interval` y los intervalos que mezclan meses y días.

Desde el bloque 8: `decimal` exacto con la precisión y la escala de Spark en cada operación, `float` de 32 bits, `round`, `bround`, `ceil` y `floor` con decimales, logaritmos y potencias, `format_number`, `to_number`, `to_char` y las funciones `try_*`. Los desbordamientos y las conversiones dan los mismos errores, y con `spark.sql.ansi.enabled` en `false`, los mismos nulos y números falsos. Cada tabla recuerda el modo que había al crearla. Las sumas de `double` se hacen por particiones, así que su último decimal depende del reparto, como en Spark. Aún dan `NoSimulado`: `hex`, `conv`, `bin`, `width_bucket` y la trigonometría.

Desde el bloque 9: `pivot` (con y sin lista, nulos, varias métricas y sus errores), `unpivot` y `melt`, `rollup`, `cube`, `groupingSets`, `grouping` y `grouping_id`, `percentile`, `median`, `mode`, `percentile_approx` (con el mismo resumen de Greenwald-Khanna que Spark, así que da los mismos valores), `approx_count_distinct` (HyperLogLog++ con el mismo `xxhash64`: los mismos números), varianzas, desviaciones, asimetría, curtosis y correlaciones, `listagg` y `string_agg`, `FILTER (WHERE ...)` y `WITHIN GROUP (ORDER BY ...)` en `F.expr`, `struct` con campos de listas de estructuras, `explode_outer`, `array_union`, `array_intersect`, `describe`, `summary`, `approxQuantile`, `crosstab`, `df.corr` y `df.cov`, el orden de Java de `agg` con diccionario y el `filter` de después de agrupar que actúa como `HAVING`. Aún dan `NoSimulado`: `approx_count_distinct` cuando el resultado cae en la zona que Spark corrige con su tabla de sesgos (unos pocos miles de valores con el error por defecto), `posexplode`, `stack`, `aggregate`, `histogram_numeric` y `percentile` con frecuencias en una columna. El orden de `collect_list` no está garantizado en Spark: en lecciones y ejercicios, siempre `sort_array`.

Desde el bloque 10: `join` con todos los tipos y sus alias (`inner`, `left`, `right`, `full`, `semi`, `anti`, `cross` y sus variantes con `outer`), `on` con un nombre, una lista de nombres, una condición o una lista de condiciones; la clave única de `on="col"`, con la copia de cada lado aún accesible como `df.col` y la del `full` hecha con `coalesce`; las condiciones con rangos, `eqNullSafe` y desigualdades; `alias` de tabla y `F.col("a.col")`, también `"a.*"`; el error de columnas ambiguas, con las mismas sugerencias que Spark, y el del autojoin sin alias; `crossJoin`, `broadcast` y `hint`, con el tipo de join que elegiría Spark en `explain`; `union` con tipos ensanchados, `unionByName` con `allowMissingColumns`, `intersect`, `intersectAll`, `subtract` y `exceptAll`, todos con sus errores. Escena nueva `cruce` (b10/l01): dos tablas y el resultado que se va llenando fila a fila.

Desde el bloque 11: `Window` con `partitionBy`, `orderBy`, `rowsBetween` y `rangeBetween`, los marcos por defecto y los empates; `row_number`, `rank`, `dense_rank`, `percent_rank`, `cume_dist`, `ntile`, `lag`, `lead`, `nth_value`, `first` y `last` con `ignorenulls`, y las agregaciones sobre una ventana; `OVER (...)` en `F.expr`, con marcos de `INTERVAL` y `IGNORE NULLS`; ventanas dentro de ventanas y sobre el resultado de un `groupBy`; y los errores de marco, de orden y de ventanas donde no se puede (`filter`, `join`, `groupBy`). Todo en `window.py`. Aún dan `NoSimulado`: `F.window` y `session_window`. Límite conocido: tras unir una tabla con otra derivada de ella, pedir una columna de la tabla original (`a.v`) puede no dar el mismo error que Spark. Escena nueva `ventana` (b11/l01): el marco se mueve sobre la tabla y la columna nueva se va llenando.

Desde el bloque 12: `spark.sql`, en `_consulta.py`. `Lector` convierte el texto en un árbol y `Plan` lo recorre en el orden en que ejecuta Spark, encadenando DataFrames. Cubre `SELECT` (también `DISTINCT`, `CASE`, pistas `BROADCAST`), `FROM` con todos los `JOIN`, `USING` y `NATURAL`, `WHERE`, `GROUP BY` por alias, posición y `ALL`, `ROLLUP`, `CUBE` y `GROUPING SETS`, `HAVING`, `QUALIFY`, `WINDOW` con nombre, `ORDER BY` por alias, posición y `ALL`, `LIMIT` y `OFFSET`, `UNION`, `INTERSECT` y `EXCEPT` con `ALL`, `VALUES`, CTE, subconsultas en `FROM`, escalares, `IN` y `EXISTS`, también correlacionadas; parámetros con `args` (`:nombre` y `?`), `IDENTIFIER` y llaves con DataFrames; vistas temporales y globales, `spark.table`, `CREATE TEMP VIEW`, `DROP VIEW`, `SHOW` y `DESCRIBE`, y lo básico de `spark.catalog`; todo con sus errores. Aún dan `NoSimulado`: `PIVOT`, `UNPIVOT`, `TABLESAMPLE`, `LATERAL`, `WITH RECURSIVE`, `SORT BY`, `CLUSTER BY` y `DISTRIBUTE BY`, y la sintaxis `|>`. Diferencias aceptadas: `WHERE id = (subconsulta de varias filas)` da `SCALAR_SUBQUERY_TOO_MANY_ROWS`, y no el error interno de Java; y cuando hay varios valores que no se pueden convertir, el que cita el error puede ser otro, como ocurre en el propio Spark según el reparto. En el corrector, un `usa` o `evita` en mayúsculas (`GROUP BY`) vale también en minúsculas; para exigir `spark.sql` hay que poner `spark.sql(`, porque el `import` ya contiene lo otro.

Desde el bloque 13: datos anidados, en `_anidados.py`, y el lector de JSON y `Variant`, en `_json.py`. Generadores (`explode`, `posexplode`, `inline`, `stack`, `json_tuple` y sus `_outer`, varios en un `select`), `LATERAL VIEW [OUTER]`, `LATERAL` tras una coma o en un `JOIN` y funciones que crean tablas en `FROM`; mapas (`create_map`, `map_*`, `str_to_map`, `transform_keys`, `transform_values`, claves repetidas con `spark.sql.mapKeyDedupPolicy`); `withField`, `dropFields`, `named_struct`; `aggregate` y `reduce`, `zip_with`, `array_sort`, `flatten`, `arrays_zip` y las de añadir elementos; `from_json` con sus opciones, `to_json`, `schema_of_json`, `get_json_object`, `json_array_length` y `json_object_keys`; `parse_json`, `variant_get`, sus versiones `try_`, `v:ruta::tipo`, `schema_of_variant`, `schema_of_variant_agg`, `is_variant_null` y `variant_explode`; y `StructType.fromJson` y `treeString`. Los diccionarios de Python salen con las claves en el mismo orden que en Spark real, que es el de un `HashMap` de Java. Aún dan `NoSimulado`: `to_variant_object`, `shuffle` y la opción `pretty` de `to_json`. Diferencias aceptadas: `collect()` de un `Variant` se imprime como su contenido y no como bytes (enseña siempre `cast("string")`), y cuando un texto roto detiene el proceso (`FAILFAST`, `parse_json`), Spark real da un error interno de Java sin `getCondition()`: en los ejemplos, busca el nombre del error en `str(e)`.

Desde el bloque 14: `spark.read` y `df.write` con CSV, JSON y texto, en `_ficheros.py`. Los ficheros son de verdad: en el navegador viven en el disco en memoria de Python, y cada ejercicio empieza con una carpeta limpia. Cubre las opciones de lectura y escritura, `inferSchema`, el esquema declarado, los modos `PERMISSIVE`, `DROPMALFORMED` y `FAILFAST`, `_corrupt_record`, los cuatro modos de escritura, `gzip`, `bzip2` y `deflate`, comodines, listas de rutas, `recursiveFileLookup`, carpetas `clave=valor` con `basePath`, `input_file_name` y `_metadata`. Aún dan `NoSimulado`: XML, y en CSV, JSON y texto, `lz4`, `snappy` y `zstd`, además de las rutas de la nube. Diferencia aceptada: con `FAILFAST`, Spark real da un error de Java; busca el nombre del error en `str(e)`. Tres cosas que enseñó Spark real:

- `count()` no descarta filas rotas con `DROPMALFORMED`, porque no convierte las columnas que no necesita.
- `overwrite` borra el destino **antes** de calcular: si es la misma carpeta que se está leyendo, los datos se pierden.
- Los ficheros que empiezan por `_` o `.` no se leen, ni siquiera nombrándolos.

Desde el bloque 15: Parquet de verdad, leído y escrito en Python puro (`_parquet.py`): Spark real abre los ficheros que crea. Lleva diccionario, `snappy`, `gzip`, tipos anidados y mínimos y máximos. ORC usa por dentro el mismo contenido, simplificado, y la web lo dice. También `partitionBy`, `bucketBy`, `sortBy`, `saveAsTable`, `mergeSchema`, `partitionOverwriteMode`, `maxRecordsPerFile`, `repartitionByRange` y `sortWithinPartitions`. `_disco.py` decide qué se lee: poda carpetas, cubos y columnas, y se salta ficheros por su mínimo y su máximo. `hash()` y el reparto por turnos dan los mismos resultados que Spark. La página enseña cuántos ficheros y bytes ha leído el código. En las `pruebas` de un ejercicio, `plan(df)` da el texto de `explain()` sin números internos: sirve para exigir `PartitionFilters` o que no haya `Exchange`. Aún dan `NoSimulado`: `zstd` y `lz4` en Parquet y `clusterBy`. Lo que enseñó Spark real:

- `overwrite` con `partitionBy` borra **todos** los días, salvo con `partitionOverwriteMode` en `dynamic`, que además permite reescribir la misma carpeta que se lee.
- Los ficheros sueltos fuera de las carpetas `clave=valor` se ignoran sin avisar.
- `append` sobre una carpeta no compara esquemas; el error sale al leer. Sin `mergeSchema`, las columnas dependen del fichero que mire Spark.
- `mergeSchema` no junta `INT` con `BIGINT` o `DOUBLE`, pero con el esquema declarado sí se leen.
- `repartition("dia")` sin número deja una sola tarea si los datos son pocos. `repartitionByRange` usa una muestra: con muchas filas, no compares los cortes exactos.
- Las tablas de menos de 10 MB se copian con `broadcast`; para enseñar los cubos hay que poner `spark.sql.autoBroadcastJoinThreshold` a -1.

Desde el bloque 16: el catálogo, en `_catalogo.py`. Bases de datos, tablas gestionadas y externas, vistas permanentes, `CREATE TABLE`, `INSERT` (`INTO`, `OVERWRITE`, `BY NAME`, `PARTITION`), `insertInto`, `ALTER`, `TRUNCATE`, `DESCRIBE`, `SHOW`, `REFRESH`, `MSCK REPAIR`, `CACHE`, `SET`, todo `spark.catalog`, `newSession()` y `enableHiveSupport()`, que guarda las fichas de una sesión a otra en una carpeta `metastore_db` imitada. Y JDBC, en `_jdbc.py`, sobre SQLite de verdad (`sqlite3` de Python): lectura con filtros que hace la base de datos, reparto con los mismos cortes que Spark, `predicates`, `customSchema`, y escritura con una transacción por partición. En `ficheros`, uno acabado en `.db` contiene el SQL que lo crea, y ese SQL debe estar en la teoría. Aún dan `NoSimulado`: `WITH DBPROPERTIES`, `STORED AS`, `ROW FORMAT`, claves primarias en tablas de Spark, `ALTER VIEW`, `ALTER TABLE … SET LOCATION`, y `DESCRIBE EXTENDED` y `SHOW CREATE TABLE` de una vista. Lo que enseñó Spark real:

- Una ruta corta en `path` o `LOCATION` cae dentro del almacén. En las lecciones, `Path(...).absolute().as_posix()`: en Windows, la barra `\` dentro de un SQL es otra cosa.
- `insertInto` no hace caso de `option("partitionOverwriteMode")`: solo de la configuración.
- `overwrite` en una tabla externa, sin repetir la ruta, la convierte en gestionada y deja los ficheros viejos.
- `lowerBound` y `upperBound` no filtran. Los nulos van a la primera partición.
- En SQLite, `truncate` no sirve, `overwrite` pierde la clave, Spark no sabe crear una tabla nueva, y una columna calculada llega como `decimal(38,18)`.
- `spark.conf.get` enseña una contraseña entera; `SET`, tapada.
- Cuando una tarea falla, Spark cancela las demás, y cambia de una vez a otra cuáles han llegado a guardar. Un ejercicio que dependa de eso necesita `local[1]` y que falle la última partición (b16/l07-e4).

`real` descarga solo unos pocos conectores, con su huella comprobada: el de SQLite, los de Delta y, en Windows, `hadoop-bare-naked-local-fs`, con el que Spark real ya escribe y lista carpetas. Lo único que sigue sin poder contrastarse en Windows es Hive: `real` lo avisa y se hace en GitHub, en Linux. Para probar una rama sin publicar: `gh workflow run publicar.yml --ref RAMA -f solo=b16` (vacío, todo). Tras un ejercicio con Hive hay que cerrar también Java, aunque el siguiente no lo use: si no, su almacén de tablas queda roto y cae el proceso entero (`limpio`, en `tests/validar_ejercicios.py`). Si un proceso cae, el resto se compara igual y sale `SIN COMPARAR`. Curso entero contrastado con el bloque 30 (29-12-2026): 1.168 casos y 1.933 ejercicios y teorías, sin más diferencia que la de `b15-l01-e3` en Windows. Lo que lleva `addFile` tampoco funciona en Windows y además deja inservible la sesión: en los casos va al final (`tests/ejecutar.py`), y en los ejercicios se cierra sin limpiar (`limpio`); lo contrasta GitHub.

Desde el bloque 17: Delta Lake, en `_delta.py` y `engine/delta/`. El diario `_delta_log` y los Parquet son de verdad. Cubre leer, escribir, `saveAsTable`, `CREATE TABLE … USING DELTA`, `UPDATE`, `DELETE`, `MERGE` con todas sus cláusulas (SQL y `DeltaTable`), `replaceWhere`, `mergeSchema`, `overwriteSchema`, `NOT NULL` y `CHECK`, `versionAsOf`, `timestampAsOf`, `DESCRIBE HISTORY` y `DETAIL`, `RESTORE`, `OPTIMIZE`, `ZORDER`, `VACUUM`, `userMetadata` y `txnAppId`. Aún dan `NoSimulado`: *column mapping* (renombrar y borrar columnas), `CLUSTER BY`, *change data feed*, *deletion vectors* y columnas generadas. **Iceberg no se imita**: la lección 8 lo dice, sus ejercicios leen un `metadata.json` inventado y todo lo demás está en su cuaderno.

- Escribir un DataFrame es estricto: un `INT` no entra en una columna `DOUBLE`, ni con `mergeSchema`. `INSERT INTO` en SQL sí convierte.
- ``delta.`ruta` `` en SQL solo admite rutas absolutas.
- `MERGE`: dos filas de origen para la misma fila dan error, aunque solo una cumpla la condición. Con actualizar e insertar a la vez, reescribe todo fichero que tenga alguna pareja: repetirlo no cambia los datos, pero sí crea versión.
- Con Delta 4.5 activado, `spark.sql(..., args=...)` falla en cualquier consulta. Las llaves con nombre sí funcionan. El simulador solo da ese error si la consulta nombra una tabla Delta.
- Tras cambiar las columnas hay que volver a pedir el `DeltaTable`: con el antiguo, `merge` da error y `update` pone a nulo la columna nueva.
- `NOT NULL` y `CHECK` rotos llegan como un error de Java: busca el nombre de la regla en `str(e)`. Un nulo no cumple un `CHECK`.
- `VACUUM` solo hace caso de `RETAIN` si es 0. Con otro número usa el plazo de la tabla.
- Diferencia aceptada: repetir `collect()` sobre el mismo objeto DataFrame da en Delta real los datos de la primera vez; el simulador da siempre los últimos. No lo enseñes así.

`real` ejecuta lo que usa Delta en procesos aparte (`DELTA=1`), porque su conector cambia algunos mensajes de Spark. Delta 4.5.0 es para Spark 4.3. Iceberg 1.12 llega solo hasta Spark 4.1, y por eso su cuaderno usa PySpark 4.1.4 en un entorno propio.

Desde el bloque 18: `xxhash64`, con los mismos números que Spark, y `monotonically_increasing_id`, que depende del reparto de las filas. El modelado (capas, hechos y dimensiones, tipo 2, cargas) no necesita nada más: usa Delta y JDBC. Al escribirlo:

- El tipo 2 en un solo `MERGE` envía dos veces las filas que cambian, una de ellas con la columna de búsqueda a nulo (b18/l05). Está partido en dos lecciones: qué es (l04) y cómo se carga (l05).
- Un bloque `python` de la teoría sin su `text` detrás no se ejecuta en las pruebas: si define algo que se usa después, fallará. Ponle un resultado.
- Los textos leídos de SQLite por JDBC llegan apuntados como `varchar(0)`, y Delta no los deja escribir (`DELTA_EXCEED_CHAR_VARCHAR_LIMIT`) sin un `cast("string")`. `customSchema` no lo arregla. El simulador no da ese error: la lección 6 lo dice, y ningún ejercicio lo toca.
- Para comprobar que un proceso se puede repetir, la foto de «antes» necesita `localCheckpoint()`; si no, se vuelve a leer la tabla ya cambiada.

Desde el bloque 19: los RDD, en `rdd.py`, con `accumulators.py`, `broadcast.py`, `taskcontext.py`, `statcounter.py` y `storagelevel.py`. Cubre casi toda la API: particiones y reparto de claves iguales que en Spark, etapas, trabajos, linaje (`toDebugString`), `cache`, `persist`, `checkpoint`, reintentos con `local[N,F]`, ficheros de texto y paso a DataFrame y vuelta. `_viaje.py` copia la función y sus variables para cada tarea, y por eso una variable normal no vuelve cambiada y `foreach(print)` no enseña nada. Aún dan `NoSimulado`: `pipe`, los formatos de Hadoop, `saveAsPickleFile`, `countApprox` y similares, y `barrier`. Al escribirlo:

- `lookup()` después de un `partitionBy` falla en Spark real fuera de un clúster (`PYTHON_HASH_SEED_NOT_SET`). No enseñarlo.
- `toDF()` sin esquema mira solo la primera fila, y lo que no encaja después queda a nulo sin avisar. En las lecciones se escribe siempre el esquema.
- `sortBy` y `sortByKey` lanzan dos trabajos antes de la acción. Cuidado con `max_jobs`.
- `repartition` mueve los elementos en lotes de 10: con pocos datos caen todos en la misma partición. Para enseñar un reparto, `parallelize(datos, n)`.
- Un acumulador en una transformación cuenta otra vez si se recalcula. En un ejercicio, `cache()` o una sola acción.
- `textFile` y `wholeTextFiles` sobre una carpeta leen los ficheros en el orden en que los lista el sistema: en Linux, cualquiera. No enseñar ni comparar ese orden.
- La memoria que ocupa un RDD guardado no es la de Spark: no enseñar la línea `CachedPartitions`.
- Un ejercicio con reintentos tiene que crear su sesión con `local[N,F]`. Las pruebas reinician Spark al ver `local[2,`.

Desde el bloque 20: `setJobGroup` y `statusTracker()` para RDD, en `status.py`, con las mismas etapas, tareas, saltos y fallos que Spark. Al ejecutar con RDD, la consola enseña las etapas de cada trabajo. En los DataFrames, el simulador sabe cómo quedan repartidas las filas: no repite un shuffle que Spark se ahorra (`groupBy`, ventana o join por la misma clave), respeta el número de particiones con la ejecución adaptativa apagada y pinta `TakeOrderedAndProject` en `orderBy().limit()`. Al escribirlo:

- `statusTracker()` con DataFrames da `NoSimulado`: con la ejecución adaptativa, Spark lanza cada etapa como un trabajo aparte (`groupBy` y `collect`, 2 trabajos; sin ella, 1). La lección 1 lo cuenta con números medidos.
- El estado llega con retraso: hace falta `time.sleep(0.5)` tras la acción. Y un nombre de grupo no se puede repetir en la misma sesión, porque suma los trabajos de antes. En las `pruebas`, `f"p1 {time.time()}"`.
- `F.countDistinct(F.spark_partition_id())` da error en Spark real: primero, `withColumn`. El simulador no lo da.
- `F.count_if` no acepta una condición como texto.
- Las `pruebas` con `plan(df)` miran un DataFrame ya calculado, y Spark enseña entonces el plan final y el inicial. `plan` se queda con el inicial, que es el que enseña la web.
- Diferencias aceptadas, que no hay que enseñar: Spark cambia el orden de dos ventanas para ahorrarse un shuffle; quita un `orderBy` que va antes de un `groupBy`; con la adaptativa apagada, `rollup`, `cube`, `intersect` y `crossJoin` quedan aquí en una partición; y un join con un `repartition` previo menor que `spark.sql.shuffle.partitions` puede repartirse de otra forma. `hint("rebalance")` no hace nada.
- Los valores de fábrica que se citan (128 MB, 200, 4 intentos, especulación con 0,9 y 3) se leyeron de Spark 4.3. No repetirlos de memoria.

Desde el bloque 21: los planes de `explain()` se imprimen igual que en Spark real, letra a letra, en los modos `simple`, `extended`, `formatted` y `cost`, y con `EXPLAIN` en SQL. Cuatro ficheros, que siguen las cuatro fases: `_arbol.py` (la consulta como árbol: *Parsed* y *Analyzed*), `_optimiza.py` (las reglas de Catalyst: *Optimized*), `_fisico.py` (las piezas, los asteriscos y el texto) y `_coste.py` (tamaños, `ANALYZE TABLE` y CBO). Los casos están en `tests/casos_planes.py`. Al escribirlo:

- Lo que el simulador no sabe dibujar igual no se inventa: con `explain()` a secas sale un dibujo simplificado, y en los demás modos da `NoSimulado`. Le pasa a `explode`, `pivot`, `rollup`, `intersect`, `except`, las subconsultas escalares y `EXISTS`, `FILTER (WHERE …)`, `to_json`, `try_divide` y algunas funciones de números y textos (`pow`, `log`, `split`, `format_number`…). Tampoco están `explain("codegen")` ni `spark.sql.cbo.joinReorder`.
- En las `pruebas`, `plan(df, "extended")` da el texto de cualquier modo. Mira siempre el plan inicial.
- Con la ejecución adaptativa encendida no salen asteriscos hasta ejecutar. Para enseñarlos en la web hay que apagar `spark.sql.adaptive.enabled` (b21/l05).
- Las tablas de `createDataFrame` se guardan en caché en los casos, y el plan cambia. Por eso llevan `.unpersist()`.
- Las lecturas JDBC también se dibujan igual, con la consulta que se manda a la base de datos en `formatted`. En Windows, `b15-l01-e3` sale distinto: allí Spark acaba cada línea del CSV con un carácter más. En Linux coincide.
- En los guiones, nada de «a la derecha» o «a la izquierda»: en el móvil las cajas van una debajo de otra.
- `spark.conf.get` da el valor de fábrica de los ajustes que salen en el curso, y un error si no los conoce. Desde el bloque 26 están todos, en `_ajustes.py`.
- GitHub ejecuta los casos seguidos, en un solo proceso: un ajuste sin restaurar estropea los siguientes. Antes de publicar, comprobar que los casos del bloque dan lo mismo solos que con todos los demás delante.
- CBO solo cambia un plan con tablas guardadas y `ANALYZE TABLE … FOR ALL COLUMNS` hecho. Viene apagado de fábrica.
- `NOT IN` y `left_anti` no son la misma pregunta: el primero tiene en cuenta los nulos, y su plan siempre copia la lista (b21/l07).

Desde el bloque 22: Spark UI **no se imita**, y la primera lección lo dice. El simulador solo guarda los nombres de `setJobDescription` y `setJobGroup`; `uiWebUrl` da `NoSimulado`. Los ejercicios trabajan con lo que Spark deja escrito: registros de eventos en JSON, registros de texto y tablas copiadas de sus pestañas. Además, los planes ya ordenan una sola vez cuando una ventana pide lo mismo que otra y alguna columna más. Al escribirlo:

- Todos los tiempos, filas y mensajes de las lecciones son medidos: el programa `informe-diario`, en Spark 4.3, con dos executors de dos núcleos y 1 GB. No cambiarlos ni inventar otros. Se midió cada mejora por separado: 6,3 s; sin la columna de texto, 3,6; solo con `broadcast`, 4,8; las dos, 2,3.
- La ejecución adaptativa **no arregló** el reparto descompensado de ese informe. La partición no llegaba a 256 MB: está explicado y medido en b24/l07.
- En el registro, una tarea perdida sale como `WARN`, no como `ERROR`.
- Con DataFrames, Spark 4.3 llama a sus etapas `showString at <unknown>:0`. Por eso se insiste en `setJobDescription`.
- `percentile_approx` da la tarea de en medio por abajo, y Spark UI, por arriba. Con 12 tareas no coinciden.

Desde el bloque 23: la caché, en `_memoria.py`. Como en Spark, se reconoce por el **plan** y no por la variable: otra consulta igual la usa, y `unpersist()` la quita para todas. Cubre `cache`, `persist` con todos los niveles, `storageLevel`, `is_cached`, `checkpoint` y `localCheckpoint` de DataFrame, `cacheTable`, `CACHE [LAZY] TABLE … OPTIONS … AS SELECT`, `UNCACHE`, `CLEAR CACHE` y `refreshByPath`, y lo guardado se dibuja en los planes. Los casos están en `tests/casos_memoria.py`. La web **no tiene memoria que llenar**: ni volcado, ni errores por falta de sitio. Al escribirlo:

- Todas las cifras son medidas: Spark 4.3, dos executors de dos núcleos y 1 GB, ocho millones de movimientos. No cambiarlas ni inventar otras. El informe del repaso: 21,6 s; guardando el detalle, 10,5; guardando el resumen, 6,1.
- En Python, `MEMORY_AND_DISK` guarda empaquetado, y `cache()`, no. En SQL, los mismos nombres guardan sin empaquetar.
- Si otro programa cambia los ficheros, volver a leer la carpeta sigue dando lo guardado. Antes hay que soltarlo.
- `persist` con otro nivel sobre algo guardado no hace nada. Y el nivel es un objeto: `persist("DISK_ONLY")` da `TypeError`.
- Más particiones no arreglan una clave gigante: `collect_list` por cuenta falló con 12 y con 400, y `sum` fue bien con las dos.
- Un plan ya ejecutado lleva dentro de lo guardado el definitivo y el de salida. `inicial`, en `corrector.py`, deja el de salida. En la teoría, ejecutar `explain()` antes que la acción, o sobre algo sin shuffle.
- Con la ejecución adaptativa apagada, Spark reutiliza los shuffles repetidos, y el plan de un bucle no crece igual. Para enseñarlo, encendida.
- Diferencia aceptada, que no hay que enseñar: Spark deja para después de una ventana las columnas calculadas que ella no usa.
- En las pruebas, un código que pregunta por la caché (`storageLevel`, `persist(`…) no usa las tablas aceleradas de `rapido.py`.

Desde el bloque 24: las cuatro pistas de join (`broadcast`, `merge`, `shuffle_hash`, `shuffle_replicate_nl`) en Python y SQL, con el orden de Spark y las que ignora; `ShuffledHashJoin`; y la **poda dinámica de particiones**, en `_poda.py`, que se dibuja en los planes y además abre solo las carpetas necesarias. Los casos están en `tests/casos_joins.py`. La web enseña siempre el plan **inicial**: lo que cambia la ejecución adaptativa está en el cuaderno. Al escribirlo:

- Todas las cifras son medidas: Spark 4.3, dos executors de dos núcleos y 1 GB, 12 particiones. No cambiarlas ni inventar otras. Clave con el 40 % de 12 millones de filas: 7,4 s; con sal en todas las claves, 8,4; con sal solo en ella, 6,3; aparte y con `broadcast`, 5,6. El repaso: 21,2 s; sin la pista vieja, 13,9; con poda, 5,9; con la clave aparte, 5,1.
- La ejecución adaptativa solo parte una partición si pasa de 5 veces la mediana **y** de 256 MB, solo en joins, y según el tipo, solo un lado. La tabla de b24/l07 está comprobada.
- La poda dinámica **no salta** si el filtro es una columna booleana sola o un `IS NOT NULL`. Necesita una comparación. Tampoco sin `broadcast`.
- `spark.sql.shuffle.spreadNullJoinKeys.enabled`, nuevo y apagado de fábrica, reparte los nulos de un `left join`, pero no bajó el tiempo total. El simulador no lo imita.
- Con `createDataFrame`, Spark no sabe lo que ocupa una tabla y no la copia. Para enseñar decisiones automáticas, hay que guardarla en Parquet. Si además se cambia el límite, dejar margen: los dos motores no escriben ficheros del mismo tamaño.
- Diferencias aceptadas, que no hay que enseñar: en un plan, `concat('ES', 1000 + id)` sale en Spark como `cast((id + 1000) as string)`, un `select` detrás de un `union` lo mete dentro de cada rama, y la poda debajo de un `union` no se imita.

Desde el bloque 25: las **funciones propias**. `_udf.py` tiene `udf` (con Arrow y sin él, que no convierten los tipos igual), `spark.udf.register` y cuándo se ejecuta cada una; `_pandas.py`, las conversiones con pandas, `toPandas`, `createDataFrame` con una tabla de pandas, `pandas_udf`, `applyInPandas`, `mapInPandas` y `cogroup`; y `_udtf.py`, las funciones de tabla, `LATERAL`, `lateralJoin` y `TABLE(…) PARTITION BY … ORDER BY …`. Todas salen en los planes. Los casos están en `tests/casos_udf.py`. Al escribirlo:

- **pandas es el auténtico**, y la web lo descarga solo si el código contiene `pandas` o `numpy`: unos 8 MB y 3 segundos, la primera vez. `vite.config.ts` lo copia a la web al compilar, comprobando su huella. PyArrow no se carga: sus conversiones se imitan.
- Todas las cifras son medidas: Spark 4.3, dos executors de dos núcleos y 1 GB. No cambiarlas ni inventar otras. IVA de 40 millones de importes: 1,8 s con Spark, 6,1 con UDF y Arrow, 8,6 sin él y 3,7 con pandas UDF. Filtro: 0,6 contra 10,4. Media por cuenta: 0,8; 4,2 con pandas UDF; 6,6 con `applyInPandas`. `toPandas` de un millón: 0,9 con Arrow y 4,6 sin él. El repaso: 11,5; 11,3; 9,6; 7,6 y 1,9.
- Se midieron en Windows, donde Spark arranca un Python nuevo en cada tarea: entre 1,5 y 2 segundos de cada prueba. Con tablas pequeñas, esa parte engaña. Por eso se usan 40 millones de filas, y la lección lo dice.
- Una UDF se ejecuta **dos veces** si se filtra por la columna que calcula. Con `asNondeterministic()`, una, y Spark no adelanta ningún filtro por delante de ella.
- `first()` y `show()` piden pocas filas, y la función ve menos: para enseñar un lote entero, `collect()`.
- Con Arrow, un `NaN` de pandas entra como nulo, y un entero con nulos llega como decimal.
- Diferencias aceptadas, que no hay que enseñar: `explain()` de un `explode` sobre una UDF sale simplificado; `pd.concat` con textos dentro de `mapInPandas`; fechas, tuplas o `Row` devueltas como texto sin Arrow; y enteros fuera de rango con Arrow.
- `stats()` de un RDD da el máximo y el mínimo con decimales, como Spark cuando está instalado numpy.

Desde el bloque 26: los **ajustes**. `_ajustes.py` tiene todos los que registra Spark 4.3, más de 1.300, con su tipo y su valor de fábrica. `spark.conf` distingue los de arranque, los fijos y los que cambian en marcha, y da los mismos errores; `isModifiable`, `getAll`, `SET`, `RESET` y `SparkConf` completo. Al leer, los ficheros se **parten en trozos** con las reglas de Spark (`maxPartitionBytes`, `openCostInBytes`, `minPartitionNum`), en `_ficheros.py`. Los casos están en `tests/casos_conf.py`. Al escribirlo:

- `_ajustes.py` no se escribe a mano. Al cambiar de versión de Spark, se saca otra vez de su registro (`ConfigEntry.knownConfigs`), probando un valor imposible en cada uno para saber su tipo.
- `SET -v` no está: devuelve la explicación en inglés de más de trescientos ajustes.
- La web no arranca executors: pedir memoria o núcleos no cambia nada, y la lección lo dice.
- YARN y Kubernetes se explican con sus valores de fábrica, sacados de la documentación y del código de Spark 4.3 y Hadoop. No se ha usado ningún clúster.
- Los precios de la lección de coste son inventados, y lo dice. De la energía no se da ninguna cifra.
- Todas las cifras son medidas: Spark 4.3, 24 millones de movimientos, mediana de tres. No cambiarlas ni inventar otras. Agrupar con 1, 2, 4, 6 y 8 núcleos: 42,8; 23,8; 13,9; 12,3 y 11,4 s. Las cuatro formas de repartir 8 núcleos están en b26/l03, y los tiempos de la asignación dinámica, en b26/l04. El repaso: 57,8; 14,4; 15,7 (el `broadcast` no mejora); 14,4; 19,2 y 28,2 s.
- Se midieron con otro programa abierto, que ocupa unos seis núcleos de los 16 hilos. Las de seis y ocho núcleos saldrían algo mejor sin él, y la lección lo dice.
- En Windows, un *shuffle* de 200 particiones o menos es más lento que uno de 2.000: cada tarea escribe un fichero por partición. Con `spark.shuffle.sort.bypassMergeThreshold=1`, 200 bajan de 13,6 a 9,5 s.

Desde el bloque 27: lo que necesita un **programa**. `observe` y `Observation` (`_observa.py`), `addFile`, `addPyFile` y `SparkFiles` (`engine/pyspark/files.py`), y `PySparkLogger` con `SPARK_LOG_SCHEMA` (`engine/pyspark/logger/`). El corrector admite proyectos de varios ficheros: estrena módulos, registros y `sys.argv` en cada ejecución, enseña lo que sale por la salida de errores y dice con qué código termina un `sys.exit`. Los casos están en `tests/casos_programa.py`. Al escribirlo:

- Hilo del bloque: el proceso `comisiones` (tasa del 0,2 %, mínimo de 100). Códigos de salida: 0 bien, 1 fallo del programa, 3 datos no válidos. El 2 no se usa porque es el de `argparse`. El bloque 28 puede probar esas mismas reglas.
- La web no tiene `spark-submit`: los ejercicios usan `runpy` y listas de Python. Lo que dicen las lecciones 6, 7 y 8 está lanzado de verdad, en local y en `local-cluster`. YARN, Kubernetes y `venv-pack` salen de la documentación de Spark 4.3: no se ha usado ningún clúster.
- `Observation.get` se queda esperando **para siempre** en Spark real si la acción no mide (`foreach`, `df.rdd`, `isEmpty`) o si no ha habido ninguna. La web da un aviso. No poner ese caso en `tests/`: cuelga la comparación.
- Con la ejecución adaptativa y un join sin filas, Spark real pierde las medidas y `get` da `assertion failed`. La web da ceros: diferencia aceptada, y la lección 5 lo cuenta.
- Sin sesión abierta, `F.col("x")` da `AssertionError` y `F.udf(f, "string")`, `SESSION_OR_CONTEXT_NOT_EXISTS`; con `StringType()` funciona. En un módulo que se importa, el tipo va siempre como objeto.
- `Py4JJavaError` no es un `PySparkException`, y no tiene `getCondition()`.
- Medido con 24 millones de movimientos: sin contar 3,0 s; tres `observe` 3,8; tres `count()` 4,5; `count()` y `show()` en cada paso 10,5. No cambiarlas ni inventar otras.
- En Windows, `addFile`, `addPyFile`, `--files` y `--py-files` necesitan `winutils.exe`. Sin `HADOOP_HOME`, esos ejercicios no se contrastan allí: lo hace GitHub.

Desde el bloque 28: **pruebas**. `pyspark.testing` (`engine/pyspark/testing/`), con `assertDataFrameEqual` y `assertSchemaEqual`, y `F.randn`. `pytest` es el auténtico, 9.0.2, el de Pyodide: la web lo descarga solo si el código lo nombra o el ejercicio lleva `editor`. Los casos están en `tests/casos_pruebas.py`. Al escribirlo:

- **Ejercicios con `editor`** (b28/l02 en adelante): lo que se escribe es ese fichero, y al ejecutar se lanza `pytest` con `opciones` (`-q` si no se dice). Si es un fichero de pruebas, `fallos` lista cambios en el código, de uno en uno, que las pruebas deben cazar, y `validos`, los que deben seguir pasando. El `nombre` de cada fallo va en subjuntivo: completa «He cambiado el código para que…». El texto que se cambia debe estar una sola vez. Si `editor` es el código, las pruebas ya están en `ficheros`.
- No llamar a un fichero de un ejercicio como a uno de `tests/`: chocan al comprobar.
- En la teoría, un bloque `bash` que empieza por `pytest` seguido de uno `text` se ejecuta y se compara, sin los tiempos. Cada línea de `ficheros` debe salir en la teoría.
- `--lf` no funciona en la web. Los identificadores de `parametrize` con tildes salen como `\xf1`: escribir `ids` sin tildes.
- `assertDataFrameEqual` en Spark 4.3 da por iguales 1.000.001 y 1.000.000, también con `DECIMAL`, y un NaN contra cualquier número. Contra una lista de `Row` no compara tipos ni nombres. Con tablas de pandas, la web lanza `NoSimulado`. Los colores del mensaje no se imitan.
- `F.rand(semilla)` depende del número de particiones: en los ejercicios, fijarlas en `spark.range(0, n, 1, 4)`.
- Python y Java tienen cada uno su carpeta actual: `monkeypatch.chdir` no mueve a Spark. En la web sí, porque es un solo programa. Usar rutas completas.
- Medido en Windows, 20 pruebas, tres veces: una sesión por prueba, 43 s; compartida, 22 s; compartida con `local[2]`, 33 s; con `local[*]` y 16 núcleos, 194 s. Una sola prueba, 8 s. Con 400 columnas, `withColumn` en un bucle, 11,5 s; `withColumns`, 0,4 s. No cambiarlas ni inventar otras.
- En las escenas `codigo`, ocho líneas y unos 50 caracteres por línea: con más, no cabe en el ordenador o en el móvil.

Desde el bloque 29: **calidad de los datos**. `raise_error` y `assert_true` (`Aviso`, en `_expr.py`), `bit_and`, `bit_or` y `bit_xor`, columnas `void` en Parquet y la suma de enteros que desborda. Los casos están en `tests/casos_calidad.py`. Al escribirlo:

- Una columna con `raise_error` o `assert_true` solo se calcula si alguien la pide. No saltan `count`, `drop` ni `select` de otra; saltan `show`, `collect`, `write` y `cache` con `count`. `first`, `take` y `limit` dependen del reparto: Spark mira una partición y, si no basta, varias a la vez. La web hace lo mismo. Un filtro por otra columna va antes, aunque se escriba después.
- La web no lo imita en tres casos, y no se enseñan: con una función de ventana por medio calcula la columna aunque no se pida; con `limit` dentro de un `agg` no recorre todas las particiones; y tras `coalesce(1)`, `first` calcula todas las filas.
- Si varias filas fallan, el mensaje es el de la que llegue primero, y cambia de una vez a otra: en los casos y ejercicios, que solo falle una.
- Un `overwrite` que falla deja la carpeta vacía, y `saveAsTable`, la tabla sin existir. En la web, igual. En Spark real, a veces queda además `_temporary` y no deja crear la tabla otra vez (`LOCATION_ALREADY_EXISTS`).
- Spark reconoce lo guardado con `cache()` por la carpeta, no por sus ficheros: si llega uno nuevo y se repite la carga en la misma sesión, lee lo de antes. La web lo hace solo a veces. Por eso la carga del repaso termina con `clearCache()`.
- Huellas: `sum(xxhash64(...).cast("decimal(38,0)"))`. Sin el `cast` se sale; los nulos no cuentan y hay que añadir `isNull()`; `bit_xor` anula las filas repetidas.
- `F.median` no admite un marco de ventana; `percentile_approx` sí.
- En `pruebas`, dos líneas iguales cuentan como una: se queda el último resultado. Sirve para lanzar dos veces lo mismo; para mirar algo antes y después, escribirlo de dos formas.
- La lección 7 usa Delta: por eso `b29` está entre los bloques que `comprobar.py real` lanza también con su conector.
- Medido con dos executors de dos núcleos y 1 GB, y 24 millones de movimientos: ocho reglas juntas 2,2 s; una a una 3,1; solo guardar 2,0; guardar con `observe` 4,2; guardar y medir después 4,0; repetidos 3,8; referencias 0,9; cuadre total 0,5; por cuenta 3,8; huella 1,9; fila a fila 10,0. No cambiarlas ni inventar otras.
- Hilo del bloque: las cargas diarias de movimientos de varias oficinas. Los motivos de lo apartado dicen lo que está mal, no el nombre de la regla. Código de salida 3 para datos no válidos, como en el 27.

Desde el bloque 30: **seguridad y privacidad**. El cifrado es auténtico y da los mismos bytes que Spark (`_cifrado.py`, sin librerías): `aes_encrypt`, `aes_decrypt`, `try_aes_decrypt`, `hmac`, `hex`, `unhex`, `base64`, `encode`, `to_binary`, columnas binarias en Parquet y JSON, `uuid`, `withMetadata` y `metadata` en `StructField`, `spark.sql.redaction.string.regex` en los planes y `delta.dataSkippingStatsColumns`. Los casos están en `tests/casos_seguridad.py`; `b17_supresion` lleva ese nombre para ir con el conector de Delta. Aún dan `NoSimulado`: `uuid` con semilla. `getMessageParameters()` no está, y un comentario puesto en el esquema (`x STRING COMMENT '…'`) no pasa a `metadata`. Al escribirlo:

- `aes_encrypt` sale distinto cada vez, incluso el mismo DataFrame mostrado dos veces; `uuid`, distinto en cada proceso, pero igual en el mismo DataFrame. `tests/comparar.py` tapa los dos en lo que se imprime; en las `pruebas` se descifra o se mide el largo.
- Una etiqueta de `withMetadata` viaja al copiar, renombrar, unir, agrupar por ella y guardar en Parquet, Delta o tabla. Se pierde al transformar (`upper`, `cast`, `fillna`, `replace`) y en CSV y JSON. En un `union` manda la tabla de la izquierda.
- El plan enseña los literales, la clave incluida (en hexadecimal). Con `redaction.string.regex` vacío (`""`), Spark real destroza la salida: usar `conf.unset`.
- El executor escribe el valor que falla en su registro aunque Python capture el error. La lección 8 lo dice; en la web no se ve.
- Spark a secas no tiene permisos: `GRANT`, `REVOKE` y los roles dan `INVALID_STATEMENT_OR_CLAUSE`. En la web, igual.
- Tras `DELETE` y `VACUUM`, un valor puede seguir en `_delta_log`: como mínimo o máximo de su columna, o en la condición del propio borrado. La web lo reproduce.
- `current_user()` da `alumno` en la web y el usuario del ordenador en Spark real: no ponerlo en la teoría ni en las `pruebas`.
- Un caso que mira ficheros debe imprimir también que los ha encontrado (`os.path.isdir`). `b17_supresion` montaba mal la ruta en Windows, no leía nada en ninguno de los dos lados y salía «igual»: escondía un fallo del simulador que solo se vio en GitHub.
- En las `pruebas`, `glob` es la función: `glob("x/*")`, no `glob.glob(...)`. Mal escrito da el mismo error en los dos lados y el ejercicio se aprueba sin hacer nada.
- Un bloque `python` de la teoría sin su `text` detrás no se ejecuta: si define algo que se usa después, que acabe imprimiendo.
- Datos legales, comprobados en el BOE en diciembre de 2026: RGPD, artículos 4, 5, 6, 9, 12, 17, 25, 32, 33, 34 y 83; LOPDGDD, artículo 32 (bloqueo); Ley 10/2010, artículo 25 (diez años); Código de Comercio, artículo 30 (seis). La reforma europea que cambiaría los avisos (*Digital Omnibus*) era solo una propuesta: revisarlo antes de tocar la lección 1. La web no da asesoramiento legal, y lo dice.
- Medido con dos executors de dos núcleos y 1 GB. Probar cien millones de DNI contra un `sha2`, 6,1 s; con la sal conocida, 6,2. Con 24 millones de cuentas: leer 0,6 s; `mask` 1,1; `sha2` 1,4; `hmac` 4,1; `aes_encrypt` 13,9; una UDF con `hmac` 19,6. En Parquet: 36 MB tal cual, 42 con `hmac` en hexadecimal, 39 en binario y 855 cifrada. No cambiarlas ni inventar otras.
- Datos inventados del bloque: correos en `example.com`, teléfonos `60000000N` y DNI de cifras repetidas. Nunca uno que pueda parecer de alguien.

Desde el bloque 31: **orquestación**. `engine/airflow/` imita Airflow 3.4.1 (`airflow.sdk`): DAG, `@task`, `@task.branch`, `@task.sensor`, `expand`, reglas de disparo, reintentos, avisos, `SparkSubmitOperator`, `DagBag` y `dag.test()`. No hay planificador, ni web, ni `backfill`: no se ejecuta nada hasta llamar a `test()`, y las esperas no se esperan. Lo que falta lanza `NoSimulado`. Los casos están en `tests/casos_airflow.py`, y `comprobar.py airflow` los ejecuta, con los ejercicios que usan DAG sin Spark, en el auténtico y en la imitación. En Windows, el auténtico funciona solo para eso, con `tests/airflow_en_windows.py`. En GitHub, el mismo trabajo ejecuta además las órdenes del cuaderno tal como están escritas. También se corrigieron `size` de un nulo sin ANSI (da `-1`) y `encode` con un carácter imposible; los casos, en `tests/casos_migrar.py`. Al escribirlo:

- En Airflow 3, `ds` es el día en que corre, en hora universal. En Airflow 2 era el anterior. `catchup` viene apagado, los reintentos son 0 y un DAG nuevo está en pausa.
- El estado de un DAG lo deciden sus últimas tareas: una limpieza `all_done` como única del final lo deja en verde aunque falle el cálculo. Lo mismo pasa con un aviso `one_failed`. Por eso se añade `fin`.
- `airflow backfill create --to-date` cuenta el último día a las 0:00: un DAG que sale a las 2:00 deja ese día fuera. Medido. Hay que escribir el siguiente.
- `SparkSubmitOperator` repite cualquier código distinto de 0, también el 3. Para no insistir, `AirflowFailException`.
- Airflow y PySpark no caben en el mismo entorno: su proveedor trae `pyspark-client`, que pisa a PySpark.
- En los ejercicios, el bloque que lanza el DAG va dentro de `if __name__ == "__main__":`, como en Airflow de verdad.
- Migración: medido con PySpark 3.5.8. Con `spark.sql.ansi.enabled` a `true`, falla con lo mismo que 4.3. De ahí el consejo de la lección 9. Con ANSI apagado, la web calcula como Spark 3; el resto de los cambios no se imita, y lo dice.
- PySpark 4.3 pide Python 3.11 o posterior. Siete cuadernos decían 3.10, y se han corregido.
- Hilo del bloque: las comisiones y los saldos de cada noche. En `pruebas`, `plan` es un ayudante del corrector: no llamar así a la función del ejercicio.

Desde el bloque 32: **flujos**. `readStream` y `writeStream`, en `streaming.py`; la consulta, los lotes, el checkpoint y el reloj, en `_flujos.py`; las fuentes (ficheros, Kafka, Delta y `rate`), en `_fuentes.py`; los destinos (ficheros, Delta, Kafka, consola, memoria, `noop` y `foreachBatch`), en `_destinos.py`. El Kafka es de mentira: `engine/kafka/` imita `kafka-python` 3.0.13, con los mensajes en la memoria de la página. Los casos están en `tests/casos_flujos.py`. Al escribirlo:

- En la web no hay nada de fondo. Los lotes se ejecutan cuando el programa espera: `processAllAvailable()`, `awaitTermination()` o `time.sleep()`, que adelanta un reloj propio y no hace esperar. Una prueba que mire la tabla sin esperar da un resultado distinto cada vez en Spark real: esperar siempre.
- El checkpoint lleva las mismas carpetas y el mismo contenido que el de Spark, salvo `state`, que es la historia de las filas.
- **No está, y lanza `NoSimulado`:** `explain()` de un flujo, `realTime` y `socket`. Lo que falta del bloque 33 está más abajo.
- `numInputRows` con un `where` sobre CSV: Spark cuenta solo las filas que pasan, porque filtra al leer; el simulador, todas. No usarlo en un ejercicio. La lección 2 lo dice.
- **Kafka auténtico en las pruebas:** `comprobar.py real` descarga Kafka 4.3.2 en `.spark/kafka` y `tests/kafka_real.py` lo arranca con el Java de Spark. Cada ejercicio con `localhost:9092` estrena servidor. Kafka confirma un tema antes de enseñarlo en la lista, y en GitHub se notó: las pruebas lo crean siempre con `wait_for_metadata=True`. Un cliente que se queda abierto sigue llamando desde su hilo, y sus avisos aparecen en la lección siguiente: las pruebas cierran todos los clientes entre un ejercicio y otro, reservan el puerto del servidor cerrado y callan los avisos de `py4j`. El orden entre particiones no está garantizado: ordenar antes de imprimir.
- El corrector pone a los ficheros fechas de segundo en segundo, en el orden en que se escriben en el ejercicio: es el orden en que los lee un flujo.
- En Windows, el checkpoint de Spark real necesita `checkpointFileManagerClass`; ya lo pone `comprobar.py`.
- Medido, en los cuadernos: 0,21 s por lote con 4 particiones y 0,80 con 200; sesenta ficheros de uno en uno, 6,27 s, y juntos, 0,31. No inventar otras.

Desde el bloque 33: **flujos avanzados**. Ventanas, sesiones, `window_time` y marcas de agua, en `_tiempo.py`; joins entre flujos, en `_cruces.py`; `transformWithState` y `TwsTester`, en `_estado.py`; los vigilantes (`StreamingQueryListener`) y las marcas por lote, en `_flujos.py`. Casos en `tests/casos_tiempo.py`. Al escribirlo:

- La marca de agua va un lote por detrás, y hay dos: lo tardío se descarta con la del lote **anterior**; lo que se cierra, con la de este. Al final, Spark añade un lote sin datos para cerrar lo que quede listo.
- **No está, y lanza `NoSimulado`:** `F.window` dentro de un `where`, `explain()` de una consulta con ventana, `timeMode="ProcessingTime"`, `ttlDurationMs`, el estado inicial, `applyInPandasWithState`, `transformWithStateInPandas` y leer el estado con `statestore`. Lo del reloj, la caducidad, el estado inicial y la lectura del estado están en el cuaderno.
- `transformWithState` pide en Spark real el paquete `protobuf` y el almacén RocksDB. `handleInputRows` recibe sus argumentos por posición; `handleExpiredTimer`, por nombre: han de llamarse `timerValues` y `expiredTimerInfo`. Con `ProcessingTime` y `availableNow`, el flujo no termina nunca.
- Si un ejercicio o la teoría enseñan `numRowsTotal` o las filas descartadas, el destino debe ser `noop` o `memory`. Con `foreachBatch` y un `orderBy` dentro, Spark real calcula el lote dos veces y da el doble.
- Los avisos de un vigilante llegan en otro hilo: hay que esperar a `onQueryTerminated`, y comparar listas, no lo que se imprime.
- `numRowsDroppedByWatermark`, en una agregación, cuenta grupos ya sumados en cada tarea, no filas.
- `current_timestamp()` vale ya lo mismo en todas las filas de una acción, como en Spark. Antes cambiaba de una a otra.
- En cuanto hay algo guardado con `cache`, el simulador escribe el plan de cada consulta para compararlo. Una operación cuyo plan no se sepa escribir debe lanzar ahí `SinPlan` (`_arbol.py`), nunca `NoSimulado`. El bloque solo no lo detectaba, y el curso entero sí: antes de publicar, `python tests/ejecutar.py salida.json --sim` pasa todos los casos seguidos en un par de minutos.
- Los ejercicios de estado propio usan casi todos `TwsTester`: arrancar un flujo con RocksDB en Windows tarda varios segundos.

Desde el bloque 34: **aprendizaje automático**. `engine/pyspark/ml/` repite los algoritmos de Spark 4.3 en Python puro, con su mismo azar: con los mismos datos y la misma semilla salen el mismo modelo y las mismas notas. Están las piezas de `feature`, `Pipeline`, `LinearRegression`, `LogisticRegression`, árboles, bosques y refuerzo, `KMeans`, los evaluadores, `CrossValidator`, `TrainValidationSplit`, guardar y leer, y piezas propias. Casos en `tests/casos_ml.py`. Al escribirlo:

- **No está, y lanza `NoSimulado`:** `pyspark.ml.stat`, `recommendation`, `fpm` e `image`, `loss="huber"`, los límites de `LogisticRegression`, `validationIndicatorCol`, `SparseMatrix`, `predict_batch_udf` y los árboles con más de 10.000 filas.
- `BinaryClassificationEvaluator` con un árbol suelto lee en `rawPrediction` los recuentos de cada hoja, sin dividir, y da un AUC engañoso (0,602 en vez de 0,844). En las lecciones se mide siempre con `rawPredictionCol="probability"`. Lo explica la lección 8.
- Fijar siempre `seed`, redondear antes de imprimir y pasar por `float(...)` lo que sale de un vector: si no, se imprime `np.float64`, y los últimos decimales cambian.
- Todo con pocos cientos de filas: en el navegador, un ejercicio no debe pasar de unos segundos.
- numpy no se imita. La web lo descarga con pandas solo si el código usa `toArray`, `.values`, `.indices` o `clusterCenters` (`src/trabajador.ts`).
- Escena nueva, `puntos` (b34/l04): puntos en unos ejes que cambian de sitio o de color en cada paso, con rectas, zonas, textos y centros. Sus opciones, en el comentario de `Puntos`, en `Escenas.tsx`.
- El azar va por particiones. `createDataFrame` reparte una lista en lotes, como Spark: 90 filas en 4 particiones son 22, 22, 22 y 24. Con `range` y con `spark.range` son 22, 23, 22 y 23. Hasta este bloque el simulador lo hacía todo de la segunda forma, y el modelo salía distinto si las filas no eran múltiplo de 4. Lo vigila el caso `b34_reparto`.
- Un `real` lanzado a la vez que la voz o que `web` puede fallar en la primera operación de cada proceso (`Py4JJavaError`), porque el ordenador no da abasto. Repetirlo solo antes de buscar el fallo en la lección.
- En un cuaderno, no enseñar cuántos trabajos lanza un `CrossValidator`: cambia en uno o dos de una vez a otra (185, 186, 187), y la publicación se para. La prueba de una rama con `solo` no ejecuta los cuadernos: repetirlos antes varias veces en el PC.
- El código inicial de un ejercicio debe tener 4 líneas o más: la prueba de la web mira la cuarta.
- Medido con 3 millones de filas y 8 núcleos: logística, 5,2 s sin `cache` y 2,5 con él; bosque de 20 árboles, 5,7 s; refuerzo de 20, 22,6. No inventar otras.

Desde el bloque 35: **banca aplicada**. No añade nada al simulador: usa ventanas, uniones y MLlib con casos completos. Al escribirlo:

- **Todo inventado**: clientes, importes, límites y casillas. Cada lección lo dice. Ningún límite se presenta como el que usa un banco de verdad.
- Lo legal se leyó en su fuente oficial en diciembre de 2026, y se cita con su artículo: Ley 10/2010 (arts. 17, 18, 24 y 25), RGPD (art. 22), Reglamento 575/2013 (arts. 178, 392 y 395), Circular 4/2017 del Banco de España, sentencias C-634/21 y C-203/22 del TJUE, y Reglamento de IA (anexo III; se aplica desde el 2-12-2027). **Cambian**: revisarlo si se vuelve a tocar. EUR-Lex no se deja leer con un programa; el BOE y curia.europa.eu, sí. La regla de los cuatro quintos se cita como referencia de EE. UU., no como ley de aquí.
- La trampa de todas las lecciones es la misma: usar un dato que el día de decidir aún no existía. Al inventar datos, comprobar que las variables no miran más allá del corte.
- `width_bucket` lanza `NoSimulado`: los tramos se hacen con `F.when`.
- Un modelo entrenado con `weightCol` infla las probabilidades: sirve para ordenar, no para multiplicar por euros. Y una regresión puede fallar en un extremo aunque ordene bien. En el cuaderno, con tres millones de pagos: para los importes de más de 5 veces la media dice 1.116 fraudes, y hubo 202; un bosque dice 157. No inventar otras cifras.
- **El curso entero ya no cabe en una sola pasada en el PC.** Tras una hora, Windows se queda sin conexiones internas (`No buffer space available`, `WinError 10055`, `Py4JJavaError`, Kafka que no arranca) y fallan los últimos bloques. No es del curso: se repiten sueltos los bloques afectados, con un minuto entre uno y otro. En el 35, 24 diferencias de 1.758; repetidas, solo queda `b15-l01-e3`, que en Windows siempre sale distinta. GitHub no tiene ese límite.
- Una prueba que acaba en error en la propia solución pasa la comparación, porque da el mismo error en los dos lados. Mirar qué devuelve cada una.
- Medido en el cuaderno: la unión del círculo, unos 9 s con la cuenta gigante (900 millones de parejas) y unos 2 sin ella (43 millones).

Desde el bloque 36: **más allá de lo habitual**. Casos en `tests/casos_masalla.py`. Al escribirlo:

- **`pyspark.pandas`** (`engine/pyspark/pandas/`) usa por dentro el pandas auténtico e imita lo que Spark hace distinto: orden de los grupos, percentiles aproximados, lo que no está hecho y el límite de filas al enseñar. Su plan no se imita: `spark.explain()` lanza `NoSimulado`, y está en el cuaderno.
- **Spark Connect** (`_connect.py`): `builder.remote(...)` abre una sesión en la que cada DataFrame guarda cómo se hace, no el resultado. Por eso los errores de nombres llegan tarde y una vista cambiada cambia lo ya pedido. No hay servidor: la web lo dice. La web suelta también la sesión remota antes de cada ejecución (`src/trabajador.ts`). Una sesión remota y otra normal no caben en el mismo programa; las pruebas las lanzan aparte (`CONNECT=1`) y de una en una, porque el puerto es siempre el 15002. En Spark real, encadenar unos 50 `where` o más da `Max iterations (100) reached`.
- **Grafos** (`engine/graphframes/`): GraphFrames 0.12.3, el mismo resultado sin lanzar los trabajos de Spark. No están los patrones sin dirección ni los de número variable de pasos.
- **Fuentes propias** (`datasource.py`): leer, escribir, repartir, empujar filtros y `commit` o `abort`. Lo que la fuente dice haber filtrado, Spark no lo vuelve a comprobar, y el simulador tampoco. Una fuente registrada sigue registrada en la sesión: el ejercicio que registra una necesita sesión nueva, y `validar_ejercicios.py` lo hace solo.
- Un caso puede salir bien solo y mal detrás de otros: con algo guardado en `cache`, leer una fuente propia fallaba, y `real b36` no lo veía. Antes de publicar, pasar `python tests/ejecutar.py salida.json --sim` entero y comparar los casos nuevos con su pasada suelta (`SOLO=b36`).
- `foreach` y `foreachPartition` de un DataFrame pasan ya por el RDD: cada tarea lleva su copia de las variables, como en Spark real.
- En un ejercicio, dos `pruebas` con el mismo texto se pisan: no repetir.
- Con el PC cargado, el Python que ayuda a Spark tarda más de 10 segundos en arrancar y sale `calling oN.getResult`. No es del curso: las pruebas lo repiten solas.
- **Lo de plataformas (l09) cambia mucho**: se leyó en la documentación oficial en diciembre de 2026. Revisarlo si se vuelve a tocar. No lleva precios.
- **Medido** en un PC de 16 hilos y 32 GB, primera vez: con 100.000 filas, pandas 0,35 s, Polars 0,01, DuckDB 0,05 y Spark 4,6; con 100 millones, 12,5, 1,0, 2,4 y 18,3. No inventar otras.

Desde el bloque 37: **entrevistas y certificación**. Casos en `tests/casos_entrevista.py`. No lleva cuaderno. Al escribirlo:

- **Simulacros** (`l09` y `l10`): `simulacro: 90` en la lección cambia la pestaña de preguntas por `src/partes/Simulacro.tsx`: reloj, nada corregido hasta entregar y resultado por temas. Son 45 preguntas de 4 opciones, con el peso de cada sección de la guía oficial. Cada una lleva `tema` y `repasa`, la lección donde se explica. El intento a medias se guarda en `sparky:simulacro:<lección>`, fuera del progreso y de la copia; al entregar cuenta como las preguntas de cualquier lección. Pruebas: `comprobar.py examenes simulacro simulacromovil`.
- **Preguntas con código**, en cualquier lección: `codigo` sale debajo del texto y `sale` es lo que imprime. Las pruebas lo ejecutan y, en Spark real, lo comparan; además, la respuesta buena tiene que ser ese mismo texto. En las preguntas, lo que va entre acentos graves sale como código; si lleva acentos graves dentro, se rodea con dos.
- Dos preguntas de una lección no pueden tener el mismo texto («¿Qué imprime?»): lo contestado se guarda por la huella del texto.
- **Los datos de la certificación (l08) cambian**: se leyeron el 1-1-2027 en la guía oficial, publicada el 8-10-2026. Revisar número de preguntas, tiempo, precio, secciones y pesos antes de publicar algo que los toque. La guía no dice la nota de corte ni la versión de Spark. No se copia ninguna pregunta oficial, tampoco las de ejemplo.
- `orderBy` y `sortWithinPartitions` ignoran los argumentos que no conocen, como `descending=True`, igual que Spark real. `INSERT OVERWRITE DIRECTORY` y un `QUALIFY` con `count(*)` no están igual que en Spark: no usarlos.

Lo que no se pueda simular con honestidad (rendimiento real, un servidor de Kafka, Iceberg, clústeres) llevará cuadernos para Spark real en `cuadernos/`, además de ejercicios razonados en la web. La web debe decir siempre qué es simulado.

Desde el bloque 38: **un proyecto entero, lección a lección**. Casos en `tests/casos_proyecto.py`; cuaderno, `b38-cierre.ipynb`. Al escribirlo:

- **Clave `proyecto:`** en una lección: `{ruta: contenido}`, como `ficheros`. La web enseña esos ficheros debajo de la teoría («El proyecto al acabar esta lección») y la teoría se ejecuta con ellos en la carpeta. No hace falta que sus líneas salgan en la teoría. Un ejercicio los reutiliza con un ancla de YAML: `proyecto: &proy` y `ficheros: *proy`.
- El código es **uno solo**, el mismo en todas las lecciones y en el cuaderno. Si se cambia una función, hay que cambiarla en todas: se generaron desde una única carpeta con un guion, no a mano.
- Decisiones del cierre: sin fichero, con un importe que no se lee, sin un cambio o si no cuadra, se para (código 3). Una cuenta desconocida, otra moneda o una fecha futura se apartan con su motivo y vuelven a entrar al día siguiente. Los repetidos se buscan también en los 7 cierres anteriores. La marca `cierres/DIA.json` se escribe la última. Rehacer va siempre en cadena.
- Comprobado en Spark real: al leer una carpeta de CSV con las columnas en otro orden, las mezcla por posición y no avisa. Y si unas particiones de Parquet tienen una columna que otras no, hace falta `mergeSchema`.
- Después de un bloque `pytest` en la teoría, Python recuerda los módulos que cargaron las pruebas. Si se ha estropeado el código a propósito, hay que lanzar `pytest` otra vez después de arreglarlo, o el bloque siguiente usa el estropeado.
- Medido en el cuaderno: tres millones de movimientos y doscientas mil cuentas, unos 31 s con cuatro núcleos y 3 GB, y cuadra con un total calculado sin Spark. Las 20 pruebas del proyecto tardan unos 3 minutos en Spark real. En Windows, `--py-files` sigue pidiendo `winutils`: el cuaderno no lo usa, y lo dice.

Desde el bloque 39: **un sistema en tiempo real, lección a lección**. Casos en `tests/casos_proyecto.py`; cuaderno, `b39-fraude.ipynb`. El código es uno solo, como en el 38. Al escribirlo:

- Decisiones del sistema: dos flujos, uno que lo guarda todo (archivo) y otro que vigila (vigía). Un mensaje roto se aparta y no para nada, al revés que en el cierre. Un caso por tarjeta; se cierra a los 30 minutos sin sospechas. El `MERGE` coloca el total, no suma. Primero se envía el aviso y después se apunta: mejor repetido que perdido.
- La espera de la marca de agua son 40 minutos: los 30 de «llega tarde», los 5 de «hora futura» y 5 de margen. La marca de agua va siempre un lote por detrás.
- `transformWithState` ejecuta la clase en otros procesos: la carpeta del proyecto tiene que estar en su ruta. En un clúster, `--py-files`; en las pruebas vale la carpeta actual.
- Los avisos de un `StreamingQueryListener` llegan por otro hilo y a veces después de acabar. En Windows, `os.replace` falla si alguien está leyendo el fichero. `fraude/pulso.py` tiene en cuenta las tres cosas.
- Kafka borra por la hora **del mensaje**. Con mensajes de una fecha pasada hace falta `log.retention.ms=-1`, en `tests/kafka_real.py` y en el cuaderno.
- Comprobado en Spark real: con memoria, `spark.sql.shuffle.partitions` se queda con el valor del primer arranque. Si se borra el checkpoint de un flujo que escribe en Delta, las filas se añaden otra vez. El simulador dice siempre `numShufflePartitions: 1`.
- Una lección cuyo **proyecto** usa Delta entra en la tanda de Delta, aunque su teoría no lo nombre (`programa`, en `tests/validar_ejercicios.py`). Un bloque nuevo con Delta hay que añadirlo a la lista de `comprobar.py`, en `real`: si falta, sus ejercicios **no se ejecutan y no avisa**. Señal: el número de «iguales» es menor que el de ejercicios y teorías.
- Si un ejemplo crea varios ficheros seguidos para un flujo, cada uno lleva su hora con `os.utime`. En Linux pueden quedar con la misma, y Spark los lee en cualquier orden. En Windows no se nota: lo encontró GitHub. Los de `ficheros` y `proyecto` ya la llevan.
- En un `pasos` de vídeo, dos puntos seguidos de un espacio convierten la frase en otra cosa. O comillas, o un punto.
- Medido en el cuaderno, con Spark y Kafka auténticos en un ordenador: el aviso llega en unos 8 s, y en unos 18 s con 200.000 operaciones enviadas de golpe. Tras un apagón a mitad de un aviso no falta ninguno. Las 25 pruebas tardan algo más de un minuto en Spark real.

## Cuadernos para Spark real

En `cuadernos/`, uno por tema que la web no puede ejecutar o solo imita: `b17-delta.ipynb`, `b17-iceberg.ipynb`, `b21-planes.ipynb` (el código que genera Spark, cuánto se nota y el plan definitivo), `b22-spark-ui.ipynb` (abrir Spark UI, preguntarle desde Python y leer el registro de eventos), `b23-memoria.ipynb` (niveles, volcado, el límite del driver y un bucle que crece), `b24-joins.ipynb` (el plan definitivo, filas por tarea, sal, clave aparte y poda dinámica), `b25-funciones.ipynb` (tiempos de cada clase de función, llamadas, y `toPandas` con Arrow y sin él), `b26-configurar.ipynb` (qué ajuste gana, la trampa de `getOrCreate`, más núcleos, y particiones y trozos de varios tamaños), `b27-programa.ipynb` (un proyecto en disco lanzado con `spark-submit`: códigos de salida, el orden de las opciones, el módulo que falta y el zip), `b28-pruebas.ipynb` (un proyecto con sus pruebas, el código estropeado a propósito, la sesión compartida y la tolerancia), `b29-calidad.ipynb` (lo que cuesta cada control, la comprobación que no salta, un `overwrite` que falla y la carga del repaso), `b30-seguridad.ipynb` (adivinar un hash, lo que ocupa una columna cifrada, lo que cuenta un plan y la entrega del repaso), `b31-orquestacion.ipynb` (cuatro noches con sus códigos de salida, rehacer lo que falta, la prueba de ANSI y cómo instalar Airflow), `b32-flujos.ipynb` (un flujo que trabaja solo, 200 particiones frente a 4, los ficheros de cada ritmo y un corte a mitad), `b32-kafka.ipynb` (descarga un Kafka auténtico, lo arranca con Java, sin Docker, y lo lee con Spark), `b33-flujos-avanzados.ipynb` (la memoria con marca de agua y sin ella, leer el estado como una tabla, un temporizador con reloj, un estado que caduca solo y empezar con el estado ya cargado), `b34-mllib.ipynb` (un millón de filas: `cache`, qué modelo tarda más, cuántas filas hacen falta, `parallelism`, puntuar y más núcleos), `b35-banca.ipynb` (tres millones de pagos, con reglas, regresión y bosque frente a frente; y un círculo entre tres millones de transferencias, con la cuenta gigante y sin ella), `b36-mas-alla.ipynb` (el plan de la API de pandas, un grafo de 200.000 cuentas, una fuente propia repartida y la misma cuenta en pandas, Polars, DuckDB y Spark) y `b36-connect.ipynb` (un servidor de Spark Connect de verdad: errores tarde, vistas que cambian y un programa que se cae sin tirar el servidor). `b38-cierre.ipynb` monta el proyecto en el disco, lanza tres noches con `spark-submit`, rehace una corrección, pasa las 20 pruebas y cierra un día de tres millones de movimientos. `b39-fraude.ipynb` arranca un Kafka auténtico, deja el vigilante encendido en otro proceso, lo apaga de golpe a mitad de un aviso y le manda doscientas mil operaciones. Cada uno se descarga lo que necesita y funciona igual en Windows, Mac y Linux. Las lecciones enlazan a la copia de GitHub, así que el enlace no abre hasta que se publica.

`python scripts/comprobar.py cuadernos` los ejecuta enteros en un entorno con las versiones que pide su celda `%pip install`, y compara lo que sale con lo guardado. Con `--escribe` guarda las salidas nuevas. GitHub lo hace también antes de publicar.

## Pendiente técnico

- El certificado no se puede verificar, porque el progreso solo está en el navegador, y así lo dice. `datosCertificado`, en `src/certificado.ts`, reúne lo que habría que mandar a un servidor para que lo compruebe y lo firme. Hasta entonces, nada de códigos ni sellos.
- Las novedades posteriores a Spark 4.0 se contrastan con la documentación oficial al escribir cada lección.
