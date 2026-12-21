# Plan de trabajo

El temario completo está en [`content/curso.yaml`](../content/curso.yaml). Este documento dice qué toca ahora y con qué criterio.

## Estado

- **Hecho:** aplicación, simulador y bloques 1 (9 lecciones), 2 (8), 3 (7), 4 (7), 5 (7), 6 (7), 7 (7) y 8 (7). La última de cada bloque es de repaso. Los cinco primeros forman la etapa Fundamentos; el 6, el 7 y el 8 ya son de Transformar datos.
- **Siguiente:** bloque 9, Agregaciones: 8 lecciones previstas, la última ya es el repaso, con un cuadro de mando de oficinas. Da por sabido `groupBy` con `agg`, `count`, `count_if`, `max_by`, `try_sum`, sumar ceros con `unionByName` y, del bloque 8, `decimal` con un solo redondeo al final, la suma de control (las partes dan el total) y no mezclar divisas al sumar. El repaso del 8 promete contar bien, medianas y percentiles, tablas cruzadas y subtotales. El simulador necesitará `pivot`, `unpivot`, percentiles, `rollup` y `cube`.
- **Después:** bloque 10, y así en orden. Un bloque por conversación.

## Mínimos de cada lección

El curso debe ser **amplio y profundo**, no un resumen.

- Vídeo de 2 a 5 minutos, con ejemplos bancarios concretos.
- Teoría completa: explicación, ejemplos de código con su resultado, errores habituales y cuándo no usarlo.
- De 5 a 8 preguntas.
- De 5 a 8 ejercicios, de menor a mayor dificultad, con al menos uno de nivel 3.
- La última lección del bloque es un repaso: un caso práctico con 8 ejercicios o más que mezcla lo aprendido.

El temario puede crecer. Si al escribir un bloque un tema pide más espacio, se añade una lección.

Las pruebas comprueban solas estos mínimos, salvo los 8 ejercicios del repaso.

## Simulador

Ya cubre: `select`, `filter`, `withColumn`, `groupBy/agg`, `orderBy`, nulos, `union`, `distinct`, RDD básicos, `when`, textos y fechas básicas, `Decimal`, expresiones SQL en cadenas, `local[N]`, cierre de sesión y el recuento de trabajos. Desde el bloque 3, también:

- Todas las formas de crear tablas, esquemas DDL y `StructType`, y listas, mapas y estructuras (crear, mostrar y leer campos).
- `df.columna` ligada a su tabla (`MISSING_ATTRIBUTES`), nombres con puntos y acentos graves, y `transform`.
- Dos comportamientos poco conocidos de Spark: usar un alias creado antes en el mismo `select`, y filtrar u ordenar por una columna que un `select` anterior quitó.

Desde el bloque 4: `rlike`, `ilike`, `offset`, `F.rand`, `greatest`, `least`, `count_if`, orden por posición y muestras (`sample`, `randomSplit`, `sampleBy`). Con semilla, las muestras dan **las mismas filas** que Spark real, porque usan su generador. Se imita también un fallo de PySpark: `sample(0.1, seed=42)` ignora la semilla.

Desde el bloque 5: `coalesce` con conversión de tipos, `nvl`, `nvl2`, `ifnull`, `nullif`, `zeroifnull`, `nullifzero`, `equal_null`, `isnan`, `nanvl`, `try_divide`, `max_by`, `min_by`, `any_value`, `bool_or`, `bool_and` y `replace`. NaN se comporta como en Spark: es igual a sí mismo, el mayor de todos los números, y `fillna` y `dropna` lo tratan como nulo.

Desde el bloque 6: todas las funciones de texto habituales, listas sencillas (`split`, `get`, `element_at`, `array_join`, `sort_array`, `slice`), `format_string`, `mask`, `levenshtein`, resúmenes `sha2` y `md5`, y las expresiones regulares (`regexp_*`). `engine/pyspark/sql/_regex.py` traduce los patrones de Java a Python: `\w` sin ñ ni tildes, `\p{L}`, `$1` y los mismos errores. Lo que Python no puede imitar avisa con `NoSimulado`. Cuando Spark real falla con un error interno de Java (`rlike`, `split` o `format_string` con un patrón incorrecto), el simulador da un mensaje más claro: es la única diferencia aceptada.

Desde el bloque 7: `date`, `timestamp` y `timestamp_ntz`, formatos de lectura y escritura con los mismos errores, sumas y diferencias, intervalos sencillos, `trunc`, `date_trunc`, `last_day`, `next_day`, `extract`, `sequence`, y `filter`, `transform`, `exists` y `forall` con `lambda`. `_fechas.py` tiene el calendario y `_zonas.py`, las zonas horarias, porque el navegador no las trae. El «ordenador» simulado está siempre en `Europe/Madrid`. En un ejercicio de zonas, fija `spark.sql.session.timeZone` y compara textos o fechas; no uses `current_date` en un resultado que se compare. Aún dan `NoSimulado`: `F.window`, `aggregate`, `make_interval` y los intervalos que mezclan meses y días.

Desde el bloque 8: `decimal` exacto con la precisión y la escala de Spark en cada operación, `float` de 32 bits, `round`, `bround`, `ceil` y `floor` con decimales, logaritmos y potencias, `format_number`, `to_number`, `to_char` y las funciones `try_*`. Los desbordamientos y las conversiones dan los mismos errores, y con `spark.sql.ansi.enabled` en `false`, los mismos nulos y números falsos. Cada tabla recuerda el modo que había al crearla. Las sumas de `double` se hacen por particiones, así que su último decimal depende del reparto, como en Spark. Aún dan `NoSimulado`: `hex`, `conv`, `bin`, `width_bucket` y la trigonometría.

Hay que ampliarlo al llegar a cada tema: `pivot` y percentiles (b09), `join` (b10), ventanas (b11), `spark.sql` (b12), funciones de mapas y estructuras (b13), `read` y `write` (b14 y b15), catálogo (b16), planes fieles (b21), UDF (b25).

Lo que no se pueda simular con honestidad (rendimiento real, Kafka, Delta Lake, MLlib, clústeres) llevará cuadernos para Spark real en `cuadernos/`, además de ejercicios razonados en la web. La web debe decir siempre qué es simulado.

## Pendiente técnico

- Las novedades posteriores a Spark 4.0 se contrastan con la documentación oficial al escribir cada lección.
