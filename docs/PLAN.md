# Plan de trabajo

El temario completo está en [`content/curso.yaml`](../content/curso.yaml). Este documento dice qué toca ahora y con qué criterio.

## Estado

- **Hecho:** aplicación, simulador y bloques 1 (9 lecciones), 2 (8), 3 (7), 4 (7) y 5 (7). La última de cada bloque es de repaso. Con esto termina la primera etapa, Fundamentos.
- **Siguiente:** bloque 6, Textos y expresiones regulares: 7 lecciones previstas, la última ya es el repaso. Da por sabido lo del bloque 5: `isNull`, `eqNullSafe`, `count_if`, `dropna`, `fillna`, `replace` (valores completos, no trozos de texto), `coalesce`, `nullif(trim(x), "")`, `isnan`, `max_by` y los duplicados. Del 4 ya se conocen `trim`, `upper`, `lower`, `contains`, `like` y un `rlike` sencillo; las expresiones regulares se explican aquí desde cero.
- **Después:** bloque 7, y así en orden. Un bloque por conversación.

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

Hay que ampliarlo al llegar a cada tema: expresiones regulares (b06), fechas con formato (b07), `pivot` y percentiles (b09), `join` (b10), ventanas (b11), `spark.sql` (b12), funciones de mapas y estructuras (b13), `read` y `write` (b14 y b15), catálogo (b16), planes fieles (b21), UDF (b25).

Lo que no se pueda simular con honestidad (rendimiento real, Kafka, Delta Lake, MLlib, clústeres) llevará cuadernos para Spark real en `cuadernos/`, además de ejercicios razonados en la web. La web debe decir siempre qué es simulado.

## Pendiente técnico

- Las novedades posteriores a Spark 4.0 se contrastan con la documentación oficial al escribir cada lección.
