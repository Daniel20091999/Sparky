# Plan de trabajo

El temario completo está en [`content/curso.yaml`](../content/curso.yaml). Este documento dice qué toca ahora y con qué criterio.

## Estado

- **Hecho:** aplicación, simulador y las 5 primeras lecciones del bloque 1.
- **Siguiente:** completar el bloque 1. Son 3 lecciones nuevas y más ejercicios en las 5 publicadas, hasta llegar al mínimo de abajo.
- **Después:** bloque 2, y así en orden. Un bloque por conversación.

## Mínimos de cada lección

El curso debe ser **amplio y profundo**, no un resumen.

- Vídeo de 2 a 5 minutos, con ejemplos bancarios concretos.
- Teoría completa: explicación, ejemplos de código con su resultado, errores habituales y cuándo no usarlo.
- De 5 a 8 preguntas.
- De 5 a 8 ejercicios, de menor a mayor dificultad, con al menos uno de nivel 3.
- La última lección del bloque es un repaso: un caso práctico con 8 ejercicios o más que mezcla lo aprendido.

El temario puede crecer. Si al escribir un bloque un tema pide más espacio, se añade una lección.

## Simulador

Ya cubre: `select`, `filter`, `withColumn`, `groupBy/agg`, `orderBy`, nulos, `union`, `distinct`, RDD básicos, `when`, textos y fechas básicas, `Decimal`, expresiones SQL en cadenas y el recuento de trabajos.

Hay que ampliarlo al llegar a cada tema: muestras y `rlike` (b04), expresiones regulares (b06), fechas con formato (b07), `pivot` y percentiles (b09), `join` (b10), ventanas (b11), `spark.sql` (b12), mapas y estructuras (b13), `read` y `write` (b14 y b15), catálogo (b16), planes fieles (b21), UDF (b25).

Lo que no se pueda simular con honestidad (rendimiento real, Kafka, Delta Lake, MLlib, clústeres) llevará cuadernos para Spark real en `cuadernos/`, además de ejercicios razonados en la web. La web debe decir siempre qué es simulado.

## Pendiente técnico

- Cargar cada lección bajo demanda antes de pasar de unas 30: ahora van todas en el mismo fichero JavaScript.
- Las novedades posteriores a Spark 4.0 se contrastan con la documentación oficial al escribir cada lección.
