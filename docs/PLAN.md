# Plan del curso

| Bloque | Lecciones previstas | Estado |
|---|---|---|
| 1. Orígenes y fundamentos | Qué es, historia, arquitectura, primer DataFrame, evaluación perezosa | **Publicado** |
| 2. DataFrames en el día a día | select y columnas; filter y condiciones; withColumn y when; ordenar y limitar; valores nulos | Siguiente |
| 3. Limpiar y transformar | textos; fechas; decimales y dinero; conversiones y errores ANSI; duplicados | |
| 4. Agrupar y combinar | groupBy y agg; tipos de join; joins problemáticos (claves repetidas y nulas); union; pivot | |
| 5. Spark SQL y ventanas | vistas y SQL; CTE y subconsultas; row_number y rank; saldos acumulados; lag y lead | |
| 6. Leer y guardar datos | CSV y esquemas; JSON y datos anidados; Parquet; partitionBy; modos de escritura | |
| 7. El motor por dentro | RDD; particiones; shuffle; jobs, stages y tasks; leer explain | |
| 8. Rendimiento | caché; broadcast; datos descompensados; ejecución adaptativa; UDF frente a funciones propias | |
| 9. Del cuaderno a producción | estructura del código; pruebas; calidad de datos; configuración; spark-submit | |
| 10. Tiempo real y aprendizaje automático | Structured Streaming; ventanas de tiempo; MLlib; detección de fraude | |
| 11. Proyecto final | ingesta, limpieza, cálculo, controles e informe | |

## Simulador

Ya cubre: `select`, `filter`, `withColumn`, `groupBy/agg`, `orderBy`, nulos, `union`, `distinct`, RDD básicos, `when`, textos y fechas básicas, `Decimal`, expresiones SQL en cadenas y el recuento de trabajos.

Pendiente por bloque: fechas con formato y expresiones regulares (3), `join` y `pivot` (4), `spark.sql` y ventanas (5), `read` y `write` (6), `explain` fiel (7), `broadcast` y UDF (8).

Lo que no se pueda simular con honestidad (rendimiento real, streaming, MLlib) llevará cuadernos opcionales para Spark real en `cuadernos/`.
