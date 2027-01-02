# Sparky

Curso de PySpark en español para principiantes, con ejemplos de banca. Web estática (Vite + React) publicada en GitHub Pages.

## Reglas

- **Repositorio público.** Nada de nombres de empresas reales, datos personales ni confidenciales. Todos los datos son inventados.
- Todo en español de España, claro y sin jerga sin explicar. Quien estudia parte de cero.
- Colores: carbón y naranja Spark (`--naranja`). Nunca morado.
- Al terminar cada bloque: actualizar `docs/PLAN.md`, avisar de que es buen momento para `/clear` y dar el prompt exacto para continuar.

## Mapa

| Ruta | Qué es |
|---|---|
| `content/curso.yaml` | Temario completo: etapas, bloques, lecciones publicadas y previstas |
| `content/bNN/lNN.yaml` | Una lección: guion del vídeo, teoría, preguntas y ejercicios |
| `content/examenes/etapa-N.yaml` | Ejercicios del examen de cada etapa. Las preguntas salen de sus lecciones |
| `engine/pyspark/` | Simulador de PySpark en Python puro. Corre en el navegador con Pyodide |
| `engine/pyspark/rdd.py` | Los RDD: particiones, etapas, linaje y caché. `_viaje.py` copia la función para cada tarea. `status.py` cuenta los trabajos y sus etapas |
| `engine/pyspark/sql/_arbol.py` | Los planes de `explain()`: consulta como árbol. Las reglas, en `_optimiza.py`; las piezas y el texto, en `_fisico.py`; las estadísticas, en `_coste.py`. Casos en `tests/casos_planes.py` |
| `engine/pyspark/sql/_memoria.py` | Lo guardado con `cache` y `persist`: se reconoce por el plan. Casos en `tests/casos_memoria.py` |
| `engine/pyspark/sql/_poda.py` | La poda dinámica de particiones, en el plan y al leer. Las pistas de join, en `_nucleo.py` y `_fisico.py`. Casos en `tests/casos_joins.py` |
| `engine/pyspark/sql/_udf.py` | Las UDF y cuándo se ejecutan. En `_pandas.py`, todo lo de pandas y Arrow; en `_udtf.py`, las funciones de tabla. Casos en `tests/casos_udf.py`. La web usa el pandas auténtico, y lo descarga solo si el código lo nombra (`src/trabajador.ts`, `vite.config.ts`) |
| `engine/pyspark/sql/_ajustes.py` | Todos los ajustes de Spark 4.3, con su tipo y su valor de fábrica. Se saca de Spark real, no se escribe a mano. Casos en `tests/casos_conf.py` |
| `engine/pyspark/sql/_observa.py` | `observe`: contar mientras pasan las filas. En `engine/pyspark/files.py`, `addFile` y `addPyFile`; en `engine/pyspark/logger/`, los registros en JSON. Casos en `tests/casos_programa.py` |
| `engine/pyspark/testing/` | `assertDataFrameEqual` y `assertSchemaEqual`. `pytest` es el auténtico, y la web lo descarga solo si hace falta (`src/trabajador.ts`, `vite.config.ts`). Casos en `tests/casos_pruebas.py` |
| `engine/pyspark/sql/_expr.py` | Las expresiones de columna. `Aviso` es la de `raise_error` y `assert_true`; `_nucleo.py` decide si llega a calcularse. Casos en `tests/casos_calidad.py` |
| `engine/pyspark/sql/_cifrado.py` | AES y HMAC en Python puro, con los mismos bytes que Spark. Las etiquetas de columna (`withMetadata`) están en `_nucleo.py`. Casos en `tests/casos_seguridad.py` |
| `engine/delta/` | Lo que se importa de `delta.tables`. El motor de Delta está en `engine/pyspark/sql/_delta.py` |
| `engine/airflow/` | Imitación de Airflow 3.4: DAG, tareas, sensores, reintentos y `dag.test()`, en `_motor.py`. Se contrasta con el auténtico, no de memoria. Casos en `tests/casos_airflow.py` |
| `engine/pyspark/sql/streaming.py` | Structured Streaming: `readStream` y `writeStream`. La consulta, los lotes, el checkpoint y el reloj, en `_flujos.py`; de dónde lee, en `_fuentes.py`; a dónde escribe, en `_destinos.py`. Casos en `tests/casos_flujos.py` |
| `engine/pyspark/sql/_tiempo.py` | Ventanas, sesiones y marcas de agua. En `_cruces.py`, los joins entre dos flujos; en `_estado.py`, `transformWithState` y su probador. Casos en `tests/casos_tiempo.py` |
| `engine/kafka/` | Imitación de `kafka-python` 3.0.13, con los mensajes en memoria (`_servidor.py`). El conector de Spark, en `engine/pyspark/sql/_kafka.py`. Se contrasta con un Kafka auténtico, que arranca `tests/kafka_real.py` |
| `engine/pyspark/ml/` | Imitación de MLlib: preparar columnas, `Pipeline`, modelos, evaluadores y ajuste, con los mismos algoritmos y el mismo azar que Spark. Casos en `tests/casos_ml.py` |
| `engine/pyspark/pandas/` | La API de pandas sobre Spark, con el pandas auténtico por dentro. En `engine/graphframes/`, los grafos; en `engine/pyspark/sql/datasource.py`, las fuentes propias; en `engine/pyspark/sql/_connect.py`, Spark Connect. Casos en `tests/casos_masalla.py` |
| `src/partes/Simulacro.tsx` | Los simulacros de certificación (b37/l09 y l10): reloj, entrega y resultado por temas. Casos del bloque en `tests/casos_entrevista.py`. Los de los proyectos de los bloques 38 y 39, en `tests/casos_proyecto.py` |
| `cuadernos/` | Cuadernos para Spark real: Delta, Iceberg, planes, Spark UI, memoria, joins, funciones propias, ajustes, `spark-submit`, pruebas, calidad, seguridad, orquestación, flujos, flujos avanzados, Kafka, aprendizaje automático, banca, el cierre diario, las alertas de fraude, Spark Connect y Spark frente a otras herramientas. Ni Iceberg, ni Spark UI, ni `spark-submit`, ni la falta de memoria, ni el plan definitivo de la ejecución adaptativa están en el simulador |
| `engine/corrector.py` | Ejecuta y corrige los ejercicios |
| `src/partes/Escenas.tsx` | Tipos de escena de los vídeos |
| `public/ui/` | Capturas reales de Spark UI para la teoría (`![pie](./ui/x.webp)`, sola en su párrafo). Sin nombres de máquina, usuario ni rutas |
| `src/datos.ts` | Índice del curso y descarga de cada lección al abrirla |
| `src/progreso.ts` | Progreso, logros y qué etapas están abiertas (localStorage). Las copias antiguas deben seguir valiendo. Lo contestado en cada lección se guarda por la huella del texto (`src/huella.ts`): si se corrige una pregunta, solo esa vuelve a salir en blanco |
| `src/examenes.ts` | Sorteo, nota, repaso y lo que falta para cada examen. Pantallas en `src/paginas/Examen.tsx` |
| `src/firma.ts`, `src/niveles.ts` | Firma de los resultados de examen y nivel alcanzado en el curso. La clave y el formato de la firma no se cambian nunca. Reglas y límites en `docs/PLAN.md` |
| `src/certificado.ts` | Certificado en PDF, hecho en el navegador |
| `scripts/audio.py` | Voz con Chatterbox en la tarjeta gráfica del PC. Solo regenera guiones cambiados. Instalación en `docs/VOZ.md` |

## Terminar una etapa

Al acabar su último bloque se crea su examen: pasos en `docs/PLAN.md`. Una pregunta que no se entienda fuera de su lección lleva `examen: false`.

## Añadir una lección

1. Escribir `content/bNN/lNN.yaml` copiando la forma de `content/b01/l04.yaml`, y pasarla de `previstas` a `lecciones` en `curso.yaml`.
   - Un vídeo dura entre 1:35 y 5 minutos, según lo que pida el tema. Cada elemento de `pasos` hace avanzar la escena.
   - En YAML, los textos con coma dentro de `{ }` o `[ ]` van entre comillas.
   - Ejercicio: `comprobar` son las variables que se comparan con la solución. Para funciones, `pruebas` lista llamadas que se ejecutan con el código del alumno y con la solución (`b02/l04`); entonces `comprobar` puede ir vacío. Opcionales: `usa` (texto que debe aparecer), `evita` (texto que no; en mayúsculas, como `GROUP BY`, vale escrito de cualquier forma), `max_jobs` y `orden: true` (compara también el orden de las filas; b04/l05). `ficheros: {ruta: contenido}` crea ficheros antes de ejecutar, en el ejercicio o en toda la lección (b14/l01); si acaba en `.db`, el contenido es el SQL que crea esa base de datos SQLite (b16/l05), y las `pruebas` pueden usar `glob(...)`, `os` y `plan(df)`, el texto de `explain()` (b15/l03), o `plan(df, "extended")`. Con `proyecto: {ruta: contenido}`, la lección enseña bajo la teoría los ficheros de un proyecto, y la teoría se ejecuta con ellos (b38/l02). Con `editor: tests/test_x.py`, lo que se escribe es ese fichero y se lanza `pytest`; `fallos` estropea el código para ver si las pruebas lo cazan (b28/l05; reglas en `docs/PLAN.md`). Van ordenados por nivel; el `id` no se cambia nunca, porque guarda el progreso.
   - Preguntas: con `codigo` debajo del texto hay que poner en `sale` lo que imprime, y se comprueba ejecutándolo. Con `simulacro: 90`, la lección lleva 45 preguntas de 4 opciones, cada una con `tema` y `repasa` (b37/l09).
   - Teoría: un bloque `python` seguido de un bloque `text` se ejecuta en las pruebas y debe dar ese resultado. Lo mismo con un bloque `bash` que empiece por `pytest` (b28/l02). La sesión `spark` ya existe.
   - Escenas de vídeo con más opciones: `capas` (b01/l06), `cuaderno` (b01/l08), `traza` (b02/l03), que sigue el código línea a línea con sus variables, `filas` (b04/l01), que filtra y ordena una tabla a la vista, `patron` (b06/l04), que resalta lo que encuentra una expresión regular, `cruce` (b10/l01), que une dos tablas fila a fila, `ventana` (b11/l01), que mueve el marco y va llenando la columna nueva, `tareas` (b01/l03), que reparte tareas entre núcleos por rondas, `interfaz` (b22/l01), que dibuja una pestaña de Spark UI, `cronograma` (b22/l02), con barras en el tiempo, `puntos` (b34/l04), puntos en unos ejes con rectas, zonas y centros, y `fichas` (b09/l01), la más general: filas, tablas o tareas que viajan entre cajas.
   - Si la explicación habla de algo que se mueve, se junta o se reparte, que se vea moverse: `fichas` antes que un `flujo` o una `lista`. `esperas` retrasa el movimiento hasta que la voz lo cuenta, y `entra` da movimiento a una escena de un solo paso.
   - Todo debe leerse en el móvil: el marco es allí de 4:5 y las comprobaciones fallan si algo se sale o la letra baja de 9,9 px.
2. Si usa algo que el simulador no tiene (lanza `NoSimulado`), implementarlo en `engine/pyspark/` y añadir casos en `tests/casos.py`. **El simulador se contrasta siempre con Spark real, no de memoria.**
3. `python scripts/audio.py`. Tarda unos 2 minutos por lección. Las líneas `REVISAR` son frases que no se entienden bien; si la voz pronuncia mal un término, añadirlo a `FONETICA`.
4. Comprobar, a ser posible las dos cosas a la vez. **`real`, solo del bloque nuevo** (`real b21`). El curso entero, cada 5 bloques (el próximo, en el 40) o antes de publicar algo grande. Se puede acotar: `real b07`, `real b07-l02`, `real casos b06`, `real ejercicios b05` o `web b07`:
   - `python scripts/comprobar.py real`: simulador, ejercicios, teoría y mínimos del plan contra PySpark 4.3.0. En Windows no puede contrastar Hive: lanzarlo en GitHub desde una rama con `gh workflow run publicar.yml --ref RAMA -f solo=b16`
   - `python scripts/comprobar.py airflow`: los casos y ejercicios con DAG, en el Airflow auténtico y en la imitación, si se toca algo de eso. Un minuto
   - `python scripts/comprobar.py web`: recorrido completo en el navegador. Revisar las capturas de `.capturas/`
   - `python scripts/comprobar.py cuadernos`: ejecuta los cuadernos con Spark real y compara sus salidas. Con `--escribe`, las guarda
   - `python scripts/comprobar.py examenes`: exámenes, paso de etapa, medallas, certificado y preguntas de las lecciones, si se toca algo de eso. Medio minuto
