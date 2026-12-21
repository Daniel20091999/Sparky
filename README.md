# Sparky

Un profesor de PySpark en español, desde cero y con ejemplos de banca.

**[Entrar al curso](https://daniel20091999.github.io/Sparky/)**

- **Vídeos animados** cortos, con voz y subtítulos
- **Ejercicios en el navegador** que se corrigen al momento, sin instalar nada
- **Progreso y logros** guardados solo en tu navegador, sin registro ni servidor
- **Once bloques** previstos, de los fundamentos a un proyecto completo. El primero ya está publicado; el resto, en el [plan del curso](docs/PLAN.md)

Todos los datos bancarios son inventados.

## Cómo funcionan los ejercicios

El código se ejecuta con [Pyodide](https://pyodide.org) sobre un **simulador** de PySpark escrito para este curso. No es Spark: corre en un solo hilo y cubre lo que enseñan las lecciones. Su comportamiento y las soluciones se comparan automáticamente con PySpark 4.3.0 real en cada cambio.

## Ejecutarlo en tu ordenador

Necesitas Node 22 o posterior.

```bash
npm install
npm run dev
```

## Licencia

Código bajo licencia [MIT](LICENSE). Las voces se han generado con un servicio de síntesis de voz de Microsoft y no están cubiertas por esa licencia.

Proyecto educativo independiente, sin relación con la Apache Software Foundation. Apache Spark y PySpark son marcas de la Fundación.
