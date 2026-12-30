# Sparky

Un profesor de PySpark en español, desde cero y con ejemplos de banca.

**[Entrar al curso](https://daniel20091999.github.io/Sparky/)**

- **Vídeos animados** cortos, con voz y subtítulos
- **Ejercicios en el navegador** que se corrigen al momento, sin instalar nada
- **Un examen por etapa** y uno final, con medallas y certificado
- **Progreso y logros** guardados solo en tu navegador, sin registro ni servidor
- **Un temario muy amplio**, de Python básico a streaming, aprendizaje automático y proyectos completos. Se publica por bloques: los treinta y cuatro primeros ya están disponibles y el resto puede verse en el [temario](content/curso.yaml)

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

Código bajo licencia [MIT](LICENSE). La voz es sintética: se ha generado con [Chatterbox](https://huggingface.co/ResembleAI/Chatterbox-Multilingual-es-es), de Resemble AI (licencia MIT), a partir de un timbre inventado que no imita a ninguna persona.

Proyecto educativo independiente, sin relación con la Apache Software Foundation. Apache Spark y PySpark son marcas de la Fundación.
