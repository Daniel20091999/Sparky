# La voz de los vídeos

La genera [Chatterbox, español de España](https://huggingface.co/ResembleAI/Chatterbox-Multilingual-es-es) (licencia MIT) en el propio ordenador. El timbre sale de `scripts/voz-e.wav`, una voz inventada con [VoxCPM2](https://huggingface.co/openbmb/VoxCPM2) (Apache 2.0) a partir de una descripción escrita. No se clona a nadie real.

## Qué hace `scripts/audio.py`

1. Escribe los términos en inglés como suenan (`FONETICA`).
2. Genera cada paso del guion, lo transcribe con faster-whisper y lo compara con el texto. Si no se entiende, lo repite hasta ocho veces.
3. Saca de la transcripción el segundo en que empieza cada frase, para los subtítulos.
4. Reparte las lecciones entre tres procesos y puede retomarse si se corta. Lo dudoso queda como `REVISAR` en `.capturas/voz-*.log`.

El audio no se estira ni se frena: se nota y suena peor.

## Instalación (Windows, Python 3.12 y tarjeta gráfica)

Todo va en la carpeta `sparky-voz` del usuario, o en la que diga la variable `SPARKY_VOZ`. Hace falta `ffmpeg`.

- `chatterbox/`: la carpeta `chatterbox/src/chatterbox` de la [demostración oficial](https://huggingface.co/spaces/ResembleAI/Chatterbox-Multilingual-TTS-es-es/tree/main).
- `cb/`: entorno de Python con PyTorch (en tarjetas AMD, el de `https://repo.radeon.com/rocm/windows/rocm-rel-7.2.1/`) y `numpy<2 librosa==0.11.0 s3tokenizer transformers==4.46.3 diffusers==0.29.0 omegaconf resemble-perth==1.0.1 conformer==0.3.2 safetensors soundfile einops pyyaml "setuptools<80"`.
- `oido/`: otro entorno con `faster-whisper numpy`. Va aparte porque choca con PyTorch.

Los modelos se descargan solos la primera vez.
